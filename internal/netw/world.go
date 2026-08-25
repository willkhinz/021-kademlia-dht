// Package netw implements the simulated universe: a lossy, latency-bearing
// datagram network with NAT'd participants and partition support, plus the
// node registry used for ground-truth checks.
package netw

import (
	"math"
	"math/bits"
	"math/rand/v2"

	"kad/internal/dht"
	"kad/internal/id"
	"kad/internal/sim"
)

// NetConfig parameterizes the simulated network.
type NetConfig struct {
	LatencyMedian sim.Duration // median one-way latency
	LatencySigma  float64      // lognormal sigma
	MinLatency    sim.Duration
	MaxLatency    sim.Duration
	Loss          float64 // per-datagram drop probability

	NATFrac float64 // fraction of created nodes behind NAT (no inbound)
}

// DefaultNetConfig returns realistic defaults.
func DefaultNetConfig() NetConfig {
	return NetConfig{
		LatencyMedian: 45 * sim.Millisecond,
		LatencySigma:  0.55,
		MinLatency:    4 * sim.Millisecond,
		MaxLatency:    1500 * sim.Millisecond,
		Loss:          0.005,
		NATFrac:       0.3,
	}
}

// World is the simulation environment: scheduler + network + registry.
// It implements dht.Env.
type World struct {
	Sch *sim.Scheduler
	Cfg NetConfig

	nodes  map[id.ID]*dht.Node
	seeds  []*dht.Node
	nextIP uint32

	// partition state
	PartitionActive bool
	SideOf          func(*dht.Node) int

	// counters
	Delivered     uint64
	Replies       uint64
	DropLoss      uint64
	DropNAT       uint64
	DropDead      uint64
	DropPartition uint64
	DropUnknown   uint64
}

// NewWorld builds a world with nSeeds immortal public seed nodes.
func NewWorld(seed uint64, cfg NetConfig, nSeeds int) *World {
	w := &World{
		Sch:    sim.NewScheduler(seed),
		Cfg:    cfg,
		nodes:  make(map[id.ID]*dht.Node),
		nextIP: 1,
	}
	for i := 0; i < nSeeds; i++ {
		s := w.newNode(true, dht.DefaultConfig())
		w.seeds = append(w.seeds, s)
	}
	// Seeds form a fully connected core so any single seed suffices to enter.
	for _, s := range w.seeds {
		for _, o := range w.seeds {
			if s.ID != o.ID {
				s.Table.PlanInsert(o.SelfContact())
			}
		}
	}
	return w
}

func (w *World) newNode(public bool, cfg dht.Config) *dht.Node {
	ip := w.nextIP
	w.nextIP += 0x10000 // distinct /16-ish prefixes; cosmetic
	n := dht.NewNode(w, w.randomID(), ip, public, cfg)
	w.nodes[n.ID] = n
	return n
}

// randomID derives an identifier from the simulation RNG so identical seeds
// produce identical worlds.
func (w *World) randomID() id.ID {
	var b id.ID
	for i := range b {
		b[i] = byte(w.Sch.Rng().Uint64())
	}
	return b
}

func (w *World) RemoveNode(n *dht.Node) {
	n.SetAlive(false)
	delete(w.nodes, n.ID)
}

// Seeds returns the immutable seed contacts.
func (w *World) SeedContacts() []dht.Contact {
	out := make([]dht.Contact, len(w.seeds))
	for i, s := range w.seeds {
		out[i] = s.SelfContact()
	}
	return out
}

// StartSeeds launches the seed nodes.
func (w *World) StartSeeds() {
	for _, s := range w.seeds {
		c := dht.DefaultConfig()
		c.Seeds = nil
		s.Cfg = c
		s.Start()
	}
}

// NodeByID resolves a live node.
func (w *World) NodeByID(x id.ID) (*dht.Node, bool) {
	n, ok := w.nodes[x]
	if !ok || !n.Alive() {
		return nil, false
	}
	return n, true
}

// LiveCount returns number of registered live nodes.
func (w *World) LiveCount() int { return len(w.nodes) }

// LivePublicSnapshot returns all live public nodes (order deterministic:
// sorted by ID).
func (w *World) LivePublicSnapshot(buf []*dht.Node) []*dht.Node {
	buf = buf[:0]
	ids := make([]id.ID, 0, len(w.nodes))
	for nid := range w.nodes {
		ids = append(ids, nid)
	}
	sortIDs(ids)
	for _, nid := range ids {
		if n := w.nodes[nid]; n.Public {
			buf = append(buf, n)
		}
	}
	return buf
}

// TopKPublic computes ground-truth k closest live public nodes to target.
func (w *World) TopKPublic(target id.ID, k int, snap []*dht.Node) []dht.Contact {
	snap = w.LivePublicSnapshot(snap)
	type ent struct {
		c dht.Contact
		d [20]byte
	}
	h := make([]*ent, 0, k)
	push := func(e *ent) {
		h = append(h, e)
		i := len(h) - 1
		for i > 0 {
			p := (i - 1) / 2
			if distCmp(h[p].d, h[i].d) >= 0 {
				break
			}
			h[p], h[i] = h[i], h[p]
			i = p
		}
	}
	pop := func() *ent {
		top := h[0]
		h[0] = h[len(h)-1]
		h = h[:len(h)-1]
		i := 0
		for {
			l, r := 2*i+1, 2*i+2
			m := i
			if l < len(h) && distCmp(h[l].d, h[m].d) > 0 {
				m = l
			}
			if r < len(h) && distCmp(h[r].d, h[m].d) > 0 {
				m = r
			}
			if m == i {
				break
			}
			h[m], h[i] = h[i], h[m]
			i = m
		}
		return top
	}
	for _, n := range snap {
		if n.ID == target {
			continue
		}
		e := &ent{c: n.SelfContact(), d: target.Xor(n.ID)}
		if len(h) < k {
			push(e)
		} else if distCmp(e.d, h[0].d) < 0 {
			pop()
			push(e)
		}
	}
	out := make([]dht.Contact, 0, len(h))
	for len(h) > 0 {
		out = append(out, pop().c)
	}
	// reverse into ascending distance
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out
}

func distCmp(a, b [20]byte) int {
	al := bitLen(a)
	bl := bitLen(b)
	if al != bl {
		if al < bl {
			return -1
		}
		return 1
	}
	for i := range a {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	return 0
}

func bitLen(b [20]byte) int {
	for i := 0; i < 20; i++ {
		if b[i] != 0 {
			return 8*(19-i) + bits.Len8(b[i])
		}
	}
	return 0
}

func sortIDs(a []id.ID) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j].Less(a[j-1]); j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

// --- latency & delivery ---

func (w *World) sampleLatency(rng *rand.Rand) sim.Duration {
	z := rng.NormFloat64()
	lat := float64(w.Cfg.LatencyMedian) * math.Exp(w.Cfg.LatencySigma*z)
	if lat < float64(w.Cfg.MinLatency) {
		lat = float64(w.Cfg.MinLatency)
	}
	if lat > float64(w.Cfg.MaxLatency) {
		lat = float64(w.Cfg.MaxLatency)
	}
	return sim.Duration(lat)
}

// SendRequest implements dht.Env. Requests to NAT'd or dead nodes are
// silently dropped (sender will time out). Replies traverse the reverse
// path and are always deliverable (stateful NAT mapping).
func (w *World) SendRequest(from *dht.Node, to dht.Contact, req *dht.Msg, complete func(*dht.Msg)) {
	dst, ok := w.nodes[to.ID]
	if !ok {
		w.DropUnknown++
		w.Sch.After(sim.Millisecond, func() { complete(nil) })
		return
	}
	w.transmit(dst, req, func(reply *dht.Msg) {
		// reply hop back to `from`
		if !from.Alive() {
			return
		}
		rng := w.Sch.Rng()
		if rng.Float64() < w.Cfg.Loss {
			w.DropLoss++
			return
		}
		lat := w.sampleLatency(rng)
		w.Sch.After(lat, func() {
			w.Replies++
			complete(reply)
		})
	})
}

// transmit carries one request toward dst and invokes onReply with the
// handler's response if it arrives.
func (w *World) transmit(dst *dht.Node, req *dht.Msg, onReply func(*dht.Msg)) {
	rng := w.Sch.Rng()
	if !dst.Public && req.Kind.IsRequest() {
		w.DropNAT++
		return // no unsolicited inbound through NAT
	}
	if !dst.Alive() {
		w.DropDead++
		return
	}
	if w.PartitionActive && w.SideOf != nil {
		src, sok := w.nodes[req.From.ID]
		if sok && w.SideOf(src) != w.SideOf(dst) {
			w.DropPartition++
			return
		}
	}
	if rng.Float64() < w.Cfg.Loss {
		w.DropLoss++
		return
	}
	lat := w.sampleLatency(rng)
	w.Sch.After(lat, func() {
		resp := dst.Handle(req)
		if resp == nil {
			return // died in flight
		}
		onReply(resp)
	})
}

// --- dht.Env plumbing ---

func (w *World) Now() int64                  { return int64(w.Sch.Now()) }
func (w *World) After(d int64, fn func())    { w.Sch.After(d, fn) }
func (w *World) Go(body func(fb *sim.Fiber)) { w.Sch.Spawn(body) }
func (w *World) Rng() *rand.Rand             { return w.Sch.Rng() }
