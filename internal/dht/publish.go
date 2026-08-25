package dht

import (
	"math/rand/v2"

	"kad/internal/id"
	"kad/internal/sim"
)

// Publication describes a value its originator wants available.
type Publication struct {
	Key   id.ID
	Value []byte
	TTL   int64 // ns; refreshed on every republish
}

// PublishResult reports STORE acknowledgements.
type PublishResult struct {
	Targets  int // replicas attempted (including local copy)
	Acks     int
	SelfHeld bool
}

// jitter scales d by (1 +/- frac).
func jitter(rng *rand.Rand, d int64, frac float64) int64 {
	if frac == 0 {
		return d
	}
	f := 1 - frac + 2*frac*rng.Float64()
	if f < 0.1 {
		f = 0.1
	}
	return int64(float64(d) * f)
}

// storeRound sends STORE to targets batched Beta-wide; returns ack count.
func storeRound(fb *sim.Fiber, n *Node, key id.ID, value []byte, ttlNs int64, targets []Contact) int {
	acks := 0
	beta := max(1, n.Cfg.Beta)
	for start := 0; start < len(targets); start += beta {
		end := min(start+beta, len(targets))
		group := targets[start:end]
		resps := make([]*Msg, len(group))
		fired := false
		remaining := len(group)
		v, _ := fb.Await(n.Cfg.RPCTimeout+100*sim.Millisecond, func(complete func(any)) {
			done := func() {
				if !fired {
					fired = true
					complete(resps)
				}
			}
			for i := range group {
				i := i
				req := &Msg{Kind: MsgStore, From: n.SelfContact(), Key: key, Value: value, TTL: ttlNs}
				n.SentRPC[kindIdx(MsgStore)]++
				n.Env.SendRequest(n, group[i], req, func(r *Msg) {
					if resps[i] == nil {
						resps[i] = r
					}
					remaining--
					if remaining == 0 {
						done()
					}
				})
			}
			if remaining <= 0 {
				done()
			}
		})
		if v != nil {
			resps = v.([]*Msg)
		}
		for _, r := range resps {
			if r != nil && r.Kind == MsgStoreOK {
				acks++
			}
		}
	}
	return acks
}

// Publish performs a full lookup for key then STOREs at the k closest public
// nodes. A local copy is kept if the publisher is among the k closest.
func Publish(fb *sim.Fiber, n *Node, pub *Publication) *PublishResult {
	lr := FindNode(fb, n, pub.Key)
	res := &PublishResult{}
	targets := lr.Contacts
	if len(targets) == 0 {
		return res
	}
	lastBit := targets[len(targets)-1].ID.Xor(pub.Key).BitLen()
	selfBit := n.ID.Xor(pub.Key).BitLen()
	if selfBit < lastBit || len(targets) < n.Cfg.K {
		n.Store.Put(pub.Key, pub.Value, pub.TTL, n.ID, true)
		res.Targets++
		res.Acks++
		res.SelfHeld = true
	}
	res.Targets += len(targets)
	res.Acks += storeRound(fb, n, pub.Key, pub.Value, pub.TTL, targets)
	return res
}

// RepublishLoop republishes pub on the configured period until the node dies.
func RepublishLoop(fb *sim.Fiber, n *Node, pub *Publication) {
	for {
		fb.Sleep(jitter(n.Env.Rng(), n.Cfg.OriginRepublish, n.Cfg.JitterFrac))
		if !n.alive {
			return
		}
		Publish(fb, n, pub)
	}
}

// StartReplication spawns the originator republish fiber.
func (n *Node) StartReplication(pub *Publication) {
	n.Env.Go(func(fb *sim.Fiber) { RepublishLoop(fb, n, pub) })
}

// CacheRefreshLoop implements holder-side refresh: a node holding a value
// periodically verifies it is still among the k closest, re-stores there,
// and drops its copy otherwise.
func CacheRefreshLoop(fb *sim.Fiber, n *Node, key id.ID) {
	for {
		fb.Sleep(jitter(n.Env.Rng(), n.Cfg.CacheRefresh, n.Cfg.JitterFrac))
		if !n.alive || !n.Store.Has(key) {
			return
		}
		e := n.Store.Get(key)
		if e == nil {
			return
		}
		lr := FindNode(fb, n, key)
		if len(lr.Contacts) == 0 {
			continue
		}
		inTop := false
		for _, c := range lr.Contacts {
			if c.ID == n.ID {
				inTop = true
				break
			}
		}
		ttl := e.Expire - n.Env.Now()
		if !inTop {
			n.Store.Drop(key)
			return
		}
		storeRound(fb, n, key, e.Value, ttl, lr.Contacts)
	}
}

// startCacheRefresh spawns the holder refresh fiber (invoked on first accept).
func (n *Node) startCacheRefresh(key id.ID) {
	if _, tracked := n.refreshing[key]; tracked {
		return
	}
	n.refreshing[key] = struct{}{} // best-effort dedupe; cleared when loop exits
	n.Env.Go(func(fb *sim.Fiber) {
		CacheRefreshLoop(fb, n, key)
		delete(n.refreshing, key)
	})
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
