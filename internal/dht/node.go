package dht

import (
	"kad/internal/id"
	"kad/internal/sim"
)

// Node is one DHT participant. Handlers are pure and synchronous (invoked on
// the scheduler thread when a datagram arrives); any long-running activity
// (lookups, pings, republishing) runs in fibers spawned via Env.
type Node struct {
	ID     id.ID
	IP     uint32
	Public bool // can accept unsolicited inbound RPCs

	Cfg   Config
	Env   Env
	Table *RoutingTable
	Store *Store

	alive      bool
	joined     bool
	refreshing map[id.ID]struct{} // keys with active cache-refresh loops

	// counters (scheduler-thread only)
	SentRPC      [5]uint64 // indexed by kind for requests
	RecvRPC      [5]uint64
	Timeouts     uint64
	StoresServed uint64
	ValuesServed uint64
	LookupRuns   uint64
}

// NewNode creates a node; call Join to bring it online.
func NewNode(env Env, self id.ID, ip uint32, public bool, cfg Config) *Node {
	n := &Node{
		ID: self, IP: ip, Public: public,
		Cfg:        cfg,
		Env:        env,
		Table:      NewRoutingTable(self, cfg.K),
		refreshing: make(map[id.ID]struct{}),
	}
	n.Store = NewStore(env)
	return n
}

func kindIdx(k MsgKind) int {
	switch k {
	case MsgPing:
		return 0
	case MsgStore:
		return 1
	case MsgFindNode:
		return 2
	case MsgFindValue:
		return 3
	}
	return 4
}

// Contact returns the node's own contact descriptor.
func (n *Node) SelfContact() Contact { return Contact{ID: n.ID, IP: n.IP, Public: n.Public} }

// Alive reports liveness.
func (n *Node) Alive() bool { return n.alive }

// SetAlive toggles the node's participation (churn engine uses this).
func (n *Node) SetAlive(v bool) { n.alive = v }

// Handle processes an inbound request and returns the reply (never nil).
// Called by the network layer on the scheduler thread.
func (n *Node) Handle(req *Msg) *Msg {
	if !n.alive {
		return nil
	}
	if req.Kind.IsRequest() && req.From.Public {
		n.admit(req.From)
	}
	n.RecvRPC[kindIdx(req.Kind)]++
	switch req.Kind {
	case MsgPing:
		return &Msg{Kind: MsgPong, From: n.SelfContact()}
	case MsgStore:
		n.Store.Put(req.Key, req.Value, req.TTL, req.From.ID, true)
		n.StoresServed++
		return &Msg{Kind: MsgStoreOK, From: n.SelfContact()}
	case MsgFindNode:
		return &Msg{Kind: MsgFindNodeOK, From: n.SelfContact(), Key: req.Key,
			Contacts: n.closestFor(req.Key, req.From)}
	case MsgFindValue:
		if e := n.Store.Get(req.Key); e != nil {
			n.ValuesServed++
			return &Msg{Kind: MsgFindValueOK, From: n.SelfContact(), Key: req.Key, Value: e.Value}
		}
		return &Msg{Kind: MsgFindValueMiss, From: n.SelfContact(), Key: req.Key,
			Contacts: n.closestFor(req.Key, req.From)}
	}
	return &Msg{Kind: MsgPong, From: n.SelfContact()}
}

// closestFor returns table contacts nearest key, excluding the requester.
func (n *Node) closestFor(key id.ID, requester Contact) []Contact {
	ex := map[id.ID]struct{}{requester.ID: {}}
	cs := n.Table.Closest(key, n.Cfg.K, ex)
	for i := range cs {
		cs[i].IP = 0 // addresses filled by net layer from live registry
	}
	return cs
}

// admit runs routing-table admission for a peer that just talked to us.
// If a full bucket requires an LRS liveness check, an eviction-ping fiber is
// spawned automatically (bounded to one outstanding probe per bucket by the
// routing table).
func (n *Node) admit(peer Contact) {
	if peer.ID == n.ID {
		return
	}
	n.Table.Seen(peer.ID)
	act, lrs := n.Table.PlanInsert(peer)
	if act == ActionPinging {
		l := lrs
		n.Env.Go(func(fb *sim.Fiber) { EvictPing(fb, n, l) })
	}
}

// CallRPC performs one blocking RPC round trip from within a fiber.
func CallRPC(fb *sim.Fiber, n *Node, to Contact, req *Msg) (*Msg, bool) {
	req.From = n.SelfContact()
	idx := kindIdx(req.Kind)
	n.SentRPC[idx]++
	var resp *Msg
	v, timedOut := fb.Await(n.Cfg.RPCTimeout, func(complete func(any)) {
		n.Env.SendRequest(n, to, req, func(r *Msg) { complete(r) })
	})
	if timedOut || v == nil {
		n.Timeouts++
		return nil, true
	}
	resp = v.(*Msg)
	return resp, false
}

// MsgPing sends PING and reports success.
func Ping(fb *sim.Fiber, n *Node, to Contact) bool {
	r, to_ := CallRPC(fb, n, to, &Msg{Kind: MsgPing})
	return !to_ && r != nil && r.Kind == MsgPong
}

// EvictPing probes the LRS entry of a full bucket and applies the outcome.
func EvictPing(fb *sim.Fiber, n *Node, lrs Contact) {
	if !n.alive {
		return
	}
	ok := Ping(fb, n, lrs)
	if ok {
		n.Table.OnPingAlive(lrs.ID)
	} else {
		n.Table.OnPingDead(lrs.ID)
	}
}
