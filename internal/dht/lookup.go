package dht

import (
	"sort"

	"kad/internal/id"
	"kad/internal/sim"
)

// LookupResult is the outcome of an iterative lookup.
type LookupResult struct {
	Contacts  []Contact // up to k closest known, failed excluded
	Value     []byte    // non-nil iff a FIND_VALUE hit occurred
	ValueFrom id.ID
	HasValue  bool
	RPCs      int
	Rounds    int
}

type lkState struct {
	n       *Node
	target  id.ID
	wantVal bool
	cands   []Contact // sorted by XOR distance to target, deduped
	seen    map[id.ID]struct{}
	attempt map[id.ID]uint8 // bit0 queried, bit1 failed
}

const (
	qQueried uint8 = 1 << iota
	qFailed
)

func newLkState(n *Node, target id.ID, wantVal bool) *lkState {
	return &lkState{
		n: n, target: target, wantVal: wantVal,
		seen:    make(map[id.ID]struct{}),
		attempt: make(map[id.ID]uint8),
	}
}

func (st *lkState) add(c Contact) bool {
	if !c.Public || c.ID == st.n.ID {
		return false
	}
	if _, dup := st.seen[c.ID]; dup {
		return false
	}
	st.seen[c.ID] = struct{}{}
	i := sort.Search(len(st.cands), func(i int) bool {
		return cmpDistance(st.cands[i].ID, c.ID, st.target) >= 0
	})
	st.cands = append(st.cands, Contact{})
	copy(st.cands[i+1:], st.cands[i:])
	st.cands[i] = c
	return true
}

func (st *lkState) pickUnqueried(limit int) []Contact {
	var out []Contact
	for _, c := range st.cands {
		if len(out) == limit {
			break
		}
		if st.attempt[c.ID]&qQueried == 0 {
			out = append(out, c)
		}
	}
	return out
}

// pickNearUnqueried selects unqueried candidates strictly closer than the
// given XOR-distance bit-length bound, used by the final sweep.
func (st *lkState) pickNearUnqueried(maxBitLen int, limit int) []Contact {
	var out []Contact
	for _, c := range st.cands {
		if c.ID.Xor(st.target).BitLen() > maxBitLen {
			break // sorted: everything beyond is farther
		}
		if st.attempt[c.ID]&qQueried == 0 {
			out = append(out, c)
			if len(out) == limit {
				break
			}
		}
	}
	return out
}

// topResolved reports whether every candidate among the current best-k has
// been attempted (queried or failed). That is Kademlia's termination rule:
// no unexplored contact can be closer than the worst verified result.
func (st *lkState) topResolved() bool {
	bound := st.n.Cfg.K
	if len(st.cands) < bound {
		bound = len(st.cands)
	}
	for i := 0; i < bound; i++ {
		if st.attempt[st.cands[i].ID]&qQueried == 0 {
			return false
		}
	}
	return true
}

func (st *lkState) result() []Contact {
	out := make([]Contact, 0, st.n.Cfg.K)
	for _, c := range st.cands {
		if len(out) == st.n.Cfg.K {
			break
		}
		if st.attempt[c.ID]&qFailed == 0 {
			out = append(out, c)
		}
	}
	return out
}

// dispatchRound launches up to alpha parallel RPCs and blocks until all
// complete or the round deadline passes. Returns per-slot responses (nil on
// timeout/drop).
func dispatchRound(fb *sim.Fiber, n *Node, batch []Contact, target id.ID, wantVal bool) []*Msg {
	resps := make([]*Msg, len(batch))
	fired := false
	var remaining = len(batch)
	deadline := n.Cfg.RPCTimeout + 100*sim.Millisecond
	v, _ := fb.Await(deadline, func(complete func(any)) {
		done := func() {
			if !fired {
				fired = true
				complete(resps)
			}
		}
		for i := range batch {
			i := i
			req := &Msg{From: n.SelfContact(), Key: target}
			if wantVal {
				req.Kind = MsgFindValue
			} else {
				req.Kind = MsgFindNode
			}
			idx := kindIdx(req.Kind)
			n.SentRPC[idx]++
			n.Env.SendRequest(n, batch[i], req, func(r *Msg) {
				if resps[i] == nil && r != nil {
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
		return v.([]*Msg)
	}
	return resps // deadline hit; nil entries are failures
}

// IterativeLookup performs the classic Kademlia iterative lookup with alpha
// concurrency, strict termination (all current best-k attempted), a bounded
// final sweep of near-target candidates, and a hard RPC cap.
func IterativeLookup(fb *sim.Fiber, n *Node, target id.ID, wantValue bool) *LookupResult {
	st := newLkState(n, target, wantValue)
	seedW := 2 * n.Cfg.K
	for _, c := range n.Table.Closest(target, seedW, map[id.ID]struct{}{n.ID: {}}) {
		st.add(c)
	}
	res := &LookupResult{}
	swept := false
	for {
		batch := st.pickUnqueried(n.Cfg.Alpha)
		if len(batch) == 0 {
			if !swept && st.topResolved() && res.RPCs < n.Cfg.MaxLookupRPCs {
				// Final sweep: before declaring convergence, query any
				// unexplored candidate within 2^ceil(worstBitLen+1) of the
				// target. This closes the "sparse-table" gap where the true
				// closest nodes were never anyone's listed neighbor.
				worst := id.Bits
				if l := len(st.cands); l > 0 {
					c := st.cands[min(l, n.Cfg.K)-1]
					worst = c.ID.Xor(target).BitLen() + 1
				}
				batch = st.pickNearUnqueried(worst, n.Cfg.Alpha+3)
				swept = true
			}
			if len(batch) == 0 {
				break
			}
		}
		if res.RPCs >= n.Cfg.MaxLookupRPCs {
			break
		}
		res.Rounds++
		for _, c := range batch {
			st.attempt[c.ID] |= qQueried
		}
		resps := dispatchRound(fb, n, batch, target, wantValue)
		stop := false
		for i, c := range batch {
			res.RPCs++
			r := resps[i]
			if r == nil {
				st.attempt[c.ID] |= qFailed
				continue
			}
			if wantValue && r.Kind == MsgFindValueOK && r.Value != nil {
				res.Value = r.Value
				res.ValueFrom = c.ID
				res.HasValue = true
				res.Contacts = append(res.Contacts, c)
				stop = true
				continue
			}
			n.admit(c) // verified-alive peer: refresh/admit
			for _, ct := range r.Contacts {
				st.add(ct)
			}
		}
		if stop {
			return res
		}
		if st.topResolved() {
			break
		}
	}
	n.LookupRuns++
	res.Contacts = st.result()
	return res
}

// MsgFindNode is the public iterative FIND_NODE entry point.
func FindNode(fb *sim.Fiber, n *Node, target id.ID) *LookupResult {
	return IterativeLookup(fb, n, target, false)
}

// MsgFindValue is the public iterative FIND_VALUE entry point.
func FindValue(fb *sim.Fiber, n *Node, key id.ID) *LookupResult {
	return IterativeLookup(fb, n, key, true)
}
