// Package dht implements a Kademlia-style distributed hash table node:
// routing table, RPC handlers, iterative lookups, storage with TTL and
// republishing. Node logic is transport-agnostic and driven by the
// deterministic simulator in internal/sim.
package dht

import (
	"sort"

	"kad/internal/id"
)

// Default protocol parameters (Kademlia paper values where applicable).
const (
	DefaultK     = 20 // bucket size / replication factor
	DefaultAlpha = 3  // lookup concurrency
	DefaultBeta  = 4  // parallel STORE sends per batch
)

// Contact identifies a DHT participant.
type Contact struct {
	ID id.ID
	IP uint32 // packed IPv4
	// Public reports whether the contact can accept unsolicited inbound
	// RPCs. NAT'd nodes never enter routing tables.
	Public bool
}

// Bucket holds up to K contacts at XOR distance [2^i, 2^(i+1)) from the
// table owner, ordered least-recently-seen first. A replacement cache holds
// recently observed candidates for a full bucket.
type bucket struct {
	entries []Contact
	cache   []Contact
	pinging bool // an eviction ping is outstanding
}

// RoutingTable is the classic 160-bucket Kademlia structure.
type RoutingTable struct {
	Self id.ID
	K    int
	b    [160]*bucket

	// stats
	Inserts     uint64
	CacheHits   uint64
	Evictions   uint64
	PingsAlive  uint64
	PingsDead   uint64
	DupeUpdates uint64
}

// NewRoutingTable creates a table for self with bucket size k.
func NewRoutingTable(self id.ID, k int) *RoutingTable {
	rt := &RoutingTable{Self: self, K: k}
	for i := range rt.b {
		rt.b[i] = &bucket{}
	}
	return rt
}

func (rt *RoutingTable) bucketFor(other id.ID) *bucket {
	i := rt.Self.BucketIndex(other)
	if i < 0 {
		return nil
	}
	return rt.b[i]
}

// InsertAction describes what PlanInsert decided for a candidate.
type InsertAction int

const (
	ActionInserted InsertAction = iota // added directly (bucket had space)
	ActionCached                       // bucket full; placed in replacement cache
	ActionPinging                      // bucket full; caller must ping returned LRS entry
	ActionIgnored                      // self or duplicate refresh
)

// PlanInsert decides how to admit candidate c. Callers execute the plan;
// for ActionPinging they must eventually call OnPingAlive or OnPingDead
// with the ping target ID.
func (rt *RoutingTable) PlanInsert(c Contact) (InsertAction, Contact) {
	if c.ID == rt.Self {
		return ActionIgnored, Contact{}
	}
	b := rt.bucketFor(c.ID)
	if b == nil {
		return ActionIgnored, Contact{}
	}
	for i := range b.entries {
		if b.entries[i].ID == c.ID {
			mov := b.entries[i]
			if c.IP != 0 {
				mov.IP = c.IP
			}
			copy(b.entries[i:], b.entries[i+1:])
			b.entries[len(b.entries)-1] = mov
			rt.DupeUpdates++
			return ActionIgnored, Contact{}
		}
	}
	if len(b.entries) < rt.K {
		b.entries = append(b.entries, c)
		rt.Inserts++
		return ActionInserted, Contact{}
	}
	for i := range b.cache {
		if b.cache[i].ID == c.ID {
			mov := b.cache[i]
			if c.IP != 0 {
				mov.IP = c.IP
			}
			copy(b.cache[i:], b.cache[i+1:])
			b.cache[len(b.cache)-1] = mov
			return ActionCached, Contact{}
		}
	}
	if b.pinging {
		rt.pushCache(b, c)
		return ActionCached, Contact{}
	}
	b.pinging = true
	lrs := b.entries[0]
	rt.pushCache(b, c)
	return ActionPinging, lrs
}

func (rt *RoutingTable) pushCache(b *bucket, c Contact) {
	b.cache = append(b.cache, c)
	if len(b.cache) > rt.K {
		b.cache = b.cache[1:]
	}
}

// Seen refreshes recency of an existing entry (inbound traffic from it).
func (rt *RoutingTable) Seen(peerID id.ID) bool {
	b := rt.bucketFor(peerID)
	if b == nil {
		return false
	}
	for i := range b.entries {
		if b.entries[i].ID == peerID {
			mov := b.entries[i]
			copy(b.entries[i:], b.entries[i+1:])
			b.entries[len(b.entries)-1] = mov
			return true
		}
	}
	return false
}

// OnPingAlive records that the least-recently-seen entry responded: it stays,
// moves to the tail; the oldest cached candidate is discarded.
func (rt *RoutingTable) OnPingAlive(lrs id.ID) {
	b := rt.bucketFor(lrs)
	if b == nil || len(b.entries) == 0 || b.entries[0].ID != lrs {
		return
	}
	mov := b.entries[0]
	copy(b.entries, b.entries[1:])
	b.entries[len(b.entries)-1] = mov
	rt.PingsAlive++
	if len(b.cache) > 0 {
		b.cache = b.cache[1:]
	}
	b.pinging = false
}

// OnPingDead evicts the failed LRS entry and promotes the oldest cached
// candidate if present. Reports whether promotion happened.
func (rt *RoutingTable) OnPingDead(lrs id.ID) bool {
	b := rt.bucketFor(lrs)
	if b == nil || len(b.entries) == 0 || b.entries[0].ID != lrs {
		if b != nil {
			b.pinging = false
		}
		return false
	}
	copy(b.entries, b.entries[1:])
	b.entries = b.entries[:len(b.entries)-1]
	rt.PingsDead++
	rt.Evictions++
	b.pinging = false
	promoted := false
	if len(b.cache) > 0 {
		c := b.cache[0]
		b.cache = b.cache[1:]
		if len(b.entries) < rt.K {
			b.entries = append(b.entries, c)
			promoted = true
		}
	}
	return promoted
}

// Drop removes a peer unconditionally.
func (rt *RoutingTable) Drop(peerID id.ID) bool {
	b := rt.bucketFor(peerID)
	if b == nil {
		return false
	}
	for i := range b.entries {
		if b.entries[i].ID == peerID {
			copy(b.entries[i:], b.entries[i+1:])
			b.entries = b.entries[:len(b.entries)-1]
			return true
		}
	}
	for i := range b.cache {
		if b.cache[i].ID == peerID {
			copy(b.cache[i:], b.cache[i+1:])
			b.cache = b.cache[:len(b.cache)-1]
			return true
		}
	}
	return false
}

// cmpDistance compares d(a,target) vs d(b,target); -1 means a closer.
func cmpDistance(a, b, target id.ID) int {
	da := a.Xor(target)
	db := b.Xor(target)
	la, lb := da.BitLen(), db.BitLen()
	if la != lb {
		if la < lb {
			return -1
		}
		return 1
	}
	for i := 0; i < len(da); i++ {
		if da[i] != db[i] {
			if da[i] < db[i] {
				return -1
			}
			return 1
		}
	}
	return 0
}

// Closest returns up to k contacts closest to target by XOR distance.
//
// Correctness: for target T with d(Self,T) of bit length b0:
//   - Self's bucket-b0 entries lie within [0, 2^b0) of T;
//   - every bucket j<b0 lies within [2^b0, 2^(b0+1)) of T (XOR of values of
//     differing bit-length has the larger bit-length);
//   - bucket j>b0 lies within [2^j, 2^(j+1)).
//
// We examine bucket b0, then all lower buckets jointly, then upper buckets
// ascending, stopping once no remaining band can improve the current k-th
// best distance.
func (rt *RoutingTable) Closest(target id.ID, k int, exclude map[id.ID]struct{}) []Contact {
	b0 := rt.Self.BucketIndex(target)
	if b0 < 0 {
		// target == self (bootstrap self-lookup): every entry is a starting
		// point; order by XOR distance to self.
		pool := make([]Contact, 0, 160)
		for _, b := range rt.b {
			for _, c := range b.entries {
				if exclude != nil {
					if _, bad := exclude[c.ID]; bad {
						continue
					}
				}
				pool = append(pool, c)
			}
		}
		sort.Slice(pool, func(i, j int) bool {
			return cmpDistance(pool[i].ID, pool[j].ID, target) < 0
		})
		if len(pool) > k {
			pool = pool[:k]
		}
		return pool
	}
	pool := make([]Contact, 0, 2*k)
	addBucket := func(j int) {
		e := rt.b[j].entries
		if exclude == nil {
			pool = append(pool, e...)
			return
		}
		for _, c := range e {
			if _, bad := exclude[c.ID]; !bad {
				pool = append(pool, c)
			}
		}
	}
	sortPool := func() {
		sort.Slice(pool, func(i, j int) bool {
			return cmpDistance(pool[i].ID, pool[j].ID, target) < 0
		})
	}
	addBucket(b0)
	if len(pool) < k {
		for j := b0 - 1; j >= 0; j-- {
			addBucket(j)
		}
	}
	sortPool()
	if len(pool) > k {
		pool = pool[:k]
	}
	for j := b0 + 1; j < 160; j++ {
		if len(pool) >= k {
			worst := pool[len(pool)-1].ID.Xor(target).BitLen()
			if int64(1)<<uint(j) >= int64(1)<<uint(worst) {
				break // min possible distance in this band ≥ worst bit-length bound
			}
		}
		before := len(pool)
		addBucket(j)
		if len(pool) == before {
			continue
		}
		sortPool()
		if len(pool) > k {
			pool = pool[:k]
		}
	}
	return pool
}

// Entries appends all table contacts to out.
func (rt *RoutingTable) Entries(out []Contact) []Contact {
	out = out[:0]
	for _, b := range rt.b {
		out = append(out, b.entries...)
	}
	return out
}

// Size returns total number of table contacts.
func (rt *RoutingTable) Size() int {
	n := 0
	for _, b := range rt.b {
		n += len(b.entries)
	}
	return n
}

// Occupancy returns per-bucket counts.
func (rt *RoutingTable) Occupancy() [160]int {
	var occ [160]int
	for i, b := range rt.b {
		occ[i] = len(b.entries)
	}
	return occ
}
