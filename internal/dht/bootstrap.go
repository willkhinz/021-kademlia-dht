package dht

import (
	"kad/internal/id"
	"kad/internal/sim"
)

// Join bootstraps a new node from the seed contacts in its config:
// seeds are admitted, a self-lookup populates the routing table across all
// distance ranges, and sparse high buckets get one refresh lookup each.
// It reports whether the self-lookup reached at least one live peer.
func Join(fb *sim.Fiber, n *Node) bool {
	for _, s := range n.Cfg.Seeds {
		if s.ID != n.ID && s.Public {
			n.Table.PlanInsert(s)
		}
	}
	lr := FindNode(fb, n, n.ID)
	n.joined = true
	if !n.alive {
		return false
	}
	// Densify: refresh up to 2 of the emptiest occupied-range buckets so the
	// table covers its full neighborhood quickly (measured by benches).
	occ := n.Table.Occupancy()
	did := 0
	for j := 159; j >= 0 && did < 2; j-- {
		if occ[j] >= n.Cfg.K || occ[j] == 0 {
			continue
		}
		target := id.RandomInBucket(n.ID, j, n.Env.Rng().Uint64)
		FindNode(fb, n, target)
		did++
	}
	return len(lr.Contacts) > 0
}

// maintenanceLoop runs periodic housekeeping: storage GC, self-lookup, and
// bucket refresh lookups for stale buckets.
func maintenanceLoop(fb *sim.Fiber, n *Node) {
	lastGC := int64(0)
	nextSelf := n.Env.Now() + jitter(n.Env.Rng(), n.Cfg.SelfLookupEvery, n.Cfg.JitterFrac)
	var lastRefresh [160]int64
	for {
		now := n.Env.Now()
		// Storage GC (cheap; only when holding entries).
		if now-lastGC >= int64(n.Cfg.StoreGC) {
			n.Store.GC()
			lastGC = now
		}
		if now >= nextSelf {
			FindNode(fb, n, n.ID)
			nextSelf = now + jitter(n.Env.Rng(), n.Cfg.SelfLookupEvery, n.Cfg.JitterFrac)
		}
		// Refresh stale buckets (at most 1 per pass to bound cost).
		occ := n.Table.Occupancy()
		for j := 0; j < 160; j++ {
			if occ[j] == 0 {
				continue
			}
			if now-lastRefresh[j] >= int64(n.Cfg.BucketRefresh) {
				target := id.RandomInBucket(n.ID, j, n.Env.Rng().Uint64)
				FindNode(fb, n, target)
				lastRefresh[j] = now
				break
			}
		}
		fb.Sleep(jitter(n.Env.Rng(), n.Cfg.StoreGC, n.Cfg.JitterFrac))
		if !n.alive {
			return
		}
	}
}

// Start marks the node live and launches its maintenance fiber.
func (n *Node) Start() {
	n.alive = true
	n.Env.Go(func(fb *sim.Fiber) { maintenanceLoop(fb, n) })
}

var _ = sim.Second
