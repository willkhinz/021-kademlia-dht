package dht

import (
	"math/rand"
	"testing"

	"kad/internal/id"
)

func mkContact(v uint64) Contact {
	return Contact{ID: id.FromUint64(v), IP: 1, Public: true}
}

func TestPlanInsertBasic(t *testing.T) {
	rt := NewRoutingTable(id.FromUint64(1<<63), 4)
	if act, _ := rt.PlanInsert(mkContact(1 << 62)); act != ActionInserted {
		t.Fatalf("want inserted, got %v", act)
	}
	if act, _ := rt.PlanInsert(mkContact(1 << 62)); act != ActionIgnored {
		t.Fatalf("duplicate should refresh/ignore, got %v", act)
	}
	for _, v := range []uint64{0x5000000000000000, 0x5800000000000000} {
		if act, _ := rt.PlanInsert(mkContact(v)); act != ActionInserted {
			t.Fatalf("want inserted %x", v)
		}
	}
}

func TestEvictionWithReplacementCache(t *testing.T) {
	self := id.FromUint64(0xFFFFFFFFFFFFFFFF)
	rt := NewRoutingTable(self, 3)
	// All offsets share bit-length 40 => same bucket.
	base := uint64(1) << 39
	mkNear := func(low uint64) Contact { return Contact{ID: self.Xor(id.FromUint64(base + low))} }
	a, b, c := mkNear(1), mkNear(2), mkNear(3)
	for _, ct := range []Contact{a, b, c} {
		if act, _ := rt.PlanInsert(ct); act != ActionInserted {
			t.Fatalf("insert failed")
		}
	}
	act, lrs := rt.PlanInsert(mkNear(4))
	if act != ActionPinging || lrs.ID != a.ID {
		t.Fatalf("expected ping of LRS, got %v %x", act, lrs.ID)
	}
	if act, _ := rt.PlanInsert(mkNear(5)); act != ActionCached {
		t.Fatal("expected cached while pinging")
	}
	rt.OnPingAlive(a.ID)
	if rt.b[39].entries[0].ID != b.ID || rt.b[39].entries[2].ID != a.ID {
		t.Fatalf("alive LRS not moved to tail: %+v", rt.b[39].entries)
	}
	act, lrs = rt.PlanInsert(mkNear(6))
	if act != ActionPinging || lrs.ID != b.ID {
		t.Fatalf("expected ping of b, got %v", lrs.ID)
	}
	if !rt.OnPingDead(b.ID) {
		t.Fatal("expected promotion from cache")
	}
	found := false
	for _, e := range rt.b[39].entries {
		if e.ID == mkNear(5).ID {
			found = true
		}
	}
	if !found {
		t.Fatalf("cached newcomer not promoted: %+v", rt.b[39].entries)
	}
	if rt.Evictions != 1 || rt.PingsAlive != 1 {
		t.Fatalf("stats: ev=%d alive=%d", rt.Evictions, rt.PingsAlive)
	}
}

func bruteClosest(all []Contact, target id.ID, k int) []Contact {
	pool := append([]Contact(nil), all...)
	for i := 1; i < len(pool); i++ {
		for j := i; j > 0 && cmpDistance(pool[j].ID, pool[j-1].ID, target) < 0; j-- {
			pool[j], pool[j-1] = pool[j-1], pool[j]
		}
	}
	if len(pool) > k {
		pool = pool[:k]
	}
	return pool
}

func TestClosestMatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	var self id.ID
	rng.Read(self[:])
	for trial := 0; trial < 500; trial++ {
		k := 1 + rng.Intn(20)
		rt := NewRoutingTable(self, k)
		n := rng.Intn(400)
		for i := 0; i < n; i++ {
			var rid id.ID
			rng.Read(rid[:])
			rt.PlanInsert(Contact{ID: rid, Public: true})
		}
		all := rt.Entries(nil)
		var target id.ID
		rng.Read(target[:])
		got := rt.Closest(target, k, nil)
		want := bruteClosest(all, target, k)
		if len(got) != len(want) {
			t.Fatalf("trial %d: len %d vs %d", trial, len(got), len(want))
		}
		for i := range want {
			if got[i].ID != want[i].ID {
				t.Fatalf("trial %d pos %d:\n got %x\nwant %x", trial, i, got[i].ID, want[i].ID)
			}
		}
		// exclusion set removes exactly those entries
		excl := map[id.ID]struct{}{}
		for i := 0; i < len(all)/2 && i < 3; i++ {
			excl[all[i].ID] = struct{}{}
		}
		got = rt.Closest(target, k, excl)
		var wantAll []Contact
		for _, c := range all {
			if _, bad := excl[c.ID]; !bad {
				wantAll = append(wantAll, c)
			}
		}
		want = bruteClosest(wantAll, target, k)
		for i := range want {
			if got[i].ID != want[i].ID {
				t.Fatalf("excl trial %d pos %d mismatch", trial, i)
			}
		}
	}
}

func TestSeenRefreshesRecency(t *testing.T) {
	self := id.FromUint64(0xFFFFFFFFFFFFFFFF)
	rt := NewRoutingTable(self, 4)
	a := Contact{ID: self.Xor(id.FromUint64(4))}
	b := Contact{ID: self.Xor(id.FromUint64(5))}
	rt.PlanInsert(a)
	rt.PlanInsert(b)
	if !rt.Seen(a.ID) {
		t.Fatal("seen failed")
	}
	if rt.b[2].entries[len(rt.b[2].entries)-1].ID != a.ID {
		t.Fatal("a not moved to tail")
	}
}
