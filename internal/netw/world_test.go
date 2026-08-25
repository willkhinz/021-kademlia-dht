package netw

import (
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"testing"

	"kad/internal/dht"
	"kad/internal/sim"
)

type idT = [20]byte

func readID(rng *rand.Rand, b []byte) {
	for i := range b {
		b[i] = byte(rng.Uint64())
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// buildStatic creates a fully joined static population of n nodes.
func buildStatic(t *testing.T, seed uint64, n int, cfg NetConfig) (*World, []*dht.Node) {
	t.Helper()
	w := NewWorld(seed, cfg, 4)
	w.StartSeeds()
	for i := 0; i < n; i++ {
		dcfg := dht.DefaultConfig()
		dcfg.Seeds = w.SeedContacts()
		node := w.newNode(true, dcfg)
		node.Start()
		w.Go(func(fb *sim.Fiber) { dht.Join(fb, node) })
	}
	return w, nil
}

// probeGroundTruth runs random FIND_NODE probes and scores them against
// ground truth (k closest live public nodes at lookup time).
func probeGroundTruth(fb *sim.Fiber, w *World, probes int, rng *rand.Rand, snap []*dht.Node) (exact, near, hopsSum, rpcSum int) {
	for i := 0; i < probes; i++ {
		nodes := w.LivePublicSnapshot(snap)
		from := nodes[rng.IntN(len(nodes))]
		var target idT
		readID(rng, target[:])
		res := dht.FindNode(fb, from, target)
		hopsSum += res.Rounds
		rpcSum += res.RPCs
		gt := w.TopKPublic(target, dht.DefaultK, snap)
		gtSet := map[idT]struct{}{}
		for _, c := range gt {
			gtSet[c.ID] = struct{}{}
		}
		overlap := 0
		for _, c := range res.Contacts {
			if _, ok := gtSet[c.ID]; ok {
				overlap++
			}
		}
		want := minInt(dht.DefaultK, len(gt))
		switch {
		case overlap == want:
			exact++
			near++
		case overlap >= want-1:
			near++
		}
	}
	return
}

func TestStaticLookupGroundTruth(t *testing.T) {
	for _, tc := range []struct {
		name     string
		loss     float64
		minExact float64
		minNear  float64
	}{
		{"lossless", 0.0, 0.97, 0.995},
		{"lossy", 0.005, 0.70, 0.97},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultNetConfig()
			cfg.Loss = tc.loss
			const n = 300
			w, _ := buildStatic(t, 7, n, cfg)
			snap := make([]*dht.Node, 0, n+8)
			rng := w.Sch.Rng()
			var exact, near, hopsSum, rpcSum int
			w.Go(func(fb *sim.Fiber) {
				fb.Sleep(45 * sim.Second)
				exact, near, hopsSum, rpcSum = probeGroundTruth(fb, w, 300, rng, snap)
			})
			if err := w.Sch.RunUntil(4 * sim.Hour); err != nil {
				t.Fatal(err)
			}
			e := float64(exact) / 300
			nr := float64(near) / 300
			t.Logf("exact=%.3f near=%.3f avgRounds=%.1f avgRPCs=%.1f",
				e, nr, float64(hopsSum)/300, float64(rpcSum)/300)
			if e < tc.minExact || nr < tc.minNear {
				t.Fatalf("below thresholds: exact=%.3f want>=%.3f near=%.3f want>=%.3f", e, tc.minExact, nr, tc.minNear)
			}
		})
	}
}

func TestSimDeterminismEndToEnd(t *testing.T) {
	run := func() uint64 {
		w, _ := buildStatic(t, 11, 120, DefaultNetConfig())
		h := fnv.New64a()
		rng := w.Sch.Rng()
		w.Go(func(fb *sim.Fiber) {
			fb.Sleep(10 * sim.Second)
			snap := make([]*dht.Node, 0, 128)
			for i := 0; i < 50; i++ {
				nodes := w.LivePublicSnapshot(snap)
				from := nodes[rng.IntN(len(nodes))]
				var tgt idT
				readID(rng, tgt[:])
				res := dht.FindNode(fb, from, tgt)
				fmt.Fprintf(h, "%d:%d:", len(res.Contacts), res.RPCs)
				fb.Sleep(100 * sim.Millisecond)
			}
		})
		if err := w.Sch.RunUntil(2 * sim.Hour); err != nil {
			t.Fatal(err)
		}
		return h.Sum64()
	}
	if run() != run() {
		t.Fatal("end-to-end simulation is not deterministic")
	}
}

func TestNATNodesExcludedButFunctional(t *testing.T) {
	const n = 200
	cfg := DefaultNetConfig()
	cfg.NATFrac = 0.5
	w := NewWorld(13, cfg, 4)
	w.StartSeeds()
	w.Go(func(fb *sim.Fiber) {
		for i := 0; i < n/2; i++ {
			dcfg := dht.DefaultConfig()
			dcfg.Seeds = w.SeedContacts()
			pub := w.newNode(true, dcfg)
			pub.Start()
			w.Go(func(fb2 *sim.Fiber) { dht.Join(fb2, pub) })
		}
		for i := 0; i < n/2; i++ {
			dcfg := dht.DefaultConfig()
			dcfg.Seeds = w.SeedContacts()
			nat := w.newNode(false, dcfg)
			nat.Start()
			w.Go(func(fb2 *sim.Fiber) { dht.Join(fb2, nat) })
		}
		fb.Sleep(60 * sim.Second)
		snap := make([]*dht.Node, 0, n+8)
		okLookups := 0
		const probes = 200
		rng := w.Sch.Rng()
		for i := 0; i < probes; i++ {
			nodes := w.LivePublicSnapshot(snap)
			from := nodes[rng.IntN(len(nodes))]
			var tgt idT
			readID(rng, tgt[:])
			res := dht.FindNode(fb, from, tgt)
			gt := w.TopKPublic(tgt, dht.DefaultK, snap)
			gtSet := map[idT]struct{}{}
			for _, c := range gt {
				gtSet[c.ID] = struct{}{}
			}
			overlap := 0
			for _, c := range res.Contacts {
				if !c.Public {
					t.Fatal("NAT'd contact leaked into results")
				}
				if _, ok := gtSet[c.ID]; ok {
					overlap++
				}
			}
			if overlap >= minInt(dht.DefaultK-1, len(gt)) {
				okLookups++
			}
		}
		if float64(okLookups)/probes < 0.95 {
			t.Fatalf("NAT-mode lookup success too low: %d/%d", okLookups, probes)
		}
		t.Logf("NAT-mode near-hit rate: %d/%d (natDrops=%d)", okLookups, probes, w.DropNAT)
	})
	if err := w.Sch.RunUntil(4 * sim.Hour); err != nil {
		t.Fatal(err)
	}
}
