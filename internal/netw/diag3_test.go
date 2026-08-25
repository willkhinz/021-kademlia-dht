package netw

import (
	"testing"

	"kad/internal/dht"
	"kad/internal/sim"
)

func TestDiagSparseLookup(t *testing.T) {
	w := NewWorld(7, DefaultNetConfig(), 4)
	w.StartSeeds()
	// join 300
	for i := 0; i < 300; i++ {
		cfg := dht.DefaultConfig()
		cfg.Seeds = w.SeedContacts()
		node := w.newNode(true, cfg)
		node.Start()
		w.Go(func(fb *sim.Fiber) { dht.Join(fb, node) })
	}
	w.Go(func(fb *sim.Fiber) {
		fb.Sleep(10 * sim.Second)
		nodes := w.LivePublicSnapshot(nil)
		small := nodes[5]
		t.Logf("probe-from table=%d", small.Table.Size())
		var tgt idT
		readID(w.Sch.Rng(), tgt[:])
		gt := w.TopKPublic(tgt, 20, nil)
		res := dht.FindNode(fb, small, tgt)
		overlap := 0
		gs := map[idT]struct{}{}
		for _, c := range gt {
			gs[c.ID] = struct{}{}
		}
		for _, c := range res.Contacts {
			if _, ok := gs[c.ID]; ok {
				overlap++
			}
		}
		t.Logf("gt=%d got=%d rounds=%d rpcs=%d overlap=%d", len(gt), len(res.Contacts), res.Rounds, res.RPCs, overlap)
	})
	if err := w.Sch.RunUntil(60 * sim.Second); err != nil {
		t.Fatal(err)
	}
}
