package netw

import (
	"testing"

	"kad/internal/dht"
	"kad/internal/sim"
)

func TestDiagJoins(t *testing.T) {
	w := NewWorld(7, DefaultNetConfig(), 4)
	w.StartSeeds()
	var joined int
	for i := 0; i < 50; i++ {
		cfg := dht.DefaultConfig()
		cfg.Seeds = w.SeedContacts()
		node := w.newNode(true, cfg)
		node.Start()
		w.Go(func(fb *sim.Fiber) {
			dht.Join(fb, node)
			joined++
		})
	}
	w.Go(func(fb *sim.Fiber) {
		fb.Sleep(30 * sim.Second)
		t.Logf("joined=%d seed0=%d", joined, w.seeds[0].Table.Size())
	})
	if err := w.Sch.RunUntil(60 * sim.Second); err != nil {
		t.Fatal(err)
	}
}
