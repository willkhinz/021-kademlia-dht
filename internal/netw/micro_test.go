package netw

import (
	"testing"

	"kad/internal/dht"
	"kad/internal/sim"
)

func TestMicroTrace(t *testing.T) {
	w := NewWorld(5, DefaultNetConfig(), 2)
	w.StartSeeds()
	var a *dht.Node
	w.Go(func(fb *sim.Fiber) {
		cfg := dht.DefaultConfig()
		cfg.Seeds = w.SeedContacts()
		a = w.newNode(true, cfg)
		a.Start()
		ok := dht.Join(fb, a)
		t.Logf("join ok=%v table=%d", ok, a.Table.Size())
		for _, b := range w.seeds {
			t.Logf("seed table=%d", b.Table.Size())
		}
		// manual find_node against a seed, dump raw reply
		req := &dht.Msg{Kind: dht.MsgFindNode}
		readID(w.Sch.Rng(), req.Key[:])
		v, tout := fb.Await(sim.Second, func(complete func(any)) {
			w.SendRequest(a, w.seeds[0].SelfContact(), req, func(r *dht.Msg) { complete(r) })
		})
		if tout || v == nil {
			t.Fatalf("no reply")
		}
		resp := v.(*dht.Msg)
		t.Logf("reply kind=%v contacts=%d", resp.Kind, len(resp.Contacts))
		for _, c := range resp.Contacts {
			t.Logf("  contact %x public=%v", c.ID[19], c.Public)
		}
	})
	if err := w.Sch.RunUntil(30 * sim.Second); err != nil {
		t.Fatal(err)
	}
}
