package netw

import (
	"math"
	"math/rand/v2"

	"kad/internal/dht"
	"kad/internal/id"
	"kad/internal/sim"
)

// ChurnConfig controls the arrival process, session lengths, and correlated
// region outages. Session lengths follow a Pareto distribution calibrated to
// real P2P measurements (heavy-tailed: many short sessions, a long tail).
type ChurnConfig struct {
	TargetPop     int
	ChurnPerHour  float64      // fraction of population replaced per hour
	SessionMedian sim.Duration // median session length
	ParetoAlpha   float64      // tail exponent (>1); smaller = heavier tail
	SessionMax    sim.Duration

	Correlated                 bool
	Regions                    int
	OutageRatePerHourPerRegion float64 // at Correlated=true
	OutageMean                 sim.Duration
}

// DefaultChurn returns a configuration whose session-length profile mirrors
// published P2P measurements (median ~45-90 min, alpha ~1.4).
func DefaultChurn(pop int, churnPerHour float64) ChurnConfig {
	return ChurnConfig{
		TargetPop:     pop,
		ChurnPerHour:  churnPerHour,
		SessionMedian: 60 * sim.Minute,
		ParetoAlpha:   1.4,
		SessionMax:    48 * sim.Hour,
		Correlated:    false,
		Regions:       16,
	}
}

// Churn drives continuous node turnover.
type Churn struct {
	w   *World
	Cfg ChurnConfig

	baseRate        float64 // arrivals/s implied by churn target
	rate            float64 // controller-adjusted arrivals/s
	regionDownUntil []int64
	nodeRegion      map[id.ID]int
	regionRR        int

	Joins            uint64
	Departures       uint64
	OutageDepartures uint64
}

// NewChurn constructs (but does not start) the churn engine.
func NewChurn(w *World, cfg ChurnConfig) *Churn {
	c := &Churn{
		w:               w,
		Cfg:             cfg,
		baseRate:        cfg.ChurnPerHour * float64(cfg.TargetPop) / 3600.0,
		rate:            cfg.ChurnPerHour * float64(cfg.TargetPop) / 3600.0,
		nodeRegion:      make(map[id.ID]int),
		regionDownUntil: make([]int64, maxInt(1, cfg.Regions)),
	}
	return c
}

// SessionDraw samples a session length from the heavy-tailed distribution.
func (c *Churn) SessionDraw(rng *rand.Rand) sim.Duration {
	u := rng.Float64()
	if u <= 0 {
		u = 1e-12
	}
	lmin := float64(c.Cfg.SessionMedian) / math.Pow(2, 1/c.Cfg.ParetoAlpha)
	l := lmin * math.Pow(u, -1/c.Cfg.ParetoAlpha)
	if l > float64(c.Cfg.SessionMax) {
		l = float64(c.Cfg.SessionMax)
	}
	return sim.Duration(l)
}

// expo draws exponential interarrival.
func expo(rng *rand.Rand, rate float64) sim.Duration {
	if rate <= 0 {
		return sim.Hour
	}
	return sim.Duration(-math.Log(1-rng.Float64()) / rate * 1e9)
}

// Start launches the arrival loop, controller, and region-outage loops.
func (c *Churn) Start() {
	c.w.Go(func(fb *sim.Fiber) { c.arrivalLoop(fb) })
	c.w.Go(func(fb *sim.Fiber) { c.controllerLoop(fb) })
	if c.Cfg.Correlated {
		for r := 0; r < c.Cfg.Regions; r++ {
			r := r
			c.w.Go(func(fb *sim.Fiber) { c.outageLoop(fb, r) })
		}
	}
}

func (c *Churn) arrivalLoop(fb *sim.Fiber) {
	for {
		fb.Sleep(expo(c.w.Sch.Rng(), c.rate))
		if c.Cfg.Correlated {
			// Prefer regions that are up.
			now := c.w.Now()
			r := c.w.Sch.Rng().IntN(c.Cfg.Regions)
			if now < c.regionDownUntil[r] {
				continue // region dark: population sags realistically
			}
		}
		c.JoinOne()
	}
}

func (c *Churn) controllerLoop(fb *sim.Fiber) {
	for {
		fb.Sleep(10 * sim.Minute)
		p := c.w.LiveCount()
		if p <= 0 {
			continue
		}
		ratio := float64(c.Cfg.TargetPop) / float64(p)
		if ratio > 2 {
			ratio = 2
		}
		if ratio < 0.5 {
			ratio = 0.5
		}
		c.rate = c.baseRate * ratio
	}
}

func (c *Churn) outageLoop(fb *sim.Fiber, region int) {
	rate := c.Cfg.OutageRatePerHourPerRegion / 3600.0
	for {
		fb.Sleep(expo(c.w.Sch.Rng(), rate))
		// Kill all live nodes of this region, near-simultaneously but in a
		// deterministic order.
		var victims []*dht.Node
		for nid, r := range c.nodeRegion {
			if r != region {
				continue
			}
			if n, ok := c.w.nodes[nid]; ok && !isSeed(n, c.w) {
				victims = append(victims, n)
			}
		}
		sortNodesByID(victims)
		for i, v := range victims {
			i, v := i, v
			c.w.Sch.After(sim.Duration(i)*100*sim.Millisecond, func() { c.depart(v, true) })
		}
		down := expo(c.w.Sch.Rng(), 1/float64(c.Cfg.OutageMean))
		c.regionDownUntil[region] = c.w.Now() + int64(down)
		fb.Sleep(down)
	}
}

func isSeed(n *dht.Node, w *World) bool {
	for _, s := range w.seeds {
		if s.ID == n.ID {
			return true
		}
	}
	return false
}

func (c *Churn) depart(n *dht.Node, outage bool) {
	if _, ok := c.w.nodes[n.ID]; !ok {
		return // already gone
	}
	c.w.RemoveNode(n)
	delete(c.nodeRegion, n.ID)
	c.Departures++
	if outage {
		c.OutageDepartures++
	}
}

// JoinOne creates, registers, bootstraps, and returns a new node. Call from
// within a fiber (it blocks for the bootstrap lookup).
func (c *Churn) JoinOne() *dht.Node {
	public := c.w.Sch.Rng().Float64() >= c.w.Cfg.NATFrac
	cfg := dht.DefaultConfig()
	cfg.Seeds = c.pickSeeds(3)
	n := c.w.newNode(public, cfg)
	region := 0
	if c.Cfg.Correlated {
		region = c.regionRR % c.Cfg.Regions
		c.regionRR++
	}
	c.nodeRegion[n.ID] = region
	n.Start()
	c.w.Go(func(fb *sim.Fiber) {
		dht.Join(fb, n)
		c.Joins++
	})
	// Schedule its eventual departure.
	L := c.SessionDraw(c.w.Sch.Rng())
	c.w.Sch.After(L, func() { c.depart(n, false) })
	return n
}

func (c *Churn) pickSeeds(k int) []dht.Contact {
	sc := c.w.SeedContacts()
	if len(sc) <= k {
		return sc
	}
	out := make([]dht.Contact, 0, k)
	seen := map[int]struct{}{}
	for len(out) < k {
		i := c.w.Sch.Rng().IntN(len(sc))
		if _, dup := seen[i]; dup {
			continue
		}
		seen[i] = struct{}{}
		out = append(out, sc[i])
	}
	return out
}

func sortNodesByID(v []*dht.Node) {
	for i := 1; i < len(v); i++ {
		for j := i; j > 0 && v[j].ID.Less(v[j-1].ID); j-- {
			v[j], v[j-1] = v[j-1], v[j]
		}
	}
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
