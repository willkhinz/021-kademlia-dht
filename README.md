# kad — a Kademlia DHT verified inside a deterministic discrete-event simulator

`kad` is a from-scratch implementation of a Kademlia-style distributed hash
table — 160 k-buckets with replacement caches, iterative `alpha`-concurrent
lookups, TTL storage with originator republishing and holder-side cache
refresh, and NAT-aware bootstrapping — together with the tooling needed to
prove it works: a deterministic discrete-event scheduler with coroutine-style
fibers, a lossy lognormal-latency datagram network with NAT'd peers and
network partitions, a heavy-tailed churn engine, and integration tests that
score every lookup against **ground truth** (the true k-closest live public
nodes computed independently by the simulator). Everything is a Go library;
there is no daemon or CLI — the DHT runs only inside the simulator by design,
so any scenario is byte-for-byte reproducible from a single RNG seed.

## Features

**DHT protocol (`internal/dht`)**
- Classic 160-bucket routing table keyed by XOR distance, entries ordered
  least-recently-seen-first, refreshed by inbound traffic (`Seen`).
- Bucket admission as an explicit plan (`PlanInsert`) returning
  `Inserted` / `Cached` / `Pinging` / `Ignored`: full buckets get a
  replacement cache of up to `k` recent candidates, and admission of a new
  peer when full triggers a liveness ping of the least-recently-seen entry
  (`EvictPing`) with at most one outstanding probe per bucket.
- Iterative lookups (`FindNode` / `FindValue`) with `alpha`=3 parallelism,
  strict Kademlia termination (every current best-k candidate attempted), a
  bounded final sweep of near-target candidates to close the sparse-table
  gap, and a hard cap of 256 RPCs per lookup.
- Key/value storage with absolute-expiry TTLs: lazy expiry on read plus a
  periodic GC sweep per node.
- Publication pipeline: `Publish` does a full lookup then `STORE`s at the k
  closest public nodes in `beta`=4-wide batches; originator `RepublishLoop`
  (default 30 min, ±10 % jitter); holder-side `CacheRefreshLoop` re-verifies
  it is still among the k closest, re-stores there or drops its copy.
- Bootstrap (`Join`): seed insertion, self-lookup, then "densify" lookups
  into the emptiest occupied buckets using uniform random IDs drawn inside a
  bucket range (`id.RandomInBucket`). Periodic maintenance: storage GC,
  jittered self-lookups (15 min), stale-bucket refresh (1 h, max one per pass).

**Simulation kernel (`internal/sim`)**
- Deterministic discrete-event scheduler: binary-heap event queue ordered by
  (time, schedule sequence), so same-time events replay in issue order.
- Fibers: goroutines parked and resumed strictly one-at-a-time through
  channel handoff — the whole simulation stays logically single-threaded.
  `Sleep`, `SleepUntil`, and `Await(timeout, onComplete)` give async-RPC
  semantics without wall-clock coupling.
- Seeded PCG RNG exposed to all layers; panic capture converts fiber panics
  into a failed run with a stack trace; deadlock detection (blocked fibers,
  no future events) and a time horizon (`RunUntil`).

**Simulated universe (`internal/netw`)**
- Datagram network: lognormal one-way latency (median 45 ms, σ 0.55, clamped
  to 4 ms–1.5 s), 0.5 % per-datagram loss, silent drops to NAT'd or dead
  destinations, replies traversing the reverse path like a stateful NAT.
- Network partitions: activate a side-of predicate and cross-partition
  traffic is counted and dropped.
- Churn engine: Poisson arrivals with a population controller, Pareto session
  lengths (median 60 min, α = 1.4, capped at 48 h) calibrated to published
  P2P measurements, plus optional correlated regional outages that kill a
  region's nodes near-simultaneously and keep the region dark while down.
- Ground-truth oracle: `TopKPublic` computes the true k closest live public
  nodes for any target via a bounded max-heap over XOR distances.

## Architecture

```
internal/
├── id/     160-bit identifiers and XOR-metric primitives (leaf, no deps)
├── sim/    deterministic discrete-event scheduler + fibers (leaf)
├── dht/    protocol logic: node, routing, lookup, store, publish, bootstrap
└── netw/   World (implements dht.Env), churn engine, ground-truth oracle
```

The dependency direction is deliberate: `id` and `sim` know nothing about the
DHT; `dht` knows nothing about the network — it talks only to the `Env`
interface (`SendRequest`, `After`, `Now`, `Go`, `Rng`) declared in
`msg.go`. `netw.World` implements `Env` on top of the scheduler. This makes
node logic transport-agnostic and lets every experiment be replayed exactly:

- **IDs and distance** (`id.ID`, `[20]byte`): `Xor`, `BitLen`,
  `BucketIndex` (= bit length − 1, i.e. which of the 160 buckets owns the
  peer), `CmpDistance` compares distances without materializing them, and
  `RandomInBucket` samples IDs uniformly inside `[2^i, 2^(i+1))` distance of
  a node — the primitive behind bucket-refresh targets.
- **Routing table**: fixed array of 160 buckets, each holding ≤ k entries in
  least-recently-seen order plus a FIFO replacement cache. `Closest(target)`
  is band-aware rather than exhaustive: it takes the owner bucket, merges all
  lower buckets jointly if short, sorts once, then walks upper buckets
  ascending with an early-exit once no remaining band can beat the current
  k-th best distance (a property proof of XOR bands sits in the doc comment);
  it is property-tested against a brute-force sort (`TestClosestMatchesBruteForce`,
  500 randomized tables).
- **Iterative lookup** (`lookup.go`): candidates live in a slice kept sorted
  by XOR distance with binary-search insertion and a `seen`/`attempt` map
  (queried/failed bits). Each round dispatches up to α FIND_NODE/FIND_VALUE
  RPCs and blocks until all reply or a round deadline passes. Termination is
  strict: stop only when every member of the current best-k has been
  attempted; before giving up, one final sweep queries unexplored candidates
  within one extra bit-length of the worst verified result — this is what
  rescues lookups whose true nearest neighbors appear in nobody's returned
  contact lists. A FIND_VALUE hit short-circuits the loop.
- **Scheduler** (`sched.go`): events are `(when, seq, fn)` in a min-heap;
  fibers are goroutines that hand control back via an unbuffered control
  channel, so exactly one fiber body executes at any instant and all shared
  state mutation happens in a deterministic interleaving defined solely by
  event order. `Await` registers a waiter keyed by ID; completion callbacks
  and timeouts are idempotent (first fire wins).
- **Network** (`world.go`): request delivery = drop checks (NAT, dead,
  partition, loss) → sampled latency → destination handler invoked on the
  scheduler thread → reply hop with independent loss/latency back to the
  requester. Node IDs come from the simulation RNG so identical seeds produce
  identical worlds; snapshots iterate nodes sorted by ID for reproducibility.
- **Churn** (`churn.go`): exponential interarrivals scaled by a controller
  that watches live population every 10 min (ratio clamped to ×[0.5, 2]);
  sessions drawn from a Pareto distribution so most nodes leave quickly but a
  heavy tail persists; correlated mode partitions the population into regions
  and drops entire regions at a configurable Poisson rate.

## Requirements

- Go **1.26 or newer** (`go.mod` declares `module kad`, `go 1.26`; verified
  with go1.26.1 darwin/arm64).
- No external dependencies — standard library only.

## Build & Setup

All commands below were executed and verified in this session:

```sh
git clone <this-repo> kad && cd kad   # or use your existing checkout
go build ./...
go vet ./...
```

Both compile cleanly with no output. There is nothing else to install or
configure; the module has zero third-party dependencies.

Note: `.gitignore` mentions a `kadbench` binary, but no `main` package exists
in the tree — the project currently ships as a library plus its test suite.

## Usage

There is no CLI; node-construction helpers on `netw.World` are unexported, so
experiments live as Go tests *inside* `internal/netw` — exactly how every
scenario in this repository is written (see `world_test.go`,
`buildStatic` + `probeGroundTruth`). A minimal end-to-end experiment:

```go
package netw // file: internal/netw/myexperiment_test.go

import (
    "kad/internal/dht"
    "kad/internal/id"
    "kad/internal/sim"
)

func TestMyExperiment(t *testing.T) {
    // 4 immortal public seeds, default network (loss, latency, NAT fraction).
    w := NewWorld(7 /*seed*/, DefaultNetConfig(), 4 /*seeds*/)
    w.StartSeeds()

    // Join 300 static public nodes against those seeds.
    for i := 0; i < 300; i++ {
        cfg := dht.DefaultConfig()
        cfg.Seeds = w.SeedContacts()
        n := w.newNode(true /*public*/, cfg)
        n.Start()
        w.Go(func(fb *sim.Fiber) { dht.Join(fb, n) })
    }

    // After warm-up, run random FIND_NODE probes from arbitrary live nodes.
    w.Go(func(fb *sim.Fiber) {
        fb.Sleep(45 * sim.Second)
        nodes := w.LivePublicSnapshot(nil)
        from := nodes[0]
        var target id.ID
        for i := range target {
            target[i] = byte(w.Sch.Rng().Uint64())
        }
        res := dht.FindNode(fb, from, target)
        _ = res.Contacts // up to k closest known contacts
    })

    if err := w.Sch.RunUntil(4 * sim.Hour); err != nil { // simulated time!
        t.Fatal(err)
    }
}
```

Publishing a value and looking it up (API from `internal/dht/publish.go` and
`lookup.go`; this value path is not exercised by any test in the current
tree — see Limitations):

```go
pub := &dht.Publication{Key: id.Random(), Value: []byte("hello"), TTL: 24 * sim.Hour}
n.StartReplication(pub)                       // republishes every ~30 min

lr := dht.FindValue(fb, n, pub.Key)           // iterative FIND_VALUE
if lr.HasValue {
    println(string(lr.Value), "from", lr.ValueFrom.String())
}
```

Churn-driven experiments (engine implemented, no current test drives it):

```go
c := netw.NewChurn(w, netw.DefaultChurn(1000 /*target pop*/, 0.25 /*replaced/hour*/))
c.Cfg.Correlated = true
c.Cfg.OutageRatePerHourPerRegion = 0.5
c.Start()
```

## Running Tests & Benchmarks

Exact commands run in this session (Go 1.26.1, darwin/arm64):

```sh
go test ./...                                  # full suite
go test ./internal/sim/ ./internal/id/ ./internal/dht/ -v
go test ./internal/netw/ -v                    # prints ground-truth metrics
go test -race ./internal/sim/ ./internal/id/ ./internal/dht/
go test ./internal/netw/ -run 'TestNAT|TestSimDet' -race
go test ./internal/netw/ -run 'TestDiag|TestMicro' -race
```

There are **no benchmarks** in the repository (no `Benchmark*` functions and
no benchmark binary), so none were run.

What the tests cover:

| Package | Tests | Focus |
|---|---|---|
| `internal/id` | 4 | bucket indexing, `RandomInBucket` property (20k draws land in the requested bucket), distance comparison equivalence, prefix/bit helpers |
| `internal/sim` | 6 | event ordering & tie-break, fiber sleep ordering, await completion vs timeout, hash-compared determinism, deadlock detection, panic→fail propagation |
| `internal/dht` | 4 | insert plans, LRS eviction with replacement-cache promotion, `Closest` vs brute force over 500 random tables, recency refresh |
| `internal/netw` | 6 (+2 subtests) | micro trace, ground-truth lookup quality (300 nodes, lossless & 0.5 % loss), end-to-end determinism (hash-compared), NAT exclusion & function, join diagnostics, sparse-table diagnostic |

## Measured Results

Everything below was produced by the commands above in this session on
go1.26.1 / darwin/arm64. Anything not measured here is explicitly marked.

- `go build ./...`, `go vet ./...`: clean. `gofmt -l .`: no files listed.
- `go test ./...` outcome:
  - `kad/internal/id` — ok (4/4), ≈ 0.43 s
  - `kad/internal/dht` — ok (4/4), ≈ 0.34 s
  - `kad/internal/sim` — ok (6/6), ≈ 0.19 s (after the fix listed below)
  - `kad/internal/netw` — FAIL: 5 of 6 top-level tests pass;
    `TestStaticLookupGroundTruth` fails both subtests (details next).
- Ground-truth lookup quality, 300 static nodes, 300 random probes each,
  k = 20 (fully deterministic; reproduced identically twice):
  - **lossless**: exact-top-k overlap = **0.900**, within-one = **0.953**,
    avg rounds = **7.3**, avg RPCs = **21.9** — below the test's own
    thresholds (exact ≥ 0.97, within-one ≥ 0.995).
  - **0.5 % loss**: exact = **0.753** (threshold ≥ 0.70 met),
    within-one = **0.940** (threshold ≥ 0.97 missed),
    avg rounds = **7.4**, avg RPCs = **22.1**.
- NAT test (200 nodes, 50 % NAT'd, 200 probes): near-hit rate **190/200**
  (= 0.95, meets the ≥ 0.95 gate), zero NAT-drop leaks, no non-public
  contact ever returned.
- Join diagnostics (50 joins, seed 7): all 50 reported joined; seed table held
  48 contacts after 30 simulated seconds. Sparse-table probe: from a node
  whose table held 62 contacts, a random-target lookup returned 20/20 ground
  truth in 7 rounds / 21 RPCs.
- Determinism: `TestSimDeterminismEndToEnd` (120 nodes × 50 lookups, FNV hash
  of all results) matched across two complete runs; scheduler-level
  `TestDeterminism` likewise matched across 200-fiber runs.
- Race detector: clean on `sim`, `id`, `dht` (full packages) and on the netw
  tests listed in the commands above.
- Wall-clock cost of the suite: ≈ 6–7 s for `go test ./...` (≈ 11.9 s under
  `-race` for the two heavier netw tests). All timings are wall-clock of the
  host process; simulated time inside scenarios runs to hours.

Unmeasured: anything under churn (arrival loops, Pareto sessions, correlated
outages), network partitions, the publish/republish/cache-refresh value path,
and performance/memory characteristics — none of these were driven in this
session because no existing test exercises them.

## Fixed during documentation

One minimal source change was made; everything else in this README is pure
documentation.

1. `internal/sim/sched.go` — restored missing deadlock detection in
   `Scheduler.RunUntil`. `Run`'s own doc comment promises an error "if fibers
   are left blocked with no future events (a logic deadlock)", and the
   existing test `TestDeadlockDetection` requires it, but no such check
   existed. Added four lines after the drain/horizon loop: if the event queue
   is empty and blocked fibers remain, return a deadlock error. This cannot
   affect horizon-limited runs (breaking on horizon always leaves the
   beyond-horizon event queued, so the queue is never empty in that path).
   Result: `kad/internal/sim` went from FAIL (1/6) to PASS (6/6). No other
   source file was touched.

## Limitations & Known Issues

1. **Lookup quality misses the repo's own bar.** `TestStaticLookupGroundTruth`
   fails deterministically: exact-top-k hit rate 0.900 (target 0.97) in the
   lossless case and within-one rate 0.940 (target 0.97) under 0.5 % loss.
   Closing this gap requires algorithm work (e.g., stronger densification at
   join, wider sweeps, or better candidate discovery) and was deliberately
   not attempted here. All other quality gates in the suite pass.
2. **Library only.** No `cmd/` or `main` package exists; `.gitignore`'s
   `kadbench` entry refers to a binary that was never committed. Node creation
   helpers on `netw.World` are unexported, so external experiments must live
   inside the `netw` package today.
3. **Untested subsystems:** the churn engine (including correlated regional
   outages), network partitions, and the entire value path (`Publish`,
   `RepublishLoop`, `CacheRefreshLoop`, `FindValue`) have no test coverage in
   the current tree — their correctness is unverified.
4. **Single-scenario evidence.** Ground-truth numbers come from one fixed
   seed (7) at 300 nodes; other population sizes, churn levels, and seeds are
   unmeasured.
5. **Model simplifications.** Replies always traverse the reverse path
   (stateful-NAT idealization), there is no bandwidth/queueing/congestion
   model, message size limits are nominal, and node IPs are cosmetic
   (/16-stride counters).
6. **Minor dead code:** `Node.joined` is set but never read;
   `World.Delivered` is declared but never incremented; `bootstrap.go` ends
   with a leftover `var _ = sim.Second`.
7. **No benchmarks.** Despite the repository concept, no benchmark harness
   exists to measure RPC throughput, CPU cost of the scheduler, or memory
   footprint.
