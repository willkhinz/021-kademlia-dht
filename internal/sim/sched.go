package sim

import (
	"container/heap"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime/debug"
)

// Time is simulated time in nanoseconds since epoch 0.
type Time = int64

// Duration is a simulated duration in nanoseconds.
type Duration = int64

const (
	Nanosecond  Duration = 1
	Microsecond          = 1000 * Nanosecond
	Millisecond          = 1000 * Microsecond
	Second               = 1000 * Millisecond
	Minute               = 60 * Second
	Hour                 = 60 * Minute
)

func TimeString(t Time) string {
	s := float64(t) / float64(Second)
	switch {
	case s >= 7200:
		return fmt.Sprintf("%.2fh", s/3600)
	case s >= 120:
		return fmt.Sprintf("%.1fm", s/60)
	default:
		return fmt.Sprintf("%.2fs", s)
	}
}

// Seconds converts a Time (ns) to fractional seconds.
func TimeSeconds(t Time) float64 { return float64(t) / float64(Second) }

type event struct {
	when Time
	seq  uint64
	fn   func()
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].when != h[j].when {
		return h[i].when < h[j].when
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(*event)) }
func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return e
}

type ctl uint8

const (
	ctlRun ctl = iota
	ctlParked
	ctlDone
)

// Fiber is a coroutine driven strictly by the Scheduler. At most one fiber
// body executes at any instant (all other goroutines are parked on channel
// handoff), which keeps the entire simulation single-threaded and
// deterministic despite using goroutines internally.
type Fiber struct {
	sch    *Scheduler
	ctl    chan ctl
	result any
}

func (fb *Fiber) park() {
	fb.ctl <- ctlParked
	m := <-fb.ctl
	if m == ctlDone {
		runtime_Goexit()
	}
}

func runtime_Goexit() { // separated for clarity in stack traces
	panic("sim: fiber killed") // unreachable in current usage; kept as guard
}

// Sleep pauses the fiber for d of simulated time.
func (fb *Fiber) Sleep(d Duration) {
	fb.sch.at(fb.sch.now+d, func() { fb.resume(nil) })
	fb.park()
}

// SleepUntil pauses until time t (no-op if already past).
func (fb *Fiber) SleepUntil(t Time) {
	if t > fb.sch.now {
		fb.sch.at(t, func() { fb.resume(nil) })
		fb.park()
	}
}

func (fb *Fiber) resume(v any) {
	fb.result = v
	fb.sch.ready = append(fb.sch.ready, fb)
}

type delivered struct{ v any }

type waiter struct{ done bool }

// Await blocks the fiber until one of:
//   - onComplete invokes the provided complete(v) function exactly once, or
//   - the optional timeout elapses first.
//
// Returns the delivered value and whether the wait ended by timeout.
func (fb *Fiber) Await(timeout Duration, onComplete func(complete func(any))) (any, bool) {
	s := fb.sch
	w := &waiter{}
	id := s.nextWaiterID()
	s.waiters[id] = w
	var fired bool
	complete := func(val any) {
		if w.done {
			return
		}
		w.done = true
		delete(s.waiters, id)
		if !fired {
			fired = true
			fb.resume(delivered{val})
		}
	}
	if timeout > 0 {
		t := s.now + timeout
		s.at(t, func() {
			if w.done {
				return
			}
			w.done = true
			delete(s.waiters, id)
			if !fired {
				fired = true
				fb.resume(nil)
			}
		})
	}
	onComplete(complete)
	fb.park()
	r := fb.takeResult()
	if d, ok := r.(delivered); ok {
		return d.v, false
	}
	return nil, true
}

func (fb *Fiber) takeResult() any {
	v := fb.result
	fb.result = nil
	return v
}

// Scheduler is the deterministic discrete-event core.
type Scheduler struct {
	now        Time
	evs        eventHeap
	seq        uint64
	waiterSeq  uint64
	ready      []*Fiber
	waiters    map[uint64]*waiter
	spawnQueue []func(*Fiber)
	pending    []*Fiber
	blocked    int
	events     uint64
	rng        *rand.Rand
	failMsg    string
	logFn      func(Time, string)
}

// NewScheduler creates a scheduler with a deterministic RNG seed.
func NewScheduler(seed uint64) *Scheduler {
	return &Scheduler{
		waiters: make(map[uint64]*waiter),
		rng:     rand.New(rand.NewPCG(seed, 0x9E3779B97F4A7C15)),
	}
}

func (s *Scheduler) Now() Time                       { return s.now }
func (s *Scheduler) EventsProcessed() uint64         { return s.events }
func (s *Scheduler) Rng() *rand.Rand                 { return s.rng }
func (s *Scheduler) SetLogger(fn func(Time, string)) { s.logFn = fn }

func (s *Scheduler) Logf(format string, args ...any) {
	if s.logFn != nil {
		s.logFn(s.now, fmt.Sprintf(format, args...))
	}
}

// Fail aborts the simulation with a diagnostic at the end of Run.
func (s *Scheduler) Fail(reason string) {
	if s.failMsg == "" {
		s.failMsg = reason
		fmt.Printf("sim: FAIL @%v: %s\n%s\n", s.now, reason, debug.Stack())
	}
}

func (s *Scheduler) nextSeq() uint64      { s.seq++; return s.seq }
func (s *Scheduler) nextWaiterID() uint64 { s.waiterSeq++; return s.waiterSeq }

func (s *Scheduler) at(t Time, fn func()) {
	if t < s.now {
		panic(fmt.Sprintf("sim: scheduling event at %v in the past (now=%v)", t, s.now))
	}
	heap.Push(&s.evs, &event{when: t, seq: s.nextSeq(), fn: fn})
}

// At schedules fn at absolute time t.
func (s *Scheduler) At(t Time, fn func()) { s.at(t, fn) }

// After schedules fn after delay d from now.
func (s *Scheduler) After(d Duration, fn func()) { s.at(s.now+d, fn) }

// Spawn launches a new fiber running body. It starts on the scheduler's next
// pass over the spawn queue.
func (s *Scheduler) Spawn(body func(fb *Fiber)) {
	fb := &Fiber{sch: s, ctl: make(chan ctl)}
	s.spawnQueue = append(s.spawnQueue, body)
	s.pending = append(s.pending, fb)
}

// Run processes events and fibers until everything drains. It returns an
// error if Fail was called or if fibers are left blocked with no future
// events (a logic deadlock).
func (s *Scheduler) Run() error { return s.RunUntil(math.MaxInt64) }

// RunUntil processes events until the horizon is reached or the queues drain.
// Fibers still asleep past the horizon are simply abandoned.
func (s *Scheduler) RunUntil(horizon Time) error {
	for {
		if s.failMsg != "" {
			return fmt.Errorf("simulation failed: %s", s.failMsg)
		}
		if n := len(s.spawnQueue); n > 0 {
			body := s.spawnQueue[0]
			s.spawnQueue = s.spawnQueue[1:]
			fb := s.pending[len(s.pending)-1]
			s.pending = s.pending[:len(s.pending)-1]
			go func(b func(*Fiber), f *Fiber) {
				defer func() {
					if r := recover(); r != nil {
						s.Fail(fmt.Sprintf("fiber panic: %v", r))
					}
					f.ctl <- ctlDone
				}()
				<-f.ctl
				b(f)
			}(body, fb)
			fb.ctl <- ctlRun
			switch <-fb.ctl {
			case ctlParked:
				s.blocked++
			}
			continue
		}
		if len(s.ready) > 0 {
			fb := s.ready[0]
			s.ready = s.ready[1:]
			s.blocked--
			fb.ctl <- ctlRun
			switch <-fb.ctl {
			case ctlParked:
				s.blocked++
			}
			continue
		}
		if s.evs.Len() == 0 {
			break
		}
		e := heap.Pop(&s.evs).(*event)
		if e.when > horizon {
			break
		}
		s.now = e.when
		s.events++
		e.fn()
	}
	if s.failMsg != "" {
		return fmt.Errorf("simulation failed: %s", s.failMsg)
	}
	if s.evs.Len() == 0 && s.blocked > 0 {
		return fmt.Errorf("simulation deadlocked: %d fiber(s) blocked with no future events", s.blocked)
	}
	return nil
}
