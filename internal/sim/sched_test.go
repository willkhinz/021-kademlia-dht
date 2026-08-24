package sim

import (
	"fmt"
	"hash/fnv"
	"testing"
	"time"
)

func TestEventOrderingAndTieBreak(t *testing.T) {
	s := NewScheduler(1)
	var order []string
	s.At(5*Second, func() { order = append(order, "a") })
	s.At(1*Second, func() { order = append(order, "b") })
	// Two events at the same time run in schedule order (seq).
	s.At(3*Second, func() { order = append(order, "c1") })
	s.At(3*Second, func() { order = append(order, "c2") })
	if err := s.Run(); err != nil {
		t.Fatal(err)
	}
	want := []string{"b", "c1", "c2", "a"}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v want %v", order, want)
		}
	}
}

func TestFiberSleepOrdering(t *testing.T) {
	s := NewScheduler(2)
	var log []int
	for i := 0; i < 10; i++ {
		i := i
		s.Spawn(func(fb *Fiber) {
			fb.Sleep(Duration(i%3+1) * Second)
			log = append(log, i)
		})
	}
	if err := s.Run(); err != nil {
		t.Fatal(err)
	}
	// Deterministic expected order given FIFO spawn + heap ordering:
	want := []int{0, 3, 6, 9, 1, 4, 7, 2, 5, 8}
	for i := range want {
		if log[i] != want[i] {
			t.Fatalf("log=%v want=%v", log, want)
		}
	}
}

func TestAwaitCompletionAndTimeout(t *testing.T) {
	s := NewScheduler(3)
	var results []string
	s.Spawn(func(fb *Fiber) {
		v, to := fb.Await(Second, func(complete func(any)) {
			s.After(100*Millisecond, func() { complete("fast") })
		})
		if to || v.(string) != "fast" {
			results = append(results, "BAD1")
		} else {
			results = append(results, "ok1")
		}
		v2, to2 := fb.Await(50*Millisecond, func(complete func(any)) {})
		if !to2 || v2 != nil {
			results = append(results, "BAD2")
		} else {
			results = append(results, "timeout-ok")
		}
	})
	if err := s.Run(); err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0] != "ok1" || results[1] != "timeout-ok" {
		t.Fatalf("results=%v", results)
	}
}

func TestDeterminism(t *testing.T) {
	run := func() uint64 {
		s := NewScheduler(12345)
		h := fnv.New64a()
		var counter int
		for i := 0; i < 200; i++ {
			i := i
			s.Spawn(func(fb *Fiber) {
				for round := 0; round < 20; round++ {
					d := Duration(s.Rng().IntN(1000)) * Millisecond
					fb.Sleep(d)
					counter++
					fmt.Fprintf(h, "%d:%d:%d;", i, round, s.Now())
					// occasionally await each other
				}
				_ = counter
			})
		}
		if err := s.Run(); err != nil {
			t.Fatal(err)
		}
		return h.Sum64()
	}
	h1, h2 := run(), run()
	if h1 != h2 {
		t.Fatalf("nondeterministic: %x != %x", h1, h2)
	}
}

func TestDeadlockDetection(t *testing.T) {
	s := NewScheduler(4)
	s.Spawn(func(fb *Fiber) {
		fb.Await(0, func(complete func(any)) {}) // waits forever
	})
	err := s.Run()
	if err == nil {
		t.Fatal("expected deadlock error")
	}
}

func TestFailPropagation(t *testing.T) {
	s := NewScheduler(5)
	s.Spawn(func(fb *Fiber) {
		fb.Sleep(Millisecond)
		panic("boom")
	})
	err := s.Run()
	if err == nil || time.Now().IsZero() == false && len(err.Error()) == 0 {
		t.Fatalf("want failure, got %v", err)
	}
	if err == nil {
		t.Fatal("expected failure error")
	}
}
