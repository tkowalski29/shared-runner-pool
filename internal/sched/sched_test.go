package sched

import (
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

func newS(aging float64) *Scheduler {
	return New(map[string]Policy{
		"high": {Priority: 100},
		"low":  {Priority: 90},
	}, aging)
}

func TestNoDemandNoAcquire(t *testing.T) {
	s := newS(0)
	if _, ok := s.Acquire("generic", t0); ok {
		t.Fatal("acquired without demand")
	}
}

func TestStrictPriority(t *testing.T) {
	s := newS(0)
	hi, lo := Key{"high", "generic"}, Key{"low", "generic"}
	s.SetDemand(lo, 2)
	s.JobQueued(lo, 1, t0.Add(-30*time.Minute)) // low waits much longer
	s.SetDemand(hi, 1)
	s.JobQueued(hi, 2, t0)

	k, ok := s.Acquire("generic", t0)
	if !ok || k != hi {
		t.Fatalf("first slot = %v, want high", k)
	}
	// high satisfied -> low gets the rest
	for i := 0; i < 2; i++ {
		k, ok = s.Acquire("generic", t0)
		if !ok || k != lo {
			t.Fatalf("slot %d = %v, want low", i, k)
		}
	}
	if _, ok := s.Acquire("generic", t0); ok {
		t.Fatal("acquired beyond demand")
	}
}

func TestPoolsAreSeparate(t *testing.T) {
	s := newS(0)
	s.SetDemand(Key{"high", "build"}, 1)
	if _, ok := s.Acquire("generic", t0); ok {
		t.Fatal("build demand served from generic")
	}
	if k, ok := s.Acquire("build", t0); !ok || k.Pool != "build" {
		t.Fatal("build slot not acquired")
	}
}

func TestMaxCaps(t *testing.T) {
	s := New(map[string]Policy{"high": {Priority: 100, Max: 1}, "low": {Priority: 1}}, 0)
	s.SetDemand(Key{"high", "g"}, 5)
	s.SetDemand(Key{"low", "g"}, 5)
	if k, _ := s.Acquire("g", t0); k.Org != "high" {
		t.Fatalf("got %v", k)
	}
	if k, _ := s.Acquire("g", t0); k.Org != "low" {
		t.Fatalf("max not enforced, got %v", k)
	}
}

func TestMinReservedGoesFirst(t *testing.T) {
	s := New(map[string]Policy{"high": {Priority: 100}, "low": {Priority: 90, MinReserved: 1}}, 0)
	s.SetDemand(Key{"high", "g"}, 5)
	s.SetDemand(Key{"low", "g"}, 5)
	if k, _ := s.Acquire("g", t0); k.Org != "low" {
		t.Fatalf("min_reserved ignored, got %v", k)
	}
	if k, _ := s.Acquire("g", t0); k.Org != "high" {
		t.Fatalf("after reservation priority should apply, got %v", k)
	}
}

func TestAging(t *testing.T) {
	s := newS(1) // +1 point per minute
	hi, lo := Key{"high", "g"}, Key{"low", "g"}
	s.SetDemand(hi, 1)
	s.JobQueued(hi, 1, t0)
	s.SetDemand(lo, 1)
	s.JobQueued(lo, 2, t0.Add(-11*time.Minute)) // 90 + 11 > 100
	if k, _ := s.Acquire("g", t0); k != lo {
		t.Fatalf("aging ignored, got %v", k)
	}
}

func TestReleaseAndPending(t *testing.T) {
	s := newS(0)
	k := Key{"high", "g"}
	s.SetDemand(k, 1)
	s.Acquire("g", t0)
	if p := s.Pending(k); p != 0 {
		t.Fatalf("pending = %d", p)
	}
	s.SetDemand(k, 0) // job cancelled
	if p := s.Pending(k); p != -1 {
		t.Fatalf("pending = %d, want surplus -1", p)
	}
	s.Release(k)
	s.Release(k) // never below zero
	if p := s.Pending(k); p != 0 {
		t.Fatalf("pending = %d", p)
	}
}

func TestUnknownOrgIgnored(t *testing.T) {
	s := newS(0)
	s.SetDemand(Key{"ghost", "g"}, 3)
	if _, ok := s.Acquire("g", t0); ok {
		t.Fatal("unknown org acquired a slot")
	}
}

func TestSubPoolSharesParentSlotsUpToMax(t *testing.T) {
	s := newS(0)
	s.SetPools(map[string]PoolPolicy{"e2e": {SlotsOf: "generic", Max: 3}})
	e2eHi, e2eLo := Key{"high", "e2e"}, Key{"low", "e2e"}
	gen := Key{"low", "generic"}
	s.SetDemand(e2eHi, 10)
	s.SetDemand(e2eLo, 10)
	s.SetDemand(gen, 2)

	got := map[Key]int{}
	for i := 0; i < 5; i++ {
		k, ok := s.Acquire("generic", t0)
		if !ok {
			t.Fatalf("slot %d not acquired", i)
		}
		got[k]++
	}
	if got[e2eHi]+got[e2eLo] != 3 {
		t.Fatalf("e2e runners = %d, want cap 3 (%v)", got[e2eHi]+got[e2eLo], got)
	}
	if got[gen] != 2 {
		t.Fatalf("generic runners = %d, want 2 (%v)", got[gen], got)
	}
	if _, ok := s.Acquire("generic", t0); ok {
		t.Fatal("e2e exceeded its cap")
	}
	if _, ok := s.Acquire("e2e", t0); ok {
		t.Fatal("sub-pool served by its own (non-existent) slots")
	}
	// one e2e job finishes -> the next one may start
	s.Release(e2eHi)
	if k, ok := s.Acquire("generic", t0); !ok || k.Pool != "e2e" {
		t.Fatalf("after release got %v %v, want an e2e runner", k, ok)
	}
}

func TestSubPoolCapIndependentOfOtherSubPool(t *testing.T) {
	s := newS(0)
	s.SetPools(map[string]PoolPolicy{
		"e2e":     {SlotsOf: "generic", Max: 1},
		"phpunit": {SlotsOf: "generic", Max: 1},
	})
	s.SetDemand(Key{"high", "e2e"}, 5)
	s.SetDemand(Key{"high", "phpunit"}, 5)
	pools := map[string]int{}
	for i := 0; i < 2; i++ {
		k, ok := s.Acquire("generic", t0)
		if !ok {
			t.Fatalf("slot %d not acquired", i)
		}
		pools[k.Pool]++
	}
	if pools["e2e"] != 1 || pools["phpunit"] != 1 {
		t.Fatalf("got %v, want one of each", pools)
	}
	if _, ok := s.Acquire("generic", t0); ok {
		t.Fatal("caps exceeded")
	}
}
