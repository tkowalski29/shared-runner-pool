// Package sched decides which organization gets the next free slot.
//
// Demand comes from GitHub (jobs assigned to an org's scale set), supply from
// slots asking for work. A slot is handed to the organization that:
//
//  1. has queued work (assigned jobs > runners already started for it),
//  2. has not reached its max,
//  3. ranks highest by: below min_reserved first, then effective priority
//     (priority + aging_per_minute × minutes its oldest job waits), then the
//     oldest waiting job, then name.
//
// Running jobs are never interrupted; priority only decides who gets the
// next free slot.
package sched

import (
	"sort"
	"sync"
	"time"
)

// Key identifies one scale set: an organization within a pool.
type Key struct {
	Org  string
	Pool string
}

// Policy is the per-organization scheduling policy.
type Policy struct {
	Priority    int
	MinReserved int
	Max         int // 0 = unlimited
}

// Scheduler holds demand and allocation state. It is safe for concurrent use.
type Scheduler struct {
	mu     sync.Mutex
	policy map[string]Policy
	aging  float64
	demand map[Key]int
	alive  map[Key]int
	queued map[Key]map[int64]time.Time
}

// New creates a scheduler for the given org policies.
func New(policies map[string]Policy, agingPerMinute float64) *Scheduler {
	p := make(map[string]Policy, len(policies))
	for k, v := range policies {
		p[k] = v
	}
	return &Scheduler{
		policy: p,
		aging:  agingPerMinute,
		demand: map[Key]int{},
		alive:  map[Key]int{},
		queued: map[Key]map[int64]time.Time{},
	}
}

// SetDemand records the number of jobs GitHub has assigned to the scale set
// (queued + running).
func (s *Scheduler) SetDemand(k Key, assigned int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if assigned < 0 {
		assigned = 0
	}
	s.demand[k] = assigned
	if assigned == 0 {
		delete(s.queued, k)
	}
}

// JobQueued records a waiting job (used for aging and tie-breaking).
func (s *Scheduler) JobQueued(k Key, requestID int64, queuedAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.queued[k]
	if m == nil {
		m = map[int64]time.Time{}
		s.queued[k] = m
	}
	if _, ok := m[requestID]; !ok {
		m[requestID] = queuedAt
	}
}

// JobDequeued forgets a job once it started or completed.
func (s *Scheduler) JobDequeued(k Key, requestID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.queued[k]; m != nil {
		delete(m, requestID)
	}
}

// AddAlive adjusts the number of runners started for k (used on restore).
func (s *Scheduler) AddAlive(k Key, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.alive[k] += n
	if s.alive[k] < 0 {
		s.alive[k] = 0
	}
}

// Release frees one runner of k (job finished, lease revoked or released).
func (s *Scheduler) Release(k Key) { s.AddAlive(k, -1) }

// Pending is assigned jobs minus started runners; negative means surplus.
func (s *Scheduler) Pending(k Key) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.demand[k] - s.alive[k]
}

// Acquire picks the organization for one free slot in pool and counts the
// runner as started. ok is false when no organization needs a runner there.
func (s *Scheduler) Acquire(pool string, now time.Time) (Key, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	type cand struct {
		key    Key
		below  bool
		score  float64
		oldest time.Time
	}
	var cs []cand
	for k, d := range s.demand {
		if k.Pool != pool {
			continue
		}
		alive := s.alive[k]
		if d-alive <= 0 {
			continue
		}
		p, ok := s.policy[k.Org]
		if !ok {
			continue
		}
		if p.Max > 0 && alive >= p.Max {
			continue
		}
		oldest := s.oldestLocked(k, now)
		score := float64(p.Priority)
		if s.aging > 0 {
			score += s.aging * now.Sub(oldest).Minutes()
		}
		cs = append(cs, cand{key: k, below: alive < p.MinReserved, score: score, oldest: oldest})
	}
	if len(cs) == 0 {
		return Key{}, false
	}
	sort.Slice(cs, func(i, j int) bool {
		a, b := cs[i], cs[j]
		if a.below != b.below {
			return a.below
		}
		if a.score != b.score {
			return a.score > b.score
		}
		if !a.oldest.Equal(b.oldest) {
			return a.oldest.Before(b.oldest)
		}
		return a.key.Org < b.key.Org
	})
	k := cs[0].key
	s.alive[k]++
	return k, true
}

func (s *Scheduler) oldestLocked(k Key, now time.Time) time.Time {
	oldest := now
	for _, t := range s.queued[k] {
		if !t.IsZero() && t.Before(oldest) {
			oldest = t
		}
	}
	return oldest
}

// Row is a status snapshot of one scale set.
type Row struct {
	Org        string    `json:"org"`
	Pool       string    `json:"pool"`
	Priority   int       `json:"priority"`
	Assigned   int       `json:"assigned_jobs"`
	Runners    int       `json:"runners"`
	Pending    int       `json:"pending"`
	OldestWait string    `json:"oldest_wait,omitempty"`
	OldestJob  time.Time `json:"-"`
}

// Snapshot returns the state of every known scale set.
func (s *Scheduler) Snapshot(now time.Time) []Row {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := map[Key]bool{}
	for k := range s.demand {
		keys[k] = true
	}
	for k := range s.alive {
		keys[k] = true
	}
	rows := make([]Row, 0, len(keys))
	for k := range keys {
		r := Row{
			Org:      k.Org,
			Pool:     k.Pool,
			Priority: s.policy[k.Org].Priority,
			Assigned: s.demand[k],
			Runners:  s.alive[k],
			Pending:  s.demand[k] - s.alive[k],
		}
		if o := s.oldestLocked(k, now); o.Before(now) {
			r.OldestJob = o
			r.OldestWait = now.Sub(o).Round(time.Second).String()
		}
		rows = append(rows, r)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Pool != rows[j].Pool {
			return rows[i].Pool < rows[j].Pool
		}
		if rows[i].Priority != rows[j].Priority {
			return rows[i].Priority > rows[j].Priority
		}
		return rows[i].Org < rows[j].Org
	})
	return rows
}
