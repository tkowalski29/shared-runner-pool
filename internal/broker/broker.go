// Package broker matches free slots with organizations that have queued jobs.
//
// Slots long-poll the broker for a lease. When a slot is free and some
// organization has jobs waiting in the pool, the scheduler picks the
// organization, the broker generates a just-in-time runner config for that
// organization's scale set and returns it to the slot, which starts an
// ephemeral runner with it.
package broker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/actions/scaleset"

	"github.com/tkowalski29/shared-runner-pool/internal/config"
	"github.com/tkowalski29/shared-runner-pool/internal/sched"
)

// maxJobAge drops leases whose job never reported completion (lost messages).
const maxJobAge = 72 * time.Hour

// ScaleSetAPI is the subset of scaleset.Client the broker needs per scale set.
type ScaleSetAPI interface {
	GenerateJitRunnerConfig(ctx context.Context, s *scaleset.RunnerScaleSetJitRunnerSetting, scaleSetID int) (*scaleset.RunnerScaleSetJitRunnerConfig, error)
	RemoveRunner(ctx context.Context, runnerID int64) error
}

type scaleSetRef struct {
	api ScaleSetAPI
	id  int
}

// Lease is one runner started on one slot for one organization.
type Lease struct {
	ID         string    `json:"id"`
	Org        string    `json:"org"`
	Pool       string    `json:"pool"`
	Slot       string    `json:"slot"`
	SlotOwner  string    `json:"slot_owner"`
	RunnerName string    `json:"runner_name"`
	RunnerID   int64     `json:"runner_id"`
	Created    time.Time `json:"created"`
	Started    time.Time `json:"started,omitzero"`
	Job        string    `json:"job,omitempty"`
}

func (l *Lease) key() sched.Key { return sched.Key{Org: l.Org, Pool: l.Pool} }

type waiter struct {
	pool, slot, owner string
	since             time.Time
	ch                chan grant
	assigned          bool
}

type grant struct {
	lease *Lease
	jit   string
	err   error
}

// Broker is the lease coordinator.
type Broker struct {
	cfg   *config.Config
	log   *slog.Logger
	sched *sched.Scheduler
	now   func() time.Time

	mu        sync.Mutex
	waiters   map[string][]*waiter
	leases    map[string]*Lease
	byRunner  map[string]string
	scaleSets map[sched.Key]scaleSetRef

	kickCh chan struct{}
}

// New creates a broker; call Run to start dispatching.
func New(cfg *config.Config, log *slog.Logger) *Broker {
	pol := map[string]sched.Policy{}
	for _, o := range cfg.Orgs {
		pol[o.Name] = sched.Policy{Priority: o.Priority, MinReserved: o.MinReserved, Max: o.Max}
	}
	pools := map[string]sched.PoolPolicy{}
	for _, p := range cfg.Pools {
		pools[p.Name] = sched.PoolPolicy{SlotsOf: p.SlotsOf, Max: p.Max}
	}
	sc := sched.New(pol, cfg.AgingPerMinute)
	sc.SetPools(pools)
	return &Broker{
		cfg:       cfg,
		log:       log,
		sched:     sc,
		now:       time.Now,
		waiters:   map[string][]*waiter{},
		leases:    map[string]*Lease{},
		byRunner:  map[string]string{},
		scaleSets: map[sched.Key]scaleSetRef{},
		kickCh:    make(chan struct{}, 1),
	}
}

// Scheduler exposes the scheduler (demand updates come from the listeners).
func (b *Broker) Scheduler() *sched.Scheduler { return b.sched }

// RegisterScaleSet makes a scale set available for JIT config generation.
func (b *Broker) RegisterScaleSet(k sched.Key, api ScaleSetAPI, id int) {
	b.mu.Lock()
	b.scaleSets[k] = scaleSetRef{api: api, id: id}
	b.mu.Unlock()
	b.kick()
}

func (b *Broker) kick() {
	select {
	case b.kickCh <- struct{}{}:
	default:
	}
}

// Run dispatches leases and expires idle runners until ctx is done.
func (b *Broker) Run(ctx context.Context) {
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.kickCh:
			b.dispatch(ctx)
		case <-tick.C:
			b.janitor(ctx)
			b.dispatch(ctx)
		}
	}
}

// dispatch hands waiting slots to organizations with queued jobs.
func (b *Broker) dispatch(ctx context.Context) {
	now := b.now()
	b.mu.Lock()
	defer b.mu.Unlock()
	for pool, ws := range b.waiters {
		for len(ws) > 0 {
			k, ok := b.sched.Acquire(pool, now)
			if !ok {
				break
			}
			ref, ok := b.scaleSets[k]
			if !ok {
				// demand without a registered scale set should not happen
				b.sched.Release(k)
				break
			}
			w := ws[0]
			ws = ws[1:]
			w.assigned = true
			go b.provision(ctx, k, ref, w)
		}
		if len(ws) == 0 {
			delete(b.waiters, pool)
		} else {
			b.waiters[pool] = ws
		}
	}
}

func (b *Broker) provision(ctx context.Context, k sched.Key, ref scaleSetRef, w *waiter) {
	name := fmt.Sprintf("%s-%s", w.slot, randHex(3))
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	setting := &scaleset.RunnerScaleSetJitRunnerSetting{Name: name}
	if p, ok := b.cfg.Pool(k.Pool); ok {
		setting.WorkFolder = p.WorkFolder
	}
	jit, err := ref.api.GenerateJitRunnerConfig(cctx, setting, ref.id)
	if err == nil && (jit == nil || jit.EncodedJITConfig == "") {
		err = errors.New("empty JIT config")
	}
	if err != nil {
		b.sched.Release(k)
		b.log.Error("generate JIT config", "org", k.Org, "pool", k.Pool, "slot", w.slot, "err", err)
		w.ch <- grant{err: fmt.Errorf("generate JIT config for %s: %w", k.Org, err)}
		return
	}
	l := &Lease{
		ID:         randHex(12),
		Org:        k.Org,
		Pool:       k.Pool,
		Slot:       w.slot,
		SlotOwner:  w.owner,
		RunnerName: name,
		Created:    b.now(),
	}
	if jit.Runner != nil {
		l.RunnerID = int64(jit.Runner.ID)
	}
	b.mu.Lock()
	b.leases[l.ID] = l
	b.byRunner[l.RunnerName] = l.ID
	b.persistLocked()
	b.mu.Unlock()
	b.log.Info("lease granted", "lease", l.ID, "org", l.Org, "pool", l.Pool, "slot", l.Slot, "runner", l.RunnerName,
		"waited", b.now().Sub(w.since).Round(time.Millisecond))
	w.ch <- grant{lease: l, jit: jit.EncodedJITConfig}
}

// ErrUnknownPool is returned for a lease request with an unknown pool.
var ErrUnknownPool = errors.New("unknown pool")

// ErrNoWork means the wait expired without a lease.
var ErrNoWork = errors.New("no work")

// ErrSubPool is returned when a slot asks for a sub-pool directly.
var ErrSubPool = errors.New("pool is a sub-pool (slots_of); slots must ask for its parent pool")

// Lease blocks until the slot gets a lease or wait expires. If ctx is
// cancelled after a lease was granted, the lease is revoked. A slot of pool
// also serves its sub-pools; the lease names the pool of the job's scale set.
func (b *Broker) Lease(ctx context.Context, pool, slot, owner string, wait time.Duration) (*Lease, string, error) {
	p, ok := b.cfg.Pool(pool)
	if !ok {
		return nil, "", ErrUnknownPool
	}
	if p.SlotsOf != "" {
		return nil, "", ErrSubPool
	}
	w := &waiter{pool: pool, slot: slot, owner: owner, since: b.now(), ch: make(chan grant, 1)}
	b.mu.Lock()
	b.waiters[pool] = append(b.waiters[pool], w)
	b.mu.Unlock()
	b.kick()

	timer := time.NewTimer(wait)
	defer timer.Stop()
	var g grant
	select {
	case g = <-w.ch:
	case <-timer.C:
	case <-ctx.Done():
	}
	if g.lease == nil && g.err == nil {
		b.mu.Lock()
		if !w.assigned {
			b.removeWaiterLocked(w)
			b.mu.Unlock()
			if ctx.Err() != nil {
				return nil, "", ctx.Err()
			}
			return nil, "", ErrNoWork
		}
		b.mu.Unlock()
		g = <-w.ch // provisioning in flight
	}
	if g.err != nil {
		return nil, "", g.err
	}
	if ctx.Err() != nil {
		b.revoke(context.WithoutCancel(ctx), g.lease.ID, "slot went away before receiving the lease")
		return nil, "", ctx.Err()
	}
	return g.lease, g.jit, nil
}

func (b *Broker) removeWaiterLocked(w *waiter) {
	ws := b.waiters[w.pool]
	for i, x := range ws {
		if x == w {
			b.waiters[w.pool] = append(ws[:i:i], ws[i+1:]...)
			break
		}
	}
	if len(b.waiters[w.pool]) == 0 {
		delete(b.waiters, w.pool)
	}
}

// Release is called by the slot when its runner exited. Idempotent.
func (b *Broker) Release(ctx context.Context, id, reason string) {
	b.revoke(ctx, id, "released by slot: "+reason)
}

// revoke drops a lease; if its runner never got a job it is deregistered.
func (b *Broker) revoke(ctx context.Context, id, reason string) {
	b.mu.Lock()
	l, ok := b.leases[id]
	if !ok {
		b.mu.Unlock()
		return
	}
	b.dropLocked(l)
	ref := b.scaleSets[l.key()]
	b.persistLocked()
	b.mu.Unlock()
	b.log.Info("lease closed", "lease", l.ID, "org", l.Org, "runner", l.RunnerName, "reason", reason)
	if l.Started.IsZero() && l.RunnerID != 0 && ref.api != nil {
		go func() {
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			if err := ref.api.RemoveRunner(cctx, l.RunnerID); err != nil && !errors.Is(err, scaleset.NotFoundError) && !errors.Is(err, scaleset.RunnerNotFoundError) {
				b.log.Warn("remove runner", "runner", l.RunnerName, "err", err)
			}
		}()
	}
	b.kick()
}

func (b *Broker) dropLocked(l *Lease) {
	delete(b.leases, l.ID)
	delete(b.byRunner, l.RunnerName)
	b.sched.Release(l.key())
}

// JobStarted marks the runner's lease as busy.
func (b *Broker) JobStarted(runnerName, job string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if l, ok := b.leases[b.byRunner[runnerName]]; ok {
		l.Started = b.now()
		l.Job = job
		b.persistLocked()
	}
}

// JobCompleted frees the runner's capacity; the container exits on its own.
func (b *Broker) JobCompleted(runnerName string) {
	b.mu.Lock()
	l, ok := b.leases[b.byRunner[runnerName]]
	if ok {
		b.dropLocked(l)
		b.persistLocked()
	}
	b.mu.Unlock()
	if ok {
		b.log.Info("job completed", "lease", l.ID, "org", l.Org, "runner", runnerName)
		b.kick()
	}
}

// janitor revokes runners that waited too long for a job while their
// organization has no more queued work, and forgets very old leases.
func (b *Broker) janitor(ctx context.Context) {
	now := b.now()
	var idle, stale []string
	b.mu.Lock()
	for id, l := range b.leases {
		switch {
		case l.Started.IsZero() && now.Sub(l.Created) > b.cfg.IdleTimeout.Duration && b.sched.Pending(l.key()) < 0:
			idle = append(idle, id)
		case !l.Started.IsZero() && now.Sub(l.Started) > maxJobAge:
			stale = append(stale, id)
		}
	}
	b.mu.Unlock()
	for _, id := range idle {
		b.revoke(ctx, id, "idle timeout")
	}
	for _, id := range stale {
		b.revoke(ctx, id, "job exceeded max age")
	}
}

// Status is the broker state for the status endpoint.
type Status struct {
	Time    time.Time           `json:"time"`
	Demand  []sched.Row         `json:"demand"`
	Waiting map[string][]string `json:"waiting_slots"`
	Leases  []Lease             `json:"leases"`
}

// Status returns a snapshot of the broker state.
func (b *Broker) Status() Status {
	now := b.now()
	st := Status{Time: now, Demand: b.sched.Snapshot(now), Waiting: map[string][]string{}, Leases: []Lease{}}
	b.mu.Lock()
	defer b.mu.Unlock()
	for pool, ws := range b.waiters {
		for _, w := range ws {
			st.Waiting[pool] = append(st.Waiting[pool], w.slot)
		}
	}
	for _, l := range b.leases {
		st.Leases = append(st.Leases, *l)
	}
	return st
}

// --- persistence ------------------------------------------------------------

type stateFile struct {
	Leases []*Lease `json:"leases"`
}

// LoadState restores leases saved by a previous run.
func (b *Broker) LoadState() error {
	if b.cfg.StateFile == "" {
		return nil
	}
	raw, err := os.ReadFile(b.cfg.StateFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var st stateFile
	if err := json.Unmarshal(raw, &st); err != nil {
		return fmt.Errorf("parse state: %w", err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, l := range st.Leases {
		o, ok := b.cfg.Org(l.Org)
		if !ok || !o.UsesPool(l.Pool) {
			continue
		}
		if _, ok := b.cfg.Pool(l.Pool); !ok {
			continue
		}
		b.leases[l.ID] = l
		b.byRunner[l.RunnerName] = l.ID
		b.sched.AddAlive(l.key(), 1)
	}
	b.log.Info("state restored", "leases", len(b.leases))
	return nil
}

func (b *Broker) persistLocked() {
	if b.cfg.StateFile == "" {
		return
	}
	st := stateFile{Leases: make([]*Lease, 0, len(b.leases))}
	for _, l := range b.leases {
		st.Leases = append(st.Leases, l)
	}
	raw, err := json.Marshal(st)
	if err != nil {
		b.log.Error("marshal state", "err", err)
		return
	}
	tmp, err := os.CreateTemp(filepath.Dir(b.cfg.StateFile), ".state-*")
	if err != nil {
		b.log.Error("write state", "err", err)
		return
	}
	_, werr := tmp.Write(raw)
	cerr := tmp.Close()
	if werr != nil || cerr != nil {
		os.Remove(tmp.Name())
		b.log.Error("write state", "err", errors.Join(werr, cerr))
		return
	}
	if err := os.Rename(tmp.Name(), b.cfg.StateFile); err != nil {
		os.Remove(tmp.Name())
		b.log.Error("write state", "err", err)
	}
}

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
