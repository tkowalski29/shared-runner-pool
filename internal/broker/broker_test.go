package broker

import (
	"context"
	"crypto/sha256"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/actions/scaleset"

	"github.com/tkowalski29/shared-runner-pool/internal/config"
	"github.com/tkowalski29/shared-runner-pool/internal/sched"
	"github.com/tkowalski29/shared-runner-pool/internal/slot"
)

type fakeAPI struct {
	mu      sync.Mutex
	org     string
	nextID  int
	removed []int64
}

func (f *fakeAPI) GenerateJitRunnerConfig(_ context.Context, s *scaleset.RunnerScaleSetJitRunnerSetting, _ int) (*scaleset.RunnerScaleSetJitRunnerConfig, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	return &scaleset.RunnerScaleSetJitRunnerConfig{
		Runner:           &scaleset.RunnerReference{ID: f.nextID, Name: s.Name},
		EncodedJITConfig: "jit-" + f.org + "-" + s.Name,
	}, nil
}

func (f *fakeAPI) RemoveRunner(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removed = append(f.removed, id)
	return nil
}

func (f *fakeAPI) removedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.removed)
}

const testToken = "secret-token"

type env struct {
	b      *Broker
	srv    *httptest.Server
	client *slot.Client
	hi, lo *fakeAPI
	cfg    *config.Config
	cancel context.CancelFunc
}

func newEnv(t *testing.T, stateFile string) *env {
	t.Helper()
	cfg, err := config.Parse([]byte(`
tokens_file: /dev/null
github_app: {client_id: x, private_key_file: /dev/null}
idle_timeout: 1ms
pools:
  - name: generic
orgs:
  - {name: high, installation_id: 1, priority: 100}
  - {name: low,  installation_id: 2, priority: 90}
`))
	if err != nil {
		t.Fatal(err)
	}
	cfg.StateFile = stateFile
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	b := New(cfg, log)
	if err := b.LoadState(); err != nil {
		t.Fatal(err)
	}
	e := &env{b: b, cfg: cfg, hi: &fakeAPI{org: "high"}, lo: &fakeAPI{org: "low"}}
	b.RegisterScaleSet(sched.Key{Org: "high", Pool: "generic"}, e.hi, 11)
	b.RegisterScaleSet(sched.Key{Org: "low", Pool: "generic"}, e.lo, 22)
	ctx, cancel := context.WithCancel(context.Background())
	e.cancel = cancel
	go b.Run(ctx)
	e.srv = httptest.NewServer(b.Handler([]config.Token{{Name: "host-a", Hash: sha256.Sum256([]byte(testToken))}}))
	tf := filepath.Join(t.TempDir(), "token")
	os.WriteFile(tf, []byte(testToken+"\n"), 0o600)
	e.client, err = slot.NewClient(e.srv.URL, tf, "", log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); e.srv.Close() })
	return e
}

func (e *env) lease(t *testing.T) (org, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lr, err := e.client.Lease(ctx, "generic", "host-a_generic_01")
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	if !strings.HasPrefix(lr.JITConfig, "jit-"+lr.Org+"-host-a_generic_01-") {
		t.Fatalf("jit %q does not belong to org %s", lr.JITConfig, lr.Org)
	}
	return lr.Org, lr.LeaseID
}

func TestPriorityAcrossOrgs(t *testing.T) {
	e := newEnv(t, "")
	sc := e.b.Scheduler()
	sc.SetDemand(sched.Key{Org: "low", Pool: "generic"}, 1)
	sc.JobQueued(sched.Key{Org: "low", Pool: "generic"}, 1, time.Now().Add(-time.Hour))
	sc.SetDemand(sched.Key{Org: "high", Pool: "generic"}, 1)

	if org, _ := e.lease(t); org != "high" {
		t.Fatalf("first slot went to %s, want high", org)
	}
	if org, _ := e.lease(t); org != "low" {
		t.Fatalf("second slot went to %s, want low", org)
	}
}

func TestSlotWaitsUntilDemand(t *testing.T) {
	e := newEnv(t, "")
	got := make(chan string, 1)
	go func() { org, _ := e.lease(t); got <- org }()
	time.Sleep(200 * time.Millisecond)
	if st := e.b.Status(); len(st.Waiting["generic"]) != 1 {
		t.Fatalf("slot not waiting: %+v", st.Waiting)
	}
	e.b.Scheduler().SetDemand(sched.Key{Org: "low", Pool: "generic"}, 1)
	e.b.kick()
	select {
	case org := <-got:
		if org != "low" {
			t.Fatalf("got %s", org)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("slot never got the lease")
	}
}

func TestNoWorkReturns204(t *testing.T) {
	e := newEnv(t, "")
	req, _ := http.NewRequest(http.MethodPost, e.srv.URL+"/v1/lease", strings.NewReader(`{"pool":"generic","slot":"s1","wait_seconds":1}`))
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if st := e.b.Status(); len(st.Waiting) != 0 {
		t.Fatalf("waiter leaked: %+v", st.Waiting)
	}
}

func TestAuth(t *testing.T) {
	e := newEnv(t, "")
	for _, h := range []string{"", "Bearer nope"} {
		req, _ := http.NewRequest(http.MethodGet, e.srv.URL+"/v1/status", nil)
		if h != "" {
			req.Header.Set("Authorization", h)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%q: status %d", h, resp.StatusCode)
		}
	}
}

func TestJobCompletedFreesCapacity(t *testing.T) {
	e := newEnv(t, "")
	k := sched.Key{Org: "high", Pool: "generic"}
	e.b.Scheduler().SetDemand(k, 1)
	_, id := e.lease(t)
	if p := e.b.Scheduler().Pending(k); p != 0 {
		t.Fatalf("pending %d", p)
	}
	l := e.b.Status().Leases[0]
	e.b.JobStarted(l.RunnerName, "repo/job")
	e.b.JobCompleted(l.RunnerName)
	e.b.Scheduler().SetDemand(k, 0)
	if p := e.b.Scheduler().Pending(k); p != 0 {
		t.Fatalf("pending after completion %d", p)
	}
	// slot release after completion is a no-op
	if err := e.client.Release(context.Background(), id, "exited"); err != nil {
		t.Fatal(err)
	}
	if e.hi.removedCount() != 0 {
		t.Fatal("finished runner should not be deregistered")
	}
}

func TestReleaseBeforeJobDeregisters(t *testing.T) {
	e := newEnv(t, "")
	k := sched.Key{Org: "high", Pool: "generic"}
	e.b.Scheduler().SetDemand(k, 1)
	_, id := e.lease(t)
	if err := e.client.Release(context.Background(), id, "container crashed"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return e.hi.removedCount() == 1 })
	if p := e.b.Scheduler().Pending(k); p != 1 {
		t.Fatalf("job should be pending again, got %d", p)
	}
}

func TestIdleRunnerRevokedWhenSurplus(t *testing.T) {
	e := newEnv(t, "")
	k := sched.Key{Org: "low", Pool: "generic"}
	e.b.Scheduler().SetDemand(k, 1)
	e.lease(t)
	e.b.janitor(context.Background()) // demand still there: keep
	if len(e.b.Status().Leases) != 1 {
		t.Fatal("runner revoked while its job is still queued")
	}
	e.b.Scheduler().SetDemand(k, 0) // job cancelled
	time.Sleep(5 * time.Millisecond)
	e.b.janitor(context.Background())
	if len(e.b.Status().Leases) != 0 {
		t.Fatal("idle surplus runner not revoked")
	}
	waitFor(t, func() bool { return e.lo.removedCount() == 1 })
}

func TestStateSurvivesRestart(t *testing.T) {
	state := filepath.Join(t.TempDir(), "state.json")
	e := newEnv(t, state)
	k := sched.Key{Org: "high", Pool: "generic"}
	e.b.Scheduler().SetDemand(k, 2)
	e.lease(t)
	e.cancel()

	e2 := newEnv(t, state)
	if n := len(e2.b.Status().Leases); n != 1 {
		t.Fatalf("restored %d leases", n)
	}
	e2.b.Scheduler().SetDemand(k, 2)
	if p := e2.b.Scheduler().Pending(k); p != 1 {
		t.Fatalf("pending after restore %d, want 1", p)
	}
}

func TestReleaseOtherOwnerForbidden(t *testing.T) {
	e := newEnv(t, "")
	e.b.Scheduler().SetDemand(sched.Key{Org: "high", Pool: "generic"}, 1)
	_, id := e.lease(t)
	e.b.mu.Lock()
	e.b.leases[id].SlotOwner = "host-b"
	e.b.mu.Unlock()
	if err := e.client.Release(context.Background(), id, "x"); err == nil {
		t.Fatal("released a lease of another host")
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for i := 0; i < 100; i++ {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not met")
}
