package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/actions/scaleset"
	"github.com/actions/scaleset/listener"

	"github.com/tkowalski29/shared-runner-pool/internal/config"
	"github.com/tkowalski29/shared-runner-pool/internal/sched"
)

// Version is set by main for the scale set user agent.
var Version = "dev"

// StartListeners runs one scale set listener per (org, pool) until ctx is done.
func (b *Broker) StartListeners(ctx context.Context) error {
	owner, _ := os.Hostname()
	if owner == "" {
		owner = "shared-runner-pool"
	}
	for _, o := range b.cfg.Orgs {
		app := b.cfg.AppFor(o)
		key, err := os.ReadFile(app.PrivateKeyFile)
		if err != nil {
			return fmt.Errorf("org %s: read GitHub App key: %w", o.Name, err)
		}
		for _, p := range b.cfg.Pools {
			if !o.UsesPool(p.Name) {
				continue
			}
			go b.listenLoop(ctx, o, p, app.ClientID, string(key), owner)
		}
	}
	return nil
}

func (b *Broker) listenLoop(ctx context.Context, o config.Org, p config.Pool, clientID, key, owner string) {
	log := b.log.With("org", o.Name, "pool", p.Name)
	backoff := 5 * time.Second
	for {
		started := time.Now()
		err := b.listenOnce(ctx, o, p, clientID, key, owner, log)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) > 5*time.Minute {
			backoff = 5 * time.Second
		}
		if errors.Is(err, scaleset.ConflictError) {
			// another broker holds the message session (standby copy running?)
			log.Warn("scale set session held by another broker, retrying", "err", err)
			backoff = time.Minute
		} else {
			log.Error("listener stopped, restarting", "err", err, "in", backoff)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 2*time.Minute)
	}
}

func (b *Broker) listenOnce(ctx context.Context, o config.Org, p config.Pool, clientID, key, owner string, log *slog.Logger) error {
	client, err := scaleset.NewClientWithGitHubApp(scaleset.ClientWithGitHubAppConfig{
		GitHubConfigURL: b.cfg.GitHubURL + "/" + o.Name,
		GitHubAppAuth: scaleset.GitHubAppAuth{
			ClientID:       clientID,
			InstallationID: o.InstallationID,
			PrivateKey:     key,
		},
		SystemInfo: scaleset.SystemInfo{System: "shared-runner-pool", Version: Version, Subsystem: "broker"},
	})
	if err != nil {
		return fmt.Errorf("client: %w", err)
	}

	groupID := 1
	if g := o.RunnerGroup; g != "" && !strings.EqualFold(g, scaleset.DefaultRunnerGroup) {
		rg, err := client.GetRunnerGroupByName(ctx, g)
		if err != nil {
			return fmt.Errorf("runner group %q: %w", g, err)
		}
		groupID = rg.ID
	}

	ss, err := ensureScaleSet(ctx, client, groupID, p)
	if err != nil {
		return err
	}
	client.SetSystemInfo(scaleset.SystemInfo{System: "shared-runner-pool", Version: Version, Subsystem: "broker", ScaleSetID: ss.ID})
	k := sched.Key{Org: o.Name, Pool: p.Name}
	b.RegisterScaleSet(k, client, ss.ID)

	session, err := client.MessageSessionClient(ctx, ss.ID, owner)
	if err != nil {
		return fmt.Errorf("message session: %w", err)
	}
	defer session.Close(context.WithoutCancel(ctx))

	capacity := b.cfg.MaxCapacity
	if o.Max > 0 {
		capacity = o.Max
	}
	if p.Max > 0 && p.Max < capacity {
		capacity = p.Max
	}
	l, err := listener.New(session, listener.Config{ScaleSetID: ss.ID, MaxRunners: capacity, Logger: log.WithGroup("listener")})
	if err != nil {
		return err
	}
	log.Info("listening", "scale_set", p.ScaleSetName, "scale_set_id", ss.ID, "runner_group_id", groupID)
	return l.Run(ctx, &scaler{b: b, k: k, session: session, log: log})
}

func ensureScaleSet(ctx context.Context, c *scaleset.Client, groupID int, p config.Pool) (*scaleset.RunnerScaleSet, error) {
	labels := []scaleset.Label{{Name: p.ScaleSetName, Type: "System"}}
	for _, l := range p.Labels {
		if l != p.ScaleSetName {
			labels = append(labels, scaleset.Label{Name: l, Type: "System"})
		}
	}
	disableUpdate := true
	if p.DisableUpdate != nil {
		disableUpdate = *p.DisableUpdate
	}
	want := &scaleset.RunnerScaleSet{
		Name:          p.ScaleSetName,
		RunnerGroupID: groupID,
		Labels:        labels,
		RunnerSetting: scaleset.RunnerSetting{DisableUpdate: disableUpdate},
	}
	ss, err := c.GetRunnerScaleSet(ctx, groupID, p.ScaleSetName)
	if err != nil {
		return nil, fmt.Errorf("get scale set %q: %w", p.ScaleSetName, err)
	}
	if ss == nil {
		ss, err = c.CreateRunnerScaleSet(ctx, want)
		if err != nil {
			return nil, fmt.Errorf("create scale set %q: %w", p.ScaleSetName, err)
		}
		return ss, nil
	}
	if !sameLabels(ss.Labels, labels) || ss.RunnerSetting.DisableUpdate != disableUpdate {
		ss, err = c.UpdateRunnerScaleSet(ctx, ss.ID, want)
		if err != nil {
			return nil, fmt.Errorf("update scale set %q: %w", p.ScaleSetName, err)
		}
	}
	return ss, nil
}

func sameLabels(a, b []scaleset.Label) bool {
	names := func(ls []scaleset.Label) []string {
		out := make([]string, 0, len(ls))
		for _, l := range ls {
			out = append(out, l.Name)
		}
		slices.Sort(out)
		return out
	}
	return slices.Equal(names(a), names(b))
}

// scaler feeds scale set messages of one (org, pool) into the broker.
type scaler struct {
	b       *Broker
	k       sched.Key
	session listener.Client
	log     *slog.Logger
}

func (s *scaler) Scale(ctx context.Context, msg *scaleset.RunnerScaleSetMessage) error {
	if msg == nil {
		return nil
	}
	sc := s.b.Scheduler()
	// Acquire every offered job: the job then waits in our queue, and the
	// scheduler decides when (by priority) a slot is started for it.
	if len(msg.JobAvailableMessages) > 0 {
		ids := make([]int64, 0, len(msg.JobAvailableMessages))
		for _, j := range msg.JobAvailableMessages {
			ids = append(ids, j.RunnerRequestID)
			sc.JobQueued(s.k, j.RunnerRequestID, j.QueueTime)
		}
		if _, err := s.session.AcquireJobs(ctx, ids); err != nil {
			return fmt.Errorf("acquire jobs: %w", err)
		}
	}
	for _, j := range msg.JobStartedMessages {
		sc.JobDequeued(s.k, j.RunnerRequestID)
		s.b.JobStarted(j.RunnerName, j.RepositoryName+"/"+j.JobDisplayName)
	}
	for _, j := range msg.JobCompletedMessages {
		sc.JobDequeued(s.k, j.RunnerRequestID)
		s.b.JobCompleted(j.RunnerName)
	}
	if msg.Statistics != nil {
		sc.SetDemand(s.k, msg.Statistics.TotalAssignedJobs)
		s.b.kick()
	}
	return nil
}
