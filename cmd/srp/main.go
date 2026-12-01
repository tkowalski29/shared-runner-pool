// Command srp runs the shared runner pool broker and its slot client.
//
//	srp broker  -config broker.yaml
//	srp lease   -broker URL -token-file F -pool generic -slot NAME [-env-file F]
//	srp release -broker URL -token-file F -lease ID [-reason TEXT]
//	srp status  -broker URL -token-file F
//	srp hash-token < token         # prints the sha256 for tokens_file
package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/tkowalski29/shared-runner-pool/internal/broker"
	"github.com/tkowalski29/shared-runner-pool/internal/config"
	"github.com/tkowalski29/shared-runner-pool/internal/slot"
)

var version = "dev"

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	var err error
	switch os.Args[1] {
	case "broker":
		err = runBroker(ctx, log, os.Args[2:])
	case "lease":
		err = runLease(ctx, log, os.Args[2:])
	case "release":
		err = runRelease(ctx, log, os.Args[2:])
	case "status":
		err = runStatus(ctx, log, os.Args[2:])
	case "hash-token":
		err = runHashToken()
	case "version":
		fmt.Println(version)
	default:
		usage()
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error(os.Args[1]+" failed", "err", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: srp broker|lease|release|status|hash-token|version [flags]")
	os.Exit(2)
}

func runBroker(ctx context.Context, log *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("broker", flag.ExitOnError)
	cfgPath := fs.String("config", "/etc/shared-runner-pool/broker.yaml", "config file")
	_ = fs.Parse(args)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	tokens, err := config.LoadTokens(cfg.TokensFile)
	if err != nil {
		return err
	}
	broker.Version = version
	b := broker.New(cfg, log)
	if err := b.LoadState(); err != nil {
		return err
	}
	if err := b.StartListeners(ctx); err != nil {
		return err
	}
	go b.Run(ctx)

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           b.Handler(tokens),
		ReadHeaderTimeout: 10 * time.Second,
		WriteTimeout:      90 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	go func() {
		<-ctx.Done()
		sctx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = srv.Shutdown(sctx)
	}()
	log.Info("broker listening", "addr", cfg.Listen, "tls", cfg.TLS != nil, "orgs", len(cfg.Orgs), "pools", len(cfg.Pools), "version", version)
	if cfg.TLS != nil {
		err = srv.ListenAndServeTLS(cfg.TLS.CertFile, cfg.TLS.KeyFile)
	} else {
		log.Warn("lease API without TLS: JIT configs travel in clear text")
		err = srv.ListenAndServe()
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

type clientFlags struct {
	broker, tokenFile, caFile *string
}

func addClientFlags(fs *flag.FlagSet) clientFlags {
	return clientFlags{
		broker:    fs.String("broker", os.Getenv("SRP_BROKER"), "broker URL (env SRP_BROKER)"),
		tokenFile: fs.String("token-file", envOr("SRP_TOKEN_FILE", "/etc/shared-runner-pool/slot.token"), "slot token file"),
		caFile:    fs.String("ca-file", os.Getenv("SRP_CA_FILE"), "CA bundle for the broker certificate"),
	}
}

func (f clientFlags) client(log *slog.Logger) (*slot.Client, error) {
	if *f.broker == "" {
		return nil, errors.New("-broker is required")
	}
	return slot.NewClient(*f.broker, *f.tokenFile, *f.caFile, log)
}

func runLease(ctx context.Context, log *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("lease", flag.ExitOnError)
	cf := addClientFlags(fs)
	pool := fs.String("pool", "", "pool name (required)")
	slotName := fs.String("slot", "", "slot name, e.g. host_generic_01 (required)")
	envFile := fs.String("env-file", "", "write the lease as a docker env-file instead of JSON on stdout")
	timeout := fs.Duration("timeout", 0, "give up after this long (0 = wait forever)")
	_ = fs.Parse(args)
	if *pool == "" || *slotName == "" {
		return errors.New("-pool and -slot are required")
	}
	c, err := cf.client(log)
	if err != nil {
		return err
	}
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}
	lr, err := c.Lease(ctx, *pool, *slotName)
	if err != nil {
		return err
	}
	log.Info("lease granted", "lease", lr.LeaseID, "org", lr.Org, "runner", lr.RunnerName)
	if *envFile != "" {
		if err := slot.WriteEnvFile(*envFile, lr); err != nil {
			// we cannot run it: give the lease back
			_ = c.Release(context.WithoutCancel(ctx), lr.LeaseID, "env-file write failed")
			return err
		}
		return nil
	}
	return json.NewEncoder(os.Stdout).Encode(lr)
}

func runRelease(ctx context.Context, log *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("release", flag.ExitOnError)
	cf := addClientFlags(fs)
	lease := fs.String("lease", os.Getenv("SRP_LEASE_ID"), "lease ID (env SRP_LEASE_ID)")
	reason := fs.String("reason", "runner exited", "reason, for the broker log")
	_ = fs.Parse(args)
	if *lease == "" {
		return errors.New("-lease is required")
	}
	c, err := cf.client(log)
	if err != nil {
		return err
	}
	return c.Release(ctx, *lease, *reason)
}

func runStatus(ctx context.Context, log *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	cf := addClientFlags(fs)
	_ = fs.Parse(args)
	c, err := cf.client(log)
	if err != nil {
		return err
	}
	raw, err := c.Status(ctx)
	if err != nil {
		return err
	}
	_, err = os.Stdout.Write(raw)
	return err
}

func runHashToken() error {
	line, err := bufio.NewReader(os.Stdin).ReadString('\n')
	if err != nil && line == "" {
		return errors.New("token expected on stdin")
	}
	sum := sha256.Sum256([]byte(strings.TrimSpace(line)))
	fmt.Println(hex.EncodeToString(sum[:]))
	return nil
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
