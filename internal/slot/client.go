// Package slot is the client used on runner hosts to obtain leases.
package slot

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tkowalski29/shared-runner-pool/internal/api"
)

// Client talks to the broker API.
type Client struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
	Log     *slog.Logger
}

// NewClient builds a client; caFile (optional) is a PEM bundle for the broker.
func NewClient(baseURL, tokenFile, caFile string, log *slog.Logger) (*Client, error) {
	tok, err := os.ReadFile(tokenFile)
	if err != nil {
		return nil, fmt.Errorf("read token: %w", err)
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("read CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("no certificates in CA file")
		}
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		Token:   strings.TrimSpace(string(tok)),
		HTTP:    &http.Client{Transport: tr, Timeout: 90 * time.Second},
		Log:     log,
	}, nil
}

func (c *Client) do(ctx context.Context, method, path string, body any) (*http.Response, error) {
	var rd io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, rd)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return c.HTTP.Do(req)
}

func apiError(resp *http.Response) error {
	var e struct {
		Error string `json:"error"`
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if json.Unmarshal(raw, &e) == nil && e.Error != "" {
		return fmt.Errorf("broker: %s (%d)", e.Error, resp.StatusCode)
	}
	return fmt.Errorf("broker: HTTP %d", resp.StatusCode)
}

// errPermanent marks errors that retrying cannot fix.
type errPermanent struct{ error }

// Lease waits until the broker grants a lease (or ctx is done).
func (c *Client) Lease(ctx context.Context, pool, slot string) (*api.LeaseResponse, error) {
	backoff := 5 * time.Second
	for {
		lr, err := c.leaseOnce(ctx, pool, slot)
		if lr != nil {
			return lr, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var perm errPermanent
		if errors.As(err, &perm) {
			return nil, perm.error
		}
		if err == nil { // no work yet, poll again
			backoff = 5 * time.Second
			continue
		}
		c.Log.Warn("lease request failed, retrying", "err", err, "in", backoff)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, time.Minute)
	}
}

func (c *Client) leaseOnce(ctx context.Context, pool, slot string) (*api.LeaseResponse, error) {
	resp, err := c.do(ctx, http.MethodPost, "/v1/lease", api.LeaseRequest{Pool: pool, Slot: slot, WaitSeconds: 50})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNoContent:
		return nil, nil
	case http.StatusOK:
		var lr api.LeaseResponse
		if err := json.NewDecoder(resp.Body).Decode(&lr); err != nil {
			return nil, err
		}
		if lr.LeaseID == "" || lr.JITConfig == "" {
			return nil, errors.New("broker returned an incomplete lease")
		}
		return &lr, nil
	case http.StatusUnauthorized, http.StatusNotFound, http.StatusBadRequest:
		return nil, errPermanent{apiError(resp)}
	default:
		return nil, apiError(resp)
	}
}

// Release tells the broker the runner of the lease has exited.
func (c *Client) Release(ctx context.Context, leaseID, reason string) error {
	resp, err := c.do(ctx, http.MethodPost, "/v1/leases/"+leaseID+"/release", api.ReleaseRequest{Reason: reason})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return apiError(resp)
	}
	return nil
}

// Status returns the raw status JSON.
func (c *Client) Status(ctx context.Context) ([]byte, error) {
	resp, err := c.do(ctx, http.MethodGet, "/v1/status", nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, apiError(resp)
	}
	return io.ReadAll(resp.Body)
}

// WriteEnvFile writes the lease as a docker --env-file (mode 0600, atomic).
func WriteEnvFile(path string, lr *api.LeaseResponse) error {
	var b strings.Builder
	fmt.Fprintf(&b, "SRP_LEASE_ID=%s\n", lr.LeaseID)
	fmt.Fprintf(&b, "SRP_ORG=%s\n", lr.Org)
	fmt.Fprintf(&b, "SRP_POOL=%s\n", lr.Pool)
	fmt.Fprintf(&b, "SRP_RUNNER_NAME=%s\n", lr.RunnerName)
	fmt.Fprintf(&b, "ACTIONS_RUNNER_INPUT_JITCONFIG=%s\n", lr.JITConfig)
	tmp, err := os.CreateTemp(filepath.Dir(path), ".lease-*")
	if err != nil {
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if _, err := tmp.WriteString(b.String()); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), path)
}
