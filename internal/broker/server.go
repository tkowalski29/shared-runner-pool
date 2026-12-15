package broker

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/tkowalski29/shared-runner-pool/internal/api"
	"github.com/tkowalski29/shared-runner-pool/internal/config"
)

const maxWait = 60 * time.Second

var slotRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,47}$`)

// Handler returns the HTTP API. Every /v1 endpoint requires a slot token.
func (b *Broker) Handler(tokens []config.Token) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok\n"))
	})
	auth := func(h func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			name, ok := authenticate(r, tokens)
			if !ok {
				httpError(w, http.StatusUnauthorized, "unauthorized")
				return
			}
			h(w, r, name)
		}
	}
	mux.HandleFunc("POST /v1/lease", auth(b.handleLease))
	mux.HandleFunc("POST /v1/leases/{id}/release", auth(b.handleRelease))
	mux.HandleFunc("GET /v1/status", auth(func(w http.ResponseWriter, _ *http.Request, _ string) {
		writeJSON(w, http.StatusOK, b.Status())
	}))
	return mux
}

func authenticate(r *http.Request, tokens []config.Token) (string, bool) {
	h := r.Header.Get("Authorization")
	tok, ok := strings.CutPrefix(h, "Bearer ")
	if !ok || tok == "" {
		return "", false
	}
	sum := sha256.Sum256([]byte(tok))
	name, found := "", 0
	for _, t := range tokens {
		if subtle.ConstantTimeCompare(sum[:], t.Hash[:]) == 1 {
			name, found = t.Name, 1
		}
	}
	return name, found == 1
}

func (b *Broker) handleLease(w http.ResponseWriter, r *http.Request, owner string) {
	var req api.LeaseRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if !slotRe.MatchString(req.Slot) {
		httpError(w, http.StatusBadRequest, "invalid slot name")
		return
	}
	wait := time.Duration(req.WaitSeconds) * time.Second
	if wait <= 0 || wait > maxWait {
		wait = maxWait
	}
	l, jit, err := b.Lease(r.Context(), req.Pool, req.Slot, owner, wait)
	switch {
	case errors.Is(err, ErrNoWork):
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, ErrUnknownPool):
		httpError(w, http.StatusNotFound, "unknown pool")
	case errors.Is(err, ErrSubPool):
		httpError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, context.Canceled):
		// client gone; nothing to write
	case err != nil:
		httpError(w, http.StatusBadGateway, err.Error())
	default:
		writeJSON(w, http.StatusOK, api.LeaseResponse{
			LeaseID:    l.ID,
			Org:        l.Org,
			Pool:       l.Pool,
			RunnerName: l.RunnerName,
			JITConfig:  jit,
		})
	}
}

func (b *Broker) handleRelease(w http.ResponseWriter, r *http.Request, owner string) {
	var req api.ReleaseRequest
	_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req)
	id := r.PathValue("id")
	b.mu.Lock()
	l, ok := b.leases[id]
	allowed := !ok || l.SlotOwner == owner
	b.mu.Unlock()
	if !allowed {
		httpError(w, http.StatusForbidden, "lease belongs to another slot owner")
		return
	}
	b.Release(r.Context(), id, req.Reason)
	w.WriteHeader(http.StatusNoContent)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func httpError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
