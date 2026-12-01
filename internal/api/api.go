// Package api holds the wire types of the broker HTTP API.
package api

// LeaseRequest is the body of POST /v1/lease.
type LeaseRequest struct {
	Pool        string `json:"pool"`
	Slot        string `json:"slot"`
	WaitSeconds int    `json:"wait_seconds"`
}

// LeaseResponse is returned when a lease is granted.
type LeaseResponse struct {
	LeaseID    string `json:"lease_id"`
	Org        string `json:"org"`
	Pool       string `json:"pool"`
	RunnerName string `json:"runner_name"`
	JITConfig  string `json:"jit_config"`
}

// ReleaseRequest is the body of POST /v1/leases/{id}/release.
type ReleaseRequest struct {
	Reason string `json:"reason"`
}
