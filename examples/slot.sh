#!/usr/bin/env bash
# One slot = one ephemeral runner at a time. Run it under a supervisor that
# restarts it (e.g. the systemd unit next to this file): every iteration waits
# for a lease, runs exactly one job for the leased organization and exits.
#
# Required env: SRP_BROKER, SLOT (unique name), POOL (or SLOT_INSTANCE
# "<pool>-<n>" from the systemd unit). Optional env: SRP_TOKEN_FILE, SRP_CA_FILE, RUNNER_IMAGE, CACHE_ROOT.
set -euo pipefail

SLOT_INSTANCE="${SLOT_INSTANCE:-}"
POOL="${POOL:-${SLOT_INSTANCE%%-*}}"
: "${SRP_BROKER:?}" "${SLOT:?}" "${POOL:?}"
# Pin an exact runner version in production.
RUNNER_IMAGE="${RUNNER_IMAGE:-ghcr.io/actions/actions-runner:latest}"
CACHE_ROOT="${CACHE_ROOT:-/srv/cache}"
RUN_DIR="/run/shared-runner-pool/${SLOT}"
ENV_FILE="${RUN_DIR}/lease.env"

install -d -m 0700 "${RUN_DIR}"
docker rm -f "${SLOT}" >/dev/null 2>&1 || true   # leftover from a crash

# Blocks until the broker hands this slot to an organization.
srp lease -pool "${POOL}" -slot "${SLOT}" -env-file "${ENV_FILE}"

LEASE_ID="$(sed -n 's/^SRP_LEASE_ID=//p' "${ENV_FILE}")"
ORG="$(sed -n 's/^SRP_ORG=//p' "${ENV_FILE}")"
cleanup() {
	rm -f "${ENV_FILE}"
	srp release -lease "${LEASE_ID}" -reason "${1:-runner exited}" || true
}
trap 'cleanup "slot interrupted"' INT TERM
trap 'cleanup' EXIT

# Per-organization cache: jobs of one organization never see another's cache.
install -d -m 0755 "${CACHE_ROOT}/${ORG}"

# The JIT config registers the runner in ORG for exactly one job; the runner
# exits after that job (or when the broker revokes an idle runner).
docker run --rm --name "${SLOT}" \
	--env-file "${ENV_FILE}" \
	-v "${CACHE_ROOT}/${ORG}:/cache" \
	"${RUNNER_IMAGE}" /home/runner/run.sh
