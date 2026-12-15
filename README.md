# shared-runner-pool

One pool of self-hosted GitHub Actions runners shared by many GitHub
organizations, with per-organization priorities. No GitHub Enterprise required.

GitHub ties a self-hosted runner to a single organization (sharing across
organizations needs an Enterprise account). This project gets around that by
registering runners **just in time**: a slot is not bound to any organization
until a job is waiting, and then it runs exactly one job for that organization.

## How it works

```
   org A        org B        org C           (one GitHub App installed in each)
     │            │            │
     │  runner scale set per (org, pool), long-poll — no inbound webhooks
     ▼            ▼            ▼
 ┌──────────────────────────────────────────────┐
 │ srp broker                                   │
 │  • acquires every job offered to its sets    │
 │  • demand per org = assigned jobs − runners  │
 │  • free slot → org picked by priority        │
 │  • generates a JIT runner config for that org│
 └──────────────────────────────────────────────┘
     ▲ lease (long-poll, bearer token, TLS)
     │
 ┌───────┐ ┌───────┐ ┌───────┐
 │ slot  │ │ slot  │ │ slot  │ …  any host: `srp lease` → ephemeral runner → `srp release`
 └───────┘ └───────┘ └───────┘
```

1. For every organization and every pool the broker creates (or reuses) a
   [runner scale set](https://github.com/actions/scaleset) and listens on it.
   Workflows target it with `runs-on: <scale_set_name>`.
2. Jobs offered to a scale set are acquired immediately — they now wait in
   this pool's queue.
3. Slots long-poll `srp lease`. When a slot is free, the scheduler picks the
   organization, the broker generates a JIT runner config for that
   organization's scale set and hands it to the slot.
4. The slot starts an ephemeral runner with it. The runner takes one job and
   exits; the slot calls `srp release` and asks for the next lease.

### Scheduling

When a slot frees up it goes to the organization that has queued jobs, has not
reached its `max`, and ranks highest by:

1. running fewer runners than its `min_reserved` (per pool),
2. effective priority = `priority` + `aging_per_minute` × minutes its oldest
   job has waited (`aging_per_minute: 0` = strict priority),
3. the oldest waiting job,
4. name.

Running jobs are **never interrupted**; priority only decides who gets the next
free slot.

### Sub-pools: capping one kind of job without reserving slots

A pool with `slots_of: <pool>` has no slots of its own. Its scale set (e.g.
`srp-e2e`) gets jobs like any other, but they run on free slots of the parent
pool, competing with the parent's jobs by the same rules. `max` on the
sub-pool caps how many of them run at once across all organizations; when the
cap is reached the remaining slots keep serving everything else. Slots always
ask for the parent pool.

```yaml
pools:
  - {name: generic, scale_set_name: srp-generic, work_folder: /work}
  - {name: e2e,     scale_set_name: srp-e2e,     slots_of: generic, max: 3}
```

A leased runner that has not received a job within `idle_timeout` is revoked
(deregistered) if its organization no longer has queued jobs (e.g. the run was
cancelled).

## Setup

### GitHub App

Create a GitHub App (no webhook needed) with the organization permission
**Self-hosted runners: Read and write** and install it in every organization.
Note its client ID, download a private key, and note each installation ID.
Organizations may also use their own Apps (`github_app` per org) — e.g. the
Apps you already use to register self-hosted runners.

If you use a runner group other than `default`, create it in each
organization first and allow the repositories that may use the pool.

### Broker

Binaries for Linux (amd64, arm64) with `SHA256SUMS` are attached to every
[release](https://github.com/tkowalski29/shared-runner-pool/releases), or:

```sh
go install github.com/tkowalski29/shared-runner-pool/cmd/srp@latest
srp broker -config /etc/shared-runner-pool/broker.yaml
```

See [`examples/broker.yaml`](examples/broker.yaml) and
[`examples/systemd/srp-broker.service`](examples/systemd/srp-broker.service).
Run **one** broker. A second copy pointed at the same organizations cannot
open the scale set sessions (GitHub allows one per scale set) and keeps
retrying — so it can serve as a warm standby.

Slot tokens:

```sh
openssl rand -hex 32 > slot.token          # copy to the slot host
srp hash-token < slot.token                # add "<host-name> <hash>" to tokens_file
```

### Slots

A slot is anything that can run `srp lease`, start a runner with the returned
JIT config, and call `srp release` when it exits.
[`examples/slot.sh`](examples/slot.sh) does it with Docker and the official
runner image; [`examples/systemd/srp-slot@.service`](examples/systemd/srp-slot@.service)
runs one slot per instance (`systemctl enable --now srp-slot@generic-01`).

`srp lease -env-file F` writes:

```
SRP_LEASE_ID=…
SRP_ORG=…                          # use it for per-organization caches
SRP_POOL=…
SRP_RUNNER_NAME=…
ACTIONS_RUNNER_INPUT_JITCONFIG=…   # read by the runner's run.sh
```

### Workflows

```yaml
jobs:
  test:
    runs-on: srp-generic
```

## API

All `/v1` endpoints require `Authorization: Bearer <slot token>`.

| Method | Path | |
|---|---|---|
| `POST` | `/v1/lease` | `{"pool","slot","wait_seconds"}` → `200` lease, `204` nothing to do yet |
| `POST` | `/v1/leases/{id}/release` | runner exited; idempotent |
| `GET`  | `/v1/status` | demand per org/pool, waiting slots, active leases |
| `GET`  | `/healthz` | liveness, no auth |

## Security notes

- Jobs of different organizations run on the same hosts. Use a fresh container
  (and a fresh Docker daemon if jobs use Docker) per job and keep caches per
  organization (`SRP_ORG`).
- A JIT config is a single-use credential for one runner; serve the API over
  TLS and keep the env-file `0600` (as `srp lease` does).
- Do not put runners that hold deployment credentials into a shared pool.

## License

MIT

## Status

Early. Built on [`actions/scaleset`](https://github.com/actions/scaleset),
which is in public preview.
