# LedgerLake on k3s

**Nothing here has been applied to a cluster.** There is no k3s cluster and
no Kubernetes cluster of any kind in the environment this was written and
tested in. Every manifest below was checked by parsing it as YAML and by
reading it against the real source (env var names, ports, routes) — never
by `kubectl apply`-ing it against a live API server. See
[Verification](#verification) for exactly what was and was not checked, and
`.superpowers/sdd/2026-07-23-blockchain-ledgerlake/task-16-report.md` for
the full account.

Treat this as a starting point an operator finishes, not a deploy that has
ever run.

## What exists

| File | What it is |
|---|---|
| `namespace.yaml` | The `ledgerlake` Namespace everything else lives in |
| `migrate-job.yaml` | A one-shot `batch/v1` Job that applies `migrations/*.up.sql` |
| `ingestor.yaml` | `cmd/indexer` — `Deployment`, `replicas: 1`, no Service (see below) |
| `api.yaml` | `cmd/api` — `Deployment` + `Service` (`ClusterIP`, port 8080) |

Not here: a Postgres manifest, a Secret, a committed image. Why, in each case, is below.

## The single-writer constraint

`cmd/indexer` is the only process in this whole system that writes
`swap_events`, `blocks` and `commit_log`. There is no multi-writer conflict
detection on the commit log — see the project README's "Concurrency
control" section — because there is exactly one writer to conflict.
`ingestor.yaml` sets `replicas: 1` and `strategy: Recreate` for exactly this
reason, with the full reasoning in a comment on that Deployment. **Do not
raise `ingestor.yaml`'s replica count.** It will not add throughput — there
is one WebSocket subscription, one chain to follow — and it will corrupt
the versioned dataset by racing two processes' reorg detection and
commit-log writes against the same rows. If you need more read capacity,
scale `api.yaml` instead; it is read-only (aside from view-rollout state,
written through a compare-and-swap that is safe under concurrent callers)
and has no such constraint.

## Postgres: bring your own, this doesn't include one

These manifests require an existing, reachable Postgres and take its DSN
via `DATABASE_URL` — there is no `postgres.yaml`, no `StatefulSet`, no PVC.

This mirrors a boundary the project already drew in `docker-compose.yml`:
infrastructure is separate from the application, and the
application only ever speaks to Postgres over a connection string, never by
assuming it can also manage that database's lifecycle. A `StatefulSet` +
PVC is a real, defensible alternative — Kubernetes-native, no external
dependency — but it drags in its own unresolved questions this task did not
have a way to answer honestly (storage class on the target cluster, backup
story, whether Oracle-free-tier-class nodes have room for both Postgres and
two Go processes on the same tiny instance). Requiring an external DSN
punts every one of those to the operator, who actually knows the answer for
their cluster, instead of this repo guessing.

In practice, on the Oracle-free-tier-class single-node setup this was
sketched against: run Postgres directly on the host (as `docker-compose.yml`
already does for local dev) and point `DATABASE_URL` at
`postgres://…@host.k3s.internal:5432/…` or your node's actual reachable
address — k3s does not need Postgres to be *in* the cluster for these
manifests to work, only *reachable from* it.

## Deploy order

None of this has been run. This is the order the manifests were written to
require, reasoned from what each one depends on — not something exercised
end to end.

```bash
# 1. Build and push the image (see the repo-root Dockerfile). Replace
#    <user> with a real ghcr.io namespace you can push to.
docker build -t ghcr.io/<user>/miniedge-blockchain:latest .
docker push ghcr.io/<user>/miniedge-blockchain:latest

# 2. Point ingestor.yaml and api.yaml at that image (both currently say
#    ghcr.io/<user>/miniedge-blockchain:latest literally).

# 3. Create the namespace.
k3s kubectl apply -f deploy/k3s/namespace.yaml

# 4. Create the Secret. Never commit this. DATABASE_URL, BASE_WS_URL and
#    BASE_HTTP_URL are credentials -- an RPC provider key and a database
#    password -- exactly the kind of thing this project's own .env is
#    told never to be read or copied from (see this task's report).
k3s kubectl create secret generic ledgerlake-db \
  --namespace ledgerlake \
  --from-literal=database-url='postgres://USER:PASSWORD@HOST:5432/DBNAME?sslmode=disable' \
  --from-literal=base-ws-url='wss://base-mainnet.g.alchemy.com/v2/YOUR_KEY' \
  --from-literal=base-http-url='https://base-mainnet.g.alchemy.com/v2/YOUR_KEY'

# 5. Create the migrations ConfigMap, generated live from the repo's own
#    migrations/ directory -- never hand-copied into a YAML file, so it
#    cannot drift from the real migration files (see migrate-job.yaml's
#    comment).
k3s kubectl create configmap ledgerlake-migrations \
  --namespace ledgerlake \
  --from-file=migrations

# 6. Run migrations and wait for the Job to complete. Both binaries call
#    store.VerifySchema at startup and refuse to run against a database
#    missing a migration -- see the next section.
k3s kubectl apply -f deploy/k3s/migrate-job.yaml
k3s kubectl wait --for=condition=complete job/ledgerlake-migrate \
  --namespace ledgerlake --timeout=120s

# 7. Now the application.
k3s kubectl apply -f deploy/k3s/ingestor.yaml
k3s kubectl apply -f deploy/k3s/api.yaml
```

## Migrations gate startup

Both `cmd/indexer` and `cmd/api` call `store.VerifySchema` at boot and
refuse to start against a database missing any of `migrations/001` through
`004` (`cmd/api` additionally needs `004` for its `/views` routes — see
`internal/store/schema.go`). A pod started before migrations are applied
does not fail silently: it crash-loops, and the log line names the specific
missing migration and the exact `psql` command to fix it, e.g.:

```
store: database schema is missing a required migration: this build needs
commit_log.operation to accept 'restore', which migration
003_commit_log_restore.up.sql provides. Apply the pending migrations in
order: psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrations/003_commit_log_restore.up.sql
```

`migrate-job.yaml` handles this with a `batch/v1` Job (not an init container
on `ingestor.yaml`/`api.yaml`) using the `postgres:16` image for `psql` —
the application image is deliberately distroless (see the repo-root
`Dockerfile`) and has no shell to run migrations from. Every migration file
already guards its own idempotence (`CREATE TABLE IF NOT EXISTS`, or a
transactional drop/add pair, each followed by a postcondition check — see
`scripts/migrate.sh`'s header comment), so re-running this Job after adding
a new migration is safe; it applies only what is not already there.

## Probes

`cmd/api`'s `livenessProbe`/`readinessProbe` hit `GET /health`, which exists
specifically as a liveness probe (see `internal/api/server.go`'s `Health`
doc comment) and deliberately never touches the database.

`cmd/indexer` gets **no liveness or readiness probe**, on purpose. Its only
HTTP surface is a bare `/metrics` listener (`METRICS_ADDR`, default
`:9100`) — there is no `/health` route to point a probe at. Wiring a
liveness probe to `/metrics` would look reasonable and would be wrong:
`cmd/indexer/main.go`'s own comment is explicit that a `METRICS_ADDR` bind
failure must never be allowed to stop ingestion — "instrumentation never
gains the power to stop the indexer." A liveness probe against `/metrics`
would hand exactly that power to kubelet instead, restarting a perfectly
healthy, still-ingesting indexer purely because its metrics listener failed
to bind. What already protects this workload without that risk: the binary
calls `os.Exit(1)` on every failure that should actually stop it (bad
config, an unreachable database, a halted pipeline), and Kubernetes already
restarts a container on a nonzero exit — no probe required for that.

## Nothing in-cluster can scrape the indexer yet

`ingestor.yaml` declares `containerPort: 9100` and there is deliberately no
`Service` in front of it — a metrics port is not traffic anyone routes to.
The consequence has to be said out loud, because `containerPort` alone reads
like it finished the job: **a cluster-side Prometheus has no way to find that
endpoint.** `containerPort` is documentation, not a network object; it
creates no DNS name and no stable address. Kubernetes service discovery in
Prometheus finds targets through Endpoints, and a `Deployment` with no
`Service` produces none.

The two ways to close that, neither of which is in this directory:

- A **headless `Service`** (`clusterIP: None`) selecting the ingestor pod and
  naming port 9100. That is enough for `kubernetes_sd_config` with
  `role: endpoints` to discover the pod, and it is the option that needs no
  operator beyond Prometheus itself.
- A **`PodMonitor`** (or `ServiceMonitor`, alongside the headless Service) if
  the cluster runs the Prometheus Operator, which is the more idiomatic
  choice where the CRDs already exist.

Neither is committed here for the same reason nothing else in this directory
is applied: there is no cluster to try it against, and shipping a manifest
whose selector has never matched a running pod would be exactly the "looks
like it works" gap the rest of this README is careful to avoid. The local
story is different and does work — `prometheus.yml` at the repo root scrapes
`host.docker.internal:9100` directly, because both binaries run on the host
there and no discovery is involved.

## Secrets

`DATABASE_URL`, `BASE_WS_URL`, `BASE_HTTP_URL` are credentials and are never
written into a committed manifest. `ingestor.yaml`/`api.yaml` reference them
via `secretKeyRef` against a Secret named `ledgerlake-db`, which an operator
creates with the `kubectl create secret generic` command above. This
repo's own `.env` holds live credentials for local development — it was not
read or copied from while writing any file in this task.

## Teardown

```bash
k3s kubectl delete namespace ledgerlake
```

Deletes every resource above, including the Secret and the migrations
ConfigMap. Postgres itself is untouched — it is not part of this namespace
(see [Postgres](#postgres-bring-your-own-this-doesnt-include-one)).

## Verification

What was actually checked, and what was not:

- **`docker build`** of the repo-root `Dockerfile` succeeded — both
  binaries compiled and the resulting distroless image ran, each binary
  failing exactly as expected (`"DATABASE_URL is required"`, exit 1) with
  no `DATABASE_URL` set. Full output and commands in this task's report.
- **YAML structure**: every file under `deploy/k3s/` was parsed with
  PyYAML and checked for the expected `apiVersion`/`kind`/`metadata.name`
  on every document — all four files parse cleanly, `api.yaml` correctly
  yields two documents (`Deployment` + `Service`).
- **`kubectl --dry-run=client`**: attempted, and it does not work in this
  environment. `kubectl` (the copy bundled with Docker Desktop) is
  installed, but even `--dry-run=client --validate=false` still needs a
  live API server to discover resource types (`Deployment` → `apps/v1`,
  etc.) and fails with a connection error against `localhost:8080` — there
  is no cluster to discover against, client-side or not. This was not
  worked around by enabling Docker Desktop's built-in Kubernetes: doing so
  was judged out of scope for this task and risked disrupting other
  services already running on this Docker daemon.
- **Env vars, ports, and paths**: cross-checked against the real call
  sites, not the original task brief (which named neither `POOL_ADDRESS`
  nor the two-binary split, and assumed an image that doesn't exist) —
  `cmd/indexer/main.go`, `cmd/api/main.go`, `.env.example`,
  `internal/api/server.go` (`GET /health`), `internal/metrics/metrics.go`
  (`cmd/indexer`'s bare `/metrics` listener), and `internal/store/schema.go`
  (`VerifySchema`, migrations 001–004).
- **Not checked, and cannot be from here**: whether these manifests
  actually apply cleanly to a real k3s API server, whether the Job
  completes against a real Postgres, whether the Deployments reach Ready,
  whether an image built and pushed to a real `ghcr.io` namespace pulls
  successfully on a real node. None of that has a stand-in that would be
  honest to claim passed.
