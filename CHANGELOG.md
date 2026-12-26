# Changelog

All notable changes to Conveyor are documented here. The format is based on [Keep a Changelog](https://keepachangelog.com/), and the project aims to follow [Semantic Versioning](https://semver.org/).

## [v0.6.0] - 2026-12-26

### Large Payloads

- [Raise the payload cap to 1 GiB](https://github.com/conveyorq/conveyor/commit/426f1ce) with `broker.max_payload_bytes` (env `CONVEYOR_BROKER__MAX_PAYLOAD_BYTES`, Helm `broker.maxPayloadBytes`). The default stays 1 MiB, so nothing changes until you raise it.
- [Payloads over 1 MiB are streamed end to end](https://github.com/conveyorq/conveyor/commit/426f1ce). They are uploaded, stored, and delivered in chunks, so no server node, cluster hop, or worker holds one whole. Payloads up to 1 MiB still travel inline with the task.
- [`Enqueue` streams a large payload on its own](https://github.com/conveyorq/conveyor/commit/426f1ce) in the Go, TypeScript, and Python SDKs. To enqueue a file or stream without loading it, use `conveyor.Stream` (Go) or `stream` (TypeScript and Python).
- [Streaming handlers read a payload as it arrives](https://github.com/conveyorq/conveyor/commit/426f1ce). Every other handler receives it reassembled, exactly like a small one.
- [An upload commits only once it is complete](https://github.com/conveyorq/conveyor/commit/426f1ce), so an interrupted or truncated upload stores nothing. Delivery is flow-controlled per task, so a slow streaming handler holds back only its own payload.
- [End-to-end encryption seals streamed payloads one chunk at a time](https://github.com/conveyorq/conveyor/commit/426f1ce), byte-compatible across the three SDKs.
- [The dashboard shows a payload's size and offers a download for a chunked one](https://github.com/conveyorq/conveyor/commit/426f1ce). `conveyor broker info` and the dashboard's Broker view report the effective cap as `max_payload_bytes`.
- Plain HTTP producers keep the 1 MiB limit, because the chunked upload is a streaming call that needs an SDK. See [large payloads](docs/usage.md#large-payloads).

### Server

- [A slow database no longer stalls a node](https://github.com/conveyorq/conveyor/commit/426f1ce). Gateways, the scheduler, the reaper, the group sweeper, the dependency resolver, and the webhook manager waited on the database inside their message handling, and the stream gateway waited on the worker's connection. That work shares one small pool with everything else on the node, so a degraded database could stall dispatch node-wide. It now runs alongside, with the results applied in order. The rule is documented in [architecture](docs/architecture.md).
- [A closed gateway no longer receives work](https://github.com/conveyorq/conveyor/commit/8a12fea). When a worker session closed, or a webhook registration was paused or deleted, its queues kept counting the gateway until a delivery to it failed, so one more task could be leased to a gateway that no longer existed. The gateway now leaves its queues as it shuts down.
- [The in-memory broker reports a task's current due time](https://github.com/conveyorq/conveyor/commit/8a12fea) after a retry, run-now, or reschedule moves it. It used to report the original one.

### Dashboard

- [An action's error can be dismissed](https://github.com/conveyorq/conveyor/commit/8a12fea) instead of lingering.
- [A confirm step names its action](https://github.com/conveyorq/conveyor/commit/8a12fea), "Confirm cancel" and "Back", rather than pairing "Confirm" with a second "Cancel".
- [A validation error reads as written](https://github.com/conveyorq/conveyor/commit/8a12fea) instead of carrying an `unknown` code.
- [The Tasks view keeps its queue and state filters](https://github.com/conveyorq/conveyor/commit/8a12fea) when you switch views and back.
- [Charts label their axes with round values and sample times](https://github.com/conveyorq/conveyor/commit/8a12fea).
- [Cron schedules are labeled UTC, and next runs local time](https://github.com/conveyorq/conveyor/commit/8a12fea).
- [The rate-limit burst field no longer appends what you type to a hidden default](https://github.com/conveyorq/conveyor/commit/8a12fea).

### Added APIs

- [`conveyor.Stream`](https://pkg.go.dev/github.com/conveyorq/conveyor/sdks/go#Stream)
- [`Mux.HandleStreamFunc`](https://pkg.go.dev/github.com/conveyorq/conveyor/sdks/go#Mux.HandleStreamFunc)
- `stream` and `Mux.handleStream` in the TypeScript SDK
- `stream` and `Mux.handle_stream` in the Python SDK
- `TaskService.EnqueueStream` and `PayloadCommit`
- `AdminService.GetTaskPayload`
- `Hello.payload_streaming`, `Welcome.payload_chunk_window`, `PayloadChunk`, and `PayloadAck`
- `payload_chunked` and `payload_size` on `TaskEnvelope` and `TaskInfo`, and `payload_chunks` on `TaskEnvelope`

The wire protocol additions are described in the [protocol spec](docs/protocol.md).

### Security

- Upgrade `pgx` from 5.11.0 to 5.14.0. Upgrade if your `broker.dsn` relies on `require_auth` or `channel_binding=require` without `sslmode=verify-full`: v0.5.0 could accept an impersonating server that skips authentication ([GHSA-95fj-3fxw-g62g](https://github.com/jackc/pgx/security/advisories/GHSA-95fj-3fxw-g62g)).
- The same upgrade fixes [a panic on malformed server responses](https://github.com/jackc/pgx/security/advisories/GHSA-w9rp-vfrh-q8vv) and [an SQL injection in simple-protocol batches](https://github.com/jackc/pgx/security/advisories/GHSA-j38q-h3ph-jjpq). Conveyor does not send batches.

### Compatibility Notes

- [Postgres deployments apply migration `0013` on startup](https://github.com/conveyorq/conveyor/commit/426f1ce). No manual step is needed.
- [Existing workers need no change](https://github.com/conveyorq/conveyor/commit/426f1ce). A worker that does not set `Hello.payload_streaming` receives chunked payloads reassembled inline.
- [`UpsertCron` rejects a payload above 1 MiB](https://github.com/conveyorq/conveyor/commit/426f1ce), or above the payload cap when that is lower, with `invalid_argument`. Cron payloads stay inline and were not size-checked before.
- [The Python client accepts responses up to 64 MiB](https://github.com/conveyorq/conveyor/commit/426f1ce), up from gRPC's 4 MiB default, matching the worker.
- [The Python SDK needs Python 3.10](https://github.com/conveyorq/conveyor/commit/8d8be03), up from 3.9. It now requires `protobuf>=7.37.1` and `grpcio>=1.86`, which no longer support Python 3.9.
- [`cluster.kubernetes.remoting_port_name` and `cluster.kubernetes.peers_port_name` are ignored](https://github.com/conveyorq/conveyor/commit/18bca51). Kubernetes discovery reads only `discovery_port_name`, and nodes learn each other's remoting and peers ports once they join. Existing configuration files still load, the matching `server.KubernetesConfig` fields remain so Go code that sets them still compiles, and the Helm chart no longer renders the two keys.

### Internal Changes

These changes do not affect how Conveyor is used.

- Go: GoAkt v4.5.6 to v4.6.9, Connect v1.21.0 to v1.21.1, OpenTelemetry v1.46.0 to v1.48.0 with the Prometheus exporter v0.68.0 to v0.70.0, `prometheus/client_golang` v1.24.1 to v1.25.0, `koanf` v2.3.6 to v2.4.1, and the Kubernetes client modules at v0.38.0.
- TypeScript SDK and dashboard: `@bufbuild/protobuf` and `protoc-gen-es` ^2.15.0 to ^2.17.0 (stubs regenerated), Connect ^2.2.0 to ^2.4.2, Vite ^8.3.0 to ^8.4.6, Vitest ^5.0.0 to ^5.1.2, and jsdom ^30.0.1 to ^31.3.0.
- Python SDK: stubs regenerated with the protobuf 37.1 and grpc 1.86.1 plugins, so the generated code refuses to load on an older `protobuf`.
- Documentation site: mermaid ^11.17.2 to ^13.0.0.
- Toolchain: golangci-lint v2.13.2 to v2.16.0, buf v1.73.0 to v1.76.0, and pnpm 12.31.0 as the `packageManager` pin for every pnpm project.

## [v0.5.0] - 2026-09-21

This release makes Conveyor installable with `go install`, adds scoped API tokens, JSON output and batch actions to the CLI, Postgres pool and retention settings, and opt-in Prometheus alerts and KEDA worker autoscaling to the Helm chart, on top of the fixes from a code review pass. The wire protocol is unchanged. Postgres deployments apply one new migration (`0012`) on startup.

### Added

- **`go install` works**: `go install github.com/conveyorq/conveyor/cmd/conveyord@latest` (and `cmd/conveyor` for the CLI) now succeeds. v0.4.1 failed because its `go.mod` carried an `exclude` block for `armon/go-metrics`, which `go install pkg@version` refuses; memberlist v0.7.0 no longer needs it, so the block is gone. CI rejects a reintroduced `exclude` or `replace`, and every release installs both binaries from the cut tag as a check.
- **Scoped API tokens**: `api.scoped_tokens` grants each bearer token a subset of `produce`, `consume`, and `admin`, so a producer's token cannot open a worker stream or call the admin API; `api.auth_tokens` still grants every scope. `GetTask` is now admitted under `admin` as well as `produce`, so `conveyor tasks get` works with an admin token.
- **CLI**: `--output json` on every listing, inspection, and task-action command renders the wire response for scripting. `tasks run`, `tasks cancel`, `tasks delete`, and the new `tasks archive` accept several ids, report each outcome, and exit non-zero if the server rejected any. New commands: `cron delete`, `cluster sessions` (worker sessions on the reachable node), and `broker info` (driver and engine statistics).
- **Postgres pool and retention settings**: `broker.pool.{max_conns,min_conns,connect_timeout,statement_timeout}` tune each node's connection pool and set a server-side statement timeout. `engine.archive_retention` (default 168h) bounds how long archived and canceled tasks are kept before the reaper purges them; completed tasks keep their per-task retention. Migration `0012` adds a partial index over terminal rows so a purge scales with the rows it removes, and extends the expiry index to blocked tasks.
- **Deleting a task with waiting dependents is refused**: `DeleteTask` now fails with `FailedPrecondition` while a non-terminal dependent still waits on the task; a dependent already in a terminal state does not block it. Previously the delete went through and silently dropped the dependency edges.
- **Helm chart**: opt-in `prometheusRule` with six alerts (no nodes exposing metrics, lease expiry, pending backlog, an open task-type circuit breaker, dropped lifecycle events, failing maintenance passes); opt-in `workerAutoscaling` rendering a KEDA `ScaledObject` that scales your worker Deployment on backlog; and the `webhooks.allowPrivateTargets`, `broker.pool`, and `broker.archiveRetention` values.
- **Maintenance failure metric**: `conveyor_maintenance_failures_total{pass}` counts maintenance passes that failed and were skipped until the next tick, with `pass` one of `reap`, `purge`, `archive_expired`, `promote_dependents`, `pending_sweep`, `promote_scheduled`, `cron`, and `group_sweep`. The Grafana dashboard gained panels for it, for lease expiry, and for dropped events.
- **Cross-SDK conformance suite** (`make conformance`): starts a real `conveyord` and drives the Go, TypeScript, and Python workers through one checklist of wire-contract behaviour (lease-keeping heartbeats, batch member ids, drain without a burned retry, local Hello validation), running in CI on every server or SDK change. A nightly job runs the throughput and weighted-drain performance gates without the race detector.
- **Documentation site** at <https://conveyorq.github.io/conveyor/>, built with VitePress from `docs/`, with new installation, comparison, dashboard, embedded-mode, and use-case guides and a rewritten README. The CLI reference now covers the `webhooks` commands, and the protocol spec documents the `Progress` frame, dependencies, concurrency keys, retry policies, and the drain rule.

### Fixed

- **Lost-lease credit refund**: when a heartbeat found the reaper had reclaimed a task's lease, the task left the session without returning its dispatch slot, so every reclaimed lease cost the worker one slot until it reconnected. The slot is now refunded on detection, for single tasks and for batches.
- **Welcome is the first frame**: with work already waiting, a session's first Dispatch could be written before its Welcome, so the Go SDK dropped the session and reconnected with growing backoff. Welcome is now written before the session can receive dispatches.
- **Node-wide stall under load**: an actor waiting on a queue grain from inside its own turn could exhaust the shared dispatcher pool and wedge every grain on the node until request timeouts fired. Actors now hand grain messages off asynchronously (the rule is in `docs/architecture.md`), and a test pins the pool at its floor to catch a regression.
- **Batch members retry with their own policy**: a task delivered as part of a batch fell back to the server's default retry backoff; it now uses its own `retry_policy` like a singly dispatched task.
- **Webhook delivery is no longer a network probe**: an endpoint that resolves to a loopback, link-local, private, or multicast address (including the cloud metadata address) is refused, the approved address is pinned for the connection, and redirects are not followed. Set `webhooks.allow_private_targets: true` for endpoints that are private by design; `--dev` enables it.
- **`api.read_only`** now also refuses the webhook-worker admin mutations.
- **Migrations under a statement timeout**: the migration runner clears `statement_timeout` for its own transaction, so `broker.pool.statement_timeout` cannot abort an index build.
- **Go SDK**: the client bounds the size of one message it decodes from the server, mirroring the server's request ceiling, so a malformed server cannot exhaust client memory.
- **TypeScript and Python SDKs**: a dispatch that arrives while the worker is draining is parked and listed in heartbeats instead of started or released, so the lease survives to the close and the task is redelivered elsewhere without a burned retry. Python caps the reconnect backoff exponent and treats the cancellation its own drain raises as the end of the session rather than an error. TypeScript no longer leaves an abort listener behind after each reconnect sleep.
- **CLI**: a batch result carrying fewer outcomes than ids is reported as an error instead of a clean exit.

### Changed

- **Worker concurrency is split across queues by weight**: a worker serving several queues now divides its declared concurrency among them in proportion to their weights, one slot reserved per queue and the rest by largest remainder, so each queue keeps a guaranteed share and the total never exceeds `concurrency` (given at least one slot per queue). Previously each queue was offered the worker's full concurrency, so one busy queue could occupy the whole worker. Webhook workers follow the same rule.
- **Request bodies are bounded**: the task, worker, and admin services refuse a request larger than the largest legitimate batch (1000 tasks at the 1 MiB payload cap plus 64 KiB of per-task overhead), and the webhook service refuses a message larger than one task. There was no ceiling before.
- **Backlog is counted once across nodes**: `conveyor_pending` is broker-wide and identical on every node, so the shipped Grafana panel and the KEDA query take `max by (queue)` before summing. A plain `sum` scaled with the replica count.
- **Broker interface**: `PurgeCompleted` became `PurgeTerminal` (it also purges archived and canceled rows by `archive_retention`), and `AckBatch` completes a batch's members in one call. Only custom broker implementations are affected.
- **README**: the discovery providers that ship are Kubernetes and static, with a provider interface for others; the earlier text listed DNS, NATS, Consul, and etcd as built in.

### Dependencies

- **Go**: GoAkt v4.5.6, memberlist v0.7.0 (which drops the `armon/go-metrics` exclude block), `connectrpc.com/connect` v1.21.0, pgx v5.11.0, gRPC v1.84.0, and the `golang.org/x/*` line.
- **TypeScript SDK and dashboard**: `@bufbuild/protobuf` ^2.15.0, `@connectrpc/connect` ^2.2.0, React 19.3, Vite 8.3, and pnpm 12.4.1 as the shared `packageManager` pin; generated stubs refreshed for the new `protoc-gen-es`.
- **Toolchain and CI**: buf v1.73.0, `protoc-gen-connect-go` v1.21.0, `setup-uv` v10.1.0.

## [v0.4.1] - 2026-09-07

A maintenance release: a worker-session teardown fix, a replicated cluster placement registry, a repaired release pipeline, regenerated SDK stubs, and a broad dependency refresh. The wire protocol, the Go SDK, and the CLI are unchanged.

### Fixed

- **Worker session teardown race**: when a worker disconnected or a node drained, the session's dispatch path could still write a frame to a stream the RPC handler had already released. A frame sent after the handler returns is now refused and handled like any broken stream: the task is released for immediate redelivery to another worker instead of touching a dead stream.
- **Image and chart publish on every release**: a release cut by the changelog workflow with the default `GITHUB_TOKEN` never started the tag-triggered publish (GitHub suppresses recursive workflow runs), so the `:X.Y.Z` image and the Helm chart had to be pushed by hand or with a personal access token. The changelog workflow now calls the release workflow directly once the tag is cut, so both publish in the same run with no extra secret. The chart job also gained the `id-token` permission that cosign keyless signing needs, a pinned `cosign-installer@v3`, and a guard so it is no longer silently skipped on the release path.
- **SDK stubs missing the webhook RPCs**: the committed TypeScript and Python protobuf stubs were not regenerated for v0.4.0, so `WebhookService` (`Heartbeat`, `ReportResult`) and the `AdminService` webhook-worker RPCs (`ListWebhookWorkers`, `UpsertWebhookWorker`, `PauseWebhookWorker`, `ResumeWebhookWorker`, `DeleteWebhookWorker`) were absent from both gen trees. They are regenerated and back in sync with the protos.
- **Postmark example builds on Windows**: the worker's manual outage toggle listened for `SIGUSR1`, which does not exist on Windows and broke the cross-platform build. The signal is now chosen per platform; on Windows the manual toggle is unavailable and `--outage-every`/`--outage-for` drive outages on a schedule instead.

### Changed

- **Cluster placement registry is now replicated**: the cluster keeps a backup copy of its internal placement registry (the record of which node hosts each queue and worker session) on a second node, so crash recovery derived from that registry stays complete when a node is lost. For the backup to have somewhere to live through a node loss or a rolling restart, **three nodes is the production floor**. A two-node cluster still forms and runs, but during a node loss it is one further failure away from losing placement records; a single node remains fine for development and the quickstart. The Helm chart already defaults `replicaCount` to 3, and `docs/high-availability.md`, `docs/operations.md`, and the chart README now explain why.
- **Helm chart version is tag-driven**: `Chart.yaml` carries a `0.0.0` sentinel for local `helm package` and `helm lint` runs; the release job pins both `version` and `appVersion` to the release tag and fails before pushing if the packaged metadata does not match, so a published chart always points at an image that exists.
- **Go 1.27 is the minimum toolchain** for the server, Go SDK, and CLI (`go.mod` declares `go 1.27.0`; the container images build on `golang:1.27.1`).
- The Postmark example's Kubernetes manifests now set CPU and memory requests and limits on the worker and producer.

### Dependencies

- **Go**: GoAkt v4.3.0 to v4.5.4; OpenTelemetry v1.44.0 to v1.46.0 with the Prometheus exporter at v0.68.0; `prometheus/client_golang` v1.24.1; `testcontainers-go` v0.44.0; `testify` v1.12.1; `koanf` and `ulid` patch releases; `google.golang.org/protobuf` on the v1.36.12 stable release instead of a pre-release pin.
- **TypeScript SDK**: `@bufbuild/protobuf` and `protoc-gen-es` ^2.14.1, Vitest 5, and pnpm 12.3.4 as the `packageManager` pin shared by the SDK, the dashboard, and the example. The TypeScript example moves to TypeScript 7 and a Node 24 base image.
- **Python SDK**: runtime floors raised to `grpcio>=1.83`, `protobuf>=7.36.1,<8`, and `cryptography>=50`; stubs regenerated with the protobuf 36.1 and grpc 1.83.1 plugins so the generated code matches the supported runtime.
- **Dashboard**: React 19.2.8, Vite 8.2.2, Vitest 5, jsdom 30, Tailwind 4.3.3, and Testing Library jest-dom 7.
- **Toolchain and CI**: golangci-lint v2.13.2, buf v1.72.0, `protoc-gen-go` v1.36.12; `setup-go@v7`, `setup-node@v7`, `setup-uv` v10.0.1, and `actions/stale@v11`.

## [v0.4.0] - 2026-07-10

### Features

- **Webhook workers (SDK-free task processing)**: register an HTTP endpoint and Conveyor pushes each task to it as a signed [JSON-RPC 2.0](https://www.jsonrpc.org/specification) call, so any language that serves an HTTP handler can be a worker, with no SDK and no polling. It stays push-based, with full queue-capability parity to an SDK worker.
  - **Delivery**: one `conveyor.task.execute` POST per attempt, carrying the task envelope and a per-delivery lease token. The endpoint replies on HTTP 200 with `completed`/`accepted`, or a JSON-RPC error (`-32000` retry, `-32001` skip-retry); any non-200 or malformed reply is a transport failure that retries.
  - **Same guarantees as SDK workers**: served queues and weights, priorities, per-registration concurrency, rate/concurrency limits, scheduling, and retries all apply; work waits in `pending` when the endpoint is full or unreachable.
  - **Long-running tasks**: return `accepted` and finish out of band via `WebhookService` `Heartbeat`/`ReportResult`, authenticated by the lease token alone (no API bearer token). A silent endpoint loses its lease and the task is reclaimed, like a crashed worker.
  - **Groups & cancellation**: aggregation groups fire as one JSON-RPC batch resolved per member; cancellation is best-effort (open request aborted, or a `conveyor.task.cancel` notification for accepted work).
  - **Security**: every delivery is HMAC-SHA256 signed over `"{timestamp}.{body}"`, with two-secret rotation. `https` is required outside `--dev`.
  - **Resilience**: repeated transport failures open a per-endpoint circuit breaker that withholds capacity and probes on a backoff; handler-level outcome errors never trip it.
  - **Management**: an operator action persisted server-side (like cron), via the `conveyor webhooks add|list|pause|resume|delete` CLI, the dashboard's Webhooks panel, the `AdminService` RPCs, or static config (upserted by name at boot).
  - See `docs/webhook-workers.md`.

- **Atomic multi-task enqueue**: commit many tasks in one call that either all land or none do, unlike the best-effort `EnqueueBatch`, where a failure on one item leaves the others committed.
  - **All-or-nothing**: any failure (a duplicate unique key, a unique-key collision between two tasks in the same call, or an invalid task) rolls the whole set back and reports the offending task; re-committing an existing task id is a no-op that does not abort the call.
  - **Broker-agnostic**: Postgres commits every insert in one transaction; the in-memory broker stages the batch under one lock and applies it only once every task validates. Both are held to it by the shared conformance suite.
  - **Flexible**: tasks in one call may span queues, priorities, and schedules, each with its own options.
  - **Everywhere**: `EnqueueTx` over the API and all three SDKs: `client.EnqueueTx(ctx, []conveyor.TxTask{conveyor.Tx(task, opts...)})` (Go), `client.enqueueTx([{ task, options }])` (TypeScript), `client.enqueue_tx([TxTask(task, {...})])` (Python, plus sync `SyncClient.enqueue_tx`), and `conveyor enqueue-tx --file tasks.json` in the CLI.
  - The analogue of River's `InsertMany`, distinct from River's `InsertTx` (a job inside the caller's own DB transaction), which remains a non-goal.

## [v0.3.0] - 2026-06-25

### Features

- **Per-group aggregation config**: group aggregation thresholds were global, so every group batched the same way; now each group can be tuned independently, falling back to the global defaults when unset. Set an override keyed by `(queue, group)` for max size, max delay, and grace period with `conveyor group set <queue> --group <key> --max-size N --max-delay D --grace D` (or `AdminService.SetGroupConfig`), list them with `conveyor group ls`, and clear one with `conveyor group rm` (or the dashboard's Groups tab). An empty group key acts as a queue-wide default applied to every group on the queue without its own override, so one group can flush at 20 items or after 2 minutes while another flushes at 100 or after 30 seconds. Overrides persist in the broker beside the per-queue rate-limit overrides; the group sweeper resolves each group's effective thresholds on every sweep (own override, then queue-wide default, then global default), and the resolved max size also caps the batch lease, so a larger per-group size is honored from the firing decision through to dispatch. Firing is poll-based, so a change takes effect on the next sweep with no restart. No SDK change is required (group config is an operator concern, set through the CLI, the dashboard, or `AdminService`).

- **Configurable and per-task retry backoff**: the retry backoff was a fixed full-jitter exponential; now the growth strategy and timing are tunable. The server default is set in config (`engine.retry_backoff_strategy` of `exponential`, `linear`, or `fixed`, plus `engine.retry_backoff_base` and `engine.retry_backoff_cap`), and a task can override it at enqueue with its own retry policy, for example a fast linear retry for a flaky internal call or a long fixed delay for a rate-limited downstream. Each policy field falls back to the server default, so a task can override only the strategy, only the timing, or all of it. Exposed as `RetryPolicy(...)` in Go, `retryPolicy` in TypeScript, `retry_policy=RetryPolicy(...)` in Python, and `conveyor enqueue --retry-strategy/--retry-base/--retry-max` in the CLI. The exponential and linear strategies are full-jittered below their growing ceiling to spread retry storms; fixed returns its delay exactly, for predictable spacing. (Failing without any retry is still done with `SkipRetry`.)

- **Task progress reporting**: long-running handlers can report how far they have advanced, so an operator can tell a slow task from a stuck one. A handler calls `conveyor.ReportProgress(ctx, percent, message)` in Go, `ctx.reportProgress(percent, message)` in TypeScript, or `ctx.report_progress(percent, message)` in Python; the value (a percent from 0 to 100 plus an optional status such as "dumped 11/54 tables") rides the existing worker session as a new `Progress` frame, is recorded under the active lease, and surfaces on `GetTask`, `ListTasks`, and the dashboard task detail. Consecutive identical reports are coalesced so a chatty handler cannot flood the stream, and the value is advisory: it never gates execution and a dropped frame only loses a stale update. Available in the Go, TypeScript, and Python SDKs.

- **Reschedule a task**: move a waiting task's due time to a new instant in place, without deleting and re-enqueuing (which changes the task id and breaks any workflow dependencies pointing at it). `AdminService.RescheduleTask`, the `conveyor tasks reschedule <id>` CLI command (`--at <RFC3339>` or `--in <duration>`), and the dashboard task detail all accept a scheduled, pending, or retry task: a future time leaves it scheduled, while a past or present time makes it due immediately. The task id, its dependency edges, and its unique-key claim are preserved. Delayed tasks carry no per-task timer, so the change is just a new `process_at` that the scheduler's next promotion pass picks up; a task made due now is woken at once. Rescheduling an active or terminal task is rejected.

## [v0.2.0] - 2026-06-22

### Added

- **Proportional weighted dispatch**: a queue now hands its tasks to the workers serving it in proportion to the per-queue weight each worker declared at `Hello`, instead of plain round-robin. Selection uses smooth weighted round-robin over the workers that still have free capacity, so a worker with twice the weight of a peer draws roughly twice the share while turns stay evenly spread rather than bursty. Credit-based flow control and at-least-once delivery are unchanged: weighting only reorders selection and never alters when a task is leased or how capacity gates dispatch, so a saturated worker still spills its overflow to peers. A worker that declares no weight counts as weight one, keeping unweighted fleets on plain round-robin. No SDK change is required.

- **Lifecycle events (stream + webhooks)**: a push channel for task state transitions, so external systems react without polling. A server-streaming `AdminService.WatchEvents` emits each transition (enqueued, scheduled, leased, completed, retried, archived, canceled, released) carrying the task id, queue, type, new state, timestamp, attempt, and last error; subscribe with the new `conveyor events` CLI (`--queue`/`--type` filters) or the API. An optional config-driven **webhook** sink POSTs the same events as JSON with retry and backoff. Events originate in the broker (complete coverage, including the reaper, scheduler, and dependency paths) and fan out cluster-wide over GoAkt's topic pub/sub to a per-node bus; delivery is best-effort and non-durable, and a slow watcher's events are dropped (counted by `conveyor_events_dropped`) rather than stalling dispatch. Off by default in production (`events.enabled`; on in `--dev`); when disabled the broker does no per-transition work. See `docs/events.md`.

- **Per-key concurrency limits**: cap how many tasks run at once per key, distinct from rate limiting (tasks/second). Tag a task with `conveyor.ConcurrencyKey("customer:42")` and set a per-queue limit with `conveyor concurrency set <queue> --max N` (or the dashboard's Concurrency tab, or `AdminService.SetQueueConcurrencyLimit`); the queue then dispatches at most N tasks sharing a key at once and holds the rest pending until an active one finishes, with no retry penalty. Enforced as a keyed semaphore in the queue grain beside the rate limiter, off the dispatch hot path; limits persist in the broker and apply live on change. `ConcurrencyKey` is mutually exclusive with `Group`. Available in the Go, TypeScript, and Python SDKs, with a `conveyor_concurrency_throttled` metric. See `docs/concurrency.md`.

- **Task dependencies (workflows)**: order work with chains ("run B after A") and fan-out/fan-in (a continuation that waits on a whole batch). Declare dependencies with `conveyor.DependsOn(ids...)`, or `conveyor.DependsOnTasks(...)` for per-dependency failure policies. A dependent waits in the new `blocked` state until every task it depends on reaches a terminal success, then is promoted automatically; a dependency that fails terminally instead applies the edge's policy: block (default), continue-on-failure, or cascade-cancel. The broker tracks dependency edges and resolves them in `ResolveDependents`; resolution runs off the dispatch path on a bounded resolver pool, with a reaper sweep (`PromoteReadyDependents`) as the safety net, so completions never block on it. A per-queue `blocked` count surfaces in the `AdminService` queue stats and the dashboard. Available in the Go, TypeScript, and Python SDKs. See `docs/workflows.md`.

## [v0.1.0] - 2026-06-19

First public release: a distributed task queue for Go, a persistent, push-based queue with at-least-once execution, backed by Postgres or an in-memory broker, with no Redis and no polling.

### Added

- **Expiring tasks (pre-dispatch TTL)**: a task that must not run if it was not dispatched in time. Set `conveyor.ExpiresIn(d)` or `conveyor.ExpiresAt(t)` (or the CLI `--expires-in`/`--expires-at` flags) and a task still waiting past its expiry is archived with `task expired before dispatch` instead of run. Distinct from a deadline (which cancels a running task) and retention (which purges a completed one). The lease query skips expired tasks and a reaper sweep archives them. See `docs/expiring-jobs.md`.
- **End-to-end payload encryption**: seal task payloads in the SDK/CLI with `conveyor.WithEncryption(...)` so the server stores ciphertext only and holds no keys. Ships the `encryption` package, an `Encryptor` seam with a built-in AES-256-GCM implementation (fresh nonce per call, key-id-framed ciphertext for rotation) and bring-your-own as the extension point. A metadata marker gates decryption, so encrypted and plaintext tasks share a queue; a wrong-key or keyless worker fails the task without running the handler. The CLI gains `conveyor enqueue --encryption-key <id>:<base64-secret>` (or `$CONVEYOR_ENCRYPTION_KEY`). See `docs/encryption.md`.
- **Group aggregation**: tag tasks with `conveyor.Group(...)` to accumulate them by `(queue, group)` and deliver the whole group to a worker as one batch via `Mux.HandleBatch`. Fires on size, max-delay, or grace period (server-configured); one slot and one lease per batch; per-member outcomes via `BatchError`. Members show as the `aggregating` state in the dashboard. See `docs/grouping.md`.
- **SDK middleware** on both sides of the queue: decorate the enqueue path with `WithEnqueueMiddleware` (client) and handlers with `Mux.Use` (single-task) and `Mux.UseBatch` (batch). The first middleware registered runs outermost; a group member redelivered as a batch of one runs the single-task chain.
- **Per-queue rate limiting**: cap a queue's dispatch rate with a token bucket (`rate` + `burst`). A global default in server config (`rate_limit_enabled`, `rate_limit_rate_per_sec`, `rate_limit_burst`) plus per-queue overrides set live via `conveyor ratelimit set|rm|ls`, the dashboard's Limits tab, or the `AdminService` `SetQueueRateLimit`/`DeleteQueueRateLimit`/`ListRateLimits` RPCs. Over-rate tasks wait without a retry penalty; the `conveyor_ratelimit_throttled_total` metric tracks throttling. See `docs/rate-limiting.md`.
- **Normative wire-protocol spec** (`docs/protocol.md`): the language-agnostic contract for non-Go SDKs, covering transport, auth, the `content_type` codec contract, flow control, the session frames, and a conformance checklist.
- **Session version handshake**: workers may require a minimum server version (`Hello.min_server_version`, `WithMinServerVersion`), and the server now advertises its build and admitted SDK floor in `Welcome` (`server_version`, `min_sdk_version`). All fields are additive and optional.
- **Push-based dispatch** over a ConnectRPC worker-session protocol with credit-based flow control: the server streams work to ready workers; no poll interval to tune.
- **At-least-once execution** with crash safety across server nodes and worker disconnects: tasks are persisted before dispatch, and lease expiry redelivers a dead worker's in-flight tasks.
- **Free deploys (graceful drain)**: a worker draining on shutdown (SIGTERM) hands its in-flight tasks back with no retry penalty and no backoff, so they become due immediately on another worker instead of consuming a retry. The drain-induced cancellation is reported as `RELEASED`, distinct from a genuine failure, deadline, or server cancel (which count as a retry). A crashed worker is still recovered via lease expiry and does count, bounding poison tasks.
- **Queues**: named queues with weights, per-task priority, and bounded worker concurrency.
- **Task lifecycle**: retries with exponential backoff, delayed/scheduled tasks, per-task timeouts/deadlines, unique tasks, retention, dead-letter (archive), per-queue pause/resume, and a per-task-type circuit breaker.
- **Cron**: cluster-singleton scheduler; schedules survive restart and singleton failover, fire without double-firing across relocation, and are pausable at runtime; CLI/Admin management.
- **Clustering / HA**, on by default: multi-node with static and Kubernetes discovery, queue-grain relocation and lease recovery on node loss with zero task loss, and cluster-singleton scheduler/reaper.
- **Pluggable brokers**: a `Broker` interface with Postgres and in-memory implementations behind a shared conformance suite.
- **Four run modes** from one codebase: standalone, cluster, Kubernetes, and embedded (the whole server in-process).
- **Go SDK** free of protobuf and internal runtime types, a **CLI** (`conveyor`), and a ConnectRPC wire protocol intended as the public contract.
- **TypeScript SDK** (`sdks/typescript`): a producer `Client` and a `Worker` implementing the full session protocol (push-based dispatch, heartbeats, full-jitter reconnect, graceful drain), `Mux` routing with batch handlers and middleware, JSON/binary/text codecs, and AES-256-GCM end-to-end encryption byte-compatible with the Go SDK. ESM, Node 20+.
- **Python SDK** (`sdks/python`): an asyncio-native `Client` and `Worker`, plus synchronous `SyncClient`/`SyncWorker` wrappers over the same core, with `Mux` routing (batch handlers and middleware), JSON/binary/text codecs, and AES-256-GCM encryption byte-compatible with the Go SDK. Full type hints (`py.typed`), Python 3.9+. A task enqueued from any SDK runs on a worker written in any other.
- **Operations dashboard** embedded in `conveyord`: queues, tasks (filter, pagination, detail), cron, and a worker-topology view, with mutations (run/cancel/delete, pause/resume, cron edit), live auto-refresh, light/dark themes, and host-anywhere portability (configurable CORS).
- **Observability**: Prometheus `/metrics` (engine counters, timing histograms, health canaries, and runtime metrics), OpenTelemetry traces with enqueue-to-worker propagation and OTLP push export, plus a Grafana dashboard.
- **Security**: bearer-token auth that fails closed outside `--dev`, mutual TLS on cluster remoting, and hardened container `securityContext` defaults.
- **Deployment**: a multi-arch, cosign-signed image on GHCR, a Helm chart (StatefulSet), a Docker Compose quickstart, and a systemd unit.
