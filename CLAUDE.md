# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`devcloud` is a local cloud service emulator: a single Rust binary that runs compatible development endpoints for Mail (SMTP), S3, GCS, DynamoDB, BigQuery, SQS, Pub/Sub, Redshift, Redis, Application Auto Scaling, SSM Parameter Store, STS, Lambda, Cloud Run, and a React dashboard. It targets deterministic local tests and manual inspection — not production parity. New provider behavior should be added deliberately, backed by tests in the relevant Rust crate and usually an acceptance gate under `scripts/*-autoloop/`.

## Commands

### Rust build / test
- `cargo test --workspace` — run all unit/integration tests. Required to pass before claiming work is done. The BigQuery and Pub/Sub build scripts need `protoc` (Debian/Ubuntu: `protobuf-compiler`); see README "Verification" for the full prerequisite list.
- `cargo test -p devcloud-s3` — narrow test runs by crate.
- `cargo run -p devcloud-orchestrator -- init` — create missing data directories; on a new workspace also write the default `.devcloud/config.yaml` (an existing config is never overwritten).
- `cargo run -p devcloud-orchestrator -- up [service ...]` — start all enabled services (or only the named ones) + dashboard (Ctrl-C to stop).
- `cargo run -p devcloud-orchestrator -- reset` — delete the configured data directories (`storage.path` and the Redshift/Redis/Pub/Sub directories) and recreate them; the config file is kept. Stop devcloud first.
- `cargo build -p devcloud-orchestrator` — build the CLI binary.

### Dashboard (React)
The dashboard lives in `web/dashboard/` (Vite + React 18 + TS) and is embedded into the Rust dashboard crate at `services/dashboard/assets/react` via `include_dir`.
- `cd web/dashboard && npm install`
- `npm run dev` — Vite dev server (proxies `/api` to a running `devcloud up` on `:18025`).
- `npm run build` — typecheck and emit static assets into `services/dashboard/assets/react/`. Run before testing Rust dashboard changes that depend on the latest UI bundle.
- `npm run typecheck` — TypeScript check only.

### Acceptance gates (per-service)
Each service has a bounded autoloop folder under `scripts/<service>-autoloop/`. The relevant entry points are:
- `VERIFY_STAGE=full bash scripts/<service>-autoloop/verify.sh` — final acceptance gate for that service (`mail`, `s3`, `gcs`, `dynamodb`, `bigquery`, `sqs`, `pubsub`, `redis`, `redshift`, `applicationautoscaling`, `lambda`, `cloudrun`). Every gate accepts `foundation` (fast) and `full`; the other stage names differ per service and are the `case` labels in that `verify.sh`.
- SDK / advanced gates: `scripts/gcs-sdk-compat-autoloop`, `scripts/bigquery-sdk-compat-autoloop`, `scripts/pubsub-full-compat-autoloop`, `scripts/redshift-advanced-compat-autoloop`.
- The autoloop folders also contain runner state (`progress.md`, `state.env`, `runner.log`). Treat these as generated; do not mix them with source commits.

### End-to-end smoke
`scripts/<service>-e2e.sh` boots `devcloud up`, exercises the service, and tears down. Useful env vars: `E2E_INTERACTIVE=true` keeps the daemon running for browser inspection; `E2E_DELETE_DATA=false` preserves storage; `E2E_<SVC>_PORT` / `E2E_DASHBOARD_PORT` override defaults when the standard ports are busy.

## Architecture

### Single Rust workspace, one orchestrator process
`Cargo.toml` declares the workspace. The `devcloud-orchestrator` crate owns the CLI and supervisor; it links service crates directly and runs enabled services as tokio tasks inside one process. Any new service must be wired through `orchestrator/src/config.rs`, `orchestrator/src/services`, and `orchestrator/src/supervisor.rs`.

### Service packages
Each provider lives under `services/<svc>/` and exposes crate-local config/server APIs used by the orchestrator. Most service crates also build a standalone `devcloud-<svc>` binary (`src/main.rs`; the S3, Lambda, and Mailbox Dockerfiles package theirs) that reads `DEVCLOUD_*` environment variables instead of `config.yaml`; README documents those variables per service. Files are split by concern (`server.rs`, `http.rs`, protocol handlers, stores, types, and focused tests). Cross-service contracts:
- **Object stores are shared.** S3 and GCS use the Rust S3 file-backed object store. BigQuery load/extract and Redshift `COPY`/`UNLOAD` read/write local `gs://` and `s3://` URIs without leaving the process.
- **Redshift backend is pluggable.** `services/redshift/src/backend.rs` defines `SqlBackend`; memory and PostgreSQL implementations live in `backend_memory.rs` and `backend_postgres.rs`. Managed PostgreSQL lifecycle lives in the Rust orchestrator.
- **Lambda and Cloud Run execute user code as local child processes.** Lambda runs each function in reusable `python3`/`node` (or custom `bootstrap`) execution environments with a cleared environment, kept warm while idle (`services/lambda/src/runtime.rs`); Cloud Run runs at most one instance per serving revision (`services/cloudrun/src/instances.rs`) and stops them on shutdown — never leave children behind.
- **Pub/Sub serves both gRPC and REST** from the Rust Pub/Sub crate. The gRPC and REST handlers share in-memory state and persistence.

### Dashboard
`services/dashboard` is the HTTP entry point users hit at `:18025`. It serves:
- The React SPA from `assets/react` (embedded). `assets.rs` mounts `/dashboard/` and falls back to `index.html` for client-side routes.
- A set of `/api/*` JSON endpoints that forward to each service's introspection/control or provider-protocol surface.
- **Route convention:** every service page lives under `/dashboard/<svc>` (`mail`, `s3`, `gcs`, `dynamodb`, `bigquery`, `sqs`, `pubsub`, `redshift`, `redis`, `applicationautoscaling`, `ssm`, `sts`, `lambda`, `cloudrun`). The compatibility short paths `/mail`, `/s3`, `/gcs`, `/dynamodb`, `/bigquery`, `/redis` return 301 redirects to their `/dashboard/<svc>` counterpart — never add new functionality to the compatibility redirects.
- **Safety rule:** dashboard mutations MUST go through the provider-protocol path (`/api/<svc>/*` forwarding into the in-process service) — never directly through storage. Never log credentials, Authorization headers, signatures, message bodies, or object payloads. See `AGENTS.md` and the per-service notes in `README.md`.

### Always-on auxiliary services
- **`services/event-relay`** (port 18027) is a WebSocket fan-out server: it consumes a single in-process event channel fed by the other services and broadcasts each event to every connected WebSocket client, with hello/ping/resync framing and per-client topic filtering.
- **`services/redis-control`** (bound to `redis_http_port`, default 16380) is the dashboard's control/introspection surface for Redis. It is not the Redis data plane — that's the real `redis-server` child process — it only issues RESP commands against it and never logs credentials or key values.

### Auth modes
Every service supports a `relaxed` mode (default, used by all local tooling) and a stricter mode that validates configured credentials. Relaxed mode is what tests and autoloops assume; if you add credential checks, gate them on the mode string so the existing scripts still pass.

### Configuration & storage
Config lives at `.devcloud/config.yaml` (custom YAML-ish parser in `orchestrator/src/config.rs`). Runtime data is rooted at `storage.path` (default `.devcloud/data`). The fixed subdirectories `init` creates are `DIRECTORIES` in `orchestrator/src/workspace.rs`; Redshift, Redis, and Pub/Sub data directories are configurable (resolution rules in README "Configuration"). Keys the config loader does not recognise are ignored. `kv` is reserved for a future key-value store — `devcloud init` creates it but no service currently reads or writes it. `.devcloud/` is gitignored and must not be committed.

## Conventions

- Idiomatic Rust, `cargo fmt`, standard-library-first where practical.
- Crate/module names: short, lowercase (`mail`, `s3`, `pubsub`, `dashboard`).
- Tests sit next to the module they cover or in the crate's `tests/` directory. Keep new tests in the matching category file rather than a monolithic catch-all.
- "Legacy" in code comments: unless it names a provider feature (BigQuery Legacy SQL / `useLegacySql`, GCS legacy bucket and object ACL roles), "legacy" means devcloud's former Go implementation (its daemon, dashboard, handlers, tests, and golden oracles, including the on-disk formats it wrote). That code is not in this repository: such references record where a behavior came from, while the contract is what the Rust tests pin. Describe the behavior itself in new comments instead of citing the Go code.
- Conventional commit style: `feat(s3): ...`, `fix(pubsub): ...`, `refactor(bigquery): ...`, `test: ...`, `docs: ...`. Do NOT add Claude Code signatures or `Co-Authored-By` lines.
- Do not commit `runner.log`, `state.env`, `progress.md`, or anything under `.devcloud/`.
