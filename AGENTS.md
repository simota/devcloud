# devcloud

One Rust binary (`devcloud-orchestrator`) that runs local emulators of Mail, S3, GCS, DynamoDB, BigQuery, SQS, Pub/Sub, Redshift, Redis, Application Auto Scaling, SSM, STS, Lambda, and Cloud Run, plus a React dashboard. The goal is deterministic local testing, not provider parity.

## Verify

- `scripts/verify`: formatting, tests for the crates affected by your change (and the crates that depend on them), and the repository rules. It prints only the failures and records the result for the current tree. Run `scripts/verify --all` to check everything. Building requires `protoc` (`protobuf-compiler`).
- To check a service's behavior end to end, run `scripts/verify --gate <svc>`. This runs `scripts/<svc>-autoloop/verify.sh` at `VERIFY_STAGE=full`. Append `:foundation` for the fast stage.
- If you could not run a check, report it as not run. Do not report it as passing.

## Rules

- Never log credentials, Authorization headers, signatures, message bodies, or object payloads.
- Each service has a `relaxed` auth mode and a stricter mode. `relaxed` is the default, and the tests and gates assume it. Gate any new credential check on the mode string.
- Config keys are parsed in `orchestrator/src/config.rs` and documented in the README "Configuration" section; check-repo fails on undocumented keys. Each standalone `devcloud-<svc>` binary reads the `DEVCLOUD_*` variables listed at the top of its `src/main.rs`.
- Runtime data belongs under `.devcloud/`, which is gitignored. Never commit it.
- Commit messages use Conventional Commits (`fix(s3): ...`) with no Co-Authored-By or "generated with" lines. CI checks this.

## Layout

`orchestrator/` holds the CLI (`init`, `up`, `reset`), the config, and the supervisor. `services/<svc>/` has one crate per service. `web/dashboard/` is the dashboard UI source. Some directories have their own AGENTS.md with notes for that area. `docs/` contains design-time records. Where they disagree with README.md or the code, README.md and the code are correct.
