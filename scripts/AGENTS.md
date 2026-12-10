# scripts

- `<svc>-autoloop/verify.sh` is the acceptance gate for a service. Run it with `VERIFY_STAGE=foundation` (fast) or `full`. Its other stages are the `case` labels in the script.
- `<svc>-e2e.sh` boots `devcloud up`, exercises the service, and shuts it down. `E2E_INTERACTIVE=true` keeps the daemon running so you can inspect it, `E2E_DELETE_DATA=false` keeps its data, and `E2E_<SVC>_PORT` and `E2E_DASHBOARD_PORT` change the ports when the defaults are busy.
- `check-repo.sh` checks the repository rules (CI runs it). `lib/devcloud-engine.sh` builds the CLI for the gates.
- `nexus-kaizen-5x/` is a standalone Codex runner. It is not part of the build or the tests.
