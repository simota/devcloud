# orchestrator

- To wire a new service, add its ports, auth, and `services.<svc>` block in `src/config.rs`, its runner in `src/services/<svc>.rs`, its start in `src/supervisor.rs`, and its dashboard registry entry in `services/dashboard/src/services.rs`.
- The config parser is hand-written: `apply_config_value` matches each dotted key, and keys it does not recognize are ignored. Defaults are in `default_config`, and `devcloud init` writes them out with `default_config_yaml`. Document every new key in the README "Configuration" section.
- `init` creates the directories listed in `DIRECTORIES` (`src/workspace.rs`). `reset` deletes `storage.path` and the Redshift, Redis, and Pub/Sub data directories. `tests/workspace_safety.rs` covers both.
