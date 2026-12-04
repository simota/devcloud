//! devcloud — the single-binary CLI and supervisor.
//!
//! All service engines are linked in as libraries and run as tokio tasks inside
//! this one process. The child processes it starts are external programs only:
//! a managed `redis-server`, managed PostgreSQL for Redshift, and user code for
//! Lambda and Cloud Run.
//!
//! Subcommands: `init`, `up [service ...]`, `reset`, `dashboard` (see `usage_text`).

mod config;
mod services;
mod supervisor;
mod workspace;

use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("devcloud: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> Result<(), String> {
    match args.first().map(String::as_str).unwrap_or("") {
        "init" => workspace::init().map_err(|e| e.to_string()),
        "up" => {
            let cfg = config::load_config(workspace::CONFIG_PATH).map_err(|e| e.to_string())?;
            let cfg =
                config::apply_service_selection(&cfg, &args[1..]).map_err(|e| e.to_string())?;
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .map_err(|e| format!("build tokio runtime: {e}"))?;
            rt.block_on(supervisor::run(cfg))
        }
        "reset" => workspace::reset().map_err(|e| e.to_string()),
        "dashboard" => {
            let cfg = config::load_config(workspace::CONFIG_PATH).map_err(|e| e.to_string())?;
            println!("Dashboard: http://localhost:{}", cfg.server.dashboard_port);
            Ok(())
        }
        "help" | "-h" | "--help" | "" => {
            print!("{}", usage_text());
            Ok(())
        }
        other => Err(format!("unknown command {other:?}\n\n{}", usage_text())),
    }
}

fn usage_text() -> String {
    format!(
        "Usage:\n  \
devcloud init                create missing data directories and, on a new workspace, .devcloud/config.yaml\n  \
devcloud up [service ...]    start enabled services and the dashboard until SIGINT/SIGTERM\n  \
devcloud reset               delete configured data directories and recreate them (stop devcloud first)\n  \
devcloud dashboard           print the configured dashboard URL\n\n\
When one or more service names are passed to \"up\", only those services are\n\
started (overriding services.*.enabled in .devcloud/config.yaml). The\n\
dashboard always starts.\n\n\
Known services: {}\n",
        config::service_names().join(", ")
    )
}
