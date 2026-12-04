//! Managed local PostgreSQL lifecycle for the Redshift service.
//!
//! When the Redshift backend runs in `managed` mode the orchestrator boots a
//! private PostgreSQL instance on disk, drives its bootstrap (role + database),
//! and exposes a DSN.
//!
//! This is a synchronous, blocking module by design: it orchestrates the
//! external `initdb`, `postgres`, and `psql` binaries via `std::process`. The Redshift service task calls
//! [`start_managed_redshift_postgres`] from `tokio::task::spawn_blocking`.
//!
//! Secret hygiene: the configured password is NEVER emitted unredacted in any
//! error string. Every command-output surface runs through
//! [`redact_managed_postgres_secret`] before it reaches an error.

use std::fs;
use std::io::Write;
use std::net::TcpStream;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf, MAIN_SEPARATOR};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::config::{redshift_data_dir, Config};

/// Bootstrap superuser created by `initdb`.
const BOOTSTRAP_USER: &str = "devcloud";

/// Resolved configuration for a managed PostgreSQL instance.
#[derive(Debug, Clone)]
struct ManagedPostgresConfig {
    data_dir: String,
    socket_dir: String,
    host: String,
    port: u16,
    database: String,
    user: String,
    password: String,
}

/// A running managed PostgreSQL process plus the data needed to address and
/// tear it down.
///
/// Drop SIGINTs the process and removes the socket dir;
/// [`close`](Self::close) exposes the same teardown with an explicit result.
pub struct ManagedPostgres {
    child: Option<Child>,
    dsn: String,
    socket_dir: String,
}

impl ManagedPostgres {
    /// Returns the DSN clients use to reach this instance.
    pub fn dsn(&self) -> String {
        self.dsn.clone()
    }

    /// Stops the process (SIGINT, then SIGKILL after a 5s grace) and removes
    /// the socket directory. Idempotent.
    pub fn close(&mut self) -> Result<(), String> {
        let mut close_err: Option<String> = None;
        if let Some(mut child) = self.child.take() {
            // SIGINT; on failure, SIGKILL.
            if signal_interrupt(&child).is_err() {
                let _ = child.kill();
            }
            // Wait up to 5s, then SIGKILL and wait again.
            match wait_with_timeout(&mut child, Duration::from_secs(5)) {
                Some(Ok(status)) => {
                    // A clean SIGINT shutdown yields a non-zero status that we
                    // treat as expected; any other failure is reported.
                    if !status.success() && !status_is_interrupt(&status) {
                        close_err = Some(format!("managed postgres exited: {status}"));
                    }
                }
                Some(Err(err)) => close_err = Some(err),
                None => {
                    if let Err(err) = child.kill() {
                        close_err = Some(format!("kill managed postgres: {err}"));
                    } else {
                        match child.wait() {
                            Ok(_) => {}
                            Err(err) => close_err = Some(format!("wait managed postgres: {err}")),
                        }
                    }
                }
            }
        }
        if !self.socket_dir.is_empty() {
            if let Err(err) = fs::remove_dir_all(&self.socket_dir) {
                if err.kind() != std::io::ErrorKind::NotFound && close_err.is_none() {
                    close_err = Some(format!("remove managed postgres socket dir: {err}"));
                }
            }
        }
        match close_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

impl Drop for ManagedPostgres {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// Boots a managed PostgreSQL for the Redshift service from the shared config.
///
/// BLOCKING: call from `tokio::task::spawn_blocking`.
pub fn start_managed_redshift_postgres(cfg: &Config) -> Result<ManagedPostgres, String> {
    let data_dir = Path::new(&redshift_data_dir(cfg)).join("postgres");
    check_previous_cluster_location(cfg, &data_dir)?;
    let port = managed_redshift_postgres_port(cfg.server.redshift_port)?;
    let pg_cfg = ManagedPostgresConfig {
        data_dir: data_dir.to_string_lossy().into_owned(),
        socket_dir: String::new(),
        host: "127.0.0.1".to_string(),
        port,
        database: cfg.services.redshift.database.clone(),
        user: cfg.auth.redshift.user.clone(),
        password: cfg.auth.redshift.password.clone(),
    };
    start_managed_postgres(pg_cfg)
}

fn check_previous_cluster_location(cfg: &Config, data_dir: &Path) -> Result<(), String> {
    let configured = cfg.services.redshift.data_dir.as_str();
    // The old PostgreSQL adapter treated only a literal ".devcloud/" prefix
    // as workspace-rooted and passed the rest to the OS without cleaning it.
    if configured.is_empty() {
        return Ok(());
    }
    let previous_root = if configured == ".devcloud" || configured.starts_with(".devcloud/") {
        PathBuf::from(configured)
    } else {
        Path::new(&cfg.storage.path).join(configured)
    };
    let previous = previous_root.join("postgres");
    if previous == data_dir
        || !previous.join("PG_VERSION").try_exists().map_err(|err| {
            format!(
                "inspect previous PostgreSQL cluster {}: {err}",
                previous.display()
            )
        })?
    {
        return Ok(());
    }
    match data_dir.canonicalize() {
        Ok(current) => {
            let old = previous.canonicalize().map_err(|err| {
                format!(
                    "resolve previous PostgreSQL cluster {}: {err}",
                    previous.display()
                )
            })?;
            if old == current {
                return Ok(());
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(format!(
                "resolve PostgreSQL directory {}: {err}",
                data_dir.display()
            ))
        }
    }
    Err(format!(
        "previous managed PostgreSQL cluster at {} requires migration to {}. Stop devcloud and back up both locations before migrating (see README)",
        previous.display(), data_dir.display()
    ))
}

/// Deterministic default is
/// `redshift_port + 10000`; if that exceeds the TCP ceiling, fall back to an
/// OS-assigned ephemeral port.
fn managed_redshift_postgres_port(redshift_port: i32) -> Result<u16, String> {
    let port = redshift_port + 10000;
    if (1..=65535).contains(&port) {
        return Ok(port as u16);
    }
    managed_redshift_postgres_ephemeral_port()
}

/// Bind `127.0.0.1:0`, read back the
/// OS-assigned port, release the listener.
fn managed_redshift_postgres_ephemeral_port() -> Result<u16, String> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")
        .map_err(|err| format!("allocate managed redshift postgres port: {err}"))?;
    let addr = listener
        .local_addr()
        .map_err(|err| format!("allocate managed redshift postgres port: {err}"))?;
    Ok(addr.port())
}

/// Validate, normalize, discover binaries, init data
/// dir, start the server, wait for TCP readiness, ensure role + database.
fn start_managed_postgres(cfg: ManagedPostgresConfig) -> Result<ManagedPostgres, String> {
    validate_managed_postgres_config(&cfg)?;
    let cfg = normalize_managed_postgres_config(cfg);
    let initdb_path = discover_managed_postgres_command("initdb")?;
    let postgres_path = discover_managed_postgres_command("postgres")?;
    let psql_path = discover_managed_postgres_command("psql")?;

    ensure_managed_postgres_data_dir(&initdb_path, &cfg)?;

    fs::create_dir_all(&cfg.socket_dir)
        .map_err(|err| format!("create managed redshift postgres socket directory: {err}"))?;
    set_dir_mode_0700(&cfg.socket_dir)?;

    // exec postgres -D <data> -h <host> -p <port> -k <socketDir>,
    // stdout/stderr discarded.
    let child = Command::new(&postgres_path)
        .arg("-D")
        .arg(&cfg.data_dir)
        .arg("-h")
        .arg(&cfg.host)
        .arg("-p")
        .arg(cfg.port.to_string())
        .arg("-k")
        .arg(&cfg.socket_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|err| format!("start managed redshift postgres process: {err}"))?;

    let mut pg = ManagedPostgres {
        child: Some(child),
        dsn: managed_postgres_dsn(&cfg),
        socket_dir: cfg.socket_dir.clone(),
    };

    if let Err(err) = wait_for_managed_postgres_tcp(&cfg.host, cfg.port) {
        let _ = pg.close();
        return Err(format!("wait for managed redshift postgres startup: {err}"));
    }
    if let Err(err) = ensure_managed_postgres_user(&psql_path, &cfg) {
        let _ = pg.close();
        return Err(err);
    }
    if let Err(err) = ensure_managed_postgres_database(&psql_path, &cfg) {
        let _ = pg.close();
        return Err(err);
    }
    Ok(pg)
}

/// Default the socket dir under TempDir.
fn normalize_managed_postgres_config(mut cfg: ManagedPostgresConfig) -> ManagedPostgresConfig {
    if cfg.socket_dir.trim().is_empty() {
        let name = format!("devcloud-redshift-postgres-{}", cfg.port);
        cfg.socket_dir = std::env::temp_dir()
            .join(name)
            .to_string_lossy()
            .into_owned();
    }
    cfg
}

/// Reject settings PostgreSQL cannot start with.
fn validate_managed_postgres_config(cfg: &ManagedPostgresConfig) -> Result<(), String> {
    if cfg.data_dir.trim().is_empty() {
        return Err("managed redshift postgres data directory is required".to_string());
    }
    if cfg.host.trim().is_empty() {
        return Err("managed redshift postgres host is required".to_string());
    }
    // Ports must be 1..=65535; our port is u16 so the upper bound holds, but a
    // zero port is still invalid.
    if cfg.port == 0 {
        return Err(format!(
            "managed redshift postgres port must be between 1 and 65535: {}",
            cfg.port
        ));
    }
    if cfg.database.trim().is_empty() {
        return Err("managed redshift postgres database name is required".to_string());
    }
    if cfg.user.trim().is_empty() {
        return Err("managed redshift postgres user is required".to_string());
    }
    Ok(())
}

/// Look the binary up on PATH; the error
/// points users at installing PostgreSQL or using `backend.mode=external`.
fn discover_managed_postgres_command(name: &str) -> Result<PathBuf, String> {
    match look_path(name) {
        Some(path) => Ok(path),
        None => Err(format!(
            "redshift managed postgres requires {name:?} on PATH; install PostgreSQL client/server binaries or use services.redshift.backend.mode=external with externalDsn: executable file not found in $PATH"
        )),
    }
}

/// Resolve `name` against the `PATH` environment variable (search PATH entries
/// for an executable file).
fn look_path(name: &str) -> Option<PathBuf> {
    // A name containing a separator is a direct path.
    if name.contains(MAIN_SEPARATOR) {
        let p = PathBuf::from(name);
        return if is_executable_file(&p) {
            Some(p)
        } else {
            None
        };
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        let candidate = dir.join(name);
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    match fs::metadata(path) {
        Ok(meta) => meta.is_file() && (meta.permissions().mode() & 0o111 != 0),
        Err(_) => false,
    }
}

/// mkdir 0700; if PG_VERSION exists, the dir
/// is already initialized; otherwise run `initdb` with a temp password file.
fn ensure_managed_postgres_data_dir(
    initdb_path: &Path,
    cfg: &ManagedPostgresConfig,
) -> Result<(), String> {
    fs::create_dir_all(&cfg.data_dir)
        .map_err(|err| format!("create managed redshift postgres data directory: {err}"))?;
    set_dir_mode_0700(&cfg.data_dir)?;

    let version_marker = Path::new(&cfg.data_dir).join("PG_VERSION");
    match fs::metadata(&version_marker) {
        Ok(_) => return Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(format!(
                "inspect managed redshift postgres data directory: {err}"
            ))
        }
    }

    let pw_file = write_managed_postgres_password_file(cfg)?;
    let result = (|| {
        let output = Command::new(initdb_path)
            .arg("-D")
            .arg(&cfg.data_dir)
            .arg("-U")
            .arg(BOOTSTRAP_USER)
            .arg("--auth-host=scram-sha-256")
            .arg("--auth-local=trust")
            .arg("--pwfile")
            .arg(&pw_file)
            .output()
            .map_err(|err| {
                format!("initialize managed redshift postgres data directory with initdb: {err}")
            })?;
        if !output.status.success() {
            let combined = combined_output(&output);
            return Err(format!(
                "initialize managed redshift postgres data directory with initdb: exit status {}: {}",
                exit_code_display(&output.status),
                redact_managed_postgres_secret(&combined, &cfg.password)
            ));
        }
        Ok(())
    })();
    // Remove the password file whether initdb succeeded or not.
    let _ = fs::remove_file(&pw_file);
    result
}

/// A 0600 temp file holding `<password>\n`, created in the parent of the data dir. Caller removes it.
///
/// The password is written ONLY to this 0600 file and never to any error.
fn write_managed_postgres_password_file(cfg: &ManagedPostgresConfig) -> Result<PathBuf, String> {
    let parent = Path::new(&cfg.data_dir)
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));

    // Temp name `.devcloud-postgres-pw-<pid>-<nanos>-<n>` in the parent dir, created
    // exclusively to avoid collisions.
    let path = create_temp_file_0600(&parent, ".devcloud-postgres-pw-")?;
    let mut file = match fs::OpenOptions::new().write(true).open(&path) {
        Ok(f) => f,
        Err(err) => {
            let _ = fs::remove_file(&path);
            return Err(format!(
                "write managed redshift postgres password file: {err}"
            ));
        }
    };
    if let Err(err) = file.write_all(format!("{}\n", cfg.password).as_bytes()) {
        let _ = fs::remove_file(&path);
        return Err(format!(
            "write managed redshift postgres password file: {err}"
        ));
    }
    if let Err(err) = file.sync_all() {
        let _ = fs::remove_file(&path);
        return Err(format!(
            "close managed redshift postgres password file: {err}"
        ));
    }
    Ok(path)
}

/// Create a new 0600 file named `<prefix><pid>-<nanos>-<n>` in `dir`, returning
/// its path. The file is created exclusively; fails if no unused name is found.
fn create_temp_file_0600(dir: &Path, prefix: &str) -> Result<PathBuf, String> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let pid = std::process::id();
    for _ in 0..10_000 {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0);
        let candidate = dir.join(format!("{prefix}{pid}-{nanos}-{n}"));
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&candidate)
        {
            Ok(_) => return Ok(candidate),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => {
                return Err(format!(
                    "create managed redshift postgres password file: {err}"
                ))
            }
        }
    }
    Err("create managed redshift postgres password file: exhausted unique names".to_string())
}

/// Create-or-alter the login role via a plpgsql
/// DO block, with the user name and password as SQL string literals.
fn ensure_managed_postgres_user(
    psql_path: &Path,
    cfg: &ManagedPostgresConfig,
) -> Result<(), String> {
    let user_lit = postgres_string_literal(&cfg.user);
    let pass_lit = postgres_string_literal(&cfg.password);
    let script = format!(
        "\ndo $devcloud$\nbegin\n\tif exists (select 1 from pg_roles where rolname = {user}) then\n\t\texecute format('alter role %I with login password %L', {user}, {pass});\n\telse\n\t\texecute format('create role %I with login password %L', {user}, {pass});\n\tend if;\nend\n$devcloud$;\n",
        user = user_lit,
        pass = pass_lit,
    );
    run_managed_postgres_psql_script(psql_path, cfg, "postgres", &script)
        .map_err(|err| format!("ensure managed redshift postgres user: {err}"))
}

/// Exists-check, then `create database`.
fn ensure_managed_postgres_database(
    psql_path: &Path,
    cfg: &ManagedPostgresConfig,
) -> Result<(), String> {
    let exists_sql = format!(
        "select 1 from pg_database where datname = {}",
        postgres_string_literal(&cfg.database)
    );
    let output = Command::new(psql_path)
        .arg("-h")
        .arg(&cfg.socket_dir)
        .arg("-p")
        .arg(cfg.port.to_string())
        .arg("-U")
        .arg(BOOTSTRAP_USER)
        .arg("-d")
        .arg("postgres")
        .arg("-tAc")
        .arg(&exists_sql)
        .output()
        .map_err(|err| format!("inspect managed redshift postgres database: {err}"))?;
    if !output.status.success() {
        let combined = combined_output(&output);
        return Err(format!(
            "inspect managed redshift postgres database: exit status {}: {}",
            exit_code_display(&output.status),
            redact_managed_postgres_secret(&combined, &cfg.password)
        ));
    }
    if String::from_utf8_lossy(&output.stdout).trim() == "1" {
        return Ok(());
    }

    let create_sql = format!(
        "create database {} owner {};",
        postgres_identifier(&cfg.database),
        postgres_identifier(&cfg.user)
    );
    run_managed_postgres_psql_script(psql_path, cfg, "postgres", &create_sql)
        .map_err(|err| format!("create managed redshift postgres database: {err}"))
}

/// Feed `script` to psql over stdin with
/// ON_ERROR_STOP=1, connecting over the unix socket dir.
fn run_managed_postgres_psql_script(
    psql_path: &Path,
    cfg: &ManagedPostgresConfig,
    database: &str,
    script: &str,
) -> Result<(), String> {
    let mut child = Command::new(psql_path)
        .arg("-h")
        .arg(&cfg.socket_dir)
        .arg("-p")
        .arg(cfg.port.to_string())
        .arg("-U")
        .arg(BOOTSTRAP_USER)
        .arg("-d")
        .arg(database)
        .arg("-v")
        .arg("ON_ERROR_STOP=1")
        .arg("-f")
        .arg("-")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| format!("run psql script: {err}"))?;

    if let Some(mut stdin) = child.stdin.take() {
        if let Err(err) = stdin.write_all(script.as_bytes()) {
            return Err(format!("run psql script: {err}"));
        }
        // Drop stdin to signal EOF before waiting.
        drop(stdin);
    }
    let output = child
        .wait_with_output()
        .map_err(|err| format!("run psql script: {err}"))?;
    if !output.status.success() {
        let combined = combined_output(&output);
        return Err(format!(
            "run psql script: exit status {}: {}",
            exit_code_display(&output.status),
            redact_managed_postgres_secret(&combined, &cfg.password)
        ));
    }
    Ok(())
}

/// Single-quote and double internal quotes.
fn postgres_string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Double-quote and double internal double-quotes.
fn postgres_identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

/// Exactly
/// `postgres://<user>:<pass>@<host>:<port>/<database>?sslmode=disable`, with
/// `net/url` userinfo encoding applied to user and password and `net/url` path
/// encoding applied to the database segment.
fn managed_postgres_dsn(cfg: &ManagedPostgresConfig) -> String {
    let user = encode_userinfo(&cfg.user);
    let pass = encode_userinfo(&cfg.password);
    let host = join_host_port(&cfg.host, cfg.port);
    let database = encode_path_segment(&cfg.database);
    format!(
        "postgres://{user}:{pass}@{host}/{database}?sslmode=disable",
        user = user,
        pass = pass,
        host = host,
        database = database,
    )
}

/// Bracket the host if it contains a colon (IPv6).
fn join_host_port(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// URL userinfo escaping (as Go's `net/url` applies to user and password).
///
/// Unescaped: ASCII letters, digits, the unreserved marks `-_.~`, and the
/// sub-delims permitted in userinfo: `$ & + , ; =`. Everything else —
/// including space, `! * ' ( ) @ : / ? # [ ] %` and all non-ASCII bytes — is
/// percent-encoded byte-wise with uppercase hex.
fn encode_userinfo(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for &b in value.as_bytes() {
        if userinfo_unescaped(b) {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(hex_upper(b >> 4));
            out.push(hex_upper(b & 0x0f));
        }
    }
    out
}

fn userinfo_unescaped(b: u8) -> bool {
    matches!(b,
        b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9'
        | b'-' | b'_' | b'.' | b'~'
        | b'$' | b'&' | b'+' | b',' | b';' | b'='
    )
}

/// URL path escaping for the database segment of the DSN.
///
/// Path keeps everything userinfo keeps, plus the additional sub-delims/gen-delims
/// permitted in a path: `: @ /`. `? # %` and non-ASCII bytes are still escaped.
fn encode_path_segment(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for &b in value.as_bytes() {
        if path_unescaped(b) {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(hex_upper(b >> 4));
            out.push(hex_upper(b & 0x0f));
        }
    }
    out
}

fn path_unescaped(b: u8) -> bool {
    userinfo_unescaped(b) || matches!(b, b':' | b'@' | b'/')
}

fn hex_upper(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        _ => (b'A' + (nibble - 10)) as char,
    }
}

/// Replace every occurrence of the password
/// with "redacted"; empty secret is a no-op.
fn redact_managed_postgres_secret(value: &str, secret: &str) -> String {
    if secret.is_empty() {
        return value.to_string();
    }
    value.replace(secret, "redacted")
}

/// 15s deadline, 300ms dial timeout, 100ms poll.
fn wait_for_managed_postgres_tcp(host: &str, port: u16) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(15);
    let addr = join_host_port(host, port);
    let resolved: std::net::SocketAddr = addr
        .parse()
        .map_err(|err| format!("resolve managed postgres addr {addr}: {err}"))?;
    let mut last_err = String::from("timed out waiting for managed postgres");
    while Instant::now() < deadline {
        match TcpStream::connect_timeout(&resolved, Duration::from_millis(300)) {
            Ok(_conn) => return Ok(()),
            Err(err) => last_err = err.to_string(),
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(last_err)
}

// ---------------------------------------------------------------------------
// Process control helpers (unix)
// ---------------------------------------------------------------------------

/// Send SIGINT to a child process.
fn signal_interrupt(child: &Child) -> Result<(), String> {
    let pid = child.id() as i32;
    // std has no SIGINT API; call the libc `kill` syscall directly (linked via
    // the C ABI, no crate dependency). 2 == SIGINT on every unix platform
    // devcloud targets (Linux/macOS). SAFETY: a plain syscall with a valid pid
    // and a fixed signal number; no memory is shared.
    let rc = unsafe { kill(pid, 2) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error().to_string())
    }
}

extern "C" {
    /// libc `kill(2)`.
    fn kill(pid: i32, sig: i32) -> i32;
}

/// Wait for the child up to `timeout`, polling exit status. Returns `None` on
/// timeout.
fn wait_with_timeout(
    child: &mut Child,
    timeout: Duration,
) -> Option<Result<std::process::ExitStatus, String>> {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(Ok(status)),
            Ok(None) => {
                if Instant::now() >= deadline {
                    return None;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(err) => return Some(Err(format!("wait managed postgres: {err}"))),
        }
    }
}

/// A process terminated by SIGINT is the expected shutdown path.
fn status_is_interrupt(status: &std::process::ExitStatus) -> bool {
    use std::os::unix::process::ExitStatusExt;
    status.signal() == Some(2)
}

// ---------------------------------------------------------------------------
// Command-output + path helpers
// ---------------------------------------------------------------------------

/// Combined command output: stdout then stderr.
fn combined_output(output: &std::process::Output) -> String {
    let mut combined = String::from_utf8_lossy(&output.stdout).into_owned();
    combined.push_str(&String::from_utf8_lossy(&output.stderr));
    combined
}

/// Render an exit code as an "exit status N" suffix.
fn exit_code_display(status: &std::process::ExitStatus) -> String {
    match status.code() {
        Some(code) => code.to_string(),
        None => {
            use std::os::unix::process::ExitStatusExt;
            match status.signal() {
                Some(sig) => format!("signal {sig}"),
                None => "unknown".to_string(),
            }
        }
    }
}

/// chmod a directory to 0700 (set explicitly after creation
/// because create_dir_all does not apply a custom mode portably).
fn set_dir_mode_0700(path: &str) -> Result<(), String> {
    let mut perms = fs::metadata(path)
        .map_err(|err| format!("inspect managed redshift postgres directory: {err}"))?
        .permissions();
    perms.set_mode(0o700);
    fs::set_permissions(path, perms)
        .map_err(|err| format!("secure managed redshift postgres directory: {err}"))
}

#[cfg(test)]
mod migration_tests {
    use super::*;

    #[test]
    fn a_previous_cluster_must_be_reconciled_before_startup() {
        let workspace = std::env::temp_dir().join(format!(
            "devcloud-managed-postgres-migration-{}",
            std::process::id()
        ));
        fs::create_dir(&workspace).unwrap();
        let mut cfg = Config::default();
        cfg.storage.path = workspace.join("storage").to_string_lossy().into_owned();
        cfg.services.redshift.data_dir = "./.devcloud/rs".into();
        let current = workspace.join(".devcloud/rs/postgres");
        let storage = Path::new(&cfg.storage.path);
        let previous = storage
            .join(&cfg.services.redshift.data_dir)
            .join("postgres");

        check_previous_cluster_location(&cfg, &current).unwrap();
        fs::create_dir_all(&previous).unwrap();
        fs::write(previous.join("PG_VERSION"), b"16\n").unwrap();
        for current_exists in [false, true] {
            if current_exists {
                fs::create_dir_all(&current).unwrap();
                fs::write(current.join("PG_VERSION"), b"17\n").unwrap();
            }
            let err = check_previous_cluster_location(&cfg, &current).unwrap_err();
            assert!(err.contains(previous.to_str().unwrap()));
            assert!(err.contains(current.to_str().unwrap()));
            assert_eq!(fs::read(previous.join("PG_VERSION")).unwrap(), b"16\n");
        }

        assert_eq!(fs::read(current.join("PG_VERSION")).unwrap(), b"17\n");
        fs::create_dir(storage.join("subdir")).unwrap();
        cfg.services.redshift.data_dir = "subdir/../.devcloud/rs".into();
        assert!(check_previous_cluster_location(&cfg, &current).is_err());
        check_previous_cluster_location(&cfg, &previous).unwrap();
        fs::remove_dir_all(workspace).unwrap();
    }
}
