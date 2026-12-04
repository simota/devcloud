//! `.devcloud/config.yaml`: the `Config` model, its defaults, the loader, the
//! writer `devcloud init` uses, and `up`'s service selection.
//!
//! - `default_config()` — values used for every key the file does not set.
//! - `load_config()` — a small YAML subset, not a general YAML parser: indent is
//!   leading spaces / 2, a key with no value opens a section, `key: value` is cut
//!   at the first colon, one pair of surrounding double quotes is removed from
//!   every value, and keys this module does not know are ignored. A
//!   malformed line or an unparsable/out-of-range value is an error.
//! - `apply_config_value()` — the per-key table: the accepted spellings, value
//!   types, and range checks of every supported key.
//! - `default_config_yaml()` — the file `init` writes on a new workspace; the
//!   README "Configuration" sample is checked against it.
//! - `service_names()` / `apply_service_selection()` — `devcloud up <service>`.

use std::collections::HashMap;
use std::fs;
use std::io::{self, BufRead};
use std::path::{Component, Path, PathBuf};

// ---------------------------------------------------------------------------
// Config struct types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub server: ServerConfig,
    pub auth: AuthConfig,
    pub storage: StorageConfig,
    pub services: ServicesConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ServerConfig {
    pub smtp_port: i32,
    pub smtps_port: i32,
    pub imap_port: i32,
    pub imaps_port: i32,
    pub pop3_port: i32,
    pub pop3s_port: i32,
    pub mail_http_port: i32,
    pub dashboard_port: i32,
    pub event_relay_port: i32,
    pub s3_port: i32,
    pub gcs_port: i32,
    pub dynamodb_port: i32,
    pub dax_port: u16,
    pub bigquery_port: i32,
    pub bigquery_storage_port: i32,
    pub redshift_port: i32,
    pub redshift_api_port: i32,
    pub redis_port: i32,
    pub redis_http_port: i32,
    pub sqs_port: i32,
    pub pubsub_grpc_port: i32,
    pub pubsub_rest_port: i32,
    pub app_auto_scaling_port: i32,
    pub ssm_port: i32,
    pub sts_port: i32,
    pub lambda_port: i32,
    pub cloud_run_port: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AuthConfig {
    pub smtp: SmtpAuthConfig,
    pub s3: S3AuthConfig,
    pub gcs: GcsAuthConfig,
    pub dynamodb: DynamoDbAuthConfig,
    pub bigquery: BigQueryAuthConfig,
    pub redshift: RedshiftAuthConfig,
    pub redis: RedisAuthConfig,
    pub sqs: SqsAuthConfig,
    pub pubsub: PubSubAuthConfig,
    pub app_auto_scaling: AppAutoScalingAuthConfig,
    pub ssm: AwsAuthConfig,
    pub sts: AwsAuthConfig,
    pub lambda: LambdaAuthConfig,
    pub cloud_run: CloudRunAuthConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SmtpAuthConfig {
    pub mode: String,
    pub username: String,
    pub password: String,
    pub accounts: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct S3AuthConfig {
    pub mode: String,
    pub access_key_id: String,
    pub secret_access_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GcsAuthConfig {
    pub mode: String,
    pub project: String,
    pub bearer_token: String,
    /// Strict-mode extra bearer tokens: `token=member[,token=member...]`.
    pub principals: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DynamoDbAuthConfig {
    pub mode: String,
    pub access_key_id: String,
    pub secret_access_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BigQueryAuthConfig {
    pub mode: String,
    pub project: String,
    pub bearer_token: String,
    /// Strict-mode extra bearer tokens: `token=member[,token=member...]`.
    pub principals: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RedshiftAuthConfig {
    pub mode: String,
    pub user: String,
    pub password: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub account_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RedisAuthConfig {
    pub mode: String,
    pub password: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SqsAuthConfig {
    pub mode: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub account_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PubSubAuthConfig {
    pub mode: String,
    pub project_id: String,
    pub bearer_token: String,
    /// Strict-mode extra bearer tokens: `token=member[,token=member...]`.
    pub principals: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AppAutoScalingAuthConfig {
    pub mode: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub account_id: String,
}

/// SigV4 auth settings shared by SSM and STS.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AwsAuthConfig {
    pub mode: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub account_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LambdaAuthConfig {
    pub mode: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub account_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CloudRunAuthConfig {
    pub mode: String,
    pub bearer_token: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StorageConfig {
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ServicesConfig {
    pub mail: MailServiceConfig,
    pub s3: S3ServiceConfig,
    pub gcs: GcsServiceConfig,
    pub dynamodb: DynamoDbServiceConfig,
    pub bigquery: BigQueryServiceConfig,
    pub redshift: RedshiftServiceConfig,
    pub redis: RedisServiceConfig,
    pub sqs: SqsServiceConfig,
    pub pubsub: PubSubServiceConfig,
    pub app_auto_scaling: AppAutoScalingServiceConfig,
    pub ssm: AwsServiceConfig,
    pub sts: AwsServiceConfig,
    pub lambda: LambdaServiceConfig,
    pub cloud_run: CloudRunServiceConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MailServiceConfig {
    pub enabled: bool,
    pub max_message_bytes: i64,
    pub tls: MailTlsConfig,
}

/// TLS settings for Mail listeners (SMTP STARTTLS/SMTPS, IMAP STARTTLS/IMAPS,
/// POP3 STLS/POP3S). When `enabled` or `require` is true with no PEM files,
/// devcloud generates a local self-signed certificate in memory.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MailTlsConfig {
    pub enabled: bool,
    pub cert_file: String,
    pub key_file: String,
    /// Refuse auth and mail commands until TLS is negotiated.
    pub require: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct S3ServiceConfig {
    pub enabled: bool,
    pub region: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GcsServiceConfig {
    pub enabled: bool,
    pub project: String,
    pub location: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DynamoDbServiceConfig {
    pub enabled: bool,
    pub region: String,
    pub max_item_bytes: i64,
    pub max_tables: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BigQueryServiceConfig {
    pub enabled: bool,
    pub project: String,
    pub location: String,
    pub max_rows_per_table: i64,
    pub max_request_bytes: i64,
    pub query: BigQueryQueryConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BigQueryQueryConfig {
    pub max_result_rows: i32,
    pub default_use_legacy_sql: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RedshiftServiceConfig {
    pub enabled: bool,
    pub region: String,
    pub cluster_identifier: String,
    pub database: String,
    pub data_dir: String,
    pub node_type: String,
    pub number_of_nodes: i32,
    pub max_statement_bytes: i64,
    pub backend: RedshiftBackendConfig,
    pub copy_unload: RedshiftCopyUnloadConfig,
    pub tls: RedshiftTlsConfig,
}

/// TLS for the Redshift SQL endpoint: PEM files the user supplies.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RedshiftTlsConfig {
    pub cert_file: String,
    pub key_file: String,
    /// Refuse SQL clients that do not negotiate TLS.
    pub require: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RedshiftBackendConfig {
    pub kind: String,
    pub mode: String,
    pub external_dsn: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RedshiftCopyUnloadConfig {
    pub max_input_row_bytes: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RedisServiceConfig {
    pub enabled: bool,
    pub mode: String,
    pub binary_path: String,
    pub external_url: String,
    pub external_tls_ca_file: String,
    pub data_dir: String,
    pub max_memory_mb: i32,
    pub append_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SqsServiceConfig {
    pub enabled: bool,
    pub region: String,
    pub queue_url_host: String,
    pub max_queues: i32,
    pub max_message_bytes: i64,
    pub max_receive_batch_size: i32,
    pub default_visibility_timeout_seconds: i32,
    pub default_delay_seconds: i32,
    pub default_message_retention_seconds: i32,
    pub default_receive_wait_time_seconds: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AppAutoScalingServiceConfig {
    pub enabled: bool,
    pub region: String,
}

/// Enabled flag + region for SSM and STS.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AwsServiceConfig {
    pub enabled: bool,
    pub region: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LambdaServiceConfig {
    pub enabled: bool,
    pub region: String,
    /// Credentials handed to every handler (`AWS_ACCESS_KEY_ID` & co.). Empty
    /// key id / secret = none.
    pub function_access_key_id: String,
    pub function_secret_access_key: String,
    pub function_session_token: String,
    /// Stand-in for Lambda's `/opt` (layer contents). Empty = `/opt`.
    pub opt_dir: String,
    /// Seconds an idle execution environment stays warm; `None` = the
    /// service default, 0 = every invocation is a cold start.
    pub idle_timeout_seconds: Option<u32>,
    /// Run `PackageType: Image` functions with `docker run`.
    pub docker: bool,
    /// Docker network devcloud runs on (when devcloud itself is a container).
    pub docker_network: String,
    /// Auth mode for `AWS_IAM` function URLs; empty follows `auth.lambda.mode`.
    pub url_auth_mode: String,
    /// Print every invocation's log to devcloud's stdout.
    pub log_invocations: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CloudRunServiceConfig {
    pub enabled: bool,
    pub project: String,
    pub region: String,
    /// Run image-only containers (no `command`) with `docker run`.
    pub docker: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PubSubServiceConfig {
    pub enabled: bool,
    pub project: String,
    pub data_dir: String,
    pub message_data_dir: String,
    pub default_ack_deadline_seconds: i32,
    pub message_retention_seconds: i32,
    pub max_ack_deadline_seconds: i32,
    pub max_pull_messages: i32,
    pub enable_rest: bool,
    pub enable_streaming_pull: bool,
}

// ---------------------------------------------------------------------------
// Defaults
// ---------------------------------------------------------------------------

pub fn default_config() -> Config {
    Config {
        server: ServerConfig {
            smtp_port: 11025,
            smtps_port: 0,
            imap_port: 11143,
            imaps_port: 0,
            pop3_port: 11110,
            pop3s_port: 0,
            mail_http_port: 11080,
            dashboard_port: 18025,
            event_relay_port: 18027,
            s3_port: 14566,
            gcs_port: 14443,
            dynamodb_port: 18000,
            dax_port: 8111,
            bigquery_port: 19050,
            bigquery_storage_port: 19051,
            redshift_port: 15439,
            redshift_api_port: 19099,
            redis_port: 16379,
            redis_http_port: 16380,
            sqs_port: 19324,
            pubsub_grpc_port: 18085,
            pubsub_rest_port: 18086,
            app_auto_scaling_port: 18030,
            ssm_port: 18031,
            sts_port: 18032,
            lambda_port: 19010,
            cloud_run_port: 18095,
        },
        auth: AuthConfig {
            smtp: SmtpAuthConfig {
                mode: "relaxed".to_string(),
                username: "dev".to_string(),
                password: "dev".to_string(),
                accounts: String::new(),
            },
            s3: S3AuthConfig {
                mode: "relaxed".to_string(),
                access_key_id: "dev".to_string(),
                secret_access_key: "dev".to_string(),
            },
            gcs: GcsAuthConfig {
                mode: "relaxed".to_string(),
                project: "devcloud".to_string(),
                bearer_token: String::new(),
                principals: String::new(),
            },
            dynamodb: DynamoDbAuthConfig {
                mode: "relaxed".to_string(),
                access_key_id: "dev".to_string(),
                secret_access_key: "dev".to_string(),
            },
            bigquery: BigQueryAuthConfig {
                mode: "relaxed".to_string(),
                project: "devcloud".to_string(),
                bearer_token: "dev".to_string(),
                principals: String::new(),
            },
            redshift: RedshiftAuthConfig {
                mode: "relaxed".to_string(),
                user: "dev".to_string(),
                password: "dev".to_string(),
                access_key_id: "dev".to_string(),
                secret_access_key: "dev".to_string(),
                account_id: "000000000000".to_string(),
            },
            redis: RedisAuthConfig {
                mode: "relaxed".to_string(),
                password: String::new(),
            },
            sqs: SqsAuthConfig {
                mode: "relaxed".to_string(),
                access_key_id: "dev".to_string(),
                secret_access_key: "dev".to_string(),
                account_id: "000000000000".to_string(),
            },
            pubsub: PubSubAuthConfig {
                mode: "relaxed".to_string(),
                project_id: "devcloud".to_string(),
                bearer_token: "dev".to_string(),
                principals: String::new(),
            },
            app_auto_scaling: AppAutoScalingAuthConfig {
                mode: "relaxed".to_string(),
                access_key_id: "dev".to_string(),
                secret_access_key: "dev".to_string(),
                account_id: "000000000000".to_string(),
            },
            ssm: AwsAuthConfig {
                mode: "relaxed".to_string(),
                access_key_id: "dev".to_string(),
                secret_access_key: "dev".to_string(),
                account_id: "000000000000".to_string(),
            },
            sts: AwsAuthConfig {
                mode: "relaxed".to_string(),
                access_key_id: "dev".to_string(),
                secret_access_key: "dev".to_string(),
                account_id: "000000000000".to_string(),
            },
            lambda: LambdaAuthConfig {
                mode: "relaxed".to_string(),
                access_key_id: "dev".to_string(),
                secret_access_key: "dev".to_string(),
                account_id: "000000000000".to_string(),
            },
            cloud_run: CloudRunAuthConfig {
                mode: "relaxed".to_string(),
                bearer_token: "dev".to_string(),
            },
        },
        storage: StorageConfig {
            path: ".devcloud/data".to_string(),
        },
        services: ServicesConfig {
            mail: MailServiceConfig {
                enabled: true,
                max_message_bytes: 10 * 1024 * 1024,
                tls: MailTlsConfig::default(),
            },
            s3: S3ServiceConfig {
                enabled: true,
                region: "us-east-1".to_string(),
            },
            gcs: GcsServiceConfig {
                enabled: true,
                project: "devcloud".to_string(),
                location: "US".to_string(),
            },
            dynamodb: DynamoDbServiceConfig {
                enabled: true,
                region: "us-east-1".to_string(),
                max_item_bytes: 400000,
                max_tables: 256,
            },
            bigquery: BigQueryServiceConfig {
                enabled: true,
                project: "devcloud".to_string(),
                location: "US".to_string(),
                max_rows_per_table: 1000000,
                max_request_bytes: 10 * 1024 * 1024,
                query: BigQueryQueryConfig {
                    max_result_rows: 10000,
                    default_use_legacy_sql: false,
                },
            },
            redshift: RedshiftServiceConfig {
                enabled: true,
                region: "us-east-1".to_string(),
                cluster_identifier: "devcloud".to_string(),
                database: "dev".to_string(),
                data_dir: "redshift".to_string(),
                node_type: "dc2.large".to_string(),
                number_of_nodes: 1,
                max_statement_bytes: 16 * 1024 * 1024,
                backend: RedshiftBackendConfig {
                    kind: "postgres".to_string(),
                    mode: "managed".to_string(),
                    external_dsn: String::new(),
                },
                copy_unload: RedshiftCopyUnloadConfig {
                    max_input_row_bytes: 4 * 1024 * 1024,
                },
                tls: RedshiftTlsConfig::default(),
            },
            redis: RedisServiceConfig {
                enabled: false,
                mode: "managed".to_string(),
                binary_path: String::new(),
                external_url: String::new(),
                external_tls_ca_file: String::new(),
                data_dir: "redis".to_string(),
                max_memory_mb: 256,
                append_only: false,
            },
            sqs: SqsServiceConfig {
                enabled: true,
                region: "us-east-1".to_string(),
                queue_url_host: "127.0.0.1".to_string(),
                max_queues: 256,
                max_message_bytes: 1024 * 1024,
                max_receive_batch_size: 10,
                default_visibility_timeout_seconds: 30,
                default_delay_seconds: 0,
                default_message_retention_seconds: 345600,
                default_receive_wait_time_seconds: 0,
            },
            pubsub: PubSubServiceConfig {
                enabled: true,
                project: "devcloud".to_string(),
                data_dir: String::new(),
                message_data_dir: String::new(),
                default_ack_deadline_seconds: 10,
                message_retention_seconds: 604800,
                max_ack_deadline_seconds: 600,
                max_pull_messages: 1000,
                enable_rest: true,
                enable_streaming_pull: true,
            },
            app_auto_scaling: AppAutoScalingServiceConfig {
                enabled: true,
                region: "us-east-1".to_string(),
            },
            ssm: AwsServiceConfig {
                enabled: true,
                region: "us-east-1".to_string(),
            },
            sts: AwsServiceConfig {
                enabled: true,
                region: "us-east-1".to_string(),
            },
            lambda: LambdaServiceConfig {
                enabled: true,
                region: "us-east-1".to_string(),
                ..Default::default()
            },
            cloud_run: CloudRunServiceConfig {
                enabled: true,
                project: "devcloud".to_string(),
                region: "us-central1".to_string(),
                docker: false,
            },
        },
    }
}

impl Default for Config {
    fn default() -> Self {
        default_config()
    }
}

// ---------------------------------------------------------------------------
// Loader
// ---------------------------------------------------------------------------

/// Loads `path` over `default_config()`. A missing file yields the defaults.
/// Any malformed line / unparsable value → Err.
pub fn load_config(path: &str) -> io::Result<Config> {
    match fs::File::open(path) {
        Ok(file) => parse_config(io::BufReader::new(file)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(default_config()),
        Err(err) => Err(io::Error::new(err.kind(), format!("open config: {err}"))),
    }
}

/// Parses config text over `default_config()` (see the module docs for the
/// accepted subset).
fn parse_config(reader: impl BufRead) -> io::Result<Config> {
    let mut cfg = default_config();
    // section is the current key path stack (one entry per indent level).
    let mut section: Vec<String> = Vec::new();
    for line_result in reader.lines() {
        let raw = match line_result {
            Ok(l) => l,
            Err(err) => return Err(io::Error::new(err.kind(), format!("read config: {err}"))),
        };
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        let indent = leading_spaces(&raw) / 2;
        let (key, value, ok) = cut(line, ':');
        if !ok {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("parse config line {:?}: missing ':'", raw),
            ));
        }
        let key = key.trim().to_string();
        let value = value.trim().to_string();

        if value.is_empty() {
            // Section header; it may open at most one level deeper.
            if indent > section.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("parse config line {:?}: unexpected indentation", raw),
                ));
            }
            section.truncate(indent);
            section.push(key);
            continue;
        }

        let take = indent.min(section.len());
        let mut path_keys: Vec<String> = section[..take].to_vec();
        path_keys.push(key);
        apply_config_value(&mut cfg, &path_keys, &value)?;
    }
    Ok(cfg)
}

/// Count of leading ' ' characters (tabs do not indent).
fn leading_spaces(value: &str) -> usize {
    value.bytes().take_while(|&b| b == b' ').count()
}

/// Split on the first occurrence of `sep`.
/// Returns (before, after, found). When not found, before = s, after = "".
fn cut(s: &str, sep: char) -> (&str, &str, bool) {
    match s.find(sep) {
        Some(i) => (&s[..i], &s[i + sep.len_utf8()..], true),
        None => (s, "", false),
    }
}

// ---------------------------------------------------------------------------
// Per-key dispatch
// ---------------------------------------------------------------------------

/// Parse directly into the destination integer type so bounds are checked before
/// validation or assignment. In particular, i32 fields must not wrap via `as`,
/// while i64 byte/capacity limits retain their full supported range.
fn parse_int<T: std::str::FromStr>(field: &str, value: &str) -> io::Result<T> {
    value.parse::<T>().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("parse {field}: invalid integer {value:?}"),
        )
    })
}

/// Accepts 1,t,T,TRUE,true,True and
/// 0,f,F,FALSE,false,False. Anything else is an error.
fn parse_bool(field: &str, value: &str) -> io::Result<bool> {
    match value {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("parse {field}: invalid bool {value:?}"),
        )),
    }
}

fn err_positive(field: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("parse {field}: must be positive"),
    )
}

fn err_non_negative(field: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("parse {field}: must be non-negative"),
    )
}

/// The value with surrounding whitespace and one pair of surrounding double
/// quotes removed, so `password: ""` is empty and `region: "us-east-1"` is
/// `us-east-1` for every key.
fn unquote(value: &str) -> &str {
    let value = value.trim();
    value
        .strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .unwrap_or(value)
}

pub fn apply_config_value(cfg: &mut Config, path: &[String], value: &str) -> io::Result<()> {
    let value = unquote(value);
    let key = path.join(".");
    match key.as_str() {
        "server.smtpPort" => cfg.server.smtp_port = parse_int("server.smtpPort", value)?,
        "server.smtpsPort" => cfg.server.smtps_port = parse_int("server.smtpsPort", value)?,
        "server.imapPort" => cfg.server.imap_port = parse_int("server.imapPort", value)?,
        "server.imapsPort" => cfg.server.imaps_port = parse_int("server.imapsPort", value)?,
        "server.pop3Port" => cfg.server.pop3_port = parse_int("server.pop3Port", value)?,
        "server.pop3sPort" => cfg.server.pop3s_port = parse_int("server.pop3sPort", value)?,
        "server.mailHttpPort" | "server.mailHTTPPort" => {
            cfg.server.mail_http_port = parse_int("server.mailHttpPort", value)?
        }
        "server.dashboardPort" => {
            cfg.server.dashboard_port = parse_int("server.dashboardPort", value)?
        }
        "server.eventRelayPort" => {
            cfg.server.event_relay_port = parse_int("server.eventRelayPort", value)?
        }
        "server.s3Port" => cfg.server.s3_port = parse_int("server.s3Port", value)?,
        "server.gcsPort" => cfg.server.gcs_port = parse_int("server.gcsPort", value)?,
        "server.dynamodbPort" => {
            cfg.server.dynamodb_port = parse_int("server.dynamodbPort", value)?
        }
        "server.daxPort" => cfg.server.dax_port = parse_int("server.daxPort", value)?,
        "server.bigqueryPort" | "server.bigQueryPort" => {
            cfg.server.bigquery_port = parse_int("server.bigQueryPort", value)?
        }
        "server.bigqueryStoragePort" => {
            cfg.server.bigquery_storage_port = parse_int("server.bigqueryStoragePort", value)?
        }
        "server.redshiftPort" => {
            cfg.server.redshift_port = parse_int("server.redshiftPort", value)?
        }
        "server.redshiftAPIPort" | "server.redshiftApiPort" => {
            cfg.server.redshift_api_port = parse_int("server.redshiftAPIPort", value)?
        }
        "server.redisPort" => cfg.server.redis_port = parse_int("server.redisPort", value)?,
        "server.redisHttpPort" | "server.redisHTTPPort" => {
            cfg.server.redis_http_port = parse_int("server.redisHttpPort", value)?
        }
        "server.sqsPort" => cfg.server.sqs_port = parse_int("server.sqsPort", value)?,
        "server.pubsubGrpcPort" => {
            cfg.server.pubsub_grpc_port = parse_int("server.pubsubGrpcPort", value)?
        }
        "server.pubsubRestPort" => {
            cfg.server.pubsub_rest_port = parse_int("server.pubsubRestPort", value)?
        }
        "server.appAutoScalingPort" => {
            cfg.server.app_auto_scaling_port = parse_int("server.appAutoScalingPort", value)?
        }
        "server.ssmPort" => cfg.server.ssm_port = parse_int("server.ssmPort", value)?,
        "server.stsPort" => cfg.server.sts_port = parse_int("server.stsPort", value)?,
        "server.lambdaPort" => cfg.server.lambda_port = parse_int("server.lambdaPort", value)?,
        "server.cloudRunPort" => {
            cfg.server.cloud_run_port = parse_int("server.cloudRunPort", value)?
        }
        "auth.smtp.mode" => cfg.auth.smtp.mode = value.to_string(),
        "auth.smtp.user" => cfg.auth.smtp.username = value.to_string(),
        "auth.smtp.password" => cfg.auth.smtp.password = value.to_string(),
        "auth.smtp.accounts" => cfg.auth.smtp.accounts = value.to_string(),
        "auth.s3.mode" => cfg.auth.s3.mode = value.to_string(),
        "auth.s3.accessKeyId" => cfg.auth.s3.access_key_id = value.to_string(),
        "auth.s3.secretAccessKey" => cfg.auth.s3.secret_access_key = value.to_string(),
        "auth.gcs.mode" => cfg.auth.gcs.mode = value.to_string(),
        "auth.gcs.project" => cfg.auth.gcs.project = value.to_string(),
        "auth.gcs.bearerToken" => cfg.auth.gcs.bearer_token = value.to_string(),
        "auth.gcs.principals" => cfg.auth.gcs.principals = value.to_string(),
        "auth.dynamodb.mode" => cfg.auth.dynamodb.mode = value.to_string(),
        "auth.dynamodb.accessKeyId" => cfg.auth.dynamodb.access_key_id = value.to_string(),
        "auth.dynamodb.secretAccessKey" => cfg.auth.dynamodb.secret_access_key = value.to_string(),
        "auth.bigquery.mode" => cfg.auth.bigquery.mode = value.to_string(),
        "auth.bigquery.project" => cfg.auth.bigquery.project = value.to_string(),
        "auth.bigquery.bearerToken" => cfg.auth.bigquery.bearer_token = value.to_string(),
        "auth.bigquery.principals" => cfg.auth.bigquery.principals = value.to_string(),
        "auth.redshift.mode" => cfg.auth.redshift.mode = value.to_string(),
        "auth.redshift.user" => cfg.auth.redshift.user = value.to_string(),
        "auth.redshift.password" => cfg.auth.redshift.password = value.to_string(),
        "auth.redshift.accessKeyId" => cfg.auth.redshift.access_key_id = value.to_string(),
        "auth.redshift.secretAccessKey" => cfg.auth.redshift.secret_access_key = value.to_string(),
        "auth.redshift.accountId" => cfg.auth.redshift.account_id = value.to_string(),
        "auth.redis.mode" => cfg.auth.redis.mode = value.to_string(),
        "auth.redis.password" => cfg.auth.redis.password = value.to_string(),
        "auth.sqs.mode" => cfg.auth.sqs.mode = value.to_string(),
        "auth.sqs.accessKeyId" => cfg.auth.sqs.access_key_id = value.to_string(),
        "auth.sqs.secretAccessKey" => cfg.auth.sqs.secret_access_key = value.to_string(),
        "auth.sqs.accountId" => cfg.auth.sqs.account_id = value.to_string(),
        "auth.pubsub.mode" => cfg.auth.pubsub.mode = value.to_string(),
        "auth.pubsub.projectID" | "auth.pubsub.projectId" => {
            cfg.auth.pubsub.project_id = value.to_string()
        }
        "auth.pubsub.bearerToken" => cfg.auth.pubsub.bearer_token = value.to_string(),
        "auth.pubsub.principals" => cfg.auth.pubsub.principals = value.to_string(),
        "auth.appAutoScaling.mode" => cfg.auth.app_auto_scaling.mode = value.to_string(),
        "auth.appAutoScaling.accessKeyId" => {
            cfg.auth.app_auto_scaling.access_key_id = value.to_string()
        }
        "auth.appAutoScaling.secretAccessKey" => {
            cfg.auth.app_auto_scaling.secret_access_key = value.to_string()
        }
        "auth.appAutoScaling.accountId" => cfg.auth.app_auto_scaling.account_id = value.to_string(),
        "auth.ssm.mode" => cfg.auth.ssm.mode = value.to_string(),
        "auth.ssm.accessKeyId" => cfg.auth.ssm.access_key_id = value.to_string(),
        "auth.ssm.secretAccessKey" => cfg.auth.ssm.secret_access_key = value.to_string(),
        "auth.ssm.accountId" => cfg.auth.ssm.account_id = value.to_string(),
        "auth.sts.mode" => cfg.auth.sts.mode = value.to_string(),
        "auth.sts.accessKeyId" => cfg.auth.sts.access_key_id = value.to_string(),
        "auth.sts.secretAccessKey" => cfg.auth.sts.secret_access_key = value.to_string(),
        "auth.sts.accountId" => cfg.auth.sts.account_id = value.to_string(),
        "auth.lambda.mode" => cfg.auth.lambda.mode = value.to_string(),
        "auth.lambda.accessKeyId" => cfg.auth.lambda.access_key_id = value.to_string(),
        "auth.lambda.secretAccessKey" => cfg.auth.lambda.secret_access_key = value.to_string(),
        "auth.lambda.accountId" => cfg.auth.lambda.account_id = value.to_string(),
        "auth.cloudRun.mode" => cfg.auth.cloud_run.mode = value.to_string(),
        "auth.cloudRun.bearerToken" => cfg.auth.cloud_run.bearer_token = value.to_string(),
        "storage.path" => cfg.storage.path = value.to_string(),
        "services.mail.enabled" => {
            cfg.services.mail.enabled = parse_bool("services.mail.enabled", value)?
        }
        "services.mail.maxMessageBytes" => {
            let n = parse_int("services.mail.maxMessageBytes", value)?;
            if n <= 0 {
                return Err(err_positive("services.mail.maxMessageBytes"));
            }
            cfg.services.mail.max_message_bytes = n;
        }
        "services.mail.tls.enabled" => {
            cfg.services.mail.tls.enabled = parse_bool("services.mail.tls.enabled", value)?
        }
        "services.mail.tls.certFile" => {
            cfg.services.mail.tls.cert_file = value.to_string();
        }
        "services.mail.tls.keyFile" => {
            cfg.services.mail.tls.key_file = value.to_string();
        }
        "services.mail.tls.require" => {
            cfg.services.mail.tls.require = parse_bool("services.mail.tls.require", value)?
        }
        "services.s3.enabled" => {
            cfg.services.s3.enabled = parse_bool("services.s3.enabled", value)?
        }
        "services.s3.region" => cfg.services.s3.region = value.to_string(),
        "services.gcs.enabled" => {
            cfg.services.gcs.enabled = parse_bool("services.gcs.enabled", value)?
        }
        "services.gcs.project" => cfg.services.gcs.project = value.to_string(),
        "services.gcs.location" => cfg.services.gcs.location = value.to_string(),
        "services.dynamodb.enabled" => {
            cfg.services.dynamodb.enabled = parse_bool("services.dynamodb.enabled", value)?
        }
        "services.dynamodb.region" => cfg.services.dynamodb.region = value.to_string(),
        "services.dynamodb.maxItemBytes" => {
            let n = parse_int("services.dynamodb.maxItemBytes", value)?;
            if n <= 0 {
                return Err(err_positive("services.dynamodb.maxItemBytes"));
            }
            cfg.services.dynamodb.max_item_bytes = n;
        }
        "services.dynamodb.maxTables" => {
            let n = parse_int("services.dynamodb.maxTables", value)?;
            if n <= 0 {
                return Err(err_positive("services.dynamodb.maxTables"));
            }
            cfg.services.dynamodb.max_tables = n;
        }
        "services.bigquery.enabled" => {
            cfg.services.bigquery.enabled = parse_bool("services.bigquery.enabled", value)?
        }
        "services.bigquery.project" => cfg.services.bigquery.project = value.to_string(),
        "services.bigquery.location" => cfg.services.bigquery.location = value.to_string(),
        "services.bigquery.maxRowsPerTable" => {
            let n = parse_int("services.bigquery.maxRowsPerTable", value)?;
            if n <= 0 {
                return Err(err_positive("services.bigquery.maxRowsPerTable"));
            }
            cfg.services.bigquery.max_rows_per_table = n;
        }
        "services.bigquery.maxRequestBytes" => {
            let n = parse_int("services.bigquery.maxRequestBytes", value)?;
            if n <= 0 {
                return Err(err_positive("services.bigquery.maxRequestBytes"));
            }
            cfg.services.bigquery.max_request_bytes = n;
        }
        "services.bigquery.query.maxResultRows" => {
            let n = parse_int("services.bigquery.query.maxResultRows", value)?;
            if n <= 0 {
                return Err(err_positive("services.bigquery.query.maxResultRows"));
            }
            cfg.services.bigquery.query.max_result_rows = n;
        }
        "services.bigquery.query.defaultUseLegacySql" => {
            cfg.services.bigquery.query.default_use_legacy_sql =
                parse_bool("services.bigquery.query.defaultUseLegacySql", value)?
        }
        "services.redshift.enabled" => {
            cfg.services.redshift.enabled = parse_bool("services.redshift.enabled", value)?
        }
        "services.redshift.region" => cfg.services.redshift.region = value.to_string(),
        "services.redshift.clusterIdentifier" => {
            cfg.services.redshift.cluster_identifier = value.to_string()
        }
        "services.redshift.database" => cfg.services.redshift.database = value.to_string(),
        "services.redshift.dataDir" => cfg.services.redshift.data_dir = value.to_string(),
        "services.redshift.nodeType" => cfg.services.redshift.node_type = value.to_string(),
        "services.redshift.numberOfNodes" => {
            let n = parse_int("services.redshift.numberOfNodes", value)?;
            if n <= 0 {
                return Err(err_positive("services.redshift.numberOfNodes"));
            }
            cfg.services.redshift.number_of_nodes = n;
        }
        "services.redshift.maxStatementBytes" => {
            let n = parse_int("services.redshift.maxStatementBytes", value)?;
            if n <= 0 {
                return Err(err_positive("services.redshift.maxStatementBytes"));
            }
            cfg.services.redshift.max_statement_bytes = n;
        }
        "services.redshift.backend.kind" => cfg.services.redshift.backend.kind = value.to_string(),
        "services.redshift.backend.mode" => cfg.services.redshift.backend.mode = value.to_string(),
        "services.redshift.backend.externalDsn"
        | "services.redshift.backend.externalDSN"
        | "services.redshift.backend.postgresDsn"
        | "services.redshift.backend.postgresDSN" => {
            cfg.services.redshift.backend.external_dsn = value.to_string()
        }
        "services.redshift.tls.certFile" => cfg.services.redshift.tls.cert_file = value.to_string(),
        "services.redshift.tls.keyFile" => cfg.services.redshift.tls.key_file = value.to_string(),
        "services.redshift.tls.require" => {
            cfg.services.redshift.tls.require = parse_bool("services.redshift.tls.require", value)?
        }
        "services.redshift.copyUnload.maxInputRowBytes" => {
            let n = parse_int("services.redshift.copyUnload.maxInputRowBytes", value)?;
            if n <= 0 {
                return Err(err_positive(
                    "services.redshift.copyUnload.maxInputRowBytes",
                ));
            }
            cfg.services.redshift.copy_unload.max_input_row_bytes = n;
        }
        "services.redis.enabled" => {
            cfg.services.redis.enabled = parse_bool("services.redis.enabled", value)?
        }
        "services.redis.mode" => cfg.services.redis.mode = value.to_string(),
        "services.redis.binaryPath" => cfg.services.redis.binary_path = value.to_string(),
        "services.redis.externalUrl" | "services.redis.externalURL" => {
            cfg.services.redis.external_url = value.to_string()
        }
        "services.redis.externalTlsCaFile" => {
            cfg.services.redis.external_tls_ca_file = value.to_string()
        }
        "services.redis.dataDir" => cfg.services.redis.data_dir = value.to_string(),
        "services.redis.maxMemoryMB" => {
            let n = parse_int("services.redis.maxMemoryMB", value)?;
            if n <= 0 {
                return Err(err_positive("services.redis.maxMemoryMB"));
            }
            cfg.services.redis.max_memory_mb = n;
        }
        "services.redis.appendOnly" => {
            cfg.services.redis.append_only = parse_bool("services.redis.appendOnly", value)?
        }
        "services.sqs.enabled" => {
            cfg.services.sqs.enabled = parse_bool("services.sqs.enabled", value)?
        }
        "services.sqs.region" => cfg.services.sqs.region = value.to_string(),
        "services.sqs.queueUrlHost" => cfg.services.sqs.queue_url_host = value.to_string(),
        "services.sqs.maxQueues" => {
            let n = parse_int("services.sqs.maxQueues", value)?;
            if n <= 0 {
                return Err(err_positive("services.sqs.maxQueues"));
            }
            cfg.services.sqs.max_queues = n;
        }
        "services.sqs.maxMessageBytes" => {
            let n = parse_int("services.sqs.maxMessageBytes", value)?;
            if n <= 0 {
                return Err(err_positive("services.sqs.maxMessageBytes"));
            }
            cfg.services.sqs.max_message_bytes = n;
        }
        "services.sqs.maxReceiveBatchSize" => {
            let n = parse_int("services.sqs.maxReceiveBatchSize", value)?;
            if n <= 0 {
                return Err(err_positive("services.sqs.maxReceiveBatchSize"));
            }
            cfg.services.sqs.max_receive_batch_size = n;
        }
        "services.sqs.defaultVisibilityTimeoutSeconds" => {
            let n = parse_int("services.sqs.defaultVisibilityTimeoutSeconds", value)?;
            if n < 0 {
                return Err(err_non_negative(
                    "services.sqs.defaultVisibilityTimeoutSeconds",
                ));
            }
            cfg.services.sqs.default_visibility_timeout_seconds = n;
        }
        "services.sqs.defaultDelaySeconds" => {
            let n = parse_int("services.sqs.defaultDelaySeconds", value)?;
            if n < 0 {
                return Err(err_non_negative("services.sqs.defaultDelaySeconds"));
            }
            cfg.services.sqs.default_delay_seconds = n;
        }
        "services.sqs.defaultMessageRetentionSeconds" => {
            let n = parse_int("services.sqs.defaultMessageRetentionSeconds", value)?;
            if n <= 0 {
                return Err(err_positive("services.sqs.defaultMessageRetentionSeconds"));
            }
            cfg.services.sqs.default_message_retention_seconds = n;
        }
        "services.sqs.defaultReceiveWaitTimeSeconds" => {
            let n = parse_int("services.sqs.defaultReceiveWaitTimeSeconds", value)?;
            if n < 0 {
                return Err(err_non_negative(
                    "services.sqs.defaultReceiveWaitTimeSeconds",
                ));
            }
            cfg.services.sqs.default_receive_wait_time_seconds = n;
        }
        "services.pubsub.enabled" => {
            cfg.services.pubsub.enabled = parse_bool("services.pubsub.enabled", value)?
        }
        "services.pubsub.project" => cfg.services.pubsub.project = value.to_string(),
        "services.pubsub.dataDir" => cfg.services.pubsub.data_dir = value.to_string(),
        "services.pubsub.messageDataDir" => {
            cfg.services.pubsub.message_data_dir = value.to_string()
        }
        "services.pubsub.defaultAckDeadlineSeconds" => {
            let n = parse_int("services.pubsub.defaultAckDeadlineSeconds", value)?;
            if n <= 0 {
                return Err(err_positive("services.pubsub.defaultAckDeadlineSeconds"));
            }
            cfg.services.pubsub.default_ack_deadline_seconds = n;
        }
        "services.pubsub.messageRetentionSeconds" => {
            let n = parse_int("services.pubsub.messageRetentionSeconds", value)?;
            if n <= 0 {
                return Err(err_positive("services.pubsub.messageRetentionSeconds"));
            }
            cfg.services.pubsub.message_retention_seconds = n;
        }
        "services.pubsub.maxAckDeadlineSeconds" => {
            let n = parse_int("services.pubsub.maxAckDeadlineSeconds", value)?;
            if n <= 0 {
                return Err(err_positive("services.pubsub.maxAckDeadlineSeconds"));
            }
            cfg.services.pubsub.max_ack_deadline_seconds = n;
        }
        "services.pubsub.maxPullMessages" => {
            let n = parse_int("services.pubsub.maxPullMessages", value)?;
            if n <= 0 {
                return Err(err_positive("services.pubsub.maxPullMessages"));
            }
            cfg.services.pubsub.max_pull_messages = n;
        }
        "services.pubsub.enableREST" => {
            cfg.services.pubsub.enable_rest = parse_bool("services.pubsub.enableREST", value)?
        }
        "services.pubsub.enableStreamingPull" => {
            cfg.services.pubsub.enable_streaming_pull =
                parse_bool("services.pubsub.enableStreamingPull", value)?
        }
        "services.appAutoScaling.enabled" => {
            cfg.services.app_auto_scaling.enabled =
                parse_bool("services.appAutoScaling.enabled", value)?
        }
        "services.appAutoScaling.region" => {
            cfg.services.app_auto_scaling.region = value.to_string()
        }
        "services.ssm.enabled" => {
            cfg.services.ssm.enabled = parse_bool("services.ssm.enabled", value)?
        }
        "services.ssm.region" => cfg.services.ssm.region = value.to_string(),
        "services.sts.enabled" => {
            cfg.services.sts.enabled = parse_bool("services.sts.enabled", value)?
        }
        "services.sts.region" => cfg.services.sts.region = value.to_string(),
        "services.lambda.enabled" => {
            cfg.services.lambda.enabled = parse_bool("services.lambda.enabled", value)?
        }
        "services.lambda.region" => cfg.services.lambda.region = value.to_string(),
        "services.lambda.functionAccessKeyId" => {
            cfg.services.lambda.function_access_key_id = value.to_string()
        }
        "services.lambda.functionSecretAccessKey" => {
            cfg.services.lambda.function_secret_access_key = value.to_string()
        }
        "services.lambda.functionSessionToken" => {
            cfg.services.lambda.function_session_token = value.to_string()
        }
        "services.lambda.optDir" => cfg.services.lambda.opt_dir = value.to_string(),
        "services.lambda.docker" => {
            cfg.services.lambda.docker = parse_bool("services.lambda.docker", value)?
        }
        "services.lambda.dockerNetwork" => cfg.services.lambda.docker_network = value.to_string(),
        "services.lambda.urlAuthMode" => cfg.services.lambda.url_auth_mode = value.to_string(),
        "services.lambda.logInvocations" => {
            cfg.services.lambda.log_invocations =
                parse_bool("services.lambda.logInvocations", value)?
        }
        "services.lambda.idleTimeoutSeconds" => {
            cfg.services.lambda.idle_timeout_seconds =
                Some(parse_int("services.lambda.idleTimeoutSeconds", value)?);
        }
        "services.cloudRun.enabled" => {
            cfg.services.cloud_run.enabled = parse_bool("services.cloudRun.enabled", value)?
        }
        "services.cloudRun.project" => cfg.services.cloud_run.project = value.to_string(),
        "services.cloudRun.region" => cfg.services.cloud_run.region = value.to_string(),
        "services.cloudRun.docker" => {
            cfg.services.cloud_run.docker = parse_bool("services.cloudRun.docker", value)?
        }
        // Unknown keys are ignored so older or newer config files still load.
        _ => {}
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Effective settings derived from Config. The service tasks and the YAML
// writer both call these, so each rule has one definition.
// ---------------------------------------------------------------------------

/// `value`, or `fallback` when `value` is empty.
pub(crate) fn default_string(value: &str, fallback: &str) -> String {
    if value.is_empty() {
        fallback.to_string()
    } else {
        value.to_string()
    }
}

/// Lowercased `backend.kind`, defaulting to `postgres`.
pub(crate) fn redshift_backend_kind(b: &RedshiftBackendConfig) -> String {
    default_string(&b.kind, "postgres").to_lowercase()
}

/// Lowercased `backend.mode` when set; otherwise `external` when a DSN is set,
/// `memory` for the memory kind, and `managed` for PostgreSQL.
pub(crate) fn redshift_backend_mode(b: &RedshiftBackendConfig) -> String {
    let mode = b.mode.trim().to_lowercase();
    if !mode.is_empty() {
        return mode;
    }
    if !b.external_dsn.trim().is_empty() {
        return "external".to_string();
    }
    if redshift_backend_kind(b) == "memory" {
        return "memory".to_string();
    }
    "managed".to_string()
}

/// Lowercased `mode` when set; otherwise `external` when an external URL is
/// set, else `managed`.
pub(crate) fn redis_mode(r: &RedisServiceConfig) -> String {
    let mode = r.mode.trim().to_lowercase();
    if !mode.is_empty() {
        return mode;
    }
    if !r.external_url.trim().is_empty() {
        return "external".to_string();
    }
    "managed".to_string()
}

fn scoped_data_dir(storage: &str, configured: &str, default_dir: &str) -> String {
    let value = default_string(configured, default_dir);
    let mut clean = PathBuf::new();
    for part in Path::new(&value).components() {
        match part {
            Component::CurDir => {}
            Component::ParentDir if clean.file_name().is_some() => {
                clean.pop();
            }
            Component::ParentDir if clean.has_root() => {}
            _ => clean.push(part.as_os_str()),
        }
    }
    if clean.as_os_str().is_empty() {
        clean.push(".");
    }
    if clean.starts_with(".devcloud") {
        clean.to_string_lossy().into_owned()
    } else {
        Path::new(storage)
            .join(clean)
            .to_string_lossy()
            .into_owned()
    }
}

pub(crate) fn redshift_data_dir(cfg: &Config) -> String {
    scoped_data_dir(
        &cfg.storage.path,
        &cfg.services.redshift.data_dir,
        "redshift",
    )
}

pub(crate) fn redis_data_dir(cfg: &Config) -> String {
    scoped_data_dir(&cfg.storage.path, &cfg.services.redis.data_dir, "redis")
}

fn pubsub_dir(storage: &str, configured: &str, default_dir: &str) -> String {
    if configured.is_empty() {
        Path::new(storage)
            .join(default_dir)
            .to_string_lossy()
            .into_owned()
    } else {
        configured.to_owned()
    }
}

pub(crate) fn pubsub_data_dir(cfg: &Config) -> String {
    pubsub_dir(&cfg.storage.path, &cfg.services.pubsub.data_dir, "pubsub")
}

pub(crate) fn pubsub_message_data_dir(cfg: &Config) -> String {
    pubsub_dir(
        &cfg.storage.path,
        &cfg.services.pubsub.message_data_dir,
        "message",
    )
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

/// A string value as written to the file: empty strings become `""` so they
/// are not read back as section headers. (`accountId` lines quote their value
/// in the template instead.)
fn yaml_str(value: &str) -> &str {
    if value.is_empty() {
        "\"\""
    } else {
        value
    }
}

/// "true" / "false".
fn fmt_bool(b: bool) -> &'static str {
    if b {
        "true"
    } else {
        "false"
    }
}

/// Optional implicit-TLS mail server port keys, rendered only when non-zero.
fn mail_optional_port_lines(s: &ServerConfig) -> String {
    let mut out = String::new();
    if s.smtps_port > 0 {
        out.push_str(&format!("  smtpsPort: {}\n", s.smtps_port));
    }
    if s.imaps_port > 0 {
        out.push_str(&format!("  imapsPort: {}\n", s.imaps_port));
    }
    if s.pop3s_port > 0 {
        out.push_str(&format!("  pop3sPort: {}\n", s.pop3s_port));
    }
    out
}

/// Optional `services.mail.tls` block, rendered only when configured.
fn mail_tls_optional_lines(tls: &MailTlsConfig) -> String {
    if !tls.enabled && !tls.require && tls.cert_file.is_empty() && tls.key_file.is_empty() {
        return String::new();
    }
    let mut out = String::from("    tls:\n");
    if tls.enabled {
        out.push_str("      enabled: true\n");
    }
    if !tls.cert_file.is_empty() {
        out.push_str(&format!("      certFile: {}\n", tls.cert_file));
    }
    if !tls.key_file.is_empty() {
        out.push_str(&format!("      keyFile: {}\n", tls.key_file));
    }
    if tls.require {
        out.push_str("      require: true\n");
    }
    out
}

/// The optional `services.lambda` keys, rendered only when set so the default
/// output stays unchanged.
fn lambda_optional_lines(l: &LambdaServiceConfig) -> String {
    let idle = l
        .idle_timeout_seconds
        .map(|s| s.to_string())
        .unwrap_or_default();
    let docker = if l.docker { "true" } else { "" }.to_string();
    let log_invocations = if l.log_invocations { "true" } else { "" }.to_string();
    [
        ("functionAccessKeyId", &l.function_access_key_id),
        ("functionSecretAccessKey", &l.function_secret_access_key),
        ("functionSessionToken", &l.function_session_token),
        ("optDir", &l.opt_dir),
        ("idleTimeoutSeconds", &idle),
        ("docker", &docker),
        ("dockerNetwork", &l.docker_network),
        ("urlAuthMode", &l.url_auth_mode),
        ("logInvocations", &log_invocations),
    ]
    .into_iter()
    .filter(|(_, v)| !v.is_empty())
    .map(|(k, v)| format!("    {k}: {v}\n"))
    .collect()
}

/// The file `init` writes verbatim to `.devcloud/config.yaml` on a new
/// workspace. It must load back through `load_config` to the same settings
/// (tested), and README "Configuration" shows it for `default_config()`.
pub fn default_config_yaml(cfg: &Config) -> String {
    let s = &cfg.server;
    let a = &cfg.auth;
    let sv = &cfg.services;
    let rs = &sv.redshift;
    let redis = &sv.redis;

    format!(
        concat!(
            "server:\n",
            "  smtpPort: {smtp_port}\n",
            "  imapPort: {imap_port}\n",
            "  pop3Port: {pop3_port}\n",
            "{mail_optional_ports}",
            "  mailHttpPort: {mail_http_port}\n",
            "  dashboardPort: {dashboard_port}\n",
            "  eventRelayPort: {event_relay_port}\n",
            "  s3Port: {s3_port}\n",
            "  gcsPort: {gcs_port}\n",
            "  dynamodbPort: {dynamodb_port}\n",
            "  daxPort: {dax_port}\n",
            "  bigqueryPort: {bigquery_port}\n",
            "  bigqueryStoragePort: {bigquery_storage_port}\n",
            "  redshiftPort: {redshift_port}\n",
            "  redshiftAPIPort: {redshift_api_port}\n",
            "  redisPort: {redis_port}\n",
            "  redisHttpPort: {redis_http_port}\n",
            "  sqsPort: {sqs_port}\n",
            "  pubsubGrpcPort: {pubsub_grpc_port}\n",
            "  pubsubRestPort: {pubsub_rest_port}\n",
            "  appAutoScalingPort: {app_auto_scaling_port}\n",
            "  ssmPort: {ssm_port}\n",
            "  stsPort: {sts_port}\n",
            "  lambdaPort: {lambda_port}\n",
            "  cloudRunPort: {cloud_run_port}\n",
            "\n",
            "auth:\n",
            "  smtp:\n",
            "    mode: {smtp_mode}\n",
            "    user: {smtp_user}\n",
            "    password: {smtp_password}\n",
            "{smtp_accounts}",
            "  s3:\n",
            "    mode: {s3_auth_mode}\n",
            "    accessKeyId: {s3_access_key_id}\n",
            "    secretAccessKey: {s3_secret_access_key}\n",
            "  gcs:\n",
            "    mode: {gcs_auth_mode}\n",
            "    project: {gcs_auth_project}\n",
            "  dynamodb:\n",
            "    mode: {ddb_auth_mode}\n",
            "    accessKeyId: {ddb_access_key_id}\n",
            "    secretAccessKey: {ddb_secret_access_key}\n",
            "  bigquery:\n",
            "    mode: {bq_auth_mode}\n",
            "    project: {bq_auth_project}\n",
            "    bearerToken: {bq_bearer_token}\n",
            "  redshift:\n",
            "    mode: {rs_auth_mode}\n",
            "    user: {rs_auth_user}\n",
            "    password: {rs_auth_password}\n",
            "    accessKeyId: {rs_access_key_id}\n",
            "    secretAccessKey: {rs_secret_access_key}\n",
            "    accountId: \"{rs_account_id}\"\n",
            "  redis:\n",
            "    mode: {redis_auth_mode}\n",
            "    password: {redis_auth_password}\n",
            "  sqs:\n",
            "    mode: {sqs_auth_mode}\n",
            "    accessKeyId: {sqs_access_key_id}\n",
            "    secretAccessKey: {sqs_secret_access_key}\n",
            "    accountId: \"{sqs_account_id}\"\n",
            "  pubsub:\n",
            "    mode: {pubsub_auth_mode}\n",
            "    projectID: {pubsub_project_id}\n",
            "    bearerToken: {pubsub_bearer_token}\n",
            "  appAutoScaling:\n",
            "    mode: {aas_auth_mode}\n",
            "    accessKeyId: {aas_access_key_id}\n",
            "    secretAccessKey: {aas_secret_access_key}\n",
            "    accountId: \"{aas_account_id}\"\n",
            "  ssm:\n",
            "    mode: {ssm_auth_mode}\n",
            "    accessKeyId: {ssm_access_key_id}\n",
            "    secretAccessKey: {ssm_secret_access_key}\n",
            "    accountId: \"{ssm_account_id}\"\n",
            "  sts:\n",
            "    mode: {sts_auth_mode}\n",
            "    accessKeyId: {sts_access_key_id}\n",
            "    secretAccessKey: {sts_secret_access_key}\n",
            "    accountId: \"{sts_account_id}\"\n",
            "  lambda:\n",
            "    mode: {lambda_auth_mode}\n",
            "    accessKeyId: {lambda_access_key_id}\n",
            "    secretAccessKey: {lambda_secret_access_key}\n",
            "    accountId: \"{lambda_account_id}\"\n",
            "  cloudRun:\n",
            "    mode: {cloud_run_auth_mode}\n",
            "    bearerToken: {cloud_run_bearer_token}\n",
            "\n",
            "storage:\n",
            "  path: {storage_path}\n",
            "\n",
            "services:\n",
            "  mail:\n",
            "    enabled: {mail_enabled}\n",
            "    maxMessageBytes: {mail_max_message_bytes}\n",
            "{mail_tls_optional}",
            "  s3:\n",
            "    enabled: {s3_enabled}\n",
            "    region: {s3_region}\n",
            "  gcs:\n",
            "    enabled: {gcs_enabled}\n",
            "    project: {gcs_project}\n",
            "    location: {gcs_location}\n",
            "  dynamodb:\n",
            "    enabled: {ddb_enabled}\n",
            "    region: {ddb_region}\n",
            "    maxItemBytes: {ddb_max_item_bytes}\n",
            "    maxTables: {ddb_max_tables}\n",
            "  bigquery:\n",
            "    enabled: {bq_enabled}\n",
            "    project: {bq_project}\n",
            "    location: {bq_location}\n",
            "    maxRowsPerTable: {bq_max_rows_per_table}\n",
            "    maxRequestBytes: {bq_max_request_bytes}\n",
            "    query:\n",
            "      maxResultRows: {bq_query_max_result_rows}\n",
            "      defaultUseLegacySql: {bq_query_default_use_legacy_sql}\n",
            "  redshift:\n",
            "    enabled: {rs_enabled}\n",
            "    region: {rs_region}\n",
            "    clusterIdentifier: {rs_cluster_identifier}\n",
            "    database: {rs_database}\n",
            "    dataDir: {rs_data_dir}\n",
            "    nodeType: {rs_node_type}\n",
            "    numberOfNodes: {rs_number_of_nodes}\n",
            "    maxStatementBytes: {rs_max_statement_bytes}\n",
            "    backend:\n",
            "      kind: {rs_backend_kind}\n",
            "      mode: {rs_backend_mode}\n",
            "      externalDsn: {rs_backend_external_dsn}\n",
            "    copyUnload:\n",
            "      maxInputRowBytes: {rs_copy_max_input_row_bytes}\n",
            "  redis:\n",
            "    enabled: {redis_enabled}\n",
            "    mode: {redis_mode}\n",
            "    binaryPath: {redis_binary_path}\n",
            "    externalUrl: {redis_external_url}\n",
            "    externalTlsCaFile: {redis_external_tls_ca_file}\n",
            "    dataDir: {redis_data_dir}\n",
            "    maxMemoryMB: {redis_max_memory_mb}\n",
            "    appendOnly: {redis_append_only}\n",
            "  sqs:\n",
            "    enabled: {sqs_enabled}\n",
            "    region: {sqs_region}\n",
            "    queueUrlHost: {sqs_queue_url_host}\n",
            "    maxQueues: {sqs_max_queues}\n",
            "    maxMessageBytes: {sqs_max_message_bytes}\n",
            "    maxReceiveBatchSize: {sqs_max_receive_batch_size}\n",
            "    defaultVisibilityTimeoutSeconds: {sqs_default_visibility_timeout}\n",
            "    defaultDelaySeconds: {sqs_default_delay}\n",
            "    defaultMessageRetentionSeconds: {sqs_default_message_retention}\n",
            "    defaultReceiveWaitTimeSeconds: {sqs_default_receive_wait}\n",
            "  pubsub:\n",
            "    enabled: {pubsub_enabled}\n",
            "    project: {pubsub_project}\n",
            "    dataDir: {pubsub_data_dir}\n",
            "    messageDataDir: {pubsub_message_data_dir}\n",
            "    defaultAckDeadlineSeconds: {pubsub_default_ack_deadline}\n",
            "    messageRetentionSeconds: {pubsub_message_retention}\n",
            "    maxAckDeadlineSeconds: {pubsub_max_ack_deadline}\n",
            "    maxPullMessages: {pubsub_max_pull_messages}\n",
            "    enableREST: {pubsub_enable_rest}\n",
            "    enableStreamingPull: {pubsub_enable_streaming_pull}\n",
            "  appAutoScaling:\n",
            "    enabled: {aas_enabled}\n",
            "    region: {aas_region}\n",
            "  ssm:\n",
            "    enabled: {ssm_enabled}\n",
            "    region: {ssm_region}\n",
            "  sts:\n",
            "    enabled: {sts_enabled}\n",
            "    region: {sts_region}\n",
            "  lambda:\n",
            "    enabled: {lambda_enabled}\n",
            "    region: {lambda_region}\n",
            "{lambda_optional}",
            "  cloudRun:\n",
            "    enabled: {cloud_run_enabled}\n",
            "    project: {cloud_run_project}\n",
            "    region: {cloud_run_region}\n",
            "    docker: {cloud_run_docker}\n",
        ),
        smtp_port = s.smtp_port,
        imap_port = s.imap_port,
        pop3_port = s.pop3_port,
        mail_optional_ports = mail_optional_port_lines(s),
        mail_http_port = s.mail_http_port,
        dashboard_port = s.dashboard_port,
        event_relay_port = s.event_relay_port,
        s3_port = s.s3_port,
        gcs_port = s.gcs_port,
        dynamodb_port = s.dynamodb_port,
        dax_port = s.dax_port,
        bigquery_port = s.bigquery_port,
        bigquery_storage_port = s.bigquery_storage_port,
        redshift_port = s.redshift_port,
        redshift_api_port = s.redshift_api_port,
        redis_port = s.redis_port,
        redis_http_port = s.redis_http_port,
        sqs_port = s.sqs_port,
        pubsub_grpc_port = s.pubsub_grpc_port,
        pubsub_rest_port = s.pubsub_rest_port,
        app_auto_scaling_port = s.app_auto_scaling_port,
        ssm_port = s.ssm_port,
        sts_port = s.sts_port,
        lambda_port = s.lambda_port,
        cloud_run_port = s.cloud_run_port,
        smtp_mode = yaml_str(&a.smtp.mode),
        smtp_user = yaml_str(&a.smtp.username),
        smtp_password = yaml_str(&a.smtp.password),
        smtp_accounts = if a.smtp.accounts.is_empty() {
            String::new()
        } else {
            format!("    accounts: {}\n", a.smtp.accounts)
        },
        s3_auth_mode = yaml_str(&a.s3.mode),
        s3_access_key_id = yaml_str(&a.s3.access_key_id),
        s3_secret_access_key = yaml_str(&a.s3.secret_access_key),
        gcs_auth_mode = yaml_str(&a.gcs.mode),
        gcs_auth_project = yaml_str(&a.gcs.project),
        ddb_auth_mode = yaml_str(&a.dynamodb.mode),
        ddb_access_key_id = yaml_str(&a.dynamodb.access_key_id),
        ddb_secret_access_key = yaml_str(&a.dynamodb.secret_access_key),
        bq_auth_mode = yaml_str(&a.bigquery.mode),
        bq_auth_project = yaml_str(&a.bigquery.project),
        bq_bearer_token = yaml_str(&a.bigquery.bearer_token),
        rs_auth_mode = yaml_str(&a.redshift.mode),
        rs_auth_user = yaml_str(&a.redshift.user),
        rs_auth_password = yaml_str(&a.redshift.password),
        rs_access_key_id = yaml_str(&a.redshift.access_key_id),
        rs_secret_access_key = yaml_str(&a.redshift.secret_access_key),
        rs_account_id = a.redshift.account_id,
        redis_auth_mode = yaml_str(&a.redis.mode),
        redis_auth_password = yaml_str(&a.redis.password),
        sqs_auth_mode = yaml_str(&a.sqs.mode),
        sqs_access_key_id = yaml_str(&a.sqs.access_key_id),
        sqs_secret_access_key = yaml_str(&a.sqs.secret_access_key),
        sqs_account_id = a.sqs.account_id,
        pubsub_auth_mode = yaml_str(&a.pubsub.mode),
        pubsub_project_id = yaml_str(&a.pubsub.project_id),
        pubsub_bearer_token = yaml_str(&a.pubsub.bearer_token),
        aas_auth_mode = yaml_str(&a.app_auto_scaling.mode),
        aas_access_key_id = yaml_str(&a.app_auto_scaling.access_key_id),
        aas_secret_access_key = yaml_str(&a.app_auto_scaling.secret_access_key),
        aas_account_id = a.app_auto_scaling.account_id,
        ssm_auth_mode = yaml_str(&a.ssm.mode),
        ssm_access_key_id = yaml_str(&a.ssm.access_key_id),
        ssm_secret_access_key = yaml_str(&a.ssm.secret_access_key),
        ssm_account_id = a.ssm.account_id,
        sts_auth_mode = yaml_str(&a.sts.mode),
        sts_access_key_id = yaml_str(&a.sts.access_key_id),
        sts_secret_access_key = yaml_str(&a.sts.secret_access_key),
        sts_account_id = a.sts.account_id,
        lambda_auth_mode = yaml_str(&a.lambda.mode),
        lambda_access_key_id = yaml_str(&a.lambda.access_key_id),
        lambda_secret_access_key = yaml_str(&a.lambda.secret_access_key),
        lambda_account_id = a.lambda.account_id,
        cloud_run_auth_mode = yaml_str(&a.cloud_run.mode),
        cloud_run_bearer_token = yaml_str(&a.cloud_run.bearer_token),
        storage_path = yaml_str(&cfg.storage.path),
        mail_enabled = fmt_bool(sv.mail.enabled),
        mail_max_message_bytes = sv.mail.max_message_bytes,
        mail_tls_optional = mail_tls_optional_lines(&sv.mail.tls),
        s3_enabled = fmt_bool(sv.s3.enabled),
        s3_region = yaml_str(&sv.s3.region),
        gcs_enabled = fmt_bool(sv.gcs.enabled),
        gcs_project = yaml_str(&sv.gcs.project),
        gcs_location = yaml_str(&sv.gcs.location),
        ddb_enabled = fmt_bool(sv.dynamodb.enabled),
        ddb_region = yaml_str(&sv.dynamodb.region),
        ddb_max_item_bytes = sv.dynamodb.max_item_bytes,
        ddb_max_tables = sv.dynamodb.max_tables,
        bq_enabled = fmt_bool(sv.bigquery.enabled),
        bq_project = yaml_str(&sv.bigquery.project),
        bq_location = yaml_str(&sv.bigquery.location),
        bq_max_rows_per_table = sv.bigquery.max_rows_per_table,
        bq_max_request_bytes = sv.bigquery.max_request_bytes,
        bq_query_max_result_rows = sv.bigquery.query.max_result_rows,
        bq_query_default_use_legacy_sql = fmt_bool(sv.bigquery.query.default_use_legacy_sql),
        rs_enabled = fmt_bool(rs.enabled),
        rs_region = yaml_str(&rs.region),
        rs_cluster_identifier = yaml_str(&rs.cluster_identifier),
        rs_database = yaml_str(&rs.database),
        rs_data_dir = default_string(&rs.data_dir, "redshift"),
        rs_node_type = yaml_str(&rs.node_type),
        rs_number_of_nodes = rs.number_of_nodes,
        rs_max_statement_bytes = rs.max_statement_bytes,
        rs_backend_kind = redshift_backend_kind(&rs.backend),
        rs_backend_mode = redshift_backend_mode(&rs.backend),
        rs_backend_external_dsn = yaml_str(&rs.backend.external_dsn),
        rs_copy_max_input_row_bytes = rs.copy_unload.max_input_row_bytes,
        redis_enabled = fmt_bool(redis.enabled),
        redis_mode = redis_mode(redis),
        redis_binary_path = yaml_str(&redis.binary_path),
        redis_external_url = yaml_str(&redis.external_url),
        redis_external_tls_ca_file = yaml_str(&redis.external_tls_ca_file),
        redis_data_dir = default_string(&redis.data_dir, "redis"),
        redis_max_memory_mb = redis.max_memory_mb,
        redis_append_only = fmt_bool(redis.append_only),
        sqs_enabled = fmt_bool(sv.sqs.enabled),
        sqs_region = yaml_str(&sv.sqs.region),
        sqs_queue_url_host = yaml_str(&sv.sqs.queue_url_host),
        sqs_max_queues = sv.sqs.max_queues,
        sqs_max_message_bytes = sv.sqs.max_message_bytes,
        sqs_max_receive_batch_size = sv.sqs.max_receive_batch_size,
        sqs_default_visibility_timeout = sv.sqs.default_visibility_timeout_seconds,
        sqs_default_delay = sv.sqs.default_delay_seconds,
        sqs_default_message_retention = sv.sqs.default_message_retention_seconds,
        sqs_default_receive_wait = sv.sqs.default_receive_wait_time_seconds,
        pubsub_enabled = fmt_bool(sv.pubsub.enabled),
        pubsub_project = yaml_str(&sv.pubsub.project),
        pubsub_data_dir = pubsub_data_dir(cfg),
        pubsub_message_data_dir = pubsub_message_data_dir(cfg),
        pubsub_default_ack_deadline = sv.pubsub.default_ack_deadline_seconds,
        pubsub_message_retention = sv.pubsub.message_retention_seconds,
        pubsub_max_ack_deadline = sv.pubsub.max_ack_deadline_seconds,
        pubsub_max_pull_messages = sv.pubsub.max_pull_messages,
        pubsub_enable_rest = fmt_bool(sv.pubsub.enable_rest),
        pubsub_enable_streaming_pull = fmt_bool(sv.pubsub.enable_streaming_pull),
        aas_enabled = fmt_bool(sv.app_auto_scaling.enabled),
        aas_region = sv.app_auto_scaling.region,
        ssm_enabled = fmt_bool(sv.ssm.enabled),
        ssm_region = sv.ssm.region,
        sts_enabled = fmt_bool(sv.sts.enabled),
        sts_region = sv.sts.region,
        lambda_enabled = fmt_bool(sv.lambda.enabled),
        lambda_region = sv.lambda.region,
        lambda_optional = lambda_optional_lines(&sv.lambda),
        cloud_run_enabled = fmt_bool(sv.cloud_run.enabled),
        cloud_run_project = sv.cloud_run.project,
        cloud_run_region = sv.cloud_run.region,
        cloud_run_docker = fmt_bool(sv.cloud_run.docker),
    )
}

// ---------------------------------------------------------------------------
// Service selection for `devcloud up <service ...>`
// ---------------------------------------------------------------------------

/// Canonical service names. Order does not matter; `service_names` sorts them.
const SERVICE_TOGGLES: &[&str] = &[
    "mail",
    "s3",
    "gcs",
    "dynamodb",
    "bigquery",
    "redshift",
    "redis",
    "sqs",
    "pubsub",
    "appautoscaling",
    "ssm",
    "sts",
    "lambda",
    "cloudrun",
];

/// Canonical service identifiers, alphabetically sorted.
pub fn service_names() -> Vec<String> {
    let mut names: Vec<String> = SERVICE_TOGGLES.iter().map(|s| s.to_string()).collect();
    names.sort();
    names
}

/// Set the enabled flag for a canonical service name on cfg.
fn set_service_enabled(cfg: &mut Config, name: &str, v: bool) {
    match name {
        "mail" => cfg.services.mail.enabled = v,
        "s3" => cfg.services.s3.enabled = v,
        "gcs" => cfg.services.gcs.enabled = v,
        "dynamodb" => cfg.services.dynamodb.enabled = v,
        "bigquery" => cfg.services.bigquery.enabled = v,
        "redshift" => cfg.services.redshift.enabled = v,
        "redis" => cfg.services.redis.enabled = v,
        "sqs" => cfg.services.sqs.enabled = v,
        "pubsub" => cfg.services.pubsub.enabled = v,
        "appautoscaling" => cfg.services.app_auto_scaling.enabled = v,
        "ssm" => cfg.services.ssm.enabled = v,
        "sts" => cfg.services.sts.enabled = v,
        "lambda" => cfg.services.lambda.enabled = v,
        "cloudrun" => cfg.services.cloud_run.enabled = v,
        _ => {}
    }
}

/// User-facing names (lowercase) → canonical key.
fn service_aliases() -> HashMap<&'static str, &'static str> {
    HashMap::from([
        ("mail", "mail"),
        ("smtp", "mail"),
        ("s3", "s3"),
        ("gcs", "gcs"),
        ("dynamodb", "dynamodb"),
        ("ddb", "dynamodb"),
        ("bigquery", "bigquery"),
        ("bq", "bigquery"),
        ("redshift", "redshift"),
        ("redis", "redis"),
        ("sqs", "sqs"),
        ("pubsub", "pubsub"),
        ("pub-sub", "pubsub"),
        ("pub_sub", "pubsub"),
        ("appautoscaling", "appautoscaling"),
        ("app-autoscaling", "appautoscaling"),
        ("app_autoscaling", "appautoscaling"),
        ("applicationautoscaling", "appautoscaling"),
        ("ssm", "ssm"),
        ("parameterstore", "ssm"),
        ("sts", "sts"),
        ("lambda", "lambda"),
        ("cloudrun", "cloudrun"),
        ("cloud-run", "cloudrun"),
        ("cloud_run", "cloudrun"),
        ("run", "cloudrun"),
    ])
}

/// Returns a copy of cfg with only the named services enabled. Empty/blank
/// selection leaves cfg unchanged. Unknown name → Err.
pub fn apply_service_selection(cfg: &Config, selected: &[String]) -> io::Result<Config> {
    if selected.is_empty() {
        return Ok(cfg.clone());
    }

    let aliases = service_aliases();
    let mut chosen: Vec<&'static str> = Vec::new();
    for raw in selected {
        let name = raw.trim().to_lowercase();
        if name.is_empty() {
            continue;
        }
        match aliases.get(name.as_str()) {
            Some(canonical) => {
                if !chosen.contains(canonical) {
                    chosen.push(canonical);
                }
            }
            None => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "unknown service {:?} (known: {})",
                        raw,
                        service_names().join(", ")
                    ),
                ));
            }
        }
    }

    if chosen.is_empty() {
        return Ok(cfg.clone());
    }

    let mut out = cfg.clone();
    for &name in SERVICE_TOGGLES {
        let enable = chosen.contains(&name);
        set_service_enabled(&mut out, name, enable);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Tests — writer/loader round trip and value bounds
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // Include aliases: each spelling must preserve the destination type's bounds.
    const I32_CONFIG_KEYS: &[&str] = &[
        "server.smtpPort",
        "server.smtpsPort",
        "server.imapPort",
        "server.imapsPort",
        "server.pop3Port",
        "server.pop3sPort",
        "server.mailHttpPort",
        "server.mailHTTPPort",
        "server.dashboardPort",
        "server.eventRelayPort",
        "server.s3Port",
        "server.gcsPort",
        "server.dynamodbPort",
        "server.daxPort",
        "server.bigqueryPort",
        "server.bigQueryPort",
        "server.bigqueryStoragePort",
        "server.redshiftPort",
        "server.redshiftAPIPort",
        "server.redshiftApiPort",
        "server.redisPort",
        "server.redisHttpPort",
        "server.redisHTTPPort",
        "server.sqsPort",
        "server.pubsubGrpcPort",
        "server.pubsubRestPort",
        "server.appAutoScalingPort",
        "server.ssmPort",
        "server.stsPort",
        "server.lambdaPort",
        "server.cloudRunPort",
        "services.dynamodb.maxTables",
        "services.bigquery.query.maxResultRows",
        "services.redshift.numberOfNodes",
        "services.redis.maxMemoryMB",
        "services.sqs.maxQueues",
        "services.sqs.maxReceiveBatchSize",
        "services.sqs.defaultVisibilityTimeoutSeconds",
        "services.sqs.defaultDelaySeconds",
        "services.sqs.defaultMessageRetentionSeconds",
        "services.sqs.defaultReceiveWaitTimeSeconds",
        "services.pubsub.defaultAckDeadlineSeconds",
        "services.pubsub.messageRetentionSeconds",
        "services.pubsub.maxAckDeadlineSeconds",
        "services.pubsub.maxPullMessages",
    ];

    #[test]
    fn numeric_config_rejects_i32_overflow_without_mutating_config() {
        for &key in I32_CONFIG_KEYS {
            let path: Vec<String> = key.split('.').map(str::to_string).collect();
            for value in [
                "2147483648",
                "4294967296",
                "4294978321", // 2^32 + the default SMTP port: used to wrap to 11025.
                "9223372036854775807",
                "-2147483649",
                "-9223372036854775808",
            ] {
                let mut cfg = default_config();
                let before = cfg.clone();
                let err = apply_config_value(&mut cfg, &path, value)
                    .expect_err("out-of-range integers must not wrap");
                assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{key}: {value}");
                assert_eq!(cfg, before, "invalid {key} must not mutate configuration");
            }
        }
    }

    #[test]
    fn strict_auth_principals_parse_for_google_services() {
        let mut cfg = default_config();
        for svc in ["gcs", "bigquery", "pubsub"] {
            let path = vec![
                "auth".to_string(),
                svc.to_string(),
                "principals".to_string(),
            ];
            apply_config_value(&mut cfg, &path, "\"t1=user:a@example.com,t2=allUsers\"").unwrap();
        }
        let want = "t1=user:a@example.com,t2=allUsers";
        assert_eq!(cfg.auth.gcs.principals, want);
        assert_eq!(cfg.auth.bigquery.principals, want);
        assert_eq!(cfg.auth.pubsub.principals, want);
        assert!(default_config().auth.gcs.principals.is_empty());
    }

    #[test]
    fn numeric_config_preserves_valid_i32_and_i64_values() {
        for &key in I32_CONFIG_KEYS {
            let path: Vec<String> = key.split('.').map(str::to_string).collect();
            let mut cfg = default_config();
            apply_config_value(&mut cfg, &path, "1").expect(key);
        }
        let mut cfg = default_config();
        apply_config_value(&mut cfg, &["server".into(), "smtpPort".into()], "65535").unwrap();
        assert_eq!(cfg.server.smtp_port, 65535);
        apply_config_value(
            &mut cfg,
            &[
                "services".into(),
                "bigquery".into(),
                "maxRequestBytes".into(),
            ],
            "5368709120",
        )
        .unwrap();
        assert_eq!(cfg.services.bigquery.max_request_bytes, 5_368_709_120);
        apply_config_value(
            &mut cfg,
            &[
                "services".into(),
                "sqs".into(),
                "defaultDelaySeconds".into(),
            ],
            "0",
        )
        .unwrap();
        assert_eq!(cfg.services.sqs.default_delay_seconds, 0);
    }

    /// Every key reads `""` as empty and drops one surrounding pair of quotes;
    /// `up` and the YAML writer then see the same Redis mode.
    #[test]
    fn quoted_values_are_unquoted_for_every_key() {
        let yaml = "auth:\n  redis:\n    password: \"\"\n  sqs:\n    accountId: \"000000000000\"\nservices:\n  s3:\n    region: \"eu-west-1\"\n  sqs:\n    maxQueues: \"12\"\n  redis:\n    mode: \"\"\n    externalUrl: \"\"\n";
        let cfg = parse_config(yaml.as_bytes()).unwrap();
        assert_eq!(cfg.auth.redis.password, "");
        assert_eq!(cfg.auth.sqs.account_id, "000000000000");
        assert_eq!(cfg.services.s3.region, "eu-west-1");
        assert_eq!(cfg.services.sqs.max_queues, 12);
        assert_eq!(redis_mode(&cfg.services.redis), "managed");

        let cfg = parse_config(
            "services:\n  redis:\n    mode: \"\"\n    externalUrl: \"redis://127.0.0.1:6379\"\n"
                .as_bytes(),
        )
        .unwrap();
        assert_eq!(cfg.services.redis.external_url, "redis://127.0.0.1:6379");
        assert_eq!(redis_mode(&cfg.services.redis), "external");
    }

    /// README "Configuration" documents the file `devcloud init` writes; keep
    /// the sample identical so the documented keys and defaults are the real ones.
    #[test]
    fn readme_configuration_sample_is_the_default_yaml() {
        let readme = include_str!("../../README.md");
        let section = &readme[readme
            .find("\n## Configuration\n")
            .expect("README has a Configuration section")..];
        let start = section
            .find("```yaml\n")
            .expect("Configuration has a yaml sample")
            + 8;
        let len = section[start..].find("```").expect("yaml sample is closed");
        assert_eq!(
            &section[start..start + len],
            default_config_yaml(&default_config()),
            "README Configuration sample differs from `devcloud init` output"
        );
    }

    #[test]
    fn default_yaml_round_trips_through_parser() {
        // The YAML emitted from default config must parse back to the default
        // config, EXCEPT for the pubsub data dirs: the writer resolves the
        // empty default `data_dir`/`message_data_dir` to their concrete on-disk
        // paths (under `storage.path`), so loading reads those concrete values
        // back, not "". Normalize those two fields before comparing.
        let cfg = default_config();
        let yaml = default_config_yaml(&cfg);
        let mut parsed = parse_config(yaml.as_bytes()).expect("parse default yaml");
        assert_eq!(parsed.services.pubsub.data_dir, ".devcloud/data/pubsub");
        assert_eq!(
            parsed.services.pubsub.message_data_dir,
            ".devcloud/data/message"
        );
        parsed.services.pubsub.data_dir = cfg.services.pubsub.data_dir.clone();
        parsed.services.pubsub.message_data_dir = cfg.services.pubsub.message_data_dir.clone();
        assert_eq!(parsed, cfg);
    }

    #[test]
    fn external_redis_tls_settings_round_trip() {
        let mut cfg = default_config();
        cfg.services.redis.mode = "external".into();
        cfg.services.redis.external_url = "rediss://localhost:6380/3".into();
        cfg.services.redis.external_tls_ca_file = "certs/redis-ca.pem".into();
        let parsed = parse_config(default_config_yaml(&cfg).as_bytes()).unwrap();
        assert_eq!(parsed.services.redis, cfg.services.redis);
    }

    #[test]
    fn strict_mail_accounts_round_trip() {
        let mut cfg = default_config();
        assert!(cfg.auth.smtp.accounts.is_empty());
        cfg.auth.smtp.mode = "strict".into();
        cfg.auth.smtp.accounts = r#"[{"username":"alice","password":"local:password","address":"alice@example.test","allowedSenders":["billing@example.test"]}]"#.into();
        let yaml = default_config_yaml(&cfg);
        assert_eq!(
            parse_config(yaml.as_bytes()).unwrap().auth.smtp,
            cfg.auth.smtp
        );
    }

    #[test]
    fn mail_tls_and_optional_ports_round_trip() {
        let mut cfg = default_config();
        let default_yaml = default_config_yaml(&cfg);
        assert!(default_yaml.contains("  imapPort: 11143\n"));
        assert!(default_yaml.contains("  pop3Port: 11110\n"));
        assert!(!default_yaml.contains("smtpsPort"));
        assert!(!default_yaml.contains("imapsPort"));
        assert!(!default_yaml.contains("pop3sPort"));

        cfg.server.smtps_port = 11465;
        cfg.server.imaps_port = 11993;
        cfg.server.pop3s_port = 11995;
        cfg.services.mail.tls.enabled = true;
        cfg.services.mail.tls.cert_file = "/tmp/mail.pem".into();
        cfg.services.mail.tls.key_file = "/tmp/mail.key".into();
        cfg.services.mail.tls.require = true;

        let yaml = default_config_yaml(&cfg);
        let parsed = parse_config(yaml.as_bytes()).expect("parse mail yaml");
        assert_eq!(parsed.server.smtps_port, 11465);
        assert_eq!(parsed.server.imap_port, 11143);
        assert_eq!(parsed.server.imaps_port, 11993);
        assert_eq!(parsed.server.pop3_port, 11110);
        assert_eq!(parsed.server.pop3s_port, 11995);
        assert_eq!(parsed.services.mail.tls, cfg.services.mail.tls);
    }

    #[test]
    fn lambda_optional_keys_round_trip_and_stay_out_of_the_default_yaml() {
        let mut cfg = default_config();
        assert!(!default_config_yaml(&cfg).contains("functionAccessKeyId"));
        cfg.services.lambda.function_access_key_id = "AKIDLOCAL".into();
        cfg.services.lambda.function_secret_access_key = "local-secret".into();
        cfg.services.lambda.opt_dir = "/srv/lambda-opt".into();
        cfg.services.lambda.idle_timeout_seconds = Some(0);
        cfg.services.lambda.docker = true;
        cfg.services.lambda.docker_network = "app_default".into();
        cfg.services.lambda.url_auth_mode = "strict".into();
        cfg.services.lambda.log_invocations = true;
        let yaml = default_config_yaml(&cfg);
        assert!(yaml.contains(
            "  lambda:\n    enabled: true\n    region: us-east-1\n    functionAccessKeyId: AKIDLOCAL\n    functionSecretAccessKey: local-secret\n    optDir: /srv/lambda-opt\n    idleTimeoutSeconds: 0\n    docker: true\n    dockerNetwork: app_default\n    urlAuthMode: strict\n    logInvocations: true\n  cloudRun:\n"
        ));
        let parsed = parse_config(yaml.as_bytes()).expect("parse yaml");
        assert_eq!(parsed.services.lambda, cfg.services.lambda);
    }

    #[test]
    fn default_yaml_first_and_last_lines() {
        let yaml = default_config_yaml(&default_config());
        assert!(yaml.starts_with("server:\n  smtpPort: 11025\n"));
        assert!(yaml.ends_with(
            "  cloudRun:\n    enabled: true\n    project: devcloud\n    region: us-central1\n    docker: false\n"
        ));
    }

    #[test]
    fn bigquery_storage_port_round_trips_and_defaults_on_old_configs() {
        let mut cfg = parse_config("server:\n  bigqueryPort: 29050\n".as_bytes()).unwrap();
        assert_eq!(cfg.server.bigquery_storage_port, 19051);
        cfg.server.bigquery_storage_port = 29051;
        let parsed = parse_config(default_config_yaml(&cfg).as_bytes()).unwrap();
        assert_eq!(parsed.server.bigquery_port, 29050);
        assert_eq!(parsed.server.bigquery_storage_port, 29051);
    }

    #[test]
    fn dax_port_defaults_round_trips_and_can_be_disabled() {
        let cfg = parse_config("server:\n  dynamodbPort: 28000\n".as_bytes()).unwrap();
        assert_eq!(cfg.server.dax_port, 8111);
        for port in [0, 28111] {
            let cfg = parse_config(format!("server:\n  daxPort: {port}\n").as_bytes()).unwrap();
            let parsed = parse_config(default_config_yaml(&cfg).as_bytes()).unwrap();
            assert_eq!(parsed.server.dax_port, port);
        }
        assert!(parse_config("server:\n  daxPort: 65536\n".as_bytes()).is_err());
    }

    #[test]
    fn account_ids_are_quoted() {
        let yaml = default_config_yaml(&default_config());
        assert!(yaml.contains("    accountId: \"000000000000\"\n"));
    }

    #[test]
    fn service_names_sorted() {
        assert_eq!(
            service_names(),
            vec![
                "appautoscaling",
                "bigquery",
                "cloudrun",
                "dynamodb",
                "gcs",
                "lambda",
                "mail",
                "pubsub",
                "redis",
                "redshift",
                "s3",
                "sqs",
                "ssm",
                "sts",
            ]
        );
    }

    #[test]
    fn every_service_has_dashboard_entry_and_e2e_script() {
        // Fitness function: a supervisor-wired service must be visible in the
        // dashboard registry and ship an e2e smoke script. Application Auto
        // Scaling once shipped fully wired but dashboard-invisible with no
        // acceptance gate; this test turns that checklist into a build break.
        let repo = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("repo root");

        let resp = devcloud_dashboard::services::handle(
            &devcloud_dashboard::config::Config::default(),
            &devcloud_dashboard::http::Request {
                method: "GET".to_string(),
                path: "/api/services".to_string(),
                raw_path: "/api/services".to_string(),
                query: String::new(),
                headers: std::collections::HashMap::new(),
                body: Vec::new(),
            },
        );
        let body: serde_json::Value =
            serde_json::from_slice(&resp.body).expect("registry response is JSON");
        let ids: Vec<&str> = body["services"]
            .as_array()
            .expect("services array")
            .iter()
            .map(|s| s["id"].as_str().expect("service id"))
            .collect();

        for name in service_names() {
            // Canonical config name -> dashboard id / e2e script stem.
            let id = match name.as_str() {
                "appautoscaling" => "applicationautoscaling",
                other => other,
            };
            assert!(
                ids.contains(&id),
                "service `{name}` has no dashboard registry entry `{id}` (/api/services)"
            );
            let script = repo.join("scripts").join(format!("{id}-e2e.sh"));
            assert!(
                script.is_file(),
                "service `{name}` has no e2e smoke script at {}",
                script.display()
            );
        }
    }

    #[test]
    fn selection_enables_only_chosen() {
        let cfg = default_config();
        let out = apply_service_selection(&cfg, &["s3".to_string(), "bq".to_string()]).unwrap();
        assert!(out.services.s3.enabled);
        assert!(out.services.bigquery.enabled);
        assert!(!out.services.mail.enabled);
        assert!(!out.services.sqs.enabled);
    }

    #[test]
    fn selection_unknown_errors() {
        let cfg = default_config();
        let err = apply_service_selection(&cfg, &["bogus".to_string()]).unwrap_err();
        assert!(err.to_string().contains("unknown service"));
    }

    #[test]
    fn empty_selection_unchanged() {
        let cfg = default_config();
        let out = apply_service_selection(&cfg, &[]).unwrap();
        assert_eq!(out, cfg);
    }
}
