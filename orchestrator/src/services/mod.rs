//! In-process service tasks. Each module exposes
//! `run(cfg, shutdown) -> Result<(), String>`, constructing its engine from the
//! shared `Config` and serving until shutdown.

pub mod applicationautoscaling;
pub mod bigquery;
pub mod cloudrun;
pub mod dashboard;
pub mod dynamodb;
pub mod gcs;
pub mod lambda;
pub mod mail;
pub mod managed_postgres;
pub mod pubsub;
pub mod redis;
pub mod redshift;
pub mod s3;
pub mod sqs;
pub mod ssm;
pub mod sts;
