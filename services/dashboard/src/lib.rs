//! The devcloud dashboard.
//!
//! The dashboard is the single user-facing HTTP entry point (`:18025`): it serves
//! the embedded React SPA and a set of `/api/<svc>/*` JSON endpoints. It reaches
//! each service over the network — via the read-only `/_introspect/` endpoints,
//! the mutation `/_control/` endpoints, and (for services like SQS) the
//! provider's own protocol. Per-service base addresses come from [`Config`].
//!
//! Module map:
//!   - [`config`]   service base addresses + display metadata from env.
//!   - [`http`]     hand-rolled HTTP/1.1 server + router (same pattern as the other crates).
//!   - [`forward`]  hand-rolled HTTP/1.1 client used to proxy to service endpoints.
//!   - [`assets`]   embedded SPA serving (cache/redirect/index-fallback).
//!   - [`services`] the `/api/services` registry.
//!   - [`sqs`]      the SQS `/api/sqs/*` handler — the reusable per-service template.

pub mod applicationautoscaling;
pub mod assets;
pub mod bigquery;
pub mod cloudrun;
pub mod config;
pub mod dynamodb;
pub mod events;
pub mod forward;
pub mod gcs;
pub mod http;
pub mod lambda;
pub mod mail;
pub mod pubsub;
pub mod redis;
pub mod redshift;
pub mod s3;
pub mod services;
pub mod sigv4;
pub mod sqs;
pub mod ssm;
pub mod sts;

pub use config::Config;
