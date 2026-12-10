//! The devcloud Application Auto Scaling service: the AWS JSON 1.1 protocol
//! (13 operations over a single `POST /`), SigV4 verification, and `state.json`
//! persistence.

#![allow(non_snake_case)] // AWS API field names are PascalCase on the wire.

pub mod http;
pub mod server;
pub mod sigv4;
pub mod time_fmt;
pub mod types;

pub use server::{Config, Server};
