//! SQL-layer error type.
//!
//! pgwire error responses, Data API error fields, and tests compare SQL error
//! messages verbatim. `SqlError` is a plain message wrapper that keeps those
//! strings byte-identical.

use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlError(pub String);

impl SqlError {
    pub fn new(message: impl Into<String>) -> Self {
        SqlError(message.into())
    }
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SqlError {}
