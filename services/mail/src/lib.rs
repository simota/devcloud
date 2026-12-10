//! The devcloud `mail` (SMTP) service: SMTP reply codes, sequence rules, DATA
//! framing, AUTH PLAIN/LOGIN, and MIME parsing (see `tests/`).
//!
//! Beyond SMTP it serves the dashboard-facing HTTP introspect/control surface
//! (`http`) and emits dashboard events to a process-wide in-process sink (like
//! the other emitting crates), so the single-binary mail dashboard page works
//! end-to-end.

use std::sync::OnceLock;
use tokio::sync::mpsc::UnboundedSender;

static EVENT_SINK: OnceLock<UnboundedSender<String>> = OnceLock::new();

/// Installs a process-wide in-process sink for dashboard event JSON objects.
/// Called once by the single-binary orchestrator at startup. Each emitted event
/// is sent as the JSON object string `{"type":..,"service":"mail","payload":..}`.
/// Payloads carry only identifiers/metadata (message id, from, to, subject) —
/// never message bodies or credentials.
pub fn set_event_sink(tx: UnboundedSender<String>) {
    let _ = EVENT_SINK.set(tx);
}

/// Returns the installed event sink, if any.
pub(crate) fn event_sink() -> Option<&'static UnboundedSender<String>> {
    EVENT_SINK.get()
}

pub mod blob;
mod browser_guard;
pub mod http;
pub mod imap;
pub mod model;
pub mod parser;
pub mod pop3;
pub mod service;
pub mod smtp;
pub mod store;
pub mod time_fmt;
pub mod tls;

pub use blob::{BlobId, BlobStore, FileBlobStore};
pub use http::serve_http;
pub use imap::{ImapConfig, ImapServer};
pub use model::{
    Attachment, Envelope, ListMessagesInput, ListMessagesResult, MailboxMessage, MailboxSnapshot,
    Message, MessageEntry,
};
pub use parser::parse_message;
pub use pop3::{Pop3Config, Pop3Server};
pub use service::Service;
pub use smtp::{
    SmtpConfig, SmtpLimits, SmtpServer, SMTP_AUTH_OFF, SMTP_AUTH_RELAXED, SMTP_AUTH_STRICT,
};
pub use store::{FileStore, RecordingStore, Store};
pub use tls::{mail_tls_from_config, MailTls};
