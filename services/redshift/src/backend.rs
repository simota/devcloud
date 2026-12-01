//! The SQL execution boundary between Redshift compatibility code and the
//! engine that owns SQL execution.
//!
//! Parity: `internal/services/redshift/backend/backend.rs`. Later increments
//! plug pgwire (part 3), the Data API (part 4), and the managed Postgres
//! backend (part 5) into this trait.

use std::sync::Arc;

use crate::backend_postgres::{self, Backend as PostgresBackend};
use crate::errors::SqlError;
use crate::translator::{RedshiftToPostgres, RedshiftTranslator};

pub trait SqlBackend: Send + Sync {
    fn exec(&self, statement: &str) -> Result<ExecResult, SqlError>;
    fn begin(&self) -> Result<Box<dyn SqlTransaction>, SqlError>;
    fn catalog(&self) -> Result<CatalogSnapshot, SqlError>;
    fn close(&self) -> Result<(), SqlError>;

    /// A connection of its own for one SQL client, so session state (temp
    /// tables, an open transaction, `SET`s) stays with that client and ends
    /// when it disconnects. `None`: statements go through [`Self::exec`].
    fn session(&self) -> Result<Option<Box<dyn SqlSession>>, SqlError> {
        Ok(None)
    }

    /// Whether `exec` implements Redshift `COPY` and `UNLOAD` itself (the
    /// memory engine does); otherwise the server handles them through the
    /// backend.
    fn handles_copy(&self) -> bool {
        false
    }

    /// Like [`Self::exec`], but preserves SQL `NULL` as `None` instead of
    /// rendering it as `""`.
    fn exec_nullable(&self, statement: &str) -> Result<NullableExecResult, SqlError> {
        self.exec(statement).map(NullableExecResult::from)
    }
}

/// One client's backend connection; dropping it ends the session.
pub trait SqlSession: Send {
    fn exec(&mut self, statement: &str) -> Result<ExecResult, SqlError>;

    /// Like [`Self::exec`], but preserves SQL `NULL` as `None` instead of
    /// rendering it as `""`.
    fn exec_nullable(&mut self, statement: &str) -> Result<NullableExecResult, SqlError> {
        self.exec(statement).map(NullableExecResult::from)
    }
}

pub trait SqlTransaction: Send {
    fn exec(&mut self, statement: &str) -> Result<ExecResult, SqlError>;
    fn commit(&mut self) -> Result<(), SqlError>;
    fn rollback(&mut self) -> Result<(), SqlError>;
}

/// Mirrors `backend.Result`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecResult {
    pub fields: Vec<Field>,
    pub rows: Vec<Vec<String>>,
    pub tag: String,
}

/// [`ExecResult`] with SQL `NULL` kept as `None`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NullableExecResult {
    pub fields: Vec<Field>,
    pub rows: Vec<Vec<Option<String>>>,
    pub tag: String,
}

impl From<ExecResult> for NullableExecResult {
    /// Every value is taken as non-NULL.
    fn from(result: ExecResult) -> NullableExecResult {
        NullableExecResult {
            fields: result.fields,
            rows: result
                .rows
                .into_iter()
                .map(|row| row.into_iter().map(Some).collect())
                .collect(),
            tag: result.tag,
        }
    }
}

impl From<NullableExecResult> for ExecResult {
    /// SQL `NULL` becomes `""`.
    fn from(result: NullableExecResult) -> ExecResult {
        ExecResult {
            fields: result.fields,
            rows: result
                .rows
                .into_iter()
                .map(|row| row.into_iter().map(Option::unwrap_or_default).collect())
                .collect(),
            tag: result.tag,
        }
    }
}

/// Mirrors `backend.Field`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    pub type_oid: i32,
    pub type_size: i16,
}

/// Mirrors `backend.CatalogSnapshot`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CatalogSnapshot {
    pub schemas: Vec<Schema>,
}

/// Mirrors `backend.Schema`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Schema {
    pub name: String,
    pub tables: Vec<Table>,
}

/// Mirrors `backend.Table`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Table {
    pub schema: String,
    pub name: String,
    pub kind: String,
    pub columns: Vec<Column>,
}

/// Mirrors `backend.Column`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub data_type: String,
}

impl CatalogSnapshot {
    /// Convenience lookup used by parity tests (legacy `findBackendTable`).
    pub fn find_table(&self, schema_name: &str, table_name: &str) -> Option<&Table> {
        self.schemas
            .iter()
            .filter(|schema| schema.name == schema_name)
            .flat_map(|schema| schema.tables.iter())
            .find(|table| table.name == table_name)
    }
}

/// Shared postgres-backend + translator selection used by both the
/// `devcloud-redshift` binary's `main()` and the orchestrator's
/// `services::redshift::run()`: a `postgres`/`postgresql` kind opens a
/// Postgres backend against `dsn` and pairs it with the Redshift→Postgres
/// translator; any other kind runs the in-process memory engine with the
/// passthrough translator, represented here as `(None, None)` (`Server::new`
/// fills in those defaults). `PostgresBackend::open` blocks on its own tokio
/// runtime, so callers already running on a tokio worker thread must invoke
/// this from `spawn_blocking`.
#[allow(clippy::type_complexity)]
pub fn select_sql_backend(
    kind: &str,
    dsn: String,
) -> Result<
    (
        Option<Arc<dyn SqlBackend>>,
        Option<Arc<dyn RedshiftTranslator>>,
    ),
    SqlError,
> {
    match kind.to_lowercase().as_str() {
        "postgres" | "postgresql" => {
            let pg = PostgresBackend::open(backend_postgres::Config {
                dsn,
                ..backend_postgres::Config::default()
            })?;
            Ok((Some(Arc::new(pg)), Some(Arc::new(RedshiftToPostgres))))
        }
        _ => Ok((None, None)),
    }
}
