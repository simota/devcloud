//! Synchronous job admission and publication on a single BigQuery server.

use std::collections::HashSet;
use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Condvar, Mutex};

use crate::model::{
    ErrorProto, JobConfiguration, JobReference, JobResource, JobStatistics, JobStatus,
    QueryJobRecord, QueryResponse,
};
use crate::responses::{default_string, unix_millis_string, ApiResponse};
use crate::server::{now_unix_nanos, Server};
use crate::storage::{read_json_resource, write_atomic, StorageResult};
use crate::validation::{path_escape, validate_resource_id};
use crate::wire_json;

#[derive(Default)]
pub(crate) struct JobLocks {
    held: Mutex<HashSet<OsString>>,
    released: Condvar,
}

pub(crate) struct JobLock<'a> {
    locks: &'a JobLocks,
    key: OsString,
    path: PathBuf,
}

impl JobLocks {
    pub(crate) fn lock(&self, path: PathBuf) -> JobLock<'_> {
        // ASCII job and project IDs can alias the same file on case-insensitive volumes.
        let key = path.as_os_str().to_ascii_lowercase();
        let mut held = self
            .released
            .wait_while(self.held.lock().unwrap(), |held| held.contains(&key))
            .unwrap();
        held.insert(key.clone());
        JobLock {
            locks: self,
            key,
            path,
        }
    }
}

impl Drop for JobLock<'_> {
    fn drop(&mut self) {
        self.locks.held.lock().unwrap().remove(&self.key);
        self.locks.released.notify_all();
    }
}

impl JobLock<'_> {
    pub(crate) fn read(&self) -> StorageResult<Option<QueryJobRecord>> {
        read_json_resource(&self.path)
    }

    pub(crate) fn write(&self, job: &QueryJobRecord) -> StorageResult<()> {
        write_atomic(&self.path, &wire_json::to_vec_indent(job))
    }
}

#[derive(Debug)]
pub(crate) enum JobError {
    Invalid(String),
    InvalidQuery(String),
    Duplicate(String),
    Backend,
}

impl fmt::Display for JobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) | Self::InvalidQuery(message) => f.write_str(message),
            Self::Duplicate(id) => write!(f, "Already Exists: Job {id}"),
            Self::Backend => f.write_str("internal error"),
        }
    }
}

impl From<String> for JobError {
    fn from(message: String) -> Self {
        Self::Invalid(message)
    }
}

impl JobError {
    pub(crate) fn response(&self) -> ApiResponse {
        let (status, reason) = match self {
            Self::Invalid(_) => (400, "invalid"),
            Self::InvalidQuery(_) => (400, "invalidQuery"),
            Self::Duplicate(_) => (409, "duplicate"),
            Self::Backend => (500, "backendError"),
        };
        ApiResponse::error(status, reason, &self.to_string())
    }
}

impl JobReference {
    pub(crate) fn validate_project(&self, project: &str) -> Result<(), JobError> {
        if self.project_id.is_empty() || self.project_id == project {
            Ok(())
        } else {
            Err(JobError::Invalid(
                "jobReference.projectId must match request project".into(),
            ))
        }
    }
}

pub(crate) struct NewJob<'a> {
    pub(crate) record: QueryJobRecord,
    lock: JobLock<'a>,
}

impl Server {
    pub(crate) fn reserve_job(
        &self,
        project: &str,
        requested: &JobReference,
        generated_prefix: &str,
    ) -> Result<NewJob<'_>, JobError> {
        let supplied = requested.job_id.trim();
        if !supplied.is_empty() {
            validate_resource_id(supplied, "job")?;
        }
        let now = now_unix_nanos();
        let mut sequence = now;
        let (id, lock) = loop {
            let id = if supplied.is_empty() {
                format!("{generated_prefix}_{sequence}")
            } else {
                supplied.to_owned()
            };
            let lock = self.job_locks.lock(self.query_job_path(project, &id));
            if lock.read().map_err(|_| JobError::Backend)?.is_none() {
                break (id, lock);
            }
            if !supplied.is_empty() {
                return Err(JobError::Duplicate(format!("{project}:{id}")));
            }
            sequence += 1;
        };
        let reference = JobReference {
            project_id: project.to_owned(),
            job_id: id.clone(),
            location: default_string(requested.location.clone(), self.default_location()),
        };
        let resource = JobResource {
            kind: "bigquery#job".into(),
            id: format!("{project}:{id}"),
            self_link: format!(
                "/bigquery/v2/projects/{}/jobs/{}",
                path_escape(project),
                path_escape(&id)
            ),
            job_reference: reference.clone(),
            status: JobStatus {
                state: "DONE".into(),
                ..Default::default()
            },
            statistics: JobStatistics {
                creation_time: unix_millis_string(now),
                start_time: unix_millis_string(now),
                end_time: unix_millis_string(now),
                ..Default::default()
            },
            ..Default::default()
        };
        let response = QueryResponse {
            kind: "bigquery#queryResponse".into(),
            job_reference: reference,
            total_rows: "0".into(),
            job_complete: true,
            ..Default::default()
        };
        Ok(NewJob {
            lock,
            record: QueryJobRecord {
                job: resource,
                response,
            },
        })
    }
}

impl NewJob<'_> {
    pub(crate) fn project_id(&self) -> &str {
        &self.record.job.job_reference.project_id
    }

    /// Publish a recovery record before changing a table or object. Readers
    /// on this server hold the same ID lock, so only an interrupted operation
    /// or failed final write exposes this outcome.
    pub(crate) fn checkpoint(&self) -> Result<(), JobError> {
        let mut fallback = self.record.clone();
        set_job_error(&mut fallback, ErrorProto {
            reason: "backendError".into(),
            message: "Job completion could not be recorded. Check the destination before submitting a new job.".into(),
            ..Default::default()
        });
        self.lock.write(&fallback).map_err(|_| JobError::Backend)
    }

    pub(crate) fn finish(mut self, error: Option<ErrorProto>) -> Result<QueryJobRecord, JobError> {
        if let Some(error) = error {
            set_job_error(&mut self.record, error);
        }
        self.record.job.statistics.end_time = unix_millis_string(now_unix_nanos());
        self.lock
            .write(&self.record)
            .map_err(|_| JobError::Backend)?;
        Ok(self.record)
    }

    pub(crate) fn run(
        mut self,
        config: JobConfiguration,
        execute: impl FnOnce(&JobConfiguration) -> Result<(), ErrorProto>,
    ) -> Result<QueryJobRecord, JobError> {
        self.record.job.configuration = config;
        self.checkpoint()?;
        let outcome = execute(&self.record.job.configuration);
        self.finish(outcome.err())
    }
}

fn set_job_error(record: &mut QueryJobRecord, error: ErrorProto) {
    record.job.status.errors = vec![error.clone()];
    record.job.status.error_result = Some(error);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::Config;
    use crate::validation::Query;

    #[test]
    fn failed_publication_keeps_the_job_id_and_reports_an_uncertain_destination() {
        let dir = tempfile::tempdir().unwrap();
        let config = Config {
            storage_path: dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        };
        let server = Server::new(config.clone());
        let reference = JobReference {
            job_id: "upload".into(),
            ..Default::default()
        };
        let job = server
            .reserve_job("local", &reference, "devcloud_job")
            .unwrap();
        let path = server.query_job_path("local", "upload");
        let result = job.run(JobConfiguration::default(), |_| {
            // Fail the final atomic write after admission and the simulated effect.
            std::fs::create_dir(path.with_extension("json.tmp")).unwrap();
            Ok(())
        });
        assert!(matches!(result, Err(JobError::Backend)));

        let restarted = Server::new(config);
        let stored = restarted
            .read_query_job("local", "upload")
            .unwrap()
            .unwrap();
        let status = stored.job.status;
        assert_eq!(status.state, "DONE");
        assert_eq!(status.error_result.unwrap().reason, "backendError");
        assert_eq!(
            restarted
                .get_query_results("local", "upload", &Query::default())
                .status,
            500
        );
        assert!(matches!(
            restarted.reserve_job("local", &reference, "devcloud_job"),
            Err(JobError::Duplicate(_))
        ));
    }

    #[test]
    fn failure_to_record_admission_does_not_run_the_destination_write() {
        let dir = tempfile::tempdir().unwrap();
        let server = Server::new(Config {
            storage_path: dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        });
        let reference = JobReference {
            job_id: "copy".into(),
            ..Default::default()
        };
        let job = server
            .reserve_job("local", &reference, "devcloud_job")
            .unwrap();
        let path = server.query_job_path("local", "copy");
        std::fs::create_dir_all(path.with_extension("json.tmp")).unwrap();
        let result = job.run(JobConfiguration::default(), |_| {
            panic!("destination write ran")
        });
        assert!(matches!(result, Err(JobError::Backend)));
        std::fs::remove_dir(path.with_extension("json.tmp")).unwrap();
        let retry = server
            .reserve_job("local", &reference, "devcloud_job")
            .unwrap();
        retry.run(JobConfiguration::default(), |_| Ok(())).unwrap();
    }
}
