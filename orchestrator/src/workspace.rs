//! Filesystem lifecycle of the local workspace. Resolve and check every reset
//! target before removing the first one.

use std::fs;
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};

use crate::config::{self, Config};

pub(crate) const CONFIG_PATH: &str = ".devcloud/config.yaml";
const LOGS: &str = ".devcloud/logs";
const DIRECTORIES: &[&str] = &[
    "blobs",
    "mail",
    "s3/buckets",
    "s3/multipart",
    "gcs/upload_sessions",
    "dynamodb",
    "bigquery",
    "sqs",
    "applicationautoscaling",
    "ssm",
    "lambda",
    "cloudrun",
    "kv",
];

fn load_config() -> io::Result<Config> {
    check_entry(Path::new(CONFIG_PATH), Entry::File)?;
    config::load_config(CONFIG_PATH)
}

struct Layout {
    storage: PathBuf,
    service_roots: [(&'static str, PathBuf); 4],
}

impl Layout {
    fn from_config(cfg: &Config) -> io::Result<Self> {
        // Runtime path normalization can collapse "..". Init and reset must
        // reject it in the original setting, even when it cancels a component.
        for (key, value) in [
            ("redshift dataDir", &cfg.services.redshift.data_dir),
            ("redis dataDir", &cfg.services.redis.data_dir),
        ] {
            reject_parent(key, Path::new(value))?;
        }
        let layout = Self {
            storage: cfg.storage.path.clone().into(),
            service_roots: [
                ("redshift dataDir", config::redshift_data_dir(cfg).into()),
                ("redis dataDir", config::redis_data_dir(cfg).into()),
                ("pubsub dataDir", config::pubsub_data_dir(cfg).into()),
                (
                    "pubsub messageDataDir",
                    config::pubsub_message_data_dir(cfg).into(),
                ),
            ],
        };
        let mail_index = portable_path(&layout.mail_index());
        for (key, path) in layout.roots() {
            reject_parent(key, path)?;
            let path = path.strip_prefix(".").unwrap_or(path);
            let under_workspace = path.starts_with(".devcloud") && path != Path::new(".devcloud");
            let folded = portable_path(path);
            if !under_workspace
                || folded.starts_with(CONFIG_PATH)
                || folded == Path::new(LOGS)
                || folded.starts_with(&mail_index)
            {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, format!(
                    "{key} must name a data directory under .devcloud, separate from the configuration file, log directory and mail index"
                )));
            }
            check_entry(path, Entry::Directory)
                .map_err(|err| io::Error::new(err.kind(), format!("{key}: {err}")))?;
        }
        check_entry(Path::new(LOGS), Entry::Directory)?;
        Ok(layout)
    }

    fn roots(&self) -> impl Iterator<Item = (&str, &Path)> {
        std::iter::once(("storage.path", self.storage.as_path())).chain(
            self.service_roots
                .iter()
                .map(|(name, path)| (*name, path.as_path())),
        )
    }

    fn mail_index(&self) -> PathBuf {
        self.storage.join("mail/index.json")
    }

    fn initialize(&self, cfg: &Config) -> io::Result<()> {
        let dirs = DIRECTORIES
            .iter()
            .map(|name| self.storage.join(name))
            .chain(self.service_roots.iter().map(|(_, path)| path.clone()))
            .chain(std::iter::once(PathBuf::from(LOGS)))
            .collect::<Vec<_>>();
        let index = self.mail_index();
        for path in &dirs {
            check_entry(path, Entry::Directory)?;
        }
        check_entry(&index, Entry::File)?;
        for path in dirs {
            fs::create_dir_all(&path).map_err(|err| at(&path, err))?;
        }
        seed_file(&index, b"{}\n")?;
        seed_file(
            Path::new(CONFIG_PATH),
            config::default_config_yaml(cfg).as_bytes(),
        )
    }
}

pub(crate) fn init() -> io::Result<()> {
    let cfg = load_config()?;
    Layout::from_config(&cfg)?.initialize(&cfg)
}

pub(crate) fn reset() -> io::Result<()> {
    let cfg = load_config()?;
    let layout = Layout::from_config(&cfg)?;
    for (_, path) in layout.roots() {
        match fs::remove_dir_all(path) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(at(path, err)),
        }
    }
    layout.initialize(&cfg)
}

fn reject_parent(key: &str, path: &Path) -> io::Result<()> {
    if path.components().any(|part| part == Component::ParentDir) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{key} must not contain parent traversal"),
        ));
    }
    Ok(())
}

// Reserve control-file names on case-insensitive filesystems too.
fn portable_path(path: &Path) -> PathBuf {
    let path = path.strip_prefix(".").unwrap_or(path);
    PathBuf::from(path.as_os_str().to_ascii_lowercase())
}

enum Entry {
    Directory,
    File,
}

fn check_entry(path: &Path, expected: Entry) -> io::Result<()> {
    let mut current = PathBuf::new();
    let mut parts = path.components().peekable();
    while let Some(part) = parts.next() {
        current.push(part);
        let metadata = match fs::symlink_metadata(&current) {
            Ok(metadata) => metadata,
            Err(err) if err.kind() == io::ErrorKind::NotFound => break,
            Err(err) => return Err(at(&current, err)),
        };
        let (kind, valid) = if parts.peek().is_none() && matches!(expected, Entry::File) {
            ("regular file", metadata.is_file())
        } else {
            ("directory", metadata.is_dir())
        };
        if !valid {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{} must be a {kind} and must not be a symbolic link",
                    current.display()
                ),
            ));
        }
    }
    Ok(())
}

fn seed_file(path: &Path, data: &[u8]) -> io::Result<()> {
    match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(mut file) => {
            if let Err(err) = file.write_all(data) {
                drop(file);
                fs::remove_file(path).map_err(|err| at(path, err))?;
                return Err(at(path, err));
            }
            Ok(())
        }
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => check_entry(path, Entry::File),
        Err(err) => Err(at(path, err)),
    }
}

fn at(path: &Path, err: io::Error) -> io::Error {
    io::Error::new(err.kind(), format!("{}: {err}", path.display()))
}
