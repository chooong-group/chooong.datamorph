use std::fs::{File, OpenOptions};
use std::io;
use std::num::NonZeroU32;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use super::contract::{CheckpointClaim, CheckpointStore, ErrorCode, Limits, RecordedExchange};
use crate::publication::{prepare_permissions, sync_directory};

/// Store one checkpoint per batch in a private, persistent POSIX directory.
///
/// The host provisions a separate directory for each tenant, run, gate and provider
/// configuration. Use a local filesystem with atomic rename and directory syncing.
/// Keep the directory and its parents stable while the run can still be resumed.
pub struct FileCheckpointStore {
    directory: PathBuf,
    owner: u32,
    limits: Limits,
    maximum_exchange_bytes: NonZeroU32,
    resume_until: Option<SystemTime>,
}

impl FileCheckpointStore {
    /// Open an existing directory owned by the effective user with mode 0700.
    /// The host controls access, retention and any encryption at rest.
    pub fn open(
        directory: &Path,
        limits: Limits,
        maximum_exchange_bytes: NonZeroU32,
    ) -> Result<Self, ErrorCode> {
        let directory = std::path::absolute(directory).map_err(|_| ErrorCode::SecurityViolation)?;
        crate::path_policy::directory_chain(&directory)
            .map_err(|_| ErrorCode::SecurityViolation)?;
        let info = directory
            .symlink_metadata()
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        // SAFETY: geteuid has no arguments or memory access through pointers.
        let owner = unsafe { libc::geteuid() };
        if !info.is_dir() || info.uid() != owner || info.mode() & 0o777 != 0o700 {
            return Err(ErrorCode::SecurityViolation);
        }
        flush_directory(&directory)?;
        if let Some(parent) = directory.parent() {
            flush_directory(parent)?;
        }
        Ok(Self {
            directory,
            owner,
            limits,
            maximum_exchange_bytes,
            resume_until: None,
        })
    }

    /// Apply the run's fixed retention deadline. The host must persist this
    /// deadline with the run identity and reuse it on every reopen.
    pub fn with_resume_deadline(mut self, deadline: SystemTime) -> Self {
        self.resume_until = Some(deadline);
        self
    }

    fn check_resume_deadline(&self) -> Result<(), ErrorCode> {
        if self
            .resume_until
            .is_some_and(|deadline| SystemTime::now() >= deadline)
        {
            return Err(ErrorCode::SecurityViolation);
        }
        Ok(())
    }

    fn batch_path(&self, batch_id: u32) -> PathBuf {
        self.directory.join(format!("{batch_id}.json"))
    }

    fn read_entry(&self, path: &Path) -> Result<(File, bool), ErrorCode> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .map_err(|error| {
                if error.raw_os_error() == Some(libc::ELOOP) {
                    ErrorCode::SecurityViolation
                } else {
                    ErrorCode::ProviderUnavailable
                }
            })?;
        let info = file
            .metadata()
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        let pending = info.len() == 0;
        // An open pending marker can lose its directory entry during atomic completion.
        if !info.is_file()
            || info.uid() != self.owner
            || info.nlink() > 1
            || (info.nlink() == 0 && !pending)
            || info.mode() & 0o777 != 0o600
        {
            return Err(ErrorCode::SecurityViolation);
        }
        Ok((file, pending))
    }
}

impl CheckpointStore for FileCheckpointStore {
    fn claim(&self, batch_id: u32) -> Result<CheckpointClaim, ErrorCode> {
        self.check_resume_deadline()?;
        let path = self.batch_path(batch_id);
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
        {
            Ok(marker) => {
                prepare_permissions(&marker, &path, None, true)
                    .map_err(|_| ErrorCode::ProviderUnavailable)?;
                flush_directory(&self.directory)?;
                Ok(CheckpointClaim::Fresh)
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let (file, pending) = self.read_entry(&path)?;
                if pending {
                    return Ok(CheckpointClaim::Pending);
                }
                let exchange =
                    RecordedExchange::from_reader(file, self.maximum_exchange_bytes, self.limits)?;
                flush_directory(&self.directory)?;
                Ok(CheckpointClaim::Complete(Box::new(exchange)))
            }
            Err(_) => Err(ErrorCode::ProviderUnavailable),
        }
    }

    fn complete(&self, batch_id: u32, exchange: &RecordedExchange) -> Result<(), ErrorCode> {
        self.check_resume_deadline()?;
        let path = self.batch_path(batch_id);
        let (_, pending) = self.read_entry(&path)?;
        if !pending {
            return Err(ErrorCode::SecurityViolation);
        }
        let mut staged = tempfile::NamedTempFile::new_in(&self.directory)
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        prepare_permissions(staged.as_file(), staged.path(), None, false)
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        exchange.write_to(staged.as_file_mut(), self.maximum_exchange_bytes)?;
        staged
            .as_file()
            .sync_all()
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        staged
            .persist(&path)
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        flush_directory(&self.directory)
    }
}

fn flush_directory(directory: &Path) -> Result<(), ErrorCode> {
    sync_directory(directory).map_err(|_| ErrorCode::ProviderUnavailable)
}
