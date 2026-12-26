//! Ownership and retention checks for POSIX staging directories.

use std::fs::{File, OpenOptions, symlink_metadata};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::publication::{PublicationReadError, open_relative};

const OWNER_FILE: &str = ".owner";
const OWNER_RECORD: &[u8] = b"DataMorph workspace v1\n";
const WORKSPACE_PREFIX: &[u8] = b".datamorph-run-";

pub fn mark_workspace(directory: &Path) -> Result<(), PublicationReadError> {
    let path = directory.join(OWNER_FILE);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(|error| PublicationReadError::Open { path, error })?;
    Ok(file.write_all(OWNER_RECORD)?)
}

/// Lock a recognized stale workspace for removal by the caller.
pub fn lease_for_cleanup(
    directory: &Path,
    cutoff_ns: i128,
) -> Result<Option<File>, PublicationReadError> {
    let Some(suffix) = directory
        .file_name()
        .and_then(|name| name.as_bytes().strip_prefix(WORKSPACE_PREFIX))
    else {
        return Ok(None);
    };
    if suffix.len() != 8
        || !suffix
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
    {
        return Ok(None);
    }

    let opened = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(directory);
    let file = match opened {
        Ok(file) => file,
        Err(error)
            if matches!(
                error.raw_os_error(),
                Some(libc::ENOENT | libc::ELOOP | libc::ENOTDIR)
            ) =>
        {
            return Ok(None);
        }
        Err(error) => {
            return Err(PublicationReadError::Open {
                path: directory.to_path_buf(),
                error,
            });
        }
    };
    // SAFETY: geteuid has no arguments or memory access through pointers.
    let owner = unsafe { libc::geteuid() };
    let info = file.metadata()?;
    let modified = i128::from(info.mtime()) * 1_000_000_000 + i128::from(info.mtime_nsec());
    if info.uid() != owner || info.mode() & 0o077 != 0 || modified >= cutoff_ns {
        return Ok(None);
    }
    // SAFETY: the live directory descriptor belongs to this function.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        let error = io::Error::last_os_error();
        return if error.kind() == io::ErrorKind::WouldBlock {
            Ok(None)
        } else {
            Err(error.into())
        };
    }
    let current = match symlink_metadata(directory) {
        Ok(info) => info,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if (current.dev(), current.ino()) != (info.dev(), info.ino())
        || !marked_workspace(&file, owner)?
    {
        return Ok(None);
    }
    Ok(Some(file))
}

/// Remove expired, owned workspaces while holding both the parent and workspace leases.
pub fn cleanup_workspaces(
    directory: &Path,
    min_age_seconds: u128,
) -> Result<Vec<PathBuf>, Box<dyn std::error::Error + Send + Sync>> {
    let parent = std::path::absolute(directory)?;
    crate::path_policy::directory_chain(&parent)?;
    let now = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(age) => age.as_nanos() as i128,
        Err(error) => -(error.duration().as_nanos() as i128),
    };
    let age = min_age_seconds.saturating_mul(1_000_000_000);
    let cutoff = i128::try_from(age).map_or(i128::MIN, |age| now.saturating_sub(age));
    let _parent_lease = crate::publication::PublicationLock::acquire(&parent)?;
    let mut candidates = std::fs::read_dir(&parent)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<_>, _>>()?;
    candidates.sort();
    let mut removed = Vec::new();
    for candidate in candidates {
        if let Some(_lease) = lease_for_cleanup(&candidate, cutoff)? {
            std::fs::remove_dir_all(&candidate)?;
            removed.push(candidate);
        }
    }
    Ok(removed)
}

fn marked_workspace(directory: &File, owner: u32) -> Result<bool, PublicationReadError> {
    let file = match open_relative(directory, OWNER_FILE.as_ref(), libc::O_NONBLOCK) {
        Ok(file) => file,
        Err(PublicationReadError::Open { error, .. })
            if matches!(error.raw_os_error(), Some(libc::ENOENT | libc::ELOOP)) =>
        {
            return Ok(false);
        }
        Err(error) => return Err(error),
    };
    let info = file.metadata()?;
    if !info.is_file() || info.uid() != owner || info.nlink() != 1 {
        return Ok(false);
    }
    let mut content = Vec::new();
    file.take(OWNER_RECORD.len() as u64 + 1)
        .read_to_end(&mut content)?;
    Ok(content == OWNER_RECORD)
}
