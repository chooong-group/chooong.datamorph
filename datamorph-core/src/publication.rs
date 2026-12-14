//! POSIX descriptor-based access to staged and committed artifacts.

use std::ffi::{CString, OsStr};
use std::fmt;
use std::fs::{File, OpenOptions, Permissions};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use crate::file_digest::sha256_hex;

#[derive(Debug)]
pub enum PublicationReadError {
    Open { path: PathBuf, error: io::Error },
    Io(io::Error),
    NotRegular,
    InvalidName,
}

impl fmt::Display for PublicationReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open { error, .. } | Self::Io(error) => fmt::Display::fmt(error, formatter),
            Self::NotRegular => formatter.write_str("publication files must be regular files"),
            Self::InvalidName => formatter.write_str("expected a single publication filename"),
        }
    }
}

impl std::error::Error for PublicationReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Open { error, .. } | Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for PublicationReadError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Fingerprint {
    pub size: u64,
    pub sha256: String,
}

fn fingerprint(file: File) -> io::Result<Fingerprint> {
    let size = file.metadata()?.len();
    let sha256 = sha256_hex(file)?;
    Ok(Fingerprint { size, sha256 })
}

pub fn prepare_artifact(path: &Path) -> Result<Fingerprint, PublicationReadError> {
    let file = File::open(path).map_err(|error| PublicationReadError::Open {
        path: path.to_path_buf(),
        error,
    })?;
    file.set_permissions(Permissions::from_mode(0o600))?;
    file.sync_all()?;
    Ok(fingerprint(file)?)
}

fn open_directory(path: &Path) -> Result<File, PublicationReadError> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY)
        .open(path)
        .map_err(|error| PublicationReadError::Open {
            path: path.to_path_buf(),
            error,
        })
}

pub fn sync_directory(path: &Path) -> Result<(), PublicationReadError> {
    Ok(open_directory(path)?.sync_all()?)
}

/// Create a private manifest in the staging directory and flush its complete contents.
pub fn write_manifest(path: &Path, json: &[u8]) -> Result<(), PublicationReadError> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|error| PublicationReadError::Open {
            path: path.to_path_buf(),
            error,
        })?;
    file.set_permissions(Permissions::from_mode(0o600))?;
    file.write_all(json)?;
    file.write_all(b"\n")?;
    Ok(file.sync_all()?)
}

/// Hold an exclusive lock on the directory identity until the descriptor is dropped.
pub struct PublicationLock {
    _directory: File,
}

impl PublicationLock {
    pub fn acquire(path: &Path) -> Result<Self, PublicationReadError> {
        let directory = open_directory(path)?;
        // SAFETY: the live directory descriptor belongs to this function until the lock is acquired.
        if unsafe { libc::flock(directory.as_raw_fd(), libc::LOCK_EX) } != 0 {
            return Err(io::Error::last_os_error().into());
        }
        Ok(Self {
            _directory: directory,
        })
    }
}

pub struct RecoveryDirectory(File);

impl RecoveryDirectory {
    pub fn open(path: &Path) -> Result<Self, PublicationReadError> {
        open_directory(path).map(Self)
    }

    pub fn open_child(&self, name: &OsStr) -> Result<Self, PublicationReadError> {
        self.open_relative(name, libc::O_DIRECTORY).map(Self)
    }

    pub fn read_manifest(&self, name: &OsStr) -> Result<Vec<u8>, PublicationReadError> {
        let mut data = Vec::new();
        self.open_regular(name)?.read_to_end(&mut data)?;
        Ok(data)
    }

    pub fn fingerprint(&self, name: &OsStr) -> Result<Fingerprint, PublicationReadError> {
        Ok(fingerprint(self.open_regular(name)?)?)
    }

    fn open_regular(&self, name: &OsStr) -> Result<File, PublicationReadError> {
        let file = self.open_relative(name, libc::O_NONBLOCK)?;
        if !file.metadata()?.is_file() {
            return Err(PublicationReadError::NotRegular);
        }
        Ok(file)
    }

    fn open_relative(
        &self,
        name: &OsStr,
        flags: libc::c_int,
    ) -> Result<File, PublicationReadError> {
        let bytes = name.as_bytes();
        if bytes == b".." {
            return Err(PublicationReadError::NotRegular);
        }
        if bytes.contains(&b'/') {
            return Err(PublicationReadError::InvalidName);
        }
        let c_name = CString::new(bytes).map_err(|_| PublicationReadError::InvalidName)?;
        let flags = flags | libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        // SAFETY: the live directory descriptor and NUL-terminated name are valid during openat.
        let descriptor = unsafe { libc::openat(self.0.as_raw_fd(), c_name.as_ptr(), flags) };
        if descriptor < 0 {
            return Err(PublicationReadError::Open {
                path: PathBuf::from(name),
                error: io::Error::last_os_error(),
            });
        }
        // SAFETY: successful openat returns a new descriptor owned by this call.
        Ok(unsafe { File::from_raw_fd(descriptor) })
    }
}
