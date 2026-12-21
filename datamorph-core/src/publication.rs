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

mod permissions;

pub use permissions::{prepare_permissions, secure_staging_directory};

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
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|error| PublicationReadError::Open {
            path: path.to_path_buf(),
            error,
        })?;
    if !file.metadata()?.is_file() {
        return Err(PublicationReadError::NotRegular);
    }
    prepare_permissions(&file, path, None, true)?;
    Ok(fingerprint(file)?)
}

/// Move one verified, private output into its generation staging directory.
pub fn stage_artifact(
    staged: &Path,
    folder: &Path,
    name: &str,
) -> Result<Fingerprint, PublicationReadError> {
    crate::config_file::validate_artifact_name(name)
        .map_err(|_| PublicationReadError::InvalidName)?;
    let id = prepare_artifact(staged)?;
    let destination = folder.join(name);
    rename_unoccupied(staged, &destination).map_err(|error| PublicationReadError::Open {
        path: destination,
        error,
    })?;
    Ok(id)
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

fn rename_unoccupied(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let source = CString::new(from.as_os_str().as_bytes())?;
        let destination = CString::new(to.as_os_str().as_bytes())?;
        #[cfg(target_os = "linux")]
        // SAFETY: both paths are NUL-terminated and remain live during renameat2.
        let result = unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                source.as_ptr(),
                libc::AT_FDCWD,
                destination.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        #[cfg(target_os = "macos")]
        // SAFETY: both paths are NUL-terminated and remain live during renamex_np.
        let result =
            unsafe { libc::renamex_np(source.as_ptr(), destination.as_ptr(), libc::RENAME_EXCL) };
        if result == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ENOTSUP) {
            return Err(error);
        }
    }

    // Some POSIX filesystems lack exclusive rename. Cooperating publishers
    // are serialized by the directory lock, and generation names are unique.
    match to.symlink_metadata() {
        Ok(_) => Err(io::Error::from_raw_os_error(libc::EEXIST)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => std::fs::rename(from, to),
        Err(error) => Err(error),
    }
}

/// Files prepared in a private workspace for one POSIX publication.
pub struct StagedGeneration<'a> {
    pub artifacts: &'a Path,
    pub generation: &'a Path,
    pub pending_manifest: &'a Path,
    pub manifest: &'a Path,
}

impl StagedGeneration<'_> {
    /// Move artifacts first and publish the manifest while holding the parent lock.
    /// The host validates the destination version and access rules before commit.
    pub fn publish<E: From<PublicationReadError>>(
        &self,
        before_publish: impl FnOnce() -> Result<(), E>,
        prepare_manifest: impl FnOnce() -> Result<crate::filesystem::CommitMode, E>,
        sync: impl Fn(&Path) -> Result<(), E>,
    ) -> Result<Result<(), E>, E> {
        let parent = self
            .manifest
            .parent()
            .ok_or(PublicationReadError::InvalidName)?;
        if self.generation.parent() != Some(parent) {
            return Err(PublicationReadError::InvalidName.into());
        }
        let _lock = PublicationLock::acquire(parent)?;
        before_publish()?;
        rename_unoccupied(self.artifacts, self.generation).map_err(|error| {
            PublicationReadError::Open {
                path: self.generation.to_owned(),
                error,
            }
        })?;
        let commit = || {
            sync(parent)?;
            let mode = prepare_manifest()?;
            crate::filesystem::commit_file(self.pending_manifest, self.manifest, mode).map_err(
                |error| PublicationReadError::Open {
                    path: self.manifest.to_owned(),
                    error,
                },
            )?;
            Ok(())
        };
        if let Err(error) = commit() {
            // Restore the private staging entry for normal workspace cleanup.
            // A hard interruption can leave an orphan; the old manifest still
            // identifies the last committed output.
            let _ = std::fs::rename(self.generation, self.artifacts);
            return Err(error);
        }
        Ok(sync(parent))
    }
}

pub struct RecoveryArtifact<'a> {
    pub name: &'a str,
    pub size: Option<u64>,
    pub sha256: &'a str,
}

#[derive(Debug)]
pub enum RecoveryError {
    Read(PublicationReadError),
    Integrity(String),
}

impl From<PublicationReadError> for RecoveryError {
    fn from(error: PublicationReadError) -> Self {
        Self::Read(error)
    }
}

impl fmt::Display for RecoveryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read(error) => fmt::Display::fmt(error, formatter),
            Self::Integrity(name) => write!(
                formatter,
                "committed artifact {name:?} failed integrity verification"
            ),
        }
    }
}

impl std::error::Error for RecoveryError {}

pub struct RecoveryDirectory(File);

impl RecoveryDirectory {
    pub fn open(path: &Path) -> Result<Self, PublicationReadError> {
        open_directory(path).map(Self)
    }

    pub fn open_child(&self, name: &OsStr) -> Result<Self, PublicationReadError> {
        open_relative(&self.0, name, libc::O_DIRECTORY).map(Self)
    }

    pub fn read_manifest(&self, name: &OsStr) -> Result<Vec<u8>, PublicationReadError> {
        let mut data = Vec::new();
        self.open_regular(name)?.read_to_end(&mut data)?;
        Ok(data)
    }

    pub fn fingerprint(&self, name: &OsStr) -> Result<Fingerprint, PublicationReadError> {
        Ok(fingerprint(self.open_regular(name)?)?)
    }

    pub fn verify_generation<'a>(
        &self,
        directory: &OsStr,
        artifacts: impl IntoIterator<Item = RecoveryArtifact<'a>>,
    ) -> Result<(), RecoveryError> {
        let generation = self.open_child(directory)?;
        for artifact in artifacts {
            crate::config_file::validate_artifact_name(artifact.name)
                .map_err(|_| PublicationReadError::InvalidName)?;
            let found = generation.fingerprint(OsStr::new(artifact.name))?;
            if Some(found.size) != artifact.size || found.sha256 != artifact.sha256 {
                return Err(RecoveryError::Integrity(artifact.name.to_owned()));
            }
        }
        Ok(())
    }

    fn open_regular(&self, name: &OsStr) -> Result<File, PublicationReadError> {
        let file = open_relative(&self.0, name, libc::O_NONBLOCK)?;
        if !file.metadata()?.is_file() {
            return Err(PublicationReadError::NotRegular);
        }
        Ok(file)
    }
}

pub(crate) fn open_relative(
    directory: &File,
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
    let descriptor = unsafe { libc::openat(directory.as_raw_fd(), c_name.as_ptr(), flags) };
    if descriptor < 0 {
        return Err(PublicationReadError::Open {
            path: PathBuf::from(name),
            error: io::Error::last_os_error(),
        });
    }
    // SAFETY: successful openat returns a new descriptor owned by this call.
    Ok(unsafe { File::from_raw_fd(descriptor) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_generation_rolls_back_before_commit_and_recovers_after_commit() {
        let root = tempfile::tempdir().unwrap();
        let parent = root.path();
        let staged = parent.join("staged");
        let artifacts = parent.join("artifacts");
        let generation = parent.join("generation");
        let pending = parent.join("pending.json");
        let manifest = parent.join("latest.json");
        std::fs::create_dir(&artifacts).unwrap();
        std::fs::write(&staged, b"example result").unwrap();
        let id = stage_artifact(&staged, &artifacts, "out.csv").unwrap();
        write_manifest(&pending, b"{}").unwrap();
        std::fs::write(&manifest, b"previous").unwrap();

        let staged = StagedGeneration {
            artifacts: &artifacts,
            generation: &generation,
            pending_manifest: &pending,
            manifest: &manifest,
        };
        let aborted = staged.publish::<PublicationReadError>(
            || Ok(()),
            || Err(io::Error::from_raw_os_error(libc::ENOSPC).into()),
            sync_directory,
        );
        assert!(aborted.is_err());
        assert_eq!(std::fs::read(&manifest).unwrap(), b"previous");
        assert!(!generation.exists());
        assert!(artifacts.join("out.csv").exists());

        let durability = staged
            .publish::<PublicationReadError>(
                || Ok(()),
                || Ok(crate::filesystem::CommitMode::Replace),
                |path| {
                    if pending.exists() {
                        sync_directory(path)
                    } else {
                        Err(io::Error::from_raw_os_error(libc::EIO).into())
                    }
                },
            )
            .unwrap();
        assert!(matches!(
            durability,
            Err(PublicationReadError::Io(error)) if error.raw_os_error() == Some(libc::EIO)
        ));
        assert_eq!(std::fs::read(manifest).unwrap(), b"{}\n");
        RecoveryDirectory::open(parent)
            .unwrap()
            .verify_generation(
                OsStr::new("generation"),
                [RecoveryArtifact {
                    name: "out.csv",
                    size: Some(id.size),
                    sha256: &id.sha256,
                }],
            )
            .unwrap();
    }
}
