//! Verify local path containment and the identity and writers of POSIX entries.

use std::fmt;
use std::fs::{Metadata, symlink_metadata};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

#[derive(Debug)]
pub enum PathPolicyError {
    Io { path: PathBuf, error: io::Error },
    LinuxRequired,
    EmptyRoots,
    RelativeRoot,
    OutsideRoots,
    ParentTraversal,
    UnsafeDirectory,
    DirectoryWriters,
    UnsafeFile,
    FileWriters,
}

impl fmt::Display for PathPolicyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { error, .. } => fmt::Display::fmt(error, formatter),
            Self::LinuxRequired => formatter.write_str("restricted filesystem mode requires Linux"),
            Self::EmptyRoots => {
                formatter.write_str("each filesystem allowlist requires at least one root")
            }
            Self::RelativeRoot => formatter.write_str("filesystem roots must be absolute"),
            Self::OutsideRoots => {
                formatter.write_str("pipeline path is outside the configured roots")
            }
            Self::ParentTraversal => {
                formatter.write_str("restricted paths cannot contain parent traversal")
            }
            Self::UnsafeDirectory => {
                formatter.write_str("restricted paths require directories without symlinks")
            }
            Self::DirectoryWriters => {
                formatter.write_str("restricted parent directories must have trusted writers")
            }
            Self::UnsafeFile => {
                formatter.write_str("restricted paths require regular files without links")
            }
            Self::FileWriters => formatter.write_str("restricted files must have trusted writers"),
        }
    }
}

impl std::error::Error for PathPolicyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { error, .. } => Some(error),
            _ => None,
        }
    }
}

fn metadata(path: &Path) -> Result<Metadata, PathPolicyError> {
    symlink_metadata(path).map_err(|error| PathPolicyError::Io {
        path: path.to_path_buf(),
        error,
    })
}

fn effective_uid() -> u32 {
    // SAFETY: geteuid has no arguments or memory access through pointers.
    unsafe { libc::geteuid() }
}

fn trusted_owner(info: &Metadata, owner: u32) -> bool {
    info.uid() == 0 || info.uid() == owner
}

pub fn directory_chain(path: &Path) -> Result<(), PathPolicyError> {
    if path.components().any(|part| part == Component::ParentDir) {
        return Err(PathPolicyError::ParentTraversal);
    }
    let owner = effective_uid();
    let ancestors: Vec<_> = path.ancestors().collect();
    for (index, parent) in ancestors.into_iter().enumerate().rev() {
        let info = metadata(parent)?;
        if !info.is_dir() {
            return Err(PathPolicyError::UnsafeDirectory);
        }
        let writable = info.mode() & 0o022 != 0;
        // A sticky parent such as /tmp protects entries owned by the service or root.
        let sticky_ancestor = index > 0 && info.mode() & 0o1000 != 0;
        if !trusted_owner(&info, owner) || (writable && !sticky_ancestor) {
            return Err(PathPolicyError::DirectoryWriters);
        }
    }
    Ok(())
}

pub fn validate_roots(allowlists: [&[PathBuf]; 3]) -> Result<(), PathPolicyError> {
    if !cfg!(target_os = "linux") {
        return Err(PathPolicyError::LinuxRequired);
    }
    for roots in allowlists {
        if roots.is_empty() {
            return Err(PathPolicyError::EmptyRoots);
        }
        for root in roots {
            if !root.is_absolute() {
                return Err(PathPolicyError::RelativeRoot);
            }
            directory_chain(root)?;
        }
    }
    Ok(())
}

fn inside(path: &Path, roots: &[PathBuf]) -> Result<(), PathPolicyError> {
    // POSIX Path objects preserve exactly two leading slashes as a distinct anchor.
    let double_root = |value: &Path| {
        let bytes = value.as_os_str().as_bytes();
        bytes.starts_with(b"//") && !bytes.starts_with(b"///")
    };
    let path_anchor = double_root(path);
    if !roots
        .iter()
        .any(|root| double_root(root) == path_anchor && path.starts_with(root))
    {
        return Err(PathPolicyError::OutsideRoots);
    }
    Ok(())
}

pub fn check_file(path: &Path, roots: &[PathBuf], output: bool) -> Result<(), PathPolicyError> {
    inside(path, roots)?;
    directory_chain(path.parent().unwrap_or(path))?;
    let info = match metadata(path) {
        Ok(info) => info,
        Err(PathPolicyError::Io { error, .. })
            if output && error.kind() == io::ErrorKind::NotFound =>
        {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    if !info.is_file() || info.nlink() != 1 {
        return Err(PathPolicyError::UnsafeFile);
    }
    if !trusted_owner(&info, effective_uid()) || info.mode() & 0o022 != 0 {
        return Err(PathPolicyError::FileWriters);
    }
    Ok(())
}

pub fn check_scratch(path: &Path, roots: &[PathBuf]) -> Result<(), PathPolicyError> {
    inside(path, roots)?;
    directory_chain(path)
}
