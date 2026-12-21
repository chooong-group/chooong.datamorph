//! Bounded loading for local pipeline configuration and diagnostic key files.

use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::path::Path;

pub const MAX_CONFIG_BYTES: usize = 8 * 1024 * 1024;
const MIN_KEY_BYTES: usize = 32;
const MAX_KEY_BYTES: usize = 4096;

/// Generation paths must use one filename component on every supported platform.
pub fn validate_artifact_name(name: &str) -> Result<(), InvalidArtifactName> {
    if name.is_empty()
        || matches!(name, "." | "..")
        || name.contains([':', '/', '\\', '\0'])
        || name.ends_with(['.', ' '])
    {
        return Err(InvalidArtifactName);
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub struct InvalidArtifactName;

impl fmt::Display for InvalidArtifactName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("generation artifacts require portable, single-component filenames")
    }
}

impl std::error::Error for InvalidArtifactName {}

#[derive(Clone, Copy)]
pub enum ConfigurationFile {
    Pipeline,
    Key,
}

#[derive(Debug)]
pub enum ConfigFileError {
    Open(io::Error),
    Read(io::Error),
    NotRegular,
    Limit,
    ShortKey,
}

impl fmt::Display for ConfigFileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open(error) | Self::Read(error) => fmt::Display::fmt(error, formatter),
            Self::NotRegular => formatter.write_str("expected a regular configuration or key file"),
            Self::Limit => formatter.write_str("configuration or key file exceeds its byte limit"),
            Self::ShortKey => {
                write!(
                    formatter,
                    "a key file must contain at least {MIN_KEY_BYTES} bytes"
                )
            }
        }
    }
}

impl std::error::Error for ConfigFileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Open(error) | Self::Read(error) => Some(error),
            _ => None,
        }
    }
}

pub(crate) fn open_regular(path: &Path) -> Result<File, ConfigFileError> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path).map_err(ConfigFileError::Open)?;
    if !file.metadata().map_err(ConfigFileError::Read)?.is_file() {
        return Err(ConfigFileError::NotRegular);
    }
    Ok(file)
}

impl ConfigurationFile {
    pub fn load(self, path: &Path) -> Result<Vec<u8>, ConfigFileError> {
        let file = open_regular(path)?;
        let maximum = match self {
            Self::Pipeline => MAX_CONFIG_BYTES,
            Self::Key => MAX_KEY_BYTES,
        };
        let mut data = Vec::new();
        file.take(maximum as u64 + 1)
            .read_to_end(&mut data)
            .map_err(ConfigFileError::Read)?;
        if data.len() > maximum {
            return Err(ConfigFileError::Limit);
        }
        if matches!(self, Self::Key) && data.len() < MIN_KEY_BYTES {
            return Err(ConfigFileError::ShortKey);
        }
        Ok(data)
    }
}
