use std::collections::{BTreeMap, btree_map::Entry};
use std::fs::File;
use std::io::Read;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::str::FromStr;

use semver::Version;
use serde::{Deserialize, Deserializer, de::Error};
use sha2::{Digest, Sha256};

use crate::MlError;

/// The identity used for an exact, reproducible model lookup.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(try_from = "ModelIdentity")]
pub struct ModelKey {
    name: String,
    version: Version,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelIdentity {
    name: String,
    version: Version,
}

impl TryFrom<ModelIdentity> for ModelKey {
    type Error = MlError;

    fn try_from(identity: ModelIdentity) -> Result<Self, Self::Error> {
        Self::new(identity.name, identity.version)
    }
}

impl ModelKey {
    pub fn new(name: String, version: Version) -> Result<Self, MlError> {
        let key = Self { name, version };
        key.validate()?;
        Ok(key)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn version(&self) -> &Version {
        &self.version
    }

    fn validate(&self) -> Result<(), MlError> {
        if self.name.is_empty()
            || self.name.len() > 64
            || !self.name.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
            })
        {
            return Err(MlError::InvalidConfiguration);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Sha256Digest([u8; 32]);

impl FromStr for Sha256Digest {
    type Err = MlError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(MlError::InvalidConfiguration);
        }
        let mut bytes = [0; 32];
        for (index, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&value[2 * index..2 * index + 2], 16)
                .map_err(|_| MlError::InvalidConfiguration)?;
        }
        Ok(Self(bytes))
    }
}

impl<'de> Deserialize<'de> for Sha256Digest {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}

/// A host-approved local file and its pinned digest. The file is read once and the
/// verified bytes, rather than a path that may subsequently change, are returned.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    pub path: PathBuf,
    pub sha256: Sha256Digest,
}

impl Artifact {
    pub fn read_verified(&self, maximum: NonZeroUsize) -> Result<Vec<u8>, MlError> {
        if !self
            .path
            .metadata()
            .is_ok_and(|metadata| metadata.is_file())
        {
            return Err(MlError::AssetUnavailable);
        }
        let file = File::open(&self.path).map_err(|_| MlError::AssetUnavailable)?;
        let metadata = file.metadata().map_err(|_| MlError::AssetUnavailable)?;
        if !metadata.is_file() {
            return Err(MlError::AssetUnavailable);
        }
        let maximum = u64::try_from(maximum.get()).map_err(|_| MlError::LimitExceeded)?;
        if metadata.len() > maximum {
            return Err(MlError::LimitExceeded);
        }
        let mut bytes = Vec::new();
        file.take(maximum.checked_add(1).ok_or(MlError::LimitExceeded)?)
            .read_to_end(&mut bytes)
            .map_err(|_| MlError::AssetUnavailable)?;
        if bytes.len() as u64 > maximum {
            return Err(MlError::LimitExceeded);
        }
        if Sha256::digest(&bytes).as_slice() != self.sha256.0 {
            return Err(MlError::ChecksumMismatch);
        }
        Ok(bytes)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelSpec {
    pub key: ModelKey,
    pub graph: Artifact,
    pub tokenizer: Option<Artifact>,
}

/// An explicit registry with no implicit model downloads or latest-version fallback.
#[derive(Default)]
pub struct ModelRegistry {
    models: BTreeMap<ModelKey, ModelSpec>,
}

impl ModelRegistry {
    pub fn register(&mut self, model: ModelSpec) -> Result<(), MlError> {
        match self.models.entry(model.key.clone()) {
            Entry::Occupied(_) => Err(MlError::DuplicateModel),
            Entry::Vacant(slot) => {
                slot.insert(model);
                Ok(())
            }
        }
    }

    pub fn get(&self, key: &ModelKey) -> Result<&ModelSpec, MlError> {
        self.models.get(key).ok_or(MlError::ModelNotFound)
    }
}
