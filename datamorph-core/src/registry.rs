//! Admission policy for installed plugin distributions.

use std::borrow::Borrow;
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::hash::Hash;

use indexmap::IndexMap;
use indexmap::map::Entry;

use crate::config::is_config_whitespace;

/// Registry of plugin implementations in their original registration order.
pub struct PluginRegistry<Id, Plugin>(IndexMap<Id, Plugin>);

impl<Id, Plugin> Default for PluginRegistry<Id, Plugin> {
    fn default() -> Self {
        Self(IndexMap::new())
    }
}

impl<Id: Eq + Hash, Plugin> PluginRegistry<Id, Plugin> {
    /// Return whether the ID was free, keeping the initial registration on collision.
    pub fn register(&mut self, id: Id, plugin: Plugin) -> bool {
        match self.0.entry(id) {
            Entry::Vacant(slot) => {
                slot.insert(plugin);
                true
            }
            Entry::Occupied(_) => false,
        }
    }

    pub fn get<Key>(&self, id: &Key) -> Option<&Plugin>
    where
        Id: Borrow<Key>,
        Key: Eq + Hash + ?Sized,
    {
        self.0.get(id)
    }

    pub fn ids(&self) -> impl Iterator<Item = &Id> {
        self.0.keys()
    }

    pub fn entries(&self) -> impl Iterator<Item = (&Id, &Plugin)> {
        self.0.iter()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum PinError {
    InvalidAllowedId,
    InvalidDistributionName,
    InvalidPins,
    MissingPins,
    InvalidSpecification,
}

impl fmt::Display for PinError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidAllowedId => "allowed_external_ids must contain non-empty IDs",
            Self::InvalidDistributionName => "invalid plugin distribution name",
            Self::InvalidPins => "expected distinct distributions and exact package versions",
            Self::MissingPins => {
                "allowed_external_ids requires trusted_distributions with exact package versions"
            }
            Self::InvalidSpecification => {
                "each trusted distribution needs one exact NAME==VERSION pin"
            }
        })
    }
}

impl std::error::Error for PinError {}

pub struct DistributionPin<'a> {
    pub name: &'a [u8],
    pub version: &'a [u8],
}

/// Parse the CLI spelling of pins, retaining input order and original package names.
pub fn parse_distribution_pins(
    specifications: &[impl AsRef<[u8]>],
) -> Result<Vec<DistributionPin<'_>>, PinError> {
    let mut names = HashSet::with_capacity(specifications.len());
    let mut pins = Vec::with_capacity(specifications.len());
    for specification in specifications {
        let specification = specification.as_ref();
        let delimiter = specification
            .windows(2)
            .position(|window| window == b"==")
            .ok_or(PinError::InvalidSpecification)?;
        let name = &specification[..delimiter];
        let version = &specification[delimiter + 2..];
        if name.is_empty() || version.is_empty() || version.contains(&b'=') || !names.insert(name) {
            return Err(PinError::InvalidSpecification);
        }
        pins.push(DistributionPin { name, version });
    }
    Ok(pins)
}

/// Validate and canonicalize a Python package name using the PyPA name specification.
pub fn normalized_distribution_name(name: &str) -> Result<String, PinError> {
    let bytes = name.as_bytes();
    if !bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        || !bytes.last().is_some_and(u8::is_ascii_alphanumeric)
    {
        return Err(PinError::InvalidDistributionName);
    }
    let mut normalized = String::with_capacity(name.len());
    for &byte in bytes {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' => {
                normalized.push(char::from(byte.to_ascii_lowercase()));
            }
            b'-' | b'.' | b'_' if !normalized.ends_with('-') => normalized.push('-'),
            b'-' | b'.' | b'_' => {}
            _ => return Err(PinError::InvalidDistributionName),
        }
    }
    Ok(normalized)
}

#[derive(Debug, PartialEq, Eq)]
pub enum EntryPointRejection {
    UnapprovedId,
    UnapprovedVersion,
    DuplicateId,
}

/// Validate package pins and reserve IDs before an adapter imports any code.
pub struct EntryPointAdmission {
    trusted: BTreeMap<String, String>,
    occupied: HashSet<String>,
    allowed: HashSet<String>,
}

impl EntryPointAdmission {
    pub fn new(
        occupied: HashSet<String>,
        pins: Vec<(String, Option<String>)>,
        allowed: HashSet<String>,
    ) -> Result<Self, PinError> {
        if allowed
            .iter()
            .any(|id| id.trim_matches(is_config_whitespace).is_empty())
        {
            return Err(PinError::InvalidAllowedId);
        }
        if pins.is_empty() {
            return Err(PinError::MissingPins);
        }
        let count = pins.len();
        let normalized = pins
            .into_iter()
            .map(|(name, version)| Ok((normalized_distribution_name(&name)?, version)))
            .collect::<Result<BTreeMap<_, _>, _>>()?;
        if normalized.len() != count {
            return Err(PinError::InvalidPins);
        }
        let trusted = normalized
            .into_iter()
            .map(|(name, version)| {
                let version = version
                    .filter(|value| !value.is_empty() && !value.chars().any(is_config_whitespace))
                    .ok_or(PinError::InvalidPins)?;
                Ok((name, version))
            })
            .collect::<Result<_, PinError>>()?;
        Ok(Self {
            trusted,
            occupied,
            allowed,
        })
    }

    pub fn trusted_name(&self, name: &str) -> Result<Option<String>, PinError> {
        let name = normalized_distribution_name(name)?;
        Ok(self.trusted.contains_key(&name).then_some(name))
    }

    /// Check the installed version and reserve the candidate ID.
    pub fn approve<'a>(
        &mut self,
        id: &str,
        normalized_name: &str,
        version: Option<&'a str>,
    ) -> Result<&'a str, EntryPointRejection> {
        if !self.allowed.contains(id) {
            return Err(EntryPointRejection::UnapprovedId);
        }
        let version = version
            .filter(|value| self.trusted.get(normalized_name).map(String::as_str) == Some(*value))
            .ok_or(EntryPointRejection::UnapprovedVersion)?;
        if !self.occupied.insert(id.to_owned()) {
            return Err(EntryPointRejection::DuplicateId);
        }
        Ok(version)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_pins_keep_exact_values_and_reject_duplicate_or_malformed_specs() {
        let pins = parse_distribution_pins(&["example_b==2.0", "Example-A==1.0"]).unwrap();
        assert_eq!(
            (pins[0].name, pins[0].version),
            (b"example_b".as_slice(), b"2.0".as_slice())
        );
        for specifications in [
            vec!["a==1", "a==2"],
            vec!["a=1"],
            vec!["a===1"],
            vec!["==1"],
            vec!["a=="],
        ] {
            assert!(matches!(
                parse_distribution_pins(&specifications),
                Err(PinError::InvalidSpecification)
            ));
        }
    }

    #[test]
    fn entry_point_admission_checks_canonical_name_exact_pin_and_id_in_order() {
        let mut policy = EntryPointAdmission::new(
            HashSet::from(["core.cast".into()]),
            vec![("DATA-Morph.Tools".into(), Some("1.2.0".into()))],
            HashSet::from(["example.import".into(), "core.cast".into()]),
        )
        .unwrap();
        let name = policy.trusted_name("Data_Morph--Tools").unwrap().unwrap();
        assert_eq!(
            policy.approve("example.unlisted", &name, Some("1.2.0")),
            Err(EntryPointRejection::UnapprovedId)
        );
        assert_eq!(name, "data-morph-tools");
        assert_eq!(policy.trusted_name("other-tools").unwrap(), None);
        assert_eq!(
            policy.approve("core.cast", &name, Some("1.2")),
            Err(EntryPointRejection::UnapprovedVersion)
        );
        assert_eq!(
            policy.approve("example.import", &name, None),
            Err(EntryPointRejection::UnapprovedVersion)
        );
        assert_eq!(
            policy.approve("core.cast", &name, Some("1.2.0")),
            Err(EntryPointRejection::DuplicateId)
        );
        assert!(
            policy
                .approve("example.import", &name, Some("1.2.0"))
                .is_ok()
        );
        assert_eq!(
            policy.approve("example.import", &name, Some("1.2.0")),
            Err(EntryPointRejection::DuplicateId)
        );
        assert_eq!(
            normalized_distribution_name("Data_Morph\n"),
            Err(PinError::InvalidDistributionName)
        );
    }
}
