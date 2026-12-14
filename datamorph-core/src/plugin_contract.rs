//! Shared plugin manifest and expression binding rules.

use std::collections::BTreeSet;
use std::fmt;

use crate::config::{first_duplicate, is_config_whitespace};

pub const PLUGIN_API_VERSION: u32 = 1;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PluginKind {
    Expression,
    Pipeline,
}

#[derive(Debug, PartialEq, Eq)]
pub enum InputRoleError {
    EmptyRole,
    DuplicateRole,
    UnexpectedPipelineRole,
}

impl fmt::Display for InputRoleError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::EmptyRole => "manifest.input_roles must be a tuple of non-empty role names",
            Self::DuplicateRole => "manifest.input_roles contains duplicate names",
            Self::UnexpectedPipelineRole => {
                "manifest.input_roles must be empty for pipeline plugins"
            }
        })
    }
}

impl std::error::Error for InputRoleError {}

pub fn validate_manifest_roles(
    kind: PluginKind,
    roles: &[impl AsRef<[u8]>],
) -> Result<(), InputRoleError> {
    if roles.iter().any(|name| {
        String::from_utf8_lossy(name.as_ref())
            .trim_matches(is_config_whitespace)
            .is_empty()
    }) {
        return Err(InputRoleError::EmptyRole);
    }
    if first_duplicate(roles.iter().map(AsRef::as_ref)).is_some() {
        return Err(InputRoleError::DuplicateRole);
    }
    if kind == PluginKind::Pipeline && !roles.is_empty() {
        return Err(InputRoleError::UnexpectedPipelineRole);
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub struct ExpressionRoleMismatch<'a, T> {
    pub missing: Vec<&'a T>,
    pub extra: Vec<&'a T>,
}

pub fn check_expression_roles<'a, T: Ord>(
    expected: &'a [T],
    supplied: &'a [T],
) -> Result<(), ExpressionRoleMismatch<'a, T>> {
    let expected: BTreeSet<_> = expected.iter().collect();
    let supplied: BTreeSet<_> = supplied.iter().collect();
    if expected == supplied {
        return Ok(());
    }
    Err(ExpressionRoleMismatch {
        missing: expected.difference(&supplied).copied().collect(),
        extra: supplied.difference(&expected).copied().collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expression_roles_report_sorted_mismatch_and_pipeline_roles_are_rejected() {
        let expected = ["z", "c", "a"];
        let supplied = ["d", "z", "b"];
        assert_eq!(
            validate_manifest_roles(PluginKind::Pipeline, &expected),
            Err(InputRoleError::UnexpectedPipelineRole)
        );
        assert_eq!(
            check_expression_roles(&expected, &supplied),
            Err(ExpressionRoleMismatch {
                missing: vec![&"a", &"c"],
                extra: vec![&"b", &"d"]
            })
        );
        assert!(check_expression_roles(&expected, &["c", "z", "a"]).is_ok());
    }
}
