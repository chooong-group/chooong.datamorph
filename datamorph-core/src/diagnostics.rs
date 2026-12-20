//! Configuration rules for row diagnostics.

use std::fmt;
use std::str::FromStr;

use crate::config::first_duplicate;

pub mod events;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum DiagnosticAction {
    Exclude,
    Mask,
    Pseudonymize,
}

impl FromStr for DiagnosticAction {
    type Err = DiagnosticConfigError;

    fn from_str(action: &str) -> Result<Self, Self::Err> {
        match action {
            "exclude" => Ok(Self::Exclude),
            "mask" => Ok(Self::Mask),
            "pseudonymize" => Ok(Self::Pseudonymize),
            _ => Err(DiagnosticConfigError::UnknownAction),
        }
    }
}

impl DiagnosticAction {
    pub fn validate_domain(self, domain: Option<&str>) -> Result<(), DiagnosticConfigError> {
        match (self, domain) {
            (Self::Pseudonymize, Some(domain)) => {
                let mut bytes = domain.bytes();
                if domain.len() > 128
                    || !bytes
                        .next()
                        .is_some_and(|byte| byte.is_ascii_alphanumeric())
                    || !bytes.all(|byte| {
                        byte.is_ascii_alphanumeric()
                            || matches!(byte, b'.' | b'_' | b':' | b'/' | b'-')
                    })
                {
                    return Err(DiagnosticConfigError::InvalidDomain);
                }
                Ok(())
            }
            (Self::Pseudonymize, None) | (Self::Exclude | Self::Mask, Some(_)) => {
                Err(DiagnosticConfigError::DomainForPseudonymization)
            }
            (Self::Exclude | Self::Mask, None) => Ok(()),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ErrorAction {
    Abort,
    RejectRow,
}

impl FromStr for ErrorAction {
    type Err = DiagnosticConfigError;

    fn from_str(action: &str) -> Result<Self, Self::Err> {
        match action {
            "abort" => Ok(Self::Abort),
            "reject_row" => Ok(Self::RejectRow),
            _ => Err(DiagnosticConfigError::UnknownAction),
        }
    }
}

impl ErrorAction {
    pub fn validate_diagnostics<'a>(
        self,
        include_raw_value: bool,
        has_sink: bool,
        fields: impl Iterator<Item = &'a str>,
    ) -> Result<(), DiagnosticConfigError> {
        if self == Self::Abort && (include_raw_value || has_sink) {
            return Err(DiagnosticConfigError::RejectRowsRequired);
        }
        let mut fields = fields.peekable();
        if !has_sink && fields.peek().is_some() {
            return Err(DiagnosticConfigError::ErrorSinkRequired);
        }
        if first_duplicate(fields).is_some() {
            return Err(DiagnosticConfigError::DuplicateField);
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum DiagnosticConfigError {
    UnknownAction,
    DomainForPseudonymization,
    InvalidDomain,
    RejectRowsRequired,
    ErrorSinkRequired,
    DuplicateField,
}

impl fmt::Display for DiagnosticConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::UnknownAction => "unknown diagnostic action",
            Self::DomainForPseudonymization => {
                "a domain is required exclusively for diagnostic pseudonymization"
            }
            Self::InvalidDomain => "invalid diagnostic domain",
            Self::RejectRowsRequired => "the error sink and raw values require action 'reject_row'",
            Self::ErrorSinkRequired => "diagnostic value policies require an error sink",
            Self::DuplicateField => "diagnostic value policies must have distinct fields",
        })
    }
}

impl std::error::Error for DiagnosticConfigError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostic_configuration_requires_explicit_sink_and_pseudonymization_domain() {
        let pseudonymize = DiagnosticAction::Pseudonymize;
        assert!(pseudonymize.validate_domain(Some("imports/v1")).is_ok());
        assert_eq!(
            pseudonymize.validate_domain(None),
            Err(DiagnosticConfigError::DomainForPseudonymization)
        );
        assert_eq!(
            DiagnosticAction::Mask.validate_domain(Some("imports/v1")),
            Err(DiagnosticConfigError::DomainForPseudonymization)
        );
        assert_eq!(
            ErrorAction::Abort.validate_diagnostics(true, false, std::iter::empty()),
            Err(DiagnosticConfigError::RejectRowsRequired)
        );
        assert_eq!(
            ErrorAction::RejectRow.validate_diagnostics(false, false, ["order"].into_iter()),
            Err(DiagnosticConfigError::ErrorSinkRequired)
        );
        assert_eq!(
            ErrorAction::RejectRow.validate_diagnostics(
                false,
                true,
                ["order", "order"].into_iter()
            ),
            Err(DiagnosticConfigError::DuplicateField)
        );
    }
}
