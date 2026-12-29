//! Private columns and validation keys shared by pipeline plans.

use std::collections::HashSet;
use std::fmt;

pub struct InternalNames {
    reserved: HashSet<String>,
    next: u64,
}

impl InternalNames {
    pub fn new(reserved: HashSet<String>) -> Self {
        Self { reserved, next: 0 }
    }
}

impl Iterator for InternalNames {
    type Item = String;

    fn next(&mut self) -> Option<String> {
        loop {
            let name = format!("__datamorph_issue_{}", self.next);
            self.next = self.next.checked_add(1)?;
            if !self.reserved.contains(&name) {
                return Some(name);
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ValidationIssue {
    Rejected(usize),
    InvalidMask(usize),
}

#[derive(Debug)]
pub struct InvalidValidationKey;

impl fmt::Display for InvalidValidationKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("invalid pipeline validation key")
    }
}

impl std::error::Error for InvalidValidationKey {}

/// Reserve a distinct UInt64 key for a rejection or an invalid mask in each issue slot.
#[derive(Clone, Copy)]
pub struct ValidationKeys {
    issues: u64,
}

impl ValidationKeys {
    pub fn new(issues: usize) -> Result<Self, InvalidValidationKey> {
        let issues = u64::try_from(issues).map_err(|_| InvalidValidationKey)?;
        issues.checked_mul(2).ok_or(InvalidValidationKey)?;
        Ok(Self { issues })
    }

    pub fn codes(self) -> impl Iterator<Item = (u64, u64)> {
        (1..=self.issues).map(move |rejected| (rejected, self.issues + rejected))
    }

    pub fn decode(self, key: u64) -> Result<Option<ValidationIssue>, InvalidValidationKey> {
        if key == 0 {
            return Ok(None);
        }
        if key <= self.issues {
            return Ok(Some(ValidationIssue::Rejected((key - 1) as usize)));
        }
        if key <= self.issues * 2 {
            return Ok(Some(ValidationIssue::InvalidMask(
                (key - self.issues - 1) as usize,
            )));
        }
        Err(InvalidValidationKey)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DiagnosticRoute {
    Disabled,
    Empty,
    Direct,
    Fragments,
}

impl DiagnosticRoute {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Empty => "empty",
            Self::Direct => "direct",
            Self::Fragments => "fragments",
        }
    }
}

pub struct CheckpointStage {
    pub checkpoint: String,
    pub fragment: String,
    pub direct_result: bool,
}

pub struct CheckpointLayout {
    pub diagnostics: DiagnosticRoute,
    pub stages: Vec<Option<CheckpointStage>>,
}

impl CheckpointLayout {
    pub fn plan(issues: &[bool], diagnostics_enabled: bool, stream_last: bool) -> Self {
        let final_stage = issues.len().checked_sub(1);
        let mut count = 0;
        let stages = issues
            .iter()
            .enumerate()
            .map(|(index, has_issues)| {
                has_issues.then(|| {
                    count += 1;
                    CheckpointStage {
                        checkpoint: format!("step-{index}.parquet"),
                        fragment: format!("step-{index}-errors.parquet"),
                        direct_result: stream_last && final_stage == Some(index),
                    }
                })
            })
            .collect();
        let diagnostics = match (diagnostics_enabled, count) {
            (false, _) => DiagnosticRoute::Disabled,
            (true, 0) => DiagnosticRoute::Empty,
            (true, 1) => DiagnosticRoute::Direct,
            (true, _) => DiagnosticRoute::Fragments,
        };
        Self {
            diagnostics,
            stages,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_layout_keeps_step_indices_and_streams_only_the_final_checkpoint() {
        let layout = CheckpointLayout::plan(&[false, true, false, true], true, true);
        assert_eq!(layout.diagnostics, DiagnosticRoute::Fragments);
        assert!(layout.stages[0].is_none());
        assert!(!layout.stages[1].as_ref().unwrap().direct_result);
        assert!(layout.stages[2].is_none());
        let last = layout.stages[3].as_ref().unwrap();
        assert_eq!(last.checkpoint, "step-3.parquet");
        assert_eq!(last.fragment, "step-3-errors.parquet");
        assert!(last.direct_result);
        assert_eq!(
            CheckpointLayout::plan(&[], true, true).diagnostics,
            DiagnosticRoute::Empty
        );
    }

    #[test]
    fn internal_names_skip_reserved_columns_and_keys_round_trip() {
        let reserved = ["__datamorph_issue_0".into(), "__datamorph_issue_2".into()];
        let mut aliases = InternalNames::new(reserved.into());
        assert_eq!(aliases.next().as_deref(), Some("__datamorph_issue_1"));
        assert_eq!(aliases.next().as_deref(), Some("__datamorph_issue_3"));
        let keys = ValidationKeys::new(4).unwrap();
        assert_eq!(keys.decode(0).unwrap(), None);
        for (index, (rejected, invalid)) in keys.codes().enumerate() {
            assert_eq!(
                keys.decode(rejected).unwrap(),
                Some(ValidationIssue::Rejected(index))
            );
            assert_eq!(
                keys.decode(invalid).unwrap(),
                Some(ValidationIssue::InvalidMask(index))
            );
        }
        assert!(keys.decode(9).is_err());
    }
}
