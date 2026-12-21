//! Deadlines and artifact accounting for a single execution.

use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Instant;

#[derive(Clone, Copy, Default)]
pub struct RunLimits {
    pub wall_seconds: Option<u128>,
    pub scratch_bytes: Option<u128>,
    pub output_bytes: Option<u128>,
    pub errors: Option<u128>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BudgetItem {
    Scratch,
    Output,
    Diagnostics,
}

#[derive(Clone, Copy, Debug)]
pub enum Interruption {
    Keyboard,
    Terminate,
}

/// A signal-safe flag checked at the same boundaries as the run deadline.
#[derive(Default)]
pub struct RunCancellation(AtomicU8);

impl RunCancellation {
    pub const fn new() -> Self {
        Self(AtomicU8::new(0))
    }

    pub fn request(&self, reason: Interruption) {
        let value = match reason {
            Interruption::Keyboard => 1,
            Interruption::Terminate => 2,
        };
        let _ = self
            .0
            .compare_exchange(0, value, Ordering::Relaxed, Ordering::Relaxed);
    }

    pub fn requested(&self) -> Option<Interruption> {
        match self.0.load(Ordering::Relaxed) {
            1 => Some(Interruption::Keyboard),
            2 => Some(Interruption::Terminate),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub enum RunBudgetError {
    Interrupted(Interruption),
    #[cfg(feature = "python")]
    Host(Box<dyn std::error::Error + Send + Sync>),
    Deadline(u128),
    Limit {
        item: BudgetItem,
        maximum: u128,
    },
    Stat {
        path: PathBuf,
        error: io::Error,
    },
}

impl fmt::Display for RunBudgetError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Interrupted(_) => formatter.write_str("pipeline interrupted"),
            #[cfg(feature = "python")]
            Self::Host(_) => formatter.write_str("host stopped pipeline execution"),
            Self::Deadline(seconds) => {
                write!(formatter, "pipeline exceeded its {seconds}-second deadline")
            }
            Self::Stat { error, .. } => fmt::Display::fmt(error, formatter),
            Self::Limit { item, maximum } => {
                let label = match item {
                    BudgetItem::Scratch => "checkpoint and fragment bytes",
                    BudgetItem::Output => "serialized output bytes",
                    BudgetItem::Diagnostics => "diagnostic event count",
                };
                write!(formatter, "{label} exceeds the budget of {maximum}")
            }
        }
    }
}

impl std::error::Error for RunBudgetError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Stat { error, .. } => Some(error),
            _ => None,
        }
    }
}

pub struct RunBudget {
    limits: RunLimits,
    started: Instant,
    cancellation: Option<&'static RunCancellation>,
    #[cfg(feature = "python")]
    host_check: Option<fn() -> Result<(), RunBudgetError>>,
}

impl RunBudget {
    pub(crate) fn limits_scratch(&self) -> bool {
        self.limits.scratch_bytes.is_some()
    }

    pub fn start(limits: RunLimits) -> Self {
        Self {
            limits,
            started: Instant::now(),
            cancellation: None,
            #[cfg(feature = "python")]
            host_check: None,
        }
    }

    pub fn with_cancellation(mut self, flag: &'static RunCancellation) -> Self {
        self.cancellation = Some(flag);
        self
    }

    #[cfg(feature = "python")]
    pub(crate) fn with_host_check(mut self, check: fn() -> Result<(), RunBudgetError>) -> Self {
        self.host_check = Some(check);
        self
    }

    pub fn deadline(&self) -> Result<(), RunBudgetError> {
        #[cfg(feature = "python")]
        if let Some(check) = self.host_check {
            check()?;
        }
        if let Some(reason) = self.cancellation.and_then(RunCancellation::requested) {
            return Err(RunBudgetError::Interrupted(reason));
        }
        if let Some(seconds) = self.limits.wall_seconds
            && u128::from(self.started.elapsed().as_secs()) >= seconds
        {
            return Err(RunBudgetError::Deadline(seconds));
        }
        Ok(())
    }

    /// Account for checkpoint and fragment paths after checking the deadline.
    pub fn scratch(&self, files: &[PathBuf]) -> Result<(), RunBudgetError> {
        self.deadline()?;
        check_files(files, self.limits.scratch_bytes, BudgetItem::Scratch)
    }

    pub fn errors(&self, count: u128) -> Result<(), RunBudgetError> {
        check_limit(count, self.limits.errors, BudgetItem::Diagnostics)
    }

    pub fn outputs(&self, files: &[PathBuf]) -> Result<(), RunBudgetError> {
        self.deadline()?;
        check_files(files, self.limits.output_bytes, BudgetItem::Output)
    }
}

fn check_files(
    files: &[PathBuf],
    maximum: Option<u128>,
    item: BudgetItem,
) -> Result<(), RunBudgetError> {
    if maximum.is_none() {
        return Ok(());
    }
    let mut size = 0;
    for path in files {
        size += u128::from(file_bytes(path)?);
    }
    check_limit(size, maximum, item)
}

fn file_bytes(path: &Path) -> Result<u64, RunBudgetError> {
    fs::metadata(path)
        .map(|metadata| metadata.len())
        .map_err(|error| RunBudgetError::Stat {
            path: path.to_owned(),
            error,
        })
}

fn check_limit(
    observed: u128,
    maximum: Option<u128>,
    item: BudgetItem,
) -> Result<(), RunBudgetError> {
    if let Some(maximum) = maximum
        && observed > maximum
    {
        return Err(RunBudgetError::Limit { item, maximum });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn checks_deadline_before_stat_and_skips_unbudgeted_artifacts() {
        let limits = RunLimits {
            wall_seconds: Some(1),
            output_bytes: Some(1),
            ..RunLimits::default()
        };
        let elapsed = Duration::from_secs(2);
        let budget = RunBudget {
            started: Instant::now().checked_sub(elapsed).unwrap(),
            ..RunBudget::start(limits)
        };
        let paths = [PathBuf::new()];
        assert!(matches!(
            budget.outputs(&paths),
            Err(RunBudgetError::Deadline(1))
        ));
        assert!(
            RunBudget::start(RunLimits::default())
                .outputs(&paths)
                .is_ok()
        );
    }
}
