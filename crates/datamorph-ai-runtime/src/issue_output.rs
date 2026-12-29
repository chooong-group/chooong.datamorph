use std::io::{self, Write};

use datamorph_ai_contract::ErrorCode;
use serde::Serialize;

use crate::{BatchCompletion, BatchResult, GateOutcome, RouteCompletion, RouteOutcome};

#[derive(Clone, Copy, Serialize)]
#[serde(tag = "scope", rename_all = "snake_case")]
pub enum IssueLocation {
    Batch { batch_id: u32 },
    Record { batch_id: u32, record_id: u32 },
    Routing { record_id: u32 },
}

/// Diagnostic metadata. The provider output and source record remain outside this type.
#[derive(Clone, Copy, Serialize)]
pub struct GateIssue {
    #[serde(flatten)]
    pub location: IssueLocation,
    pub code: ErrorCode,
}

pub enum IssueDestination {
    Error,
    Review,
    Quarantine,
}

/// Append NDJSON diagnostics to sinks owned and published by the host.
pub struct IssueOutputs<'a> {
    pub errors: &'a mut dyn Write,
    pub review: &'a mut dyn Write,
    pub quarantine: &'a mut dyn Write,
}

impl IssueOutputs<'_> {
    pub fn write_batch(
        &mut self,
        completion: &BatchCompletion,
        select: impl Fn(GateIssue) -> IssueDestination,
    ) -> io::Result<()> {
        match &completion.result {
            Ok(batch) => self.write_rejections(batch, &select),
            Err(code) => self.write_issue(
                GateIssue {
                    location: IssueLocation::Batch {
                        batch_id: completion.batch_id,
                    },
                    code: *code,
                },
                &select,
            ),
        }
    }

    pub fn write_route(
        &mut self,
        completion: &RouteCompletion,
        select: impl Fn(GateIssue) -> IssueDestination,
    ) -> io::Result<()> {
        match &completion.result {
            Ok(RouteOutcome::Skipped) => Ok(()),
            Ok(RouteOutcome::Invoked(batch)) => self.write_rejections(batch, &select),
            Err(code) => self.write_issue(
                GateIssue {
                    location: IssueLocation::Routing {
                        record_id: completion.record_id,
                    },
                    code: *code,
                },
                &select,
            ),
        }
    }

    fn write_rejections(
        &mut self,
        batch: &BatchResult,
        select: &impl Fn(GateIssue) -> IssueDestination,
    ) -> io::Result<()> {
        for outcome in &batch.outcomes {
            if let GateOutcome::Rejected { id, error } = outcome {
                self.write_issue(
                    GateIssue {
                        location: IssueLocation::Record {
                            batch_id: batch.batch_id,
                            record_id: *id,
                        },
                        code: *error,
                    },
                    select,
                )?;
            }
        }
        Ok(())
    }

    fn write_issue(
        &mut self,
        issue: GateIssue,
        select: &impl Fn(GateIssue) -> IssueDestination,
    ) -> io::Result<()> {
        let output = match select(issue) {
            IssueDestination::Error => &mut *self.errors,
            IssueDestination::Review => &mut *self.review,
            IssueDestination::Quarantine => &mut *self.quarantine,
        };
        serde_json::to_writer(&mut *output, &issue)?;
        output.write_all(b"\n")
    }
}
