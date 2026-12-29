use std::collections::BTreeMap;

use datamorph_ai_contract::{ErrorCode, Outcome, Request, Response};

pub(super) fn request_key(request: &Request) -> Result<Vec<u8>, ErrorCode> {
    let inputs: Vec<_> = request.records.iter().map(|record| &record.input).collect();
    serde_json::to_vec(&(
        request.version,
        request.operation,
        &request.output_schema,
        inputs,
    ))
    .map_err(|_| ErrorCode::SecurityViolation)
}

// The provider response must already have passed correlation against this request.
pub(super) fn normalize(response: &mut Response, request: &Request) {
    let positions: BTreeMap<_, _> = request
        .records
        .iter()
        .enumerate()
        .map(|(position, record)| (record.id, position as u32))
        .collect();
    response.batch_id = 0;
    for outcome in &mut response.outcomes {
        let id = outcome_id_mut(outcome);
        *id = positions[id];
    }
}

pub(super) fn rebind(response: &mut Response, request: &Request) -> Result<(), ErrorCode> {
    response.batch_id = request.batch_id;
    for outcome in &mut response.outcomes {
        let id = outcome_id_mut(outcome);
        *id = request
            .records
            .get(*id as usize)
            .ok_or(ErrorCode::BatchMismatch)?
            .id;
    }
    Ok(())
}

fn outcome_id_mut(outcome: &mut Outcome) -> &mut u32 {
    match outcome {
        Outcome::Success { id, .. } | Outcome::Failure { id, .. } => id,
    }
}
