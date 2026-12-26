use std::{collections::BTreeMap, num::NonZeroU32, sync::Arc, time::Duration};

use rust::ai_gate::{
    AiColumnStep, AiColumnType, AiTextStep,
    contract::{Limits, Operation, OutputSchema, Registry},
};
use rust::cli_failure::{CliResult, Failure};
use rust::config_file::MAX_CONFIG_BYTES;
use serde::Deserialize;
use serde_json::value::RawValue;

#[derive(Deserialize)]
enum Version {
    #[serde(rename = "1")]
    V1,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HostConfig {
    #[serde(rename = "version")]
    _version: Version,
    registry: Box<RawValue>,
    steps: Vec<StepBinding>,
}

#[derive(Deserialize)]
enum OutputType {
    String,
    Boolean,
    Int64,
    UInt64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StepBinding {
    id: String,
    provider: String,
    operation: Operation,
    input_column: String,
    output_column: String,
    output_type: OutputType,
    output_schema: Box<RawValue>,
    timeout_ms: NonZeroU32,
    max_request_bytes: NonZeroU32,
    max_response_bytes: NonZeroU32,
}

pub(super) fn bindings(data: &[u8]) -> CliResult<BTreeMap<String, AiColumnStep>> {
    let config: HostConfig = serde_json::from_slice(data).map_err(|_| Failure::configuration())?;
    let maximum = NonZeroU32::new(MAX_CONFIG_BYTES as u32).expect("configuration byte limit");
    let registry = Arc::new(
        Registry::from_offline_config(config.registry.get().as_bytes(), maximum, BTreeMap::new())
            .map_err(|_| Failure::configuration())?,
    );
    let mut bindings = BTreeMap::new();
    for step in config.steps {
        let binding = AiTextStep {
            registry: Arc::clone(&registry),
            provider_id: step.provider,
            operation: step.operation,
            input_column: step.input_column,
            output_column: step.output_column,
            schema: OutputSchema::compile(step.output_schema, step.max_request_bytes)
                .map_err(|_| Failure::configuration())?,
            limits: Limits {
                max_records: NonZeroU32::MIN,
                max_request_bytes: step.max_request_bytes,
                max_response_bytes: step.max_response_bytes,
            },
            timeout: Duration::from_millis(u64::from(step.timeout_ms.get())),
            business_rules: Box::new(|_, _| true),
        };
        let binding = match step.output_type {
            OutputType::String => binding.into(),
            OutputType::Boolean => binding.with_output_type(AiColumnType::Boolean),
            OutputType::Int64 => binding.with_output_type(AiColumnType::Int64),
            OutputType::UInt64 => binding.with_output_type(AiColumnType::UInt64),
        };
        if bindings.insert(step.id, binding).is_some() {
            return Err(Failure::configuration());
        }
    }
    Ok(bindings)
}
