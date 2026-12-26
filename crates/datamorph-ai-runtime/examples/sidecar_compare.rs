//! Compare registered native and sidecar providers with the same extraction workload.

use std::collections::BTreeSet;
use std::env;
use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use datamorph_ai_runtime::contract::{
    Capabilities, Limits, Operation, OutputSchema, ProtocolVersion, Record, Registry,
};
use datamorph_ai_runtime::native_provider::{
    Backend, Credential, ModelSettings, NativeProvider, OutputMode,
};
use datamorph_ai_runtime::sidecar::SidecarProvider;
use datamorph_ai_runtime::{Gate, GateOutcome};
use serde::Serialize;
use serde_json::{json, value::RawValue};

const INSTRUCTIONS: &str = "Extract the exact total from the invoice. Do not round it.";
const SCHEMA: &str = r#"{"type":"object","properties":{"total":{"type":"number"}},"required":["total"],"additionalProperties":false}"#;
const LIMITS: Limits = Limits {
    max_records: NonZeroU32::MIN,
    max_request_bytes: NonZeroU32::new(8192).unwrap(),
    max_response_bytes: NonZeroU32::new(8192).unwrap(),
};
const RESULTS: [&str; 4] = ["12.25", "0.37", "1088.125", "9007199254740993.00000000001"];

#[derive(Default)]
struct Sample {
    latencies_ms: Vec<f64>,
    input_tokens: u64,
    output_tokens: u64,
    missing_usage: usize,
    correct: usize,
    errors: usize,
}

#[derive(Serialize)]
struct Metrics {
    records: usize,
    correct: usize,
    errors: usize,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    records_per_second: f64,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
}

impl Sample {
    fn metrics(mut self) -> Metrics {
        let records = self.latencies_ms.len();
        let elapsed_ms: f64 = self.latencies_ms.iter().sum();
        self.latencies_ms.sort_by(f64::total_cmp);
        let percentile =
            |numerator: usize| self.latencies_ms[(records * numerator).div_ceil(100) - 1];
        Metrics {
            records,
            correct: self.correct,
            errors: self.errors,
            p50_ms: percentile(50),
            p95_ms: percentile(95),
            p99_ms: percentile(99),
            records_per_second: records as f64 * 1000.0 / elapsed_ms,
            input_tokens: (self.missing_usage == 0).then_some(self.input_tokens),
            output_tokens: (self.missing_usage == 0).then_some(self.output_tokens),
        }
    }
}

fn credential(file_variable: &str) -> Option<Credential> {
    env::var_os(file_variable).map(|path| {
        Credential::new(move || {
            std::fs::read_to_string(&path)
                .ok()
                .map(|value| value.trim().to_owned())
        })
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args: Vec<_> = env::args().skip(1).collect();
    let fixture = args.last().is_some_and(|argument| argument == "--fixture");
    if fixture {
        args.pop();
    }
    let [native_origin, sidecar_origin, model, pairs] = args.as_slice() else {
        return Err("Usage: sidecar_compare MODEL_ORIGIN SIDECAR_ORIGIN MODEL PAIRS".into());
    };
    let pairs = pairs.parse::<usize>()?;
    if !(1..=10_000).contains(&pairs) {
        return Err("PAIRS must be in 1..=10000".into());
    }
    let mut registry = Registry::default();
    let native = NativeProvider::bind(
        Backend::Vllm {
            origin: native_origin,
            credential: credential("DATAMORPH_BENCH_MODEL_KEY_FILE"),
        },
        ModelSettings {
            model: model.clone(),
            operation: Operation::Extract,
            instructions: INSTRUCTIONS.into(),
            max_output_tokens: NonZeroU32::new(128).unwrap(),
            output: OutputMode::JsonSchema,
        },
    )?;
    let sidecar = SidecarProvider::bind(
        sidecar_origin,
        Capabilities {
            version: ProtocolVersion::V1,
            operations: [Operation::Extract].into(),
            max_records: NonZeroU32::MIN,
        },
        credential("DATAMORPH_BENCH_SIDECAR_KEY_FILE"),
    )?;
    registry
        .register("native".into(), Box::new(native))
        .map_err(|_| "native registration failed")?;
    registry
        .register("sidecar".into(), Box::new(sidecar))
        .map_err(|_| "sidecar registration failed")?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let schema = OutputSchema::compile(
            RawValue::from_string(SCHEMA.into())?,
            LIMITS.max_response_bytes,
        )?;
        let write_fields = BTreeSet::from(["total".to_owned()]);
        let mut samples = [Sample::default(), Sample::default()];
        for pair in 0..=pairs {
            for (index, expected) in RESULTS.into_iter().enumerate() {
                let record_id = u32::try_from(index)?;
                let input = RawValue::from_string(
                    json!({"invoice":"Invoice total", "amount":expected, "currency":"USD"})
                        .to_string(),
                )?;
                for provider_index in [pair % 2, (pair + 1) % 2] {
                    let gate = Gate {
                        registry: &registry,
                        provider_id: ["native", "sidecar"][provider_index],
                        operation: Operation::Extract,
                        output_schema: &schema,
                        write_fields: &write_fields,
                        limits: LIMITS,
                    };
                    let start = Instant::now();
                    let run = gate
                        .run(
                            record_id,
                            vec![Record {
                                id: record_id,
                                input: input.clone(),
                            }],
                            start + Duration::from_secs(30),
                            |_, _| true,
                        )
                        .await;
                    let elapsed = start.elapsed().as_secs_f64() * 1000.0;
                    if pair == 0 {
                        run?;
                        continue;
                    }
                    let sample = &mut samples[provider_index];
                    sample.latencies_ms.push(elapsed);
                    let Ok(result) = run else {
                        sample.errors += 1;
                        sample.missing_usage += 1;
                        continue;
                    };
                    if let [GateOutcome::Accepted { id, updates }] = result.outcomes.as_slice()
                        && *id == record_id
                        && result.batch_id == record_id
                        && updates
                            .get("total")
                            .is_some_and(|value| value.get() == expected)
                    {
                        sample.correct += 1;
                    }
                    if let Some(usage) = result.usage {
                        sample.input_tokens += u64::from(usage.input_tokens);
                        sample.output_tokens += u64::from(usage.output_tokens);
                    } else {
                        sample.missing_usage += 1;
                    }
                }
            }
        }
        let [native, sidecar] = samples.map(Sample::metrics);
        println!("{}", json!({"native": native, "sidecar": sidecar}));
        if fixture && (native.correct != native.records || sidecar.correct != sidecar.records) {
            return Err("At least one backend failed the exact output check".into());
        }
        Ok(())
    })
}
