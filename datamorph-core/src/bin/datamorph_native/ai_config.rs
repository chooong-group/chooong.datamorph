use std::io::Write;
use std::{collections::BTreeMap, num::NonZeroU32, sync::Arc, time::Duration};

use rust::ai_gate::{
    AiColumnStep, AiColumnType, AiTextStep, Observability, Versions,
    contract::{Limits, Operation, OutputSchema, Registry},
    operations::OperationProfile,
};
use rust::cli_failure::{CliResult, Failure};
use rust::config_file::MAX_CONFIG_BYTES;
use serde::{Deserialize, Deserializer};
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
    #[cfg(feature = "ai-provider-http")]
    #[serde(default)]
    http_providers: Vec<HttpProvider>,
    steps: Vec<StepBinding>,
}

#[cfg(feature = "ai-provider-http")]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HttpProvider {
    id: String,
    backend: HttpBackend,
    model: String,
    operation: Operation,
    instructions: String,
    max_output_tokens: NonZeroU32,
    credential_env: String,
}

#[cfg(feature = "ai-provider-http")]
#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum HttpBackend {
    OpenAi {},
    Vllm {
        origin: String,
        #[serde(default, deserialize_with = "present")]
        private_ca_pem: Option<String>,
        #[serde(default, deserialize_with = "present")]
        pinned_peer: Option<std::net::IpAddr>,
    },
}

#[cfg(feature = "ai-provider-http")]
impl HttpProvider {
    fn register(self, registry: &mut Registry) -> CliResult<()> {
        use rust::ai_gate::{
            http::EndpointOptions,
            native_provider::{Backend, Credential, ModelSettings, NativeProvider, OutputMode},
        };
        let name = self.credential_env;
        if name.len() > 128
            || !name.strip_prefix("DATAMORPH_AI_").is_some_and(|suffix| {
                !suffix.is_empty()
                    && suffix.bytes().all(|byte| {
                        byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'
                    })
            })
        {
            return Err(Failure::configuration());
        }
        let credential = Credential::new(move || std::env::var(&name).ok());
        let mut endpoint = EndpointOptions::default();
        let backend = match &self.backend {
            HttpBackend::OpenAi {} => Backend::OpenAi { credential },
            HttpBackend::Vllm {
                origin,
                private_ca_pem,
                pinned_peer,
            } => {
                if let Some(pem) = private_ca_pem {
                    endpoint = endpoint
                        .with_private_ca(pem.as_bytes())
                        .map_err(|_| Failure::configuration())?;
                }
                if let Some(peer) = pinned_peer {
                    endpoint = endpoint
                        .pin_peer(*peer)
                        .map_err(|_| Failure::configuration())?;
                }
                Backend::Vllm {
                    origin,
                    credential: Some(credential),
                }
            }
        };
        let provider = NativeProvider::bind_with_options(
            backend,
            ModelSettings {
                model: self.model,
                operation: self.operation,
                instructions: self.instructions,
                max_output_tokens: self.max_output_tokens,
                output: OutputMode::JsonSchema,
            },
            endpoint,
        )
        .map_err(|_| Failure::configuration())?;
        registry
            .register(self.id, Box::new(provider))
            .map_err(|_| Failure::configuration())
    }
}

#[derive(Deserialize)]
enum OutputType {
    String,
    NullableString,
    Json,
    Boolean,
    Int64,
    UInt64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogVersions {
    model: String,
    prompt: String,
    schema: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StepBinding {
    id: String,
    provider: String,
    #[serde(default, deserialize_with = "present")]
    operation: Option<Operation>,
    #[serde(default, deserialize_with = "present")]
    profile: Option<OperationProfile>,
    input_column: String,
    #[serde(default)]
    mask_input_pii: bool,
    #[serde(default, deserialize_with = "present")]
    log_versions: Option<LogVersions>,
    output_column: String,
    output_type: OutputType,
    #[serde(default, deserialize_with = "present")]
    output_schema: Option<Box<RawValue>>,
    timeout_ms: NonZeroU32,
    max_request_bytes: NonZeroU32,
    max_response_bytes: NonZeroU32,
}

fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    value: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(value).map(Some)
}

pub(super) struct Bindings {
    pub(super) steps: BTreeMap<String, AiColumnStep>,
    #[cfg(feature = "ai-provider-http")]
    pub(super) http: bool,
}

pub(super) fn bindings(data: &[u8]) -> CliResult<Bindings> {
    let config: HostConfig = serde_json::from_slice(data).map_err(|_| Failure::configuration())?;
    let maximum = NonZeroU32::new(MAX_CONFIG_BYTES as u32).expect("configuration byte limit");
    let registry =
        Registry::from_offline_config(config.registry.get().as_bytes(), maximum, BTreeMap::new())
            .map_err(|_| Failure::configuration())?;
    #[cfg(feature = "ai-provider-http")]
    let (registry, http) = {
        let mut registry = registry;
        let http = !config.http_providers.is_empty();
        for provider in config.http_providers {
            provider.register(&mut registry)?;
        }
        (registry, http)
    };
    let registry = Arc::new(registry);
    let mut bindings = BTreeMap::new();
    for step in config.steps {
        let (operation, schema, require_new_output) =
            match (step.operation, step.output_schema, step.profile) {
                (Some(operation), Some(schema), None) => (
                    operation,
                    OutputSchema::compile(schema, step.max_request_bytes)
                        .map_err(|_| Failure::configuration())?,
                    false,
                ),
                (None, None, Some(profile)) => {
                    let profile = profile
                        .compile(step.output_column.clone(), step.max_request_bytes)
                        .map_err(|_| Failure::configuration())?;
                    let operation = profile.operation();
                    (
                        operation,
                        profile.into_schema(),
                        operation == Operation::Repair,
                    )
                }
                _ => return Err(Failure::configuration()),
            };
        let binding = AiTextStep {
            registry: Arc::clone(&registry),
            provider_id: step.provider,
            operation,
            input_column: step.input_column,
            output_column: step.output_column,
            schema,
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
            OutputType::NullableString => binding.with_nullable_text_output(),
            OutputType::Json => binding.with_json_output(),
            OutputType::Boolean => binding.with_output_type(AiColumnType::Boolean),
            OutputType::Int64 => binding.with_output_type(AiColumnType::Int64),
            OutputType::UInt64 => binding.with_output_type(AiColumnType::UInt64),
        };
        let binding = if require_new_output {
            binding.require_new_output()
        } else {
            binding
        };
        let binding = if step.mask_input_pii {
            binding.with_pii_mask()
        } else {
            binding
        };
        let binding = if let Some(log) = step.log_versions {
            let versions = Versions::new(log.model, log.prompt, log.schema)
                .map_err(|_| Failure::configuration())?;
            let telemetry = Observability::new(versions, None)
                .map_err(|_| Failure::configuration())?
                .with_log(|event| {
                    let mut line = serde_json::to_vec(event).expect("serializable gate event");
                    line.push(b'\n');
                    let _ = std::io::stderr().lock().write_all(&line);
                });
            binding.with_observability(Arc::new(telemetry))
        } else {
            binding
        };
        if bindings.insert(step.id, binding).is_some() {
            return Err(Failure::configuration());
        }
    }
    Ok(Bindings {
        steps: bindings,
        #[cfg(feature = "ai-provider-http")]
        http,
    })
}
