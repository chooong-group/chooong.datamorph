use std::collections::BTreeMap;
use std::num::NonZeroU32;

use serde::Deserialize;
use serde_json::value::RawValue;

use crate::{
    Capabilities, ErrorCode, MockProvider, Provider, Registry, ReplayProvider, valid_provider_id,
};

#[derive(Deserialize)]
enum ConfigVersion {
    #[serde(rename = "1")]
    V1,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OfflineConfig {
    #[serde(rename = "version")]
    _version: ConfigVersion,
    providers: Vec<OfflineProvider>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OfflineProvider {
    id: String,
    backend: OfflineBackend,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum OfflineBackend {
    Mock {
        capabilities: Capabilities,
        output: Box<RawValue>,
    },
    Replay {},
}

impl Registry {
    /// Build a registry from bounded, trusted host JSON. Replay providers must be
    /// provisioned by the host for the same IDs and tenant as the configuration.
    pub fn from_offline_config(
        json: &[u8],
        maximum_bytes: NonZeroU32,
        mut replays: BTreeMap<String, ReplayProvider>,
    ) -> Result<Self, ErrorCode> {
        if json.len() > maximum_bytes.get() as usize {
            return Err(ErrorCode::BudgetExceeded);
        }
        let config: OfflineConfig =
            serde_json::from_slice(json).map_err(|_| ErrorCode::SecurityViolation)?;
        let mut registry = Self::default();
        for OfflineProvider { id, backend } in config.providers {
            if !valid_provider_id(&id) || registry.providers.contains_key(&id) {
                return Err(ErrorCode::SecurityViolation);
            }
            let provider: Box<dyn Provider> = match backend {
                OfflineBackend::Mock {
                    capabilities,
                    output,
                } => Box::new(MockProvider::new(capabilities, output)?),
                OfflineBackend::Replay {} => {
                    Box::new(replays.remove(&id).ok_or(ErrorCode::ProviderUnavailable)?)
                }
            };
            registry
                .register(id, provider)
                .map_err(|_| ErrorCode::SecurityViolation)?;
        }
        Ok(registry)
    }
}
