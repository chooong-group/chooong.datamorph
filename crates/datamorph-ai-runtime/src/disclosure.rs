use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, Provider, ProviderFuture, Record, Request,
};
use serde_json::value::RawValue;

/// Disclose only the explicitly allowed top-level fields to the wrapped provider.
pub struct FieldDisclosureProvider<P> {
    upstream: P,
    input_fields: BTreeSet<String>,
    confidential_fields: BTreeSet<String>,
    mask_text: bool,
}

impl<P: Provider> FieldDisclosureProvider<P> {
    pub fn new(upstream: P, input_fields: BTreeSet<String>) -> Self {
        Self {
            upstream,
            input_fields,
            confidential_fields: BTreeSet::new(),
            mask_text: false,
        }
    }

    /// Redact entire classified fields and detect common PII in all other disclosed text.
    /// The wrapper must sit outside any cache, recorder, audit sink and transport.
    pub fn with_pii_mask(
        mut self,
        confidential_fields: BTreeSet<String>,
    ) -> Result<Self, ErrorCode> {
        if !confidential_fields.is_subset(&self.input_fields) {
            return Err(ErrorCode::SecurityViolation);
        }
        self.confidential_fields = confidential_fields;
        self.mask_text = true;
        Ok(self)
    }

    fn project(&self, record: &Record) -> Result<Record, ErrorCode> {
        let mut fields: BTreeMap<String, &RawValue> =
            serde_json::from_str(record.input.get()).map_err(|_| ErrorCode::SecurityViolation)?;
        fields.retain(|name, _| self.input_fields.contains(name));
        let input = if self.mask_text {
            let masked = fields
                .into_iter()
                .map(|(name, value)| {
                    let value = if self.confidential_fields.contains(&name) && value.get() != "null"
                    {
                        serde_json::value::to_raw_value(crate::pii::redact_field())
                            .map_err(|_| ErrorCode::SecurityViolation)?
                    } else {
                        crate::pii::mask_json(value, 0)?
                    };
                    Ok((name, value))
                })
                .collect::<Result<BTreeMap<_, _>, ErrorCode>>()?;
            serde_json::value::to_raw_value(&masked)
        } else {
            serde_json::value::to_raw_value(&fields)
        }
        .map_err(|_| ErrorCode::SecurityViolation)?;
        Ok(Record {
            id: record.id,
            input,
        })
    }
}

impl<P: Provider> Provider for FieldDisclosureProvider<P> {
    fn capabilities(&self) -> &Capabilities {
        self.upstream.capabilities()
    }

    fn invoke<'a>(
        &'a self,
        request: &'a Request,
        limits: Limits,
        deadline: Instant,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            // Validate duplicate members before deserializing into a field map.
            request.validate(limits)?;
            let mut records = Vec::with_capacity(request.records.len());
            for record in &request.records {
                if Instant::now() >= deadline {
                    return Err(ErrorCode::Timeout);
                }
                records.push(self.project(record)?);
            }
            let projected = Request {
                version: request.version,
                operation: request.operation,
                batch_id: request.batch_id,
                output_schema: request.output_schema.clone(),
                records,
            };
            projected.validate(limits)?;
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            self.upstream.invoke(&projected, limits, deadline).await
        })
    }
}
