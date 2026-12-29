use std::num::NonZeroU32;

use jsonschema::json::{JsonText, Node};
use jsonschema::{Draft, PatternOptions, Validator};
use serde_json::{Value, value::RawValue};

use crate::{ErrorCode, valid_object};

/// The trusted result schema selected by the host, compiled once for reuse across records.
pub struct OutputSchema {
    schema: Box<RawValue>,
    validator: Validator<JsonText>,
}

impl OutputSchema {
    /// Compile a bounded Draft 2020-12 object schema without reading external resources.
    pub fn compile(schema: Box<RawValue>, maximum_bytes: NonZeroU32) -> Result<Self, ErrorCode> {
        if schema.get().len() > maximum_bytes.get() as usize {
            return Err(ErrorCode::BudgetExceeded);
        }
        if !valid_object(&schema) {
            return Err(ErrorCode::SchemaViolation);
        }
        let document: Value =
            serde_json::from_str(schema.get()).map_err(|_| ErrorCode::SchemaViolation)?;
        let literal =
            JsonText::parse(schema.get().as_bytes()).map_err(|_| ErrorCode::SchemaViolation)?;
        // The Value deserializer can interpret a reserved object member as a number.
        if !literal.root().equals_value(&document) {
            return Err(ErrorCode::SchemaViolation);
        }
        if document.get("$schema").is_some_and(|value| {
            value.as_str() != Some("https://json-schema.org/draft/2020-12/schema")
        }) {
            return Err(ErrorCode::SchemaViolation);
        }
        let validator = jsonschema::options_for::<JsonText>()
            .with_draft(Draft::Draft202012)
            .offline()
            .with_pattern_options(PatternOptions::regex())
            .build(&document)
            .map_err(|_| ErrorCode::SchemaViolation)?;
        Ok(Self { schema, validator })
    }

    /// Use the same schema document in the provider request and for local validation.
    pub fn as_raw(&self) -> &RawValue {
        &self.schema
    }

    /// Check one successful result before the host evaluates business rules and write permissions.
    pub fn validate(&self, output: &RawValue, maximum_bytes: NonZeroU32) -> Result<(), ErrorCode> {
        if output.get().len() > maximum_bytes.get() as usize {
            return Err(ErrorCode::BudgetExceeded);
        }
        if !valid_object(output) {
            return Err(ErrorCode::InvalidOutput);
        }
        let document =
            JsonText::parse(output.get().as_bytes()).map_err(|_| ErrorCode::InvalidOutput)?;
        if self.validator.is_valid(document.root()) {
            Ok(())
        } else {
            Err(ErrorCode::SchemaViolation)
        }
    }
}
