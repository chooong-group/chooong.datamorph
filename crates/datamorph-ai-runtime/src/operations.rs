//! Host-selected result contracts for the standard AI operations.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use datamorph_ai_contract::{ErrorCode, Limits, Operation, OutputSchema, Registry};
use serde::Deserialize;
use serde_json::value::{RawValue, to_raw_value};
use serde_json::{Value, json};

use crate::Gate;

/// One result field per operation. The host chooses the field name and the permitted values.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum OperationProfile {
    Classify {
        labels: Vec<String>,
    },
    Extract {
        output_schema: Box<RawValue>,
    },
    Enrich {
        output_schema: Box<RawValue>,
    },
    Normalize {
        rules: String,
        output_schema: Box<RawValue>,
    },
    Validate,
    Repair {
        output_schema: Box<RawValue>,
    },
    Map {
        source_fields: Vec<String>,
        target_fields: Vec<String>,
    },
    Route {
        routes: Vec<String>,
    },
    Translate {
        target_language: String,
    },
    DetectAnomaly,
    Match {
        candidate_ids: Vec<String>,
    },
    Custom {
        instructions: String,
        output_schema: Box<RawValue>,
    },
}

/// A compiled profile with the original provider operation and a single writable result field.
pub struct PreparedOperation {
    operation: Operation,
    schema: OutputSchema,
    instructions: String,
    write_fields: BTreeSet<String>,
}

impl OperationProfile {
    /// Validate trusted configuration and compile the result schema offline.
    pub fn compile(
        self,
        result_field: String,
        maximum: NonZeroU32,
    ) -> Result<PreparedOperation, ErrorCode> {
        check_text(&result_field, maximum)?;
        let (operation, schema, instructions) = match self {
            Self::Classify { labels } => (
                Operation::Classify,
                choice_schema(&result_field, labels, false, maximum)?,
                "Choose one approved label using evidence in the input.".to_owned(),
            ),
            Self::Extract { output_schema } => (
                Operation::Extract,
                output_schema,
                "Extract values supported by the input. Preserve their meaning and precision.".to_owned(),
            ),
            Self::Enrich { output_schema } => (
                Operation::Enrich,
                output_schema,
                "Add the requested information using the supplied input and context. Do not invent missing facts.".to_owned(),
            ),
            Self::Normalize { rules, output_schema } => (
                Operation::Normalize,
                output_schema,
                configured_instructions("Normalize the input according to these host rules without changing its meaning", &rules, maximum)?,
            ),
            Self::Validate => (
                Operation::Validate,
                result_schema(&result_field, json!({"type": ["boolean", "null"]}))?,
                "Return true if the input is semantically plausible, false for a contradiction, and null if evidence is insufficient.".to_owned(),
            ),
            Self::Repair { output_schema } => (
                Operation::Repair,
                output_schema,
                "Propose a correction supported by the input. Return a proposal only. The original data remains authoritative.".to_owned(),
            ),
            Self::Map { source_fields, target_fields } => (
                Operation::Map,
                mapping_schema(&result_field, source_fields, target_fields, maximum)?,
                "For each listed target field, suggest one approved source field or null if no assignment is supported.".to_owned(),
            ),
            Self::Route { routes } => (
                Operation::Route,
                choice_schema(&result_field, routes, true, maximum)?,
                "Suggest one approved route or return null if no route is justified.".to_owned(),
            ),
            Self::Translate { target_language } => (
                Operation::Translate,
                result_schema(&result_field, json!({"type": "string", "minLength": 1}))?,
                configured_instructions("Translate the input while preserving facts and terminology. Target language", &target_language, maximum)?,
            ),
            Self::DetectAnomaly => (
                Operation::DetectAnomaly,
                result_schema(&result_field, json!({"type": ["boolean", "null"]}))?,
                "Return true for an anomaly, false for a normal record, and null if evidence is insufficient.".to_owned(),
            ),
            Self::Match { candidate_ids } => (
                Operation::Match,
                choice_schema(&result_field, candidate_ids, true, maximum)?,
                "Select one approved master-record ID only if the input supports the match. Return null if ambiguous or unmatched.".to_owned(),
            ),
            Self::Custom { instructions, output_schema } => {
                check_text(&instructions, maximum)?;
                (Operation::Custom, output_schema, instructions)
            }
        };
        let schema = OutputSchema::compile(schema, maximum)?;
        check_result_shape(&schema, &result_field)?;
        Ok(PreparedOperation {
            operation,
            schema,
            instructions,
            write_fields: BTreeSet::from([result_field]),
        })
    }
}

impl PreparedOperation {
    pub fn operation(&self) -> Operation {
        self.operation
    }

    /// Pass these trusted instructions to the provider when configuring its model.
    pub fn instructions(&self) -> &str {
        &self.instructions
    }

    pub fn into_schema(self) -> OutputSchema {
        self.schema
    }

    /// Use the normal gate for schema checks, write authorization and diagnostics.
    pub fn gate<'a>(
        &'a self,
        registry: &'a Registry,
        provider_id: &'a str,
        limits: Limits,
    ) -> Gate<'a> {
        Gate {
            registry,
            provider_id,
            operation: self.operation,
            output_schema: &self.schema,
            write_fields: &self.write_fields,
            limits,
        }
    }
}

fn check_text(value: &str, maximum: NonZeroU32) -> Result<(), ErrorCode> {
    if value.len() > maximum.get() as usize {
        return Err(ErrorCode::BudgetExceeded);
    }
    if value.trim().is_empty() {
        return Err(ErrorCode::SchemaViolation);
    }
    Ok(())
}

fn configured_instructions(
    prefix: &str,
    text: &str,
    maximum: NonZeroU32,
) -> Result<String, ErrorCode> {
    check_text(text, maximum)?;
    let instructions = format!("{prefix}: {text}");
    check_text(&instructions, maximum)?;
    Ok(instructions)
}

fn check_choices(choices: &[String], maximum: NonZeroU32) -> Result<(), ErrorCode> {
    if choices.is_empty() {
        return Err(ErrorCode::SchemaViolation);
    }
    let mut remaining = maximum.get() as usize;
    let mut distinct = BTreeSet::new();
    for choice in choices {
        check_text(choice, maximum)?;
        // Account for at least the literal characters and their JSON delimiters before copying.
        remaining = remaining
            .checked_sub(choice.len().saturating_add(3))
            .ok_or(ErrorCode::BudgetExceeded)?;
        if !distinct.insert(choice) {
            return Err(ErrorCode::SchemaViolation);
        }
    }
    Ok(())
}

fn value_choices(choices: Vec<String>, nullable: bool) -> Value {
    let mut values: Vec<_> = choices.into_iter().map(Value::String).collect();
    if nullable {
        values.push(Value::Null);
    }
    json!({"enum": values})
}

fn choice_schema(
    field: &str,
    choices: Vec<String>,
    nullable: bool,
    maximum: NonZeroU32,
) -> Result<Box<RawValue>, ErrorCode> {
    check_choices(&choices, maximum)?;
    result_schema(field, value_choices(choices, nullable))
}

fn mapping_schema(
    field: &str,
    sources: Vec<String>,
    targets: Vec<String>,
    maximum: NonZeroU32,
) -> Result<Box<RawValue>, ErrorCode> {
    check_choices(&sources, maximum)?;
    check_choices(&targets, maximum)?;
    let properties: BTreeMap<_, _> = targets
        .iter()
        .map(|target| (target, json!({"$ref": "#/$defs/source"})))
        .collect();
    to_raw_value(&json!({
        "type": "object",
        "required": [field],
        "properties": {(field): {
            "type": "object",
            "required": targets,
            "properties": properties,
            "additionalProperties": false
        }},
        "additionalProperties": false,
        "$defs": {"source": value_choices(sources, true)}
    }))
    .map_err(|_| ErrorCode::SchemaViolation)
}

fn result_schema(field: &str, value: Value) -> Result<Box<RawValue>, ErrorCode> {
    to_raw_value(&json!({
        "type": "object",
        "required": [field],
        "properties": {(field): value},
        "additionalProperties": false
    }))
    .map_err(|_| ErrorCode::SchemaViolation)
}

fn check_result_shape(schema: &OutputSchema, result_field: &str) -> Result<(), ErrorCode> {
    #[derive(Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Kind {
        Object,
    }

    #[derive(Deserialize)]
    struct Shape<'a> {
        #[serde(rename = "type")]
        _kind: Kind,
        required: [String; 1],
        #[serde(borrow)]
        properties: BTreeMap<String, &'a RawValue>,
        #[serde(rename = "additionalProperties")]
        additional_properties: bool,
    }

    let shape: Shape<'_> =
        serde_json::from_str(schema.as_raw().get()).map_err(|_| ErrorCode::SchemaViolation)?;
    if shape.required[0] != result_field
        || shape.properties.len() != 1
        || !shape.properties.contains_key(result_field)
        || shape.additional_properties
    {
        return Err(ErrorCode::SchemaViolation);
    }
    Ok(())
}
