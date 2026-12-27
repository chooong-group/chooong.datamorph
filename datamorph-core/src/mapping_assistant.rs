//! Schema-only mapping proposals and deterministic native configuration generation.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    time::{Duration, Instant},
};

use polars_arrow::datatypes::{ArrowDataType as Arrow, Field};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json, value::to_raw_value};
use unicode_normalization::UnicodeNormalization;

use crate::{
    ai_gate::{
        GateOutcome,
        contract::{Limits, Record, Registry},
        operations::OperationProfile,
    },
    date_text::{DATE_FORMAT_ID, DATE_PARSE_ID},
    datetime,
    dtypes::dtype_name,
    execution::{ExecutionPlan, Step},
    native_plugins::{CAST_ID, NativePlugins, cast_dtype},
    nulls::REQUIRED_ID,
    projection::{RENAME_ID, SELECT_ID},
};

mod files;
pub use files::{Draft, Project, Revision, approve, diff, read_revision, rollback};

const MAX_FIELDS: usize = 256;
const RESULT: &str = "mapping";

#[derive(Clone, Copy, Deserialize, Serialize)]
enum Version {
    #[serde(rename = "1")]
    V1,
}

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Target {
    name: String,
    dtype: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    format: Option<String>,
    #[serde(default)]
    required: bool,
}

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Assignment {
    target: String,
    source: String,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Column {
    name: String,
    dtype: String,
    nullable: bool,
}

#[derive(Serialize)]
struct Finding {
    target: String,
    status: Status,
    candidates: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Ambiguous,
    Unmapped,
    Incompatible,
}

#[derive(Debug)]
pub enum Error {
    Invalid,
    Unresolved,
    Provider(crate::ai_gate::contract::ErrorCode),
    Execution(Box<crate::execution::ExecutionError>),
    Run(Box<crate::execution::ExecutionError>),
    Io(std::io::Error),
}

impl From<crate::execution::ExecutionError> for Error {
    fn from(value: crate::execution::ExecutionError) -> Self {
        Self::Execution(Box::new(value))
    }
}

impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<crate::ai_gate::contract::ErrorCode> for Error {
    fn from(value: crate::ai_gate::contract::ErrorCode) -> Self {
        Self::Provider(value)
    }
}

fn semantic_key(name: &str) -> String {
    name.nfkc()
        .flat_map(char::to_lowercase)
        .filter(|value| value.is_alphanumeric())
        .collect()
}

fn target_type(target: &Target) -> Result<Arrow, Error> {
    cast_dtype(&target.dtype.parse().map_err(|_| Error::Invalid)?).map_err(|_| Error::Invalid)
}

fn valid_name(name: &str) -> bool {
    !name.trim().is_empty() && !name.contains('\0') && name.len() <= 512
}

fn check_schema(source: &[Field], target: &[Target]) -> Result<(), Error> {
    let source_names: BTreeSet<_> = source.iter().map(|field| field.name.as_str()).collect();
    let target_names: BTreeSet<_> = target.iter().map(|field| field.name.as_str()).collect();
    if source.is_empty()
        || target.is_empty()
        || source.len().max(target.len()) > MAX_FIELDS
        || source_names.len() != source.len()
        || target_names.len() != target.len()
        || source_names
            .iter()
            .chain(&target_names)
            .any(|name| !valid_name(name))
        || target.iter().any(|field| {
            target_type(field).is_err()
                || field.aliases.len() > MAX_FIELDS
                || field.aliases.iter().any(|name| !valid_name(name))
                || field.format.as_ref().is_some_and(|format| {
                    format.is_empty() || format.len() > 512 || format.contains('\0')
                })
        })
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn columns(fields: &[Field]) -> Vec<Column> {
    fields
        .iter()
        .map(|field| Column {
            name: field.name.to_string(),
            dtype: dtype_name(field.dtype()),
            nullable: field.is_nullable,
        })
        .collect()
}

fn step(
    id: String,
    plugin: &str,
    column: Option<&str>,
    params: Value,
    output: Option<String>,
) -> Step {
    Step {
        id,
        plugin: plugin.to_owned(),
        inputs: column.map_or_else(BTreeMap::new, |column| {
            BTreeMap::from([(
                crate::reference::INCREMENT_VALUE_ROLE.to_owned(),
                column.to_owned(),
            )])
        }),
        params: params
            .as_object()
            .expect("native parameters are objects")
            .clone(),
        output,
    }
}

fn conversion(source: &Field, target: &Target, index: usize) -> Result<Option<Step>, Error> {
    let dtype = target_type(target)?;
    let input = source.dtype();
    let text = matches!(input, Arrow::Utf8 | Arrow::LargeUtf8 | Arrow::Utf8View);
    let (plugin, params) = match &target.format {
        Some(format) => {
            let plugin = match (input, &dtype) {
                (_, Arrow::Date32) if text => DATE_PARSE_ID,
                (_, Arrow::Timestamp(..)) if text => datetime::PARSE_ID,
                (Arrow::Date32, Arrow::Utf8View) => DATE_FORMAT_ID,
                _ => return Err(Error::Unresolved),
            };
            (plugin, json!({"format": format}))
        }
        None if *input == dtype => return Ok(None),
        None if text && matches!(dtype, Arrow::Date32 | Arrow::Timestamp(..)) => {
            return Err(Error::Unresolved);
        }
        None => (CAST_ID, json!({"dtype": target.dtype, "strict": true})),
    };
    Ok(Some(step(
        format!("convert_{index}"),
        plugin,
        Some(source.name.as_str()),
        params,
        Some(source.name.to_string()),
    )))
}

fn compatible(source: &Field, target: &Target, plugins: &NativePlugins) -> bool {
    match conversion(source, target, 0) {
        Ok(None) => true,
        Ok(Some(step)) => ExecutionPlan::compile(plugins, std::slice::from_ref(source), &[step])
            .is_ok_and(|plan| {
                plan.output_schema()[0].dtype()
                    == &target_type(target).expect("checked target type")
            }),
        Err(_) => false,
    }
}

fn local_candidates<'a>(source: &'a [Field], target: &Target) -> Vec<&'a Field> {
    if let Some(exact) = source
        .iter()
        .find(|field| field.name.as_str() == target.name)
    {
        return vec![exact];
    }
    let names: BTreeSet<_> = std::iter::once(&target.name)
        .chain(&target.aliases)
        .map(|name| semantic_key(name))
        .filter(|key| !key.is_empty())
        .collect();
    source
        .iter()
        .filter(|field| names.contains(&semantic_key(field.name.as_str())))
        .collect()
}

async fn semantic(
    source: &[Field],
    targets: &[&Target],
    registry: &Registry,
    provider: &str,
) -> Result<BTreeMap<String, Option<String>>, Error> {
    let maximum = NonZeroU32::new(1024 * 1024).expect("positive mapping request limit");
    let profile = OperationProfile::Map {
        source_fields: source.iter().map(|field| field.name.to_string()).collect(),
        target_fields: targets.iter().map(|field| field.name.clone()).collect(),
    }
    .compile(RESULT.into(), maximum)?;
    let input = to_raw_value(&json!({
        "instructions": profile.instructions(),
        "source": columns(source),
        "target": targets,
    }))
    .map_err(|_| Error::Invalid)?;
    let result = profile
        .gate(
            registry,
            provider,
            Limits {
                max_records: NonZeroU32::MIN,
                max_request_bytes: maximum,
                max_response_bytes: maximum,
            },
        )
        .run(
            0,
            vec![Record { id: 0, input }],
            Instant::now() + Duration::from_secs(30),
            |_, _| true,
        )
        .await?;
    match result.outcomes.into_iter().next() {
        Some(GateOutcome::Accepted { updates, .. }) => {
            let mapping = updates.get(RESULT).ok_or(Error::Invalid)?;
            serde_json::from_str(mapping.get()).map_err(|_| Error::Invalid)
        }
        Some(GateOutcome::Rejected { error, .. }) => Err(error.into()),
        None => Err(Error::Invalid),
    }
}

fn native_steps(
    source: &[Field],
    target: &[Target],
    assignments: &[Assignment],
    plugins: &NativePlugins,
) -> Result<Vec<Step>, Error> {
    let mut by_target = BTreeMap::new();
    let mut uses = BTreeMap::new();
    for assignment in assignments {
        if by_target
            .insert(assignment.target.as_str(), assignment.source.as_str())
            .is_some()
        {
            return Err(Error::Unresolved);
        }
        *uses.entry(assignment.source.as_str()).or_insert(0_u32) += 1;
    }
    if by_target.len() != target.len() {
        return Err(Error::Unresolved);
    }
    let fields: BTreeMap<_, _> = source
        .iter()
        .map(|field| (field.name.as_str(), field))
        .collect();
    let mut temporary_prefix = "__mapping_".to_owned();
    while fields
        .keys()
        .any(|name| name.starts_with(&temporary_prefix))
    {
        temporary_prefix.push('_');
    }
    let mut steps = Vec::new();
    let mut order = Vec::new();
    let mut rename = BTreeMap::new();
    for (index, target) in target.iter().enumerate() {
        let from = by_target
            .get(target.name.as_str())
            .and_then(|name| fields.get(name))
            .ok_or(Error::Unresolved)?;
        let name = from.name.as_str();
        let mut convert = conversion(from, target, index)?;
        let output = if uses[name] > 1 {
            let temporary = format!("{temporary_prefix}{index}");
            // All consumers of a shared input must see its original value.
            let mut convert = convert.take().unwrap_or_else(|| {
                step(
                    format!("copy_{index}"),
                    CAST_ID,
                    Some(name),
                    json!({"dtype": target.dtype, "strict": true}),
                    None,
                )
            });
            convert.output = Some(temporary.clone());
            steps.push(convert);
            temporary
        } else {
            steps.extend(convert);
            name.to_owned()
        };
        if target.required {
            steps.push(step(
                format!("required_{index}"),
                REQUIRED_ID,
                Some(&output),
                json!({}),
                Some(output.clone()),
            ));
        }
        if output != target.name {
            rename.insert(output.clone(), target.name.as_str());
        }
        order.push(output);
    }
    steps.push(step(
        "select".into(),
        SELECT_ID,
        None,
        json!({"columns": order}),
        None,
    ));
    if !rename.is_empty() {
        steps.push(step(
            "rename".into(),
            RENAME_ID,
            None,
            json!({"mapping": rename}),
            None,
        ));
    }
    let plan = ExecutionPlan::compile(plugins, source, &steps)?;
    check_output(plan.output_schema(), target)?;
    Ok(steps)
}

fn check_output(output: &[Field], targets: &[Target]) -> Result<(), Error> {
    if output.len() != targets.len() {
        return Err(Error::Unresolved);
    }
    for (field, target) in output.iter().zip(targets) {
        if field.name.as_str() != target.name || field.dtype() != &target_type(target)? {
            return Err(Error::Unresolved);
        }
    }
    Ok(())
}
