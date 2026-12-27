//! Built-in expression implementations dispatchable without the Python runtime.

use std::{borrow::Cow, collections::BTreeMap, fmt};

use polars_arrow::array::{
    Array, BooleanArray, MutableBinaryViewArray, MutableBooleanArray, PrimitiveArray, StructArray,
    Utf8ViewArray,
};
use polars_arrow::datatypes::{ArrowDataType, Field};

mod automotive;
mod cast;
#[cfg(feature = "ai-gate")]
pub(crate) use cast::{CAST_ID, dtype as cast_dtype};
mod configured;
mod datetime;
mod edifact_orders;
mod edifact_pipeline;
mod electronics;
mod exchange;
mod finance;
mod geo;
mod insurance;
mod literals;
mod privacy;
mod records;
#[cfg(test)]
mod tests;
mod vat;
mod vies;
mod xml;

use crate::plugin_contract::{
    InputRoleError, PLUGIN_API_VERSION, PluginKind, check_expression_roles, validate_manifest_roles,
};
use crate::registry::PluginRegistry;
use crate::text_transform::TextTransform;
use crate::{
    business_days, column_split, conditional, contact, date_arithmetic, date_text, gtin, nulls,
    reference, temporal, text_transform,
};

const VALUE: &str = reference::INCREMENT_VALUE_ROLE;

#[derive(Debug)]
pub enum NativePluginError {
    UnknownPlugin,
    ParametersNotEmpty(String),
    InvalidParameters,
    InvalidParameterPath(Vec<crate::config::ConfigLocation>),
    MissingParameter(Vec<crate::config::ConfigLocation>),
    InvalidParameter {
        name: Option<&'static str>,
        detail: String,
    },
    MissingDuplicateKey,
    Roles {
        missing: Vec<String>,
        extra: Vec<String>,
    },
    MissingColumn(String),
    InputDtype(String),
    UnexpectedDtype(String),
    ChangedSchema,
    InvalidOutput,
    InvalidManifest(InputRoleError),
    InvalidManifestName,
    InvalidManifestSchedule,
    UnexpectedIssues,
    UnexpectedRowCount,
    #[cfg(feature = "python")]
    Host(Box<dyn std::error::Error + Send + Sync>),
    Execution(String),
}

impl fmt::Display for NativePluginError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownPlugin => formatter.write_str("plugin is absent from the native registry"),
            Self::ParametersNotEmpty(_) => {
                formatter.write_str("params: Extra inputs are not permitted")
            }
            Self::MissingParameter(_) => formatter.write_str("params: Field required"),
            Self::InvalidParameters | Self::InvalidParameterPath(_) => {
                formatter.write_str("params: invalid plugin parameters")
            }
            Self::InvalidParameter {
                name: Some(name),
                detail,
            } => write!(formatter, "params: {name}: {detail}"),
            Self::InvalidParameter { name: None, detail } => write!(formatter, "params: {detail}"),
            Self::MissingDuplicateKey => formatter.write_str("missing duplicate key columns"),
            Self::Roles { missing, extra } => write!(
                formatter,
                "missing input roles {missing:?}, unexpected roles {extra:?}"
            ),
            Self::MissingColumn(name) => write!(formatter, "missing input column '{name}'"),
            Self::InputDtype(message) => formatter.write_str(message),
            Self::UnexpectedDtype(name) => {
                write!(formatter, "input column {name:?} has an incompatible dtype")
            }
            Self::ChangedSchema => {
                formatter.write_str("batch schema differs from the bound input schema")
            }
            Self::InvalidOutput => formatter.write_str(
                "expression plugins require an output column and pipeline plugins forbid it",
            ),
            Self::InvalidManifest(error) => fmt::Display::fmt(error, formatter),
            Self::InvalidManifestName => {
                formatter.write_str("manifest name must be a non-empty ID")
            }
            Self::InvalidManifestSchedule => formatter
                .write_str("native expressions must preserve rows and support bounded batches"),
            Self::UnexpectedIssues => {
                formatter.write_str("plugin emitted undeclared diagnostic issues")
            }
            Self::UnexpectedRowCount => {
                formatter.write_str("plugin violated its declared row count contract")
            }
            #[cfg(feature = "python")]
            Self::Host(_) => formatter.write_str("host plugin failed"),
            Self::Execution(error) => formatter.write_str(error),
        }
    }
}

impl std::error::Error for NativePluginError {}

pub struct NativeIssue {
    pub mask: BooleanArray,
    pub code: Cow<'static, str>,
    pub message: Cow<'static, str>,
    pub field: Option<String>,
    /// The original input column, when the plugin allows raw-value diagnostics.
    pub raw_value_field: Option<String>,
    pub raw_values: Option<Box<dyn Array>>,
}

impl NativeIssue {
    fn with_raw_value(mut self) -> Self {
        self.raw_value_field = self.field.clone();
        self
    }
}
pub struct NativeResult {
    pub value: Box<dyn Array>,
    pub issues: Vec<NativeIssue>,
}

type Kernel =
    dyn Fn(&StructArray, &[Input<'_>]) -> Result<NativeResult, NativePluginError> + Send + Sync;
type Parameters = serde_json::Map<String, serde_json::Value>;
type BoundFields = [(usize, Field)];
type Binder = dyn Fn(&Parameters, &BoundFields, &[Field]) -> Result<Box<Kernel>, NativePluginError>
    + Send
    + Sync;
type Roles = &'static [(&'static str, Option<ArrowDataType>)];

const VALUE_STRING: Roles = &[(VALUE, Some(ArrowDataType::Utf8View))];
const VALUE_DATE: Roles = &[(VALUE, Some(ArrowDataType::Date32))];
const DATE_PAIR: Roles = &[
    ("start", Some(ArrowDataType::Date32)),
    ("end", Some(ArrowDataType::Date32)),
];

struct Input<'a> {
    field: &'a Field,
    values: &'a dyn Array,
}

impl Input<'_> {
    fn array<T: Array + 'static>(&self) -> Result<&T, NativePluginError> {
        self.values
            .as_any()
            .downcast_ref::<T>()
            .ok_or(NativePluginError::ChangedSchema)
    }

    fn issue(
        &self,
        mask: BooleanArray,
        (code, message): (&'static str, &'static str),
    ) -> NativeIssue {
        NativeIssue {
            mask,
            code: Cow::Borrowed(code),
            message: Cow::Borrowed(message),
            field: Some(self.field.name.to_string()),
            raw_value_field: None,
            raw_values: None,
        }
    }
}

#[derive(Clone, Copy)]
enum IssueMode {
    None,
    Declared,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RowContract {
    PreserveBatch,
    PreserveTable,
    FilterTable,
}

/// Metadata of an admitted native plugin, drawn from the implementation's registration.
#[derive(Clone)]
pub struct NativePluginManifest {
    id: &'static str,
    kind: PluginKind,
    roles: Roles,
    rows: RowContract,
    issues: IssueMode,
}

impl NativePluginManifest {
    fn new(
        id: &'static str,
        kind: PluginKind,
        roles: Roles,
        rows: RowContract,
        issues: IssueMode,
    ) -> Result<Self, NativePluginError> {
        if id
            .trim_matches(crate::config::is_config_whitespace)
            .is_empty()
        {
            return Err(NativePluginError::InvalidManifestName);
        }
        validate_manifest_roles(
            kind,
            &roles.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
        )
        .map_err(NativePluginError::InvalidManifest)?;
        if kind == PluginKind::Expression && rows != RowContract::PreserveBatch {
            return Err(NativePluginError::InvalidManifestSchedule);
        }
        Ok(Self {
            id,
            kind,
            roles,
            rows,
            issues,
        })
    }

    pub fn id(&self) -> &'static str {
        self.id
    }

    pub fn api_version(&self) -> u32 {
        PLUGIN_API_VERSION
    }

    pub fn kind(&self) -> PluginKind {
        self.kind
    }

    /// The ordered input role names and their optional Arrow type requirements.
    pub fn inputs(
        &self,
    ) -> impl ExactSizeIterator<Item = (&'static str, Option<&'static ArrowDataType>)> {
        self.roles
            .iter()
            .map(|(role, dtype)| (*role, dtype.as_ref()))
    }

    pub fn streamable(&self) -> bool {
        self.rows == RowContract::PreserveBatch
    }

    pub fn row_preserving(&self) -> bool {
        self.rows != RowContract::FilterTable
    }

    /// Bundled native plugins evaluate locally against their bound parameters and input.
    pub fn deterministic(&self) -> bool {
        true
    }

    pub fn emits_issues(&self) -> bool {
        matches!(self.issues, IssueMode::Declared)
    }
}

struct Plugin {
    manifest: NativePluginManifest,
    bind: Box<Binder>,
}

fn register_definition(
    registry: &mut PluginRegistry<&'static str, Plugin>,
    manifest: NativePluginManifest,
    bind: Box<Binder>,
) -> bool {
    registry.register(manifest.id(), Plugin { manifest, bind })
}

pub struct NativePlugins(PluginRegistry<&'static str, Plugin>);

pub struct BoundPlugin {
    pub kind: PluginKind,
    manifest: NativePluginManifest,
    fields: Vec<(usize, Field)>,
    kernel: Box<Kernel>,
}

impl Default for NativePlugins {
    fn default() -> Self {
        type PlainKernel = fn(&[Input<'_>]) -> Result<NativeResult, NativePluginError>;
        let entries: [(&str, Roles, IssueMode, PlainKernel); 13] = [
            (
                reference::INCREMENT_ID,
                &[(VALUE, Some(ArrowDataType::Int64))],
                IssueMode::Declared,
                increment,
            ),
            (
                nulls::REQUIRED_ID,
                &[(VALUE, None)],
                IssueMode::Declared,
                required,
            ),
            (
                TextTransform::Strip.plugin_id(),
                VALUE_STRING,
                IssueMode::None,
                |inputs| text(inputs, TextTransform::Strip),
            ),
            (
                TextTransform::Upper.plugin_id(),
                VALUE_STRING,
                IssueMode::None,
                |inputs| text(inputs, TextTransform::Upper),
            ),
            (
                TextTransform::Lower.plugin_id(),
                VALUE_STRING,
                IssueMode::None,
                |inputs| text(inputs, TextTransform::Lower),
            ),
            (
                date_arithmetic::DATE_DIFF_ID,
                DATE_PAIR,
                IssueMode::None,
                date_diff,
            ),
            (
                conditional::CONDITIONAL_WHEN_ID,
                &[
                    ("condition", Some(ArrowDataType::Boolean)),
                    ("then", None),
                    ("otherwise", None),
                ],
                IssueMode::None,
                choose,
            ),
            (
                contact::PHONE_ID,
                VALUE_STRING,
                IssueMode::Declared,
                |inputs| contact(inputs, contact::phone, contact::PHONE_INVALID),
            ),
            (
                contact::EMAIL_ID,
                VALUE_STRING,
                IssueMode::Declared,
                |inputs| contact(inputs, contact::email, contact::EMAIL_INVALID),
            ),
            (
                gtin::VALIDATE_ID,
                VALUE_STRING,
                IssueMode::Declared,
                |inputs| gtin(inputs, false),
            ),
            (
                gtin::NORMALIZE_ID,
                VALUE_STRING,
                IssueMode::Declared,
                |inputs| gtin(inputs, true),
            ),
            (
                "banking.bic.validate",
                VALUE_STRING,
                IssueMode::Declared,
                bic,
            ),
            (
                "privacy.anonymize",
                VALUE_STRING,
                IssueMode::None,
                |inputs| {
                    Ok(plain_value(Utf8ViewArray::new_null(
                        ArrowDataType::Utf8View,
                        inputs[0].values.len(),
                    )))
                },
            ),
        ];
        let mut registry = PluginRegistry::default();
        for (id, roles, issues, kernel) in entries {
            let bind = Box::new(
                move |params: &Parameters,
                      _: &BoundFields,
                      _: &[Field]|
                      -> Result<Box<Kernel>, NativePluginError> {
                    if let Some(name) = params.keys().next() {
                        return Err(NativePluginError::ParametersNotEmpty(name.clone()));
                    }
                    Ok(Box::new(move |_, inputs| kernel(inputs)))
                },
            );
            let manifest = NativePluginManifest::new(
                id,
                PluginKind::Expression,
                roles,
                RowContract::PreserveBatch,
                issues,
            )
            .expect("bundled expression manifest");
            assert!(register_definition(&mut registry, manifest, bind));
        }
        configured::register_batch_plugins(&mut registry);
        configured::register_configured(&mut registry);
        configured::register_money(&mut registry);
        datetime::register(&mut registry);
        exchange::register(&mut registry);
        finance::register(&mut registry);
        literals::register(&mut registry);
        automotive::register(&mut registry);
        insurance::register(&mut registry);
        geo::register(&mut registry);
        electronics::register(&mut registry);
        edifact_orders::register(&mut registry);
        records::register(&mut registry);
        cast::register(&mut registry);
        vies::register(&mut registry);
        vat::register(&mut registry);
        xml::register(&mut registry);
        Self(registry)
    }
}

impl NativePlugins {
    /// Register the opt-in pseudonymization plugin with a host-provided key.
    pub fn enable_pseudonymization(&mut self, key: &[u8]) -> Result<(), NativePluginError> {
        privacy::register(&mut self.0, key)
    }

    /// Register the opt-in EDIFACT plugins with a host-provisioned D.96A directory.
    pub fn enable_edifact(
        &mut self,
        directory: crate::edifact_native::EdifactDirectory,
        profile: Option<crate::edifact_native::EdifactProfile>,
    ) -> Result<(), NativePluginError> {
        edifact_pipeline::register(&mut self.0, directory, profile)
    }

    pub fn ids(&self) -> impl Iterator<Item = &'static str> {
        self.0.ids().copied()
    }

    pub fn manifest(&self, id: &str) -> Option<&NativePluginManifest> {
        self.0.get(id).map(|plugin| &plugin.manifest)
    }

    pub fn bind(
        &self,
        id: &str,
        inputs: &BTreeMap<String, String>,
        params: &Parameters,
        schema: &[Field],
    ) -> Result<BoundPlugin, NativePluginError> {
        let plugin = self.0.get(id).ok_or(NativePluginError::UnknownPlugin)?;
        let manifest = &plugin.manifest;
        let id = manifest.id();
        let expected: Vec<_> = manifest.inputs().map(|(role, _)| role).collect();
        let supplied: Vec<_> = inputs.keys().map(String::as_str).collect();
        check_expression_roles(&expected, &supplied).map_err(|error| NativePluginError::Roles {
            missing: error
                .missing
                .into_iter()
                .map(|role| (*role).to_owned())
                .collect(),
            extra: error
                .extra
                .into_iter()
                .map(|role| (*role).to_owned())
                .collect(),
        })?;
        let fields = manifest
            .inputs()
            .map(|(role, dtype)| {
                let name = &inputs[role];
                let (index, field) = schema
                    .iter()
                    .enumerate()
                    .find(|(_, field)| field.name.as_str() == name)
                    .ok_or_else(|| NativePluginError::MissingColumn(name.clone()))?;
                if let Some(expected) = dtype
                    && field.dtype() != expected
                {
                    return Err(input_dtype(field, &crate::dtypes::dtype_name(expected)));
                }
                Ok((index, field.clone()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        if id == conditional::CONDITIONAL_WHEN_ID && fields[1].1.dtype() != fields[2].1.dtype() {
            return Err(NativePluginError::Execution(
                conditional::CONDITIONAL_DTYPE_MISMATCH.into(),
            ));
        }
        let kernel = (plugin.bind)(params, &fields, schema)?;
        Ok(BoundPlugin {
            kind: manifest.kind(),
            manifest: manifest.clone(),
            fields,
            kernel,
        })
    }
}

impl BoundPlugin {
    pub fn manifest(&self) -> &NativePluginManifest {
        &self.manifest
    }

    /// Global duplicate detection and removal require the entire input table.
    pub fn requires_complete_table(&self) -> bool {
        !self.manifest.streamable()
    }

    pub(crate) fn removes_rows(&self) -> bool {
        !self.manifest.row_preserving()
    }

    /// Apply a configured step. Expressions replace or append their named
    /// output column. Table plugins return the next table themselves.
    /// Issue masks and source fields refer to the input of this step.
    pub fn apply_step(
        &self,
        batch: &StructArray,
        output: Option<&str>,
    ) -> Result<(StructArray, Vec<NativeIssue>), NativePluginError> {
        match (self.manifest.kind(), output) {
            (PluginKind::Pipeline, None) => {
                let result = self.apply(batch)?;
                let table = result
                    .value
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or(NativePluginError::ChangedSchema)?;
                Ok((table.clone(), result.issues))
            }
            (PluginKind::Expression, Some(name)) if !name.trim().is_empty() => {
                expression_output(batch, name, self.apply(batch)?)
            }
            _ => Err(NativePluginError::InvalidOutput),
        }
    }

    pub fn apply(&self, batch: &StructArray) -> Result<NativeResult, NativePluginError> {
        let inputs = self
            .fields
            .iter()
            .map(|(index, field)| {
                if batch.fields().get(*index) != Some(field) {
                    return Err(NativePluginError::ChangedSchema);
                }
                Ok(Input {
                    field,
                    values: batch.values()[*index].as_ref(),
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        // A StructArray is also the batch representation. Its outer rows may not be null.
        if batch.null_count() != 0 {
            return Err(NativePluginError::ChangedSchema);
        }
        let result = (self.kernel)(batch, &inputs)?;
        if !self.manifest.emits_issues() && !result.issues.is_empty() {
            return Err(NativePluginError::UnexpectedIssues);
        }
        let length = result.value.len();
        if length > batch.len() || (length != batch.len() && self.manifest.row_preserving()) {
            return Err(NativePluginError::UnexpectedRowCount);
        }
        Ok(result)
    }
}

pub(crate) fn expression_output(
    batch: &StructArray,
    name: &str,
    result: NativeResult,
) -> Result<(StructArray, Vec<NativeIssue>), NativePluginError> {
    if result.value.len() != batch.len() {
        return Err(NativePluginError::UnexpectedRowCount);
    }
    let mut fields = batch.fields().to_vec();
    let mut values = batch.values().to_vec();
    let field = Field::new(name.into(), result.value.dtype().clone(), true);
    if let Some(position) = fields.iter().position(|field| field.name.as_str() == name) {
        fields[position] = field;
        values[position] = result.value;
    } else {
        fields.push(field);
        values.push(result.value);
    }
    let table = StructArray::try_new(ArrowDataType::Struct(fields), batch.len(), values, None)
        .map_err(execution)?;
    Ok((table, result.issues))
}

fn increment(inputs: &[Input<'_>]) -> Result<NativeResult, NativePluginError> {
    let source = &inputs[0];
    let values = source.array::<PrimitiveArray<i64>>()?;
    Ok(NativeResult {
        value: Box::new(reference::increment(values)),
        issues: vec![
            source
                .issue(
                    reference::increment_overflow(values),
                    (
                        reference::INCREMENT_OVERFLOW_CODE,
                        reference::INCREMENT_OVERFLOW_MESSAGE,
                    ),
                )
                .with_raw_value(),
        ],
    })
}

fn required(inputs: &[Input<'_>]) -> Result<NativeResult, NativePluginError> {
    let source = &inputs[0];
    Ok(NativeResult {
        value: source.values.to_boxed(),
        issues: vec![
            source
                .issue(
                    nulls::required_mask(source.values),
                    (
                        nulls::REQUIRED_VALUE_MISSING,
                        nulls::REQUIRED_VALUE_MISSING_MESSAGE,
                    ),
                )
                .with_raw_value(),
        ],
    })
}

fn text(inputs: &[Input<'_>], transform: TextTransform) -> Result<NativeResult, NativePluginError> {
    let value = transform.apply(inputs[0].array()?).map_err(execution)?;
    Ok(NativeResult {
        value: Box::new(value),
        issues: vec![],
    })
}

fn date_diff(inputs: &[Input<'_>]) -> Result<NativeResult, NativePluginError> {
    let value =
        date_arithmetic::date_diff(inputs[0].array()?, inputs[1].array()?).map_err(execution)?;
    Ok(NativeResult {
        value: Box::new(value),
        issues: vec![],
    })
}

fn choose(inputs: &[Input<'_>]) -> Result<NativeResult, NativePluginError> {
    let value = conditional::when(inputs[0].array()?, inputs[1].values, inputs[2].values)
        .map_err(execution)?;
    Ok(NativeResult {
        value,
        issues: vec![],
    })
}

fn contact(
    inputs: &[Input<'_>],
    normalize: impl for<'a> Fn(&'a str) -> Option<Cow<'a, str>>,
    issue: (&'static str, &'static str),
) -> Result<NativeResult, NativePluginError> {
    let source = &inputs[0];
    let input = source.array::<Utf8ViewArray>()?;
    let mut values = MutableBinaryViewArray::<str>::with_capacity(input.len());
    let mut invalid = MutableBooleanArray::with_capacity(input.len());
    for text in input.iter() {
        let value = text.and_then(&normalize);
        values.push(value.as_deref());
        invalid.push_value(text.is_some() && value.is_none());
    }
    let values: Utf8ViewArray = values.into();
    Ok(NativeResult {
        value: Box::new(values),
        issues: vec![source.issue(invalid.into(), issue)],
    })
}

fn gtin(inputs: &[Input<'_>], normalize: bool) -> Result<NativeResult, NativePluginError> {
    let source = &inputs[0];
    let input = source.array::<Utf8ViewArray>()?;
    let mut normalized =
        normalize.then(|| MutableBinaryViewArray::<str>::with_capacity(input.len()));
    let mut format_invalid = MutableBooleanArray::with_capacity(input.len());
    let mut checksum_invalid = MutableBooleanArray::with_capacity(input.len());
    for value in input.iter() {
        let shaped = value.filter(|value| gtin::canonical_shape(value));
        format_invalid.push_value(value.is_some() && shaped.is_none());
        checksum_invalid.push_value(shaped.is_some_and(|value| !gtin::checksum_matches(value)));
        if let Some(output) = &mut normalized {
            output.push(shaped.map(|value| format!("{value:0>14}")));
        }
    }
    let value = normalized.map_or_else(
        || source.values.to_boxed(),
        |values| Box::new(Utf8ViewArray::from(values)),
    );
    Ok(NativeResult {
        value,
        issues: vec![
            source.issue(format_invalid.into(), gtin::FORMAT_INVALID),
            source.issue(checksum_invalid.into(), gtin::CHECKSUM_INVALID),
        ],
    })
}

fn bic(inputs: &[Input<'_>]) -> Result<NativeResult, NativePluginError> {
    let source = &inputs[0];
    let values = source.array::<Utf8ViewArray>()?;
    let mut invalid = MutableBooleanArray::with_capacity(values.len());
    let mut unknown = MutableBooleanArray::with_capacity(values.len());
    for text in values.iter() {
        let country = text.and_then(|text| {
            let bytes = text.as_bytes();
            if !matches!(bytes.len(), 8 | 11)
                || !bytes
                    .iter()
                    .all(|byte| byte.is_ascii_digit() || byte.is_ascii_uppercase())
                || !bytes[4..6].iter().all(u8::is_ascii_uppercase)
            {
                return None;
            }
            Some(&text[4..6])
        });
        invalid.push_value(text.is_some() && country.is_none());
        unknown.push_value(country.is_some_and(|code| !crate::country::is_assigned(code)));
    }
    Ok(NativeResult {
        value: source.values.to_boxed(),
        issues: vec![
            source.issue(
                invalid.into(),
                ("BIC_FORMAT_INVALID", "Expected an 8- or 11-character BIC"),
            ),
            source.issue(
                unknown.into(),
                (
                    "BIC_COUNTRY_UNSUPPORTED",
                    "BIC country is not an assigned ISO 3166-1 alpha-2 code",
                ),
            ),
        ],
    })
}

fn execution(error: impl fmt::Display) -> NativePluginError {
    NativePluginError::Execution(error.to_string())
}

fn invalid_parameter(name: Option<&'static str>, reason: impl fmt::Display) -> NativePluginError {
    NativePluginError::InvalidParameter {
        name,
        detail: reason.to_string(),
    }
}

fn input_dtype(field: &Field, expected: &str) -> NativePluginError {
    NativePluginError::InputDtype(format!(
        "input column '{}' requires {expected}, got {}",
        field.name,
        crate::dtypes::dtype_name(field.dtype())
    ))
}

fn register<P, K>(
    registry: &mut PluginRegistry<&'static str, Plugin>,
    id: &'static str,
    roles: Roles,
    issues: IssueMode,
    bind: impl Fn(P) -> Result<K, NativePluginError> + Send + Sync + 'static,
) where
    P: serde::de::DeserializeOwned + 'static,
    K: Fn(&[Input<'_>]) -> Result<NativeResult, NativePluginError> + Send + Sync + 'static,
{
    register_with_schema(registry, id, roles, issues, move |params, _| bind(params));
}

fn register_with_schema<P, K>(
    registry: &mut PluginRegistry<&'static str, Plugin>,
    id: &'static str,
    roles: Roles,
    issues: IssueMode,
    bind: impl Fn(P, &BoundFields) -> Result<K, NativePluginError> + Send + Sync + 'static,
) where
    P: serde::de::DeserializeOwned + 'static,
    K: Fn(&[Input<'_>]) -> Result<NativeResult, NativePluginError> + Send + Sync + 'static,
{
    let bind = Box::new(
        move |params: &Parameters,
              fields: &BoundFields,
              _: &[Field]|
              -> Result<Box<Kernel>, NativePluginError> {
            let kernel = bind(decode_parameters(params)?, fields)?;
            Ok(Box::new(move |_, inputs| kernel(inputs)))
        },
    );
    let manifest = NativePluginManifest::new(
        id,
        PluginKind::Expression,
        roles,
        RowContract::PreserveBatch,
        issues,
    )
    .expect("bundled expression manifest");
    assert!(register_definition(registry, manifest, bind));
}

fn register_batch<P, K>(
    registry: &mut PluginRegistry<&'static str, Plugin>,
    id: &'static str,
    kind: PluginKind,
    rows: RowContract,
    bind: impl Fn(P, &[Field]) -> Result<K, NativePluginError> + Send + Sync + 'static,
) where
    P: serde::de::DeserializeOwned + 'static,
    K: Fn(&StructArray) -> Result<NativeResult, NativePluginError> + Send + Sync + 'static,
{
    let bind = Box::new(
        move |params: &Parameters,
              _: &BoundFields,
              schema: &[Field]|
              -> Result<Box<Kernel>, NativePluginError> {
            let kernel = bind(decode_parameters(params)?, schema)?;
            let schema = schema.to_vec();
            Ok(Box::new(move |batch, _| {
                if batch.fields() != schema.as_slice() {
                    return Err(NativePluginError::ChangedSchema);
                }
                kernel(batch)
            }))
        },
    );
    let manifest = NativePluginManifest::new(id, kind, &[], rows, IssueMode::None)
        .expect("bundled table manifest");
    assert!(register_definition(registry, manifest, bind));
}

fn decode_parameters<P: serde::de::DeserializeOwned>(
    params: &Parameters,
) -> Result<P, NativePluginError> {
    serde_path_to_error::deserialize(&serde_json::Value::Object(params.clone())).map_err(|error| {
        let path = crate::config::config_path(&error);
        if error.inner().to_string().starts_with("missing field `") {
            NativePluginError::MissingParameter(path)
        } else if path.is_empty() {
            NativePluginError::InvalidParameters
        } else {
            NativePluginError::InvalidParameterPath(path)
        }
    })
}

fn plain_value(value: impl Array) -> NativeResult {
    NativeResult {
        value: Box::new(value),
        issues: vec![],
    }
}

fn checked_value(value: impl Array, issue: NativeIssue) -> NativeResult {
    NativeResult {
        value: Box::new(value),
        issues: vec![issue.with_raw_value()],
    }
}
