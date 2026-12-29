use std::{io::Write, path::Path};

use polars_arrow::{
    array::{StructArray, Utf8ViewArray, new_null_array},
    datatypes::ArrowDataType,
};
use serde_json::value::RawValue;

use super::*;
use crate::{
    config::PIPELINE_SCHEMA_VERSION,
    config_file::{ConfigurationFile, MAX_CONFIG_BYTES},
    execution::{FilePipeline, Report},
    file_digest::sha256_hex,
    run_budget::{RunBudget, RunCancellation, RunLimits},
};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Project {
    version: Version,
    // These are the native source and sink contracts, parsed by FilePipeline.
    source: Box<RawValue>,
    sink: Box<RawValue>,
    target: Vec<Target>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Draft {
    project: Project,
    source_schema: Vec<Column>,
    assignments: Vec<Assignment>,
}

#[derive(Serialize)]
pub struct Proposal {
    draft: Draft,
    findings: Vec<Finding>,
    unused_source_fields: Vec<String>,
}

#[derive(Serialize)]
pub struct Validation {
    output_schema: Vec<Column>,
    required_plugins: BTreeSet<String>,
    cases: Vec<TestCase>,
}

#[derive(Serialize)]
struct TestCase {
    field: String,
    input: TestInput,
    expected: Expected,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum TestInput {
    Null,
    EmptyText,
}

#[derive(Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Expected {
    Null,
    Rejected,
}

impl Project {
    fn config(&self, steps: &[Step]) -> Result<Vec<u8>, Error> {
        #[derive(Serialize)]
        struct NativeConfig<'a> {
            schema_version: u32,
            source: &'a RawValue,
            sink: &'a RawValue,
            steps: &'a [Step],
        }
        let bytes = serde_json::to_vec(&NativeConfig {
            schema_version: PIPELINE_SCHEMA_VERSION,
            source: &self.source,
            sink: &self.sink,
            steps,
        })
        .map_err(|_| Error::Invalid)?;
        if bytes.len() > MAX_CONFIG_BYTES {
            return Err(Error::Invalid);
        }
        Ok(bytes)
    }

    fn source_schema(&self, base: &Path) -> Result<Vec<Field>, Error> {
        let fields =
            FilePipeline::from_json(&self.config(&[])?, base, None)?.read_mapping_schema()?;
        check_schema(&fields, &self.target)?;
        Ok(fields)
    }

    /// The provider is opt-in. The request contains schema metadata and no records from the source.
    pub fn suggest(
        self,
        base: &Path,
        provider: Option<(&Registry, &str)>,
        cancellation: Option<&'static RunCancellation>,
    ) -> Result<Proposal, Error> {
        let source = self.source_schema(base)?;
        let plugins = NativePlugins::default();
        let candidates: Vec<_> = self
            .target
            .iter()
            .map(|target| local_candidates(&source, target))
            .collect();
        let unknown: Vec<_> = self
            .target
            .iter()
            .zip(&candidates)
            .filter_map(|(target, names)| names.is_empty().then_some(target))
            .collect();
        let mut suggestions = BTreeMap::new();
        if let Some((registry, name)) = provider
            && !unknown.is_empty()
        {
            let mut budget = RunBudget::start(RunLimits {
                wall_seconds: Some(31),
                ..RunLimits::default()
            });
            if let Some(cancel) = cancellation {
                budget = budget.with_cancellation(cancel);
            }
            suggestions =
                crate::ai_gate::wait(semantic(&source, &unknown, registry, name), &budget)??;
        }
        let mut assignments = Vec::new();
        let mut findings = Vec::new();
        for (target, mut candidates) in self.target.iter().zip(candidates) {
            if candidates.is_empty()
                && let Some(Some(suggested)) = suggestions.remove(&target.name)
                && let Some(field) = source.iter().find(|field| field.name.as_str() == suggested)
            {
                candidates.push(field);
            }
            let status = match candidates.as_slice() {
                [] => Status::Unmapped,
                [field] if compatible(field, target, &plugins) => {
                    assignments.push(Assignment {
                        target: target.name.clone(),
                        source: field.name.to_string(),
                    });
                    continue;
                }
                [_] => Status::Incompatible,
                _ => Status::Ambiguous,
            };
            findings.push(Finding {
                target: target.name.clone(),
                status,
                candidates: candidates
                    .into_iter()
                    .map(|field| field.name.to_string())
                    .collect(),
            });
        }
        let used: BTreeSet<_> = assignments
            .iter()
            .map(|assignment| assignment.source.as_str())
            .collect();
        let unused_source_fields = source
            .iter()
            .map(|field| field.name.as_str())
            .filter(|field| !used.contains(field))
            .map(str::to_owned)
            .collect();
        Ok(Proposal {
            draft: Draft {
                project: self,
                source_schema: columns(&source),
                assignments,
            },
            findings,
            unused_source_fields,
        })
    }
}

impl Draft {
    fn prepare(&self, base: &Path) -> Result<(Vec<u8>, Validation), Error> {
        let source = self.project.source_schema(base)?;
        if self.source_schema != columns(&source) {
            return Err(Error::Unresolved);
        }
        let plugins = NativePlugins::default();
        let steps = native_steps(&source, &self.project.target, &self.assignments, &plugins)?;
        let config = self.project.config(&steps)?;
        let plan = FilePipeline::from_json(&config, base, None)?.compile(&plugins)?;
        if self.source_schema != columns(plan.mapping_input_schema()) {
            return Err(Error::Unresolved);
        }
        check_output(plan.output_schema(), &self.project.target)?;
        let cases = run_generated_cases(&source, &steps, &plugins)?;
        Ok((
            config,
            Validation {
                output_schema: columns(plan.output_schema()),
                required_plugins: steps.into_iter().map(|step| step.plugin).collect(),
                cases,
            },
        ))
    }

    pub fn validate(&self, base: &Path) -> Result<Validation, Error> {
        self.prepare(base).map(|(_, validation)| validation)
    }

    pub fn dry_run(
        &self,
        base: &Path,
        cancellation: Option<&'static RunCancellation>,
    ) -> Result<Report, Error> {
        let (config, _) = self.prepare(base)?;
        self.preview(&config, base, cancellation)
    }

    fn preview(
        &self,
        config: &[u8],
        base: &Path,
        cancellation: Option<&'static RunCancellation>,
    ) -> Result<Report, Error> {
        let mut pipeline = FilePipeline::from_json(config, base, None)?;
        let directory = tempfile::tempdir()?;
        pipeline.sink.path = directory.path().join("preview");
        pipeline.sink.overwrite = false;
        pipeline.scratch_directory = Some(directory.path().to_owned());
        pipeline.limits.wall_seconds = Some(120);
        pipeline.limits.output_bytes = Some(256 * 1024 * 1024);
        let plan = pipeline.compile(&NativePlugins::default())?;
        if self.source_schema != columns(plan.mapping_input_schema()) {
            return Err(Error::Unresolved);
        }
        check_output(plan.output_schema(), &self.project.target)?;
        plan.run_with_cancellation(cancellation)
            .map(|report| report.report)
            .map_err(|error| Error::Run(Box::new(error)))
    }
}

fn run_generated_cases(
    source: &[Field],
    steps: &[Step],
    plugins: &NativePlugins,
) -> Result<Vec<TestCase>, Error> {
    let source: BTreeMap<_, _> = source
        .iter()
        .map(|field| (field.name.as_str(), field))
        .collect();
    let mut cases = Vec::new();
    for config in steps {
        let Some(column) = config.inputs.values().next() else {
            continue;
        };
        if config.plugin == REQUIRED_ID {
            // Required tests physical nulls independently of the converted type.
            let field = Field::new(column.as_str().into(), ArrowDataType::Null, true);
            probe(plugins, config, field, TestInput::Null, Expected::Rejected)?;
            cases.push((config, TestInput::Null, Expected::Rejected));
        } else {
            let field = (*source.get(column.as_str()).ok_or(Error::Invalid)?).clone();
            probe(
                plugins,
                config,
                field.clone(),
                TestInput::Null,
                Expected::Null,
            )?;
            cases.push((config, TestInput::Null, Expected::Null));
            if matches!(config.plugin.as_str(), DATE_PARSE_ID | datetime::PARSE_ID) {
                probe(
                    plugins,
                    config,
                    field,
                    TestInput::EmptyText,
                    Expected::Rejected,
                )?;
                cases.push((config, TestInput::EmptyText, Expected::Rejected));
            }
        }
    }
    Ok(cases
        .into_iter()
        .map(|(step, input, expected)| TestCase {
            field: step
                .inputs
                .values()
                .next()
                .expect("expression input")
                .clone(),
            input,
            expected,
        })
        .collect())
}

fn probe(
    plugins: &NativePlugins,
    config: &Step,
    field: Field,
    input: TestInput,
    expected: Expected,
) -> Result<(), Error> {
    let value = match input {
        TestInput::Null => new_null_array(field.dtype().clone(), 1),
        TestInput::EmptyText => Box::new(Utf8ViewArray::from_slice([Some("")])),
    };
    let schema = vec![field];
    let plugin = plugins
        .bind(&config.plugin, &config.inputs, &config.params, &schema)
        .map_err(|_| Error::Unresolved)?;
    let batch = StructArray::new(ArrowDataType::Struct(schema), 1, vec![value], None);
    let (output, issues) = plugin
        .apply_step(&batch, config.output.as_deref())
        .map_err(|_| Error::Unresolved)?;
    let matched = issues
        .iter()
        .any(|issue| issue.mask.iter().next() == Some(Some(true)));
    let index = output
        .fields()
        .iter()
        .position(|field| Some(field.name.as_str()) == config.output.as_deref())
        .ok_or(Error::Invalid)?;
    if matched != (expected == Expected::Rejected) || !output.values()[index].is_null(0) {
        return Err(Error::Unresolved);
    }
    Ok(())
}

#[derive(Serialize)]
pub struct Diff<'a> {
    source_changed: bool,
    sink_changed: bool,
    target_order_changed: bool,
    fields: BTreeMap<&'a str, FieldChange<'a>>,
}

#[derive(Serialize, PartialEq, Eq)]
struct Mapping<'a> {
    target: &'a Target,
    source: Option<&'a str>,
}

#[derive(Serialize)]
struct FieldChange<'a> {
    before: Option<Mapping<'a>>,
    after: Option<Mapping<'a>>,
}

pub fn diff<'a>(before: &'a Draft, after: &'a Draft) -> Result<Diff<'a>, Error> {
    fn view(draft: &Draft) -> Result<BTreeMap<&str, Mapping<'_>>, Error> {
        let mut sources = BTreeMap::new();
        for assignment in &draft.assignments {
            if sources
                .insert(assignment.target.as_str(), assignment.source.as_str())
                .is_some()
            {
                return Err(Error::Invalid);
            }
        }
        let mut fields = BTreeMap::new();
        for target in &draft.project.target {
            let source = sources.remove(target.name.as_str());
            if fields
                .insert(target.name.as_str(), Mapping { target, source })
                .is_some()
            {
                return Err(Error::Invalid);
            }
        }
        if !sources.is_empty() {
            return Err(Error::Invalid);
        }
        Ok(fields)
    }
    fn equivalent(left: &RawValue, right: &RawValue) -> Result<bool, Error> {
        let parse = |value: &RawValue| {
            serde_json::from_str::<Value>(value.get()).map_err(|_| Error::Invalid)
        };
        Ok(parse(left)? == parse(right)?)
    }
    let mut left = view(before)?;
    let mut right = view(after)?;
    let keys: BTreeSet<_> = left.keys().chain(right.keys()).copied().collect();
    let fields = keys
        .into_iter()
        .filter_map(|key| {
            let before = left.remove(key);
            let after = right.remove(key);
            (before != after).then_some((key, FieldChange { before, after }))
        })
        .collect();
    Ok(Diff {
        source_changed: before.source_schema != after.source_schema
            || !equivalent(&before.project.source, &after.project.source)?,
        sink_changed: !equivalent(&before.project.sink, &after.project.sink)?,
        target_order_changed: before
            .project
            .target
            .iter()
            .map(|target| &target.name)
            .ne(after.project.target.iter().map(|target| &target.name)),
        fields,
    })
}

#[derive(Serialize)]
pub struct Revision {
    revision: String,
}

fn revision_path(store: &Path, id: &str) -> Result<std::path::PathBuf, Error> {
    if id.len() != 64
        || !id
            .bytes()
            .all(|value| matches!(value, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(Error::Invalid);
    }
    Ok(store.join(format!("{id}.json")))
}

/// Explicit approval writes an immutable, content-addressed native configuration.
pub fn approve(
    draft: &Draft,
    base: &Path,
    store: &Path,
    cancellation: Option<&'static RunCancellation>,
) -> Result<Revision, Error> {
    let (config, _) = draft.prepare(base)?;
    draft.preview(&config, base, cancellation)?;
    let revision = sha256_hex(config.as_slice())?;
    let path = revision_path(store, &revision)?;
    let mut staged = tempfile::NamedTempFile::new_in(store)?;
    staged.write_all(&config)?;
    staged.as_file().sync_all()?;
    match staged.persist_noclobber(path) {
        Ok(_) => {}
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
            if read_revision(store, &revision)?.get().as_bytes() != config {
                return Err(Error::Invalid);
            }
        }
        Err(error) => return Err(error.error.into()),
    }
    #[cfg(unix)]
    crate::publication::sync_directory(store).map_err(|_| Error::Invalid)?;
    Ok(Revision { revision })
}

pub fn read_revision(store: &Path, id: &str) -> Result<Box<RawValue>, Error> {
    let bytes = ConfigurationFile::Pipeline
        .load(&revision_path(store, id)?)
        .map_err(|_| Error::Invalid)?;
    if sha256_hex(bytes.as_slice())? != id {
        return Err(Error::Invalid);
    }
    serde_json::from_slice(&bytes).map_err(|_| Error::Invalid)
}

/// Select and verify a retained revision. The history and pipeline destinations stay untouched.
pub fn rollback(store: &Path, current: &str, previous: &str) -> Result<Box<RawValue>, Error> {
    read_revision(store, current)?;
    read_revision(store, previous)
}
