# Python API

Import `PipelineConfig`, `Pipeline`, `ExecutionPlan`, `ExecutionReport`,
`PipelineAbort` and `PartialPublicationError` from `chooong.datamorph`.
Import `Step`, `PluginRegistry`, `StepValidationError`, `PluginRegistrationError`
and `PluginExecutionError` from `chooong.datamorph.plugins`.

## Pipeline lifecycle

| API | Use it to |
| --- | --- |
| `PipelineConfig.model_validate(mapping)` | Validate a Python mapping for schema version `1`. |
| `PipelineConfig.model_validate_json(text)` | Read the same configuration from UTF-8 JSON text. |
| `PipelineConfig.model_json_schema()` | Generate the JSON Schema for the base configuration. Plugin-specific parameter checks happen when the step is resolved. |
| `Pipeline(config, registry=...)` | Bind the configuration to a registry. Omit `registry` for the default bundled plugins. |
| `Pipeline.compile()` | Resolve plugin IDs and roles, bind parameters, check paths and validate the schema along the steps. Returns an `ExecutionPlan`. |
| `ExecutionPlan.explain()` | Describe planned steps, execution mode and destinations before a run. |
| `ExecutionPlan.run()` | Read the data, execute the steps and write the result and configured diagnostics. Returns an `ExecutionReport`. |
| `PluginRegistry.with_core(allowed_external_ids=...)` | Build a registry snapshot with built-in plugins and approved installed entry points. |
| `registry.plugin_ids` | List the registered IDs in that snapshot. |

A plan is reusable while its source is unchanged. Recompile after modifying
or replacing the input. [Complete run](quickstart.md) · [File formats and limits](pipelines.md)

## Execution report

`ExecutionReport` is immutable. Paths refer to the files written by the run.

| Field | Meaning |
| --- | --- |
| `input_rows`, `output_rows` | Source records read and result records written. |
| `rejected_rows` | Original records rejected by diagnostics in `reject_row` mode. |
| `error_count`, `error_counts_by_code` | Total diagnostic events and their counts by code. A single rejected row can contribute multiple events. |
| `duplicate_rows_removed` | Records removed by deduplication steps. |
| `output_file` | Path to the result. Read the file using the configured sink format. |
| `error_file` | Path to the configured diagnostics file, or `None`. |

## Errors

Catch `DataMorphError` to handle pipeline failures. Its `code` is suitable
for machine-readable output. `record_index` is zero-based when available,
and `field` identifies the implicated column. `context` can carry the
operation, path and plugin identifiers. The primary error message omits
record values. Inspect chained causes only in a trusted debugging environment.

| Exception | When it occurs |
| --- | --- |
| `ConfigurationError` | `PipelineConfig.from_json(...)` rejected JSON or a configuration cannot be used. The existing Pydantic validation methods retain their validation errors. |
| `SourceRecordError` | A text input is structurally invalid or a field has an invalid value. A parser limit raises `SourceLimitError`. |
| `SchemaError` | A source or sink schema cannot be used. |
| `ResourceLimitError` | A parser or writer exceeded an enforced limit. Oversized serialized records raise `OutputLimitError`. |
| `DataMorphIOError` | A filesystem operation failed. Missing files and denied access have dedicated subclasses. |
| `SecurityError` | A host policy rejected the operation, for example `PathPolicyError`. |
| `ExecutionError` | Polars could not complete execution. The original cause is chained. |
| `StepValidationError` | A step cannot be resolved, for example an unknown ID, invalid parameters, a missing column or wrong input dtype. |
| `PluginRegistrationError` | Plugin loading or registration fails, for example a duplicate ID. |
| `PluginExecutionError` | A plugin callback or its execution contract fails. |
| `PipelineAbort` | A validation rule fails in `abort` mode. Inspect `code`, `step_id`, `plugin_id` and `field`. |
| `PublicationConflictError` | A destination is occupied or changed before commit. It also satisfies `FileExistsError`. |
| `PublicationIOError` | The filesystem refused to publish an artifact. |
| `PublicationIntegrityError` | Manifest or artifact data failed verification during recovery. |
| `PartialPublicationError` | The result was published and publishing its diagnostics failed. Inspect `output_file` and `error_file`. |

See [row diagnostics and target publication](pipelines.md#reject-individual-rows).
