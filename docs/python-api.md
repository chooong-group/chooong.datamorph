# Python API

Import `PipelineConfig`, `Pipeline`, `ExecutionPlan`, `ExecutionReport`,
`PipelineAbort` and `PartialPublicationError` from `chooong.datamorph`.
Import `Step`, `PluginRegistry`, `StepValidationError`, `PluginRegistrationError`
and `PluginExecutionError` from `chooong.datamorph.plugins`.

## Pipeline lifecycle

| API | Use it to |
| --- | --- |
| `PipelineConfig.model_validate(mapping)` | Validate a Python mapping for schema version `1`. |
| `PipelineConfig.from_json(data, max_bytes=...)` | Read bounded UTF-8 JSON with DataMorph configuration errors. |
| `PipelineConfig.model_json_schema()` | Generate the JSON Schema for the base configuration. Plugin-specific parameter checks happen when the step is resolved. |
| `Pipeline(config, registry=...)` | Bind the configuration to a registry. Omit `registry` for the default bundled plugins. |
| `Pipeline.compile()` | Resolve plugin IDs and roles, bind parameters, check paths and validate the schema along the steps. Returns an `ExecutionPlan`. |
| `ExecutionPlan.explain()` | Describe planned steps, execution mode and destinations before a run. |
| `ExecutionPlan.run()` | Read the data, execute the steps and write the result and configured diagnostics. Returns an `ExecutionReport`. |
| `PluginRegistry.with_core(allowed_external_ids=..., trusted_distributions=...)` | Build a registry snapshot with Core, official integrations and approved third-party entry points. |
| `registry.plugin_ids` | List the registered IDs in that snapshot. |

A plan is reusable while its source is unchanged. Recompile after modifying
or replacing the input. [Complete run](quickstart.md) · [File formats and limits](pipelines.md)

`compile()` validates the Python API contract and binds the Rust file plan.
`run()` and `explain()` use that plan for all supported file pipelines.
Registered Python expressions and batches run through the plugin adapter.
Registry replacements run the registered implementation.
If the operating system does not provide libxml2, admitted UBL steps
use the Python UBL adapter within the Rust file executor.

Existing version 1 configurations and documented Python imports work with the
updated wheel. Recompile a plan after upgrading. Python plugin installation and
approval still use the registry and `execution.allow_python_batch`.
The [CLI guide](cli.md) covers installation of the standalone runner, host
options, generation recovery and workspace cleanup.

## Native file execution

Use `Pipeline(config).compile_native()` to bind a local file pipeline
directly to the Rust executor and get a `NativeExecutionPlan`.

```python
from pathlib import Path

from chooong.datamorph import Pipeline, PipelineConfig

config = PipelineConfig.from_json(Path("pipeline.json").read_bytes())
plan = Pipeline(config).compile_native()
print(plan.output_schema)
report = plan.run()
print(report.output_file)
```

`NativeExecutionPlan` exposes the output schema, the plan description and
`run()`. Its description lists planned intermediate checkpoint reads and
writes. In abort mode, native row-preserving steps can share one streaming
pass when no scratch limit is set. In reject mode with a Parquet source
and no scratch limit, native steps without issue rules can share a pass
with the following native step. Issue-producing steps still end their
stage, preserving diagnostic order. Each run stages its files independently
and verifies that the source still matches the compiled plan. The same destination overwrite
policy applies to every run. Results use `ExecutionReport` and the public
DataMorph error classes. Text input errors include the record position when
available. An invalid typed value identifies its input column and declared
type. Error messages omit record values.

For installed Python plugins, pass the registry returned by
`PluginRegistry.with_core(allowed_external_ids=..., trusted_distributions=...)`
to `Pipeline`. For `PythonBatchPlugin` steps, set `execution.allow_python_batch`
to `true`. The bridge
enforces batch limits and checks the returned row IDs, values and masks
before handing them back to Rust for diagnostics and publication. Expression
plugins must preserve rows. Rust evaluates existing expression plugins over
the whole step input, subject to the configured complete-table limit or a
256 MiB default. This preserves operations such as `shift` across source
batch boundaries. Set `batch_independent=True` when constructing
`ExpressionPlugin` or `SchemaExpressionPlugin` if its values and issue
masks are independent of batch boundaries. Rust can then process it in
bounded batches. A registry replacement of a bundled ID uses the registered
Python implementation.

## Package boundaries and upgrades

The public entry points are exported by `chooong.datamorph` and
`chooong.datamorph.plugins`. Integration authors also use
`chooong.datamorph.plugins.authoring`. Isolated execution is available from
`chooong.datamorph.sandbox`. The core contains configuration, data types,
plugin contracts and transformations. The pipeline composes them with
local file and process adapters.

| Component | Compatible versions |
| --- | --- |
| Python | CPython 3.12–3.14 |
| Polars | 1.44 or later in the 1.x series. Native Rust expressions require 1.44.2 with the matching 32-bit or 64-bit index runtime. |
| Rust build | Rust 1.95.0 as pinned in `rust-toolchain.toml`. |
| Plugin contract | `PLUGIN_API_VERSION = 1`. Check third-party plugins against this API version. |
| Configuration | Version 1. Generate its schema with `PipelineConfig.model_json_schema()`. |

During 0.x, documented incompatible changes ship in a minor release and are
listed with migration steps in the changelog. After 1.0, incompatible
documented API changes require a major version. Prefer deprecating a
documented entry point before removing it.

Existing version 1 configurations retain their shape. For installed plugins,
add the distribution/version map to the host registry call. For a Parquet
result containing 128-bit integers, use an explicit cast or opt into the
string representation. The JSON schema alone cannot determine the dtype
of a column read from a Parquet file.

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
| `manifest_file` | Published manifest path in generation mode, or `None`. |

## Errors

Catch `DataMorphError` to handle pipeline failures. Its `code` is suitable
for machine-readable output. `record_index` is zero-based when available,
and `field` identifies the implicated column. `context` can carry the
operation, path and plugin identifiers. `context.config_path` can locate
an invalid configuration key with a tuple of keys and zero-based indexes.
The primary error message omits
record values. Inspect chained causes only in a trusted debugging environment.

| Exception | When it occurs |
| --- | --- |
| `ConfigurationError` | `PipelineConfig.from_json(...)` rejected JSON or a configuration cannot be used. The existing Pydantic validation methods retain their validation errors. |
| `SourceRecordError` | A text input is structurally invalid or a field has an invalid value. A parser limit raises `SourceLimitError`. |
| `SourceChangedError` | The input changed between compilation and execution. Recompile against the intended source. |
| `SchemaError` | A source or sink schema cannot be used. |
| `ResourceLimitError` | A parser or writer exceeded an enforced limit. Oversized serialized records raise `OutputLimitError`. |
| `UnicodeEncodeError` | A CSV header or cell cannot be written in the selected encoding. `start` and `end` refer to the original text. The exception's `object` contains placeholders. |
| `DataMorphIOError` | A filesystem operation failed. Missing files and denied access have dedicated subclasses. |
| `SecurityError` | A host policy rejected the operation, for example `PathPolicyError`. |
| `ExecutionError` | The executor could not complete the run. A Python plugin failure is reported as `PluginExecutionError`. |
| `StepValidationError` | A step cannot be resolved, for example an unknown ID, invalid parameters, a missing column or wrong input dtype. |
| `PluginRegistrationError` | Plugin loading or registration fails, for example a duplicate ID. |
| `PluginExecutionError` | A plugin callback or its execution contract fails. |
| `PipelineAbort` | A validation rule fails in `abort` mode. Inspect `code`, `step_id`, `plugin_id` and `field`. |
| `PublicationConflictError` | A destination is occupied or changed before commit. It also satisfies `FileExistsError`. |
| `PublicationIOError` | The filesystem refused to publish an artifact. |
| `PublicationIntegrityError` | Manifest or artifact data failed verification during recovery. |
| `PublicationDurabilityError` | The manifest is visible, but syncing its directory failed. Verify the visible manifest with `recover_publication`. |
| `PartialPublicationError` | The result was published and publishing its diagnostics failed. Inspect `output_file` and `error_file`. |

The [CLI](cli.md#output-and-exit-codes) exposes these codes as JSON.
See [row diagnostics and target publication](pipelines.md#reject-individual-rows).
