# Plugin API v1

Use this reference to implement and register a plugin. For configuring and
running an existing plugin, see [Use plugins](using-plugins.md) and the
[plugin catalog](plugin-catalog.md).

Import `Step`, `PluginRegistry`, `PluginManifest`, `PluginKind`, `PluginBackend`,
`ExpressionPlugin`, `ExpressionResult`, `PipelinePlugin`, `PipelineResult` and
`IssueRule` from `chooong.datamorph.plugins`. The plugin wrappers pair a
Pydantic model class with a callable typed to receive that model. Python batch
plugins use `PythonBatchPlugin`, `BatchInput`, `BatchResult` and `BatchIssue`.

A step accepts `id`, `plugin` and optional `params` (defaults to an empty object).
Expression steps also require a non-empty `output` and one column name per
declared `input_roles` entry. All declared roles are required. JSON key order
does not matter, and roles may share a source column. Core concatenation has
an empty role list and binds its columns in `params.columns`. Pipeline steps
omit `inputs` and `output` entirely. They declare an empty `input_roles` tuple
and receive the whole LazyFrame. `Step` validates the JSON shape first. `registry.resolve(step)`
checks the kind, binds roles and validates parameters, rejecting unknown keys.
Parameter models control conversion and field constraints. The default
`model_dump()` and `model_dump_json()` preserve omitted fields, so a saved
pipeline step can be read back and resolved. Explicitly supplied fields keep
their presence, including empty inputs or a null output.

## Expression example

This example adds one to `qty` and returns two independent masks. Its plugin ID
belongs to the example registration. DataMorph ships no `example.quantity`
entry point.

```python
from collections.abc import Mapping

import polars as pl
from pydantic import BaseModel

from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    ExpressionPlugin,
    ExpressionResult,
    IssueRule,
    PluginBackend,
    PluginKind,
    PluginManifest,
    PluginRegistry,
    ResolvedExpression,
    Step,
)


class QuantityParams(BaseModel):
    minimum: int


def build_quantity(
    inputs: Mapping[str, pl.Expr], params: QuantityParams
) -> ExpressionResult:
    actual = inputs["actual"]
    return ExpressionResult(
        value=actual + 1,
        issues=(
            IssueRule(
                (actual < params.minimum).fill_null(False),
                "BELOW_MIN",
                "Quantity below minimum",
                field=actual.meta.output_name(),
                raw_value=actual,
            ),
            IssueRule(
                (actual > inputs["limit"]).fill_null(False),
                "ABOVE_LIMIT",
                "Quantity above limit",
            ),
        ),
    )


quantity = ExpressionPlugin(
    manifest=PluginManifest(
        name="example.quantity",
        api_version=PLUGIN_API_VERSION,
        kind=PluginKind.EXPRESSION,
        backend=PluginBackend.POLARS,
        params_model=QuantityParams,
        input_roles=("actual", "limit"),
        streamable=True,
        deterministic=True,
        row_preserving=True,
        emits_issues=True,
    ),
    build=build_quantity,
)
step = Step.model_validate_json("""
{
  "id": "check_quantity",
  "plugin": "example.quantity",
  "inputs": {"actual": "qty", "limit": "max_qty"},
  "output": "qty",
  "params": {"minimum": 0}
}
""")
registry = PluginRegistry([quantity])
resolved = registry.resolve(step)
assert isinstance(resolved, ResolvedExpression)
result = resolved.build()
source = pl.DataFrame({"qty": [4, -1, None], "max_qty": [4, -2, 5]}).lazy()
checked = source.select(
    result.value.alias(resolved.output),
    *(rule.invalid.alias(rule.code) for rule in result.issues),
).collect()
assert checked.to_dict(as_series=False) == {
    "qty": [5, 0, None],
    "BELOW_MIN": [False, True, False],
    "ABOVE_LIMIT": [False, True, False],
}
```

Evaluate each rule's Boolean mask and optional `raw_value` on the step input.
This applies to pipeline rules and when a step overwrites a source column.
Authors choose null handling per rule. The example uses `fill_null(False)` to
skip comparisons with missing operands. The second row triggers both rules.
Results and rules are immutable records with tuples of rules. A plugin that
declares `emits_issues=True` may return an empty tuple.

A mask value of `false` passes the rule. A `true`
mask raises `PipelineAbort` in the default mode. In `reject_row` mode each
true mask counts as a separate event and the row leaves the pipeline after
the step. A `raw_value` expression must be castable to String. Its use
depends on the [configured diagnostic value policy](pipelines.md#protect-diagnostic-values).

An unresolved `null` raises `PluginExecutionError` with the step ID, plugin
ID and rule code. A null takes priority over a `true` mask on the same row.
Use `fill_null(False)` on a rule when missing operands should pass.

For pipelines, register a `PipelinePlugin(manifest=..., apply=...)` with a
callable shaped like `apply(frame: pl.LazyFrame, params: YourModel) -> PipelineResult`.
Use `isinstance(resolved, ResolvedPipeline)` to narrow the resolved type, then
call `resolved.apply(frame)` to obtain the new lazy plan and its rules. Both
resolved types expose the validated, read-only `manifest`, including for
plugins loaded through entry points.

Build once per step during plan construction. Keep output evaluation free of
side effects. `streamable`, `deterministic` and `row_preserving` describe
plugin behavior. `ExpressionPlugin` builds Polars expressions, including
registered native expressions with `backend=PluginBackend.RUST`.
Use `PythonBatchPlugin` for `backend=PluginBackend.PYTHON_BATCH`.
Technical build or apply failures raise `PluginExecutionError` with step and
plugin context and the original exception as their cause.

Expressions can declare exact input types in `PluginManifest.input_dtypes`
using `InputDType` from `chooong.datamorph.plugins`, for example
`(InputDType("actual", pl.Int64()),)`. The Parquet compiler checks these
constraints against the input schema of each step. It accepts row-preserving,
streamable expressions and evaluates their Boolean issue masks on the same
step input as the value, including when a step replaces a column.
`reject_row` also requires the manifest to declare `deterministic=True`.
For native file plans, set `batch_independent=True` on an expression plugin
only when splitting the input into batches leaves all output values and
issue masks unchanged. Existing expression plugins default to processing
the complete step input within a byte limit.
When building a schema-aware Core expression directly, pass the visible
input schema to `ResolvedExpression.build(schema)`. The engine supplies
this schema during compilation. Third-party expression builders keep their
two-argument callable signature.

The engine also runs Core select and rename through projections over named
columns. The bundled deduplication operations have an explicit contract for
global grouping and original row indices. See [Duplicate detection and
removal](standard-plugins.md#duplicate-detection-and-removal). Arbitrary `PipelinePlugin` callbacks cannot run in compiled pipelines
because the manifest does not establish row identity. See the [Core
configuration examples](pipelines.md#core-transformations-and-validation).

## Installed plugins

Core and all official integrations are included in DataMorph and available
through `PluginRegistry.with_core()`. Use entry points for third-party
packages that the application approves explicitly.

In the extension package's `pyproject.toml`, point the entry point at the
configured plugin instance (the `quantity` object above in this example).

```toml
[project.entry-points."chooong.datamorph.plugins"]
"example.quantity" = "example_package.plugins:quantity"
```

The host approves IDs in application code and builds a snapshot at startup.

```python
from chooong.datamorph.plugins import PluginRegistry

registry = PluginRegistry(
    allowed_external_ids={"example.quantity"},
    trusted_distributions={"example-package": "1.2.0"},
)
```

For a snapshot that also contains the bundled plugins, use
`PluginRegistry.with_core()` with the same arguments.
All bundled IDs are reserved before loading any approved entry point. An
approved entry point that announces a bundled ID causes
`PluginRegistrationError` during collision checking.

The default allowlist is empty. The registry checks approved entry point names
and explicit registrations for collisions before loading any approved entry
point. The loaded instance must match the advertised name and API version.
Approve the exact installed distribution version alongside its IDs. Package names use
the normalized distribution spelling. `registry.distribution(plugin_id)` reports the
identity that matched, or `None` for bundled or explicitly registered instances.
Review and pin the wheel in the host environment before approval.
An entry-point name is user-supplied metadata.
Loading runs third-party Python code with host privileges. The snapshot can be
shared by concurrent readers. External plugin authors are responsible for
keeping their callables thread-safe.

## Checked Int64 increment

The bundled `reference.rust.increment` and external
`reference.python_batch.increment` both accept a single `Int64` column in
the `value` role. They produce `Int64`, preserve nulls and emit
`INT64_OVERFLOW` for `9223372036854775807`. The minimum `Int64` value
increments normally. Both use the standard [error actions](pipelines.md#reject-individual-rows).

```json
{
  "schema_version": 1,
  "source": {"format": "parquet", "path": "input.parquet"},
  "steps": [
    {"id": "increment", "plugin": "reference.rust.increment",
     "inputs": {"value": "quantity"}, "output": "quantity"}
  ],
  "sink": {"format": "parquet", "path": "output.parquet"}
}
```

Save this as `increment.json`. With a Parquet input containing an `Int64`
`quantity` column, run the bundled plugin through the default registry.

```python
from pathlib import Path

from chooong.datamorph import Pipeline, PipelineConfig

config = PipelineConfig.model_validate_json(Path("increment.json").read_text())
report = Pipeline(config).compile().run()
```

### Rust runtime and wheel checks

Polars loads the expression and its Boolean overflow mask from
`chooong.datamorph.rust` through the native expression-plugin interface.
Both functions are elementwise and preserve row count. The wheel uses
Polars Rust crates 0.55.1 and the Polars expression-plugin ABI 0.1. The
bundled reference requires both the Python package and the active Polars
runtime to report 1.44.2. Compilation rejects a mismatch before asking Polars
to load the expression. Existing Polars-only pipelines retain the package's
declared Polars version range. An external Rust expression author is
responsible for binding and checking the ABI of their library.

Install `polars==1.44.2` for the standard runtime or
`polars[rt64]==1.44.2` for Big Index. `POLARS_FORCE_PKG=32` or
`POLARS_FORCE_PKG=64` selects the corresponding installed runtime explicitly.

| Wheel platform | CPython | Polars 1.44.2 `UInt32` | Polars 1.44.2 `UInt64` |
| --- | --- | --- | --- |
| macOS ARM64 | 3.13 | Passed from installed wheels | Passed from installed wheels |
| macOS x86_64, Linux x86_64/ARM64, Windows x86_64 | 3.13 | Configured in wheel CI | Configured in wheel CI |

### External Python batches

Build the example from the checkout and install the resulting wheel
alongside DataMorph.

```bash
uv build --wheel --out-dir dist/plugin-example tests/fixtures/batch_plugin
uv pip install dist/plugin-example/datamorph_batch_example-0.1.0-py3-none-any.whl
```

In `increment.json`, change the plugin ID to
`reference.python_batch.increment` and add the following top-level setting.

```json
"execution": {"allow_python_batch": true, "python_batch_size": 16384}
```

The host must also allow the installed entry point before importing it.

```python
from pathlib import Path

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

config = PipelineConfig.model_validate_json(Path("increment.json").read_text())
registry = PluginRegistry.with_core(
    allowed_external_ids={"reference.python_batch.increment"},
    trusted_distributions={"datamorph-batch-example": "0.1.0"},
)
report = Pipeline(config, registry=registry).compile().run()
```

The example package under `tests/fixtures/batch_plugin` implements
`apply(batch: BatchInput, params: IncrementParams) -> BatchResult`.
Declare one or more input roles, the output dtype and the ordered tuple of
`BatchIssue` definitions at registration. Each issue's optional input role
maps to the original input field and supplies its raw value when requested.

The adapter passes a role-named DataFrame and batch-local `UInt64` row IDs.
It checks the input schema, the returned ID sequence and the output dtype and
length. There must be one non-null Boolean mask of the input length per
declared issue, in declaration order. The callback returns the IDs next to
the corresponding values and masks. Returning unchanged IDs alongside
permuted values would violate the contract and cannot be detected from the
IDs alone. The engine retains the original source index for diagnostics.
Callback exceptions and contract violations raise `PluginExecutionError`.

The callback must produce the same result for a row regardless of batch
size, position, surrounding rows or other calls. It must preserve alignment
and support concurrent calls without side effects. Polars passes streaming
chunks to the adapter, which further slices them into at most
`python_batch_size` rows per callback, allowing values from 1 through 65,536.
The default cap is 16,384. Actual batch sizes can be smaller. Empty input
produces typed empty output without calling the plugin. The cap bounds
callback row counts. Overall memory also depends on row width, Polars
buffering, concurrency and the callback implementation.


## Isolated batch plugins

A host can register a batch contract with `chooong.datamorph.sandbox.isolated_plugin`.
The plugin executable runs in an isolated process and the host registers its input
roles, output dtype, parameter model and issue declarations. The worker does not
need the DataMorph Python package. A native executable can use the same protocol.
Rust expressions linked into the host Polars process require host trust.

Use `LinuxSandbox` when the host provides Bubblewrap and a delegated cgroup v2 with
the CPU, memory and PIDs controllers enabled for children. Supply the absolute host
path to Bubblewrap, the cgroup path, and a dedicated runtime directory containing
the executable and its dependencies. The runtime becomes the worker's read-only
root. Its executable path is relative to that root, written as an absolute UNIX
path such as `/usr/local/bin/python3`. Keep credentials, host mounts and source
files outside that tree. Only selected batch columns and validated parameters go
to the worker. Use a nonprivileged service account with permission to create and
stop its cgroups.

`IsolationLimits` sets per-batch wall time, CPU quota, memory, process and thread count,
scratch bytes and IPC bytes. The adapter starts the worker in separate Linux
namespaces, gives it a size-limited `/tmp` and disables external networking.
An unavailable required host capability fails the batch. One process starts per
batch, so batch size affects launch overhead. A host with another isolation
mechanism can supply its own `execute(bytes) -> bytes` transport.
[Bubblewrap options](https://github.com/containers/bubblewrap/blob/main/bwrap.xml) ·
[Linux cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html)

The worker reads UTF-8 from stdin. The first line is an object containing
`version: 1`, `plugin`, `params` and `rows`. It is followed by `rows`
NDJSON objects keyed by input role, using the [text mappings](pipelines.md#type-names-and-text-mappings).
The worker writes one JSON object to stdout with `version: 1`, `row_ids`,
`values` and `masks`. Row IDs are the zero-based sequence from the request.
The values use the declared output dtype. Each mask is an array of Boolean
values in input order, with masks in declaration order. A nonzero exit,
invalid response or timeout fails the pipeline before result publication.
