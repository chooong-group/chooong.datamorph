# Plugin API v1

Import `Step`, `PluginRegistry`, `PluginManifest`, `PluginKind`, `PluginBackend`,
`ExpressionPlugin`, `ExpressionResult`, `PipelinePlugin`, `PipelineResult` and
`IssueRule` from `chooong.datamorph.plugins`. Both plugin wrappers pair a
Pydantic model class with a callable typed to receive that model.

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

In the Parquet engine, a mask value of `false` passes the rule. A `true`
mask raises `PipelineAbort` in the default mode. In `reject_row` mode each
true mask counts as a separate event and the row leaves the pipeline after
the step. The engine evaluates `raw_value` only for a configured error sink
with raw values enabled. It must be castable to String. See the [diagnostic
schema and raw-value limit](pipelines.md#diagnostic-schema-v1).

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
side effects and use native Polars expressions. `streamable`, `deterministic`
and `row_preserving` describe plugin behavior. Backends are `polars`, `rust` and
`python_batch`. The backend value is metadata. There is no batch adapter.
Technical build or apply failures raise `PluginExecutionError` with step and
plugin context and the original exception as their cause.

Expressions can declare exact input types in `PluginManifest.input_dtypes`
using `InputDType` from `chooong.datamorph.plugins`, for example
`(InputDType("actual", pl.Int64()),)`. The Parquet compiler checks these
constraints against the input schema of each step. It accepts row-preserving,
streamable Polars expressions and evaluates their Boolean issue masks on the
same step input as the value, including when a step replaces a column.
`reject_row` also requires the manifest to declare `deterministic=True`.
When building a schema-aware Core expression directly, pass the visible
input schema to `ResolvedExpression.build(schema)`. The engine supplies
this schema during compilation. Third-party expression builders keep their
two-argument callable signature.

The engine also runs Core select and rename through projections over named
columns. Arbitrary `PipelinePlugin` callbacks cannot run in compiled pipelines
because the manifest does not establish row identity. See the [Core
configuration examples](pipelines.md#core-transformations-and-validation).

## Installed plugins

In the extension package's `pyproject.toml`, point the entry point at the
configured plugin instance (the `quantity` object above in this example).

```toml
[project.entry-points."chooong.datamorph.plugins"]
"example.quantity" = "example_package.plugins:quantity"
```

The host approves IDs in application code and builds a snapshot at startup.

```python
from chooong.datamorph.plugins import PluginRegistry

registry = PluginRegistry(allowed_external_ids={"example.quantity"})
```

For a snapshot that also contains the Core plugins, use
`PluginRegistry.with_core(allowed_external_ids={"example.quantity"})`.
All Core IDs are reserved before loading any approved entry point. An
approved entry point that announces a Core ID causes `PluginRegistrationError`
during collision checking.

The default allowlist is empty. The registry checks approved entry point names
and explicit registrations for collisions before loading any approved entry
point. The loaded instance must match the advertised name and API version.
Only configure IDs supplied by trusted packages in a controlled environment.
Loading runs third-party Python code with host privileges. The snapshot can be
shared by concurrent readers. External plugin authors are responsible for
keeping their callables thread-safe.
