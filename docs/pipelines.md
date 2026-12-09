# Local Parquet pipelines

Create an example input and save the following configuration as `pipeline.json`.

```python
import polars as pl

pl.DataFrame(
    {"id": [3, 1, 2], "menge": [" 42 ", " -7 ", None]}
).write_parquet("input.parquet")
```

```json
{
  "schema_version": 1,
  "source": {"format": "parquet", "path": "input.parquet"},
  "steps": [
    {"id": "trim", "plugin": "core.text.strip",
     "inputs": {"value": "menge"}, "output": "menge"},
    {"id": "parse", "plugin": "core.cast",
     "inputs": {"value": "menge"}, "output": "menge",
     "params": {"dtype": "Int64", "strict": true}}
  ],
  "sink": {"format": "parquet", "path": "output.parquet", "overwrite": false}
}
```

```python
from pathlib import Path

from chooong.datamorph import Pipeline, PipelineConfig

config = PipelineConfig.model_validate_json(
    Path("pipeline.json").read_text(encoding="utf-8")
)
plan = Pipeline(config).compile()
print(plan.explain())
report = plan.run()

assert report.input_rows == report.output_rows == 3
assert report.rejected_rows == report.error_count == 0
assert not report.error_counts_by_code
assert report.output_file == Path("output.parquet").resolve()
assert report.error_file is None
```

The output has `id=[3, 1, 2]` and `menge=[42, -7, null]` with `menge`
typed as `Int64`. A step replaces an existing output column in place or
appends a new one. Row order and other columns are preserved.

| Plugin | Input | Output | Parameters and null behavior |
| --- | --- | --- | --- |
| `core.text.strip` | `String` | `String` | Removes leading and trailing whitespace. Interior whitespace and nulls are preserved. Whitespace-only strings become empty strings. |
| `core.cast` | `String` | `Int64` | Requires `dtype: "Int64"`. With `strict: true` (default), an empty, unreadable or out-of-range non-null value aborts. With `strict: false`, these values become null. Input nulls are valid in both modes. |

Steps run in configuration order and have unique IDs. `compile()` reads the
Parquet schema and validates each step against the schema at that point.
`compile()` and `explain()` leave the filesystem untouched. Reuse an
`ExecutionPlan` while the source stays unchanged. After replacing or modifying
the input, compile a new plan because Polars caches its metadata.

The default error action is the same as `"error_handling": {"action": "abort"}`.
If a strict cast fails, `run()` raises `PipelineAbort` with attributes
`code` (`CAST_INVALID`), `step_id`, `plugin_id`, and `field`. File,
schema and plugin failures surface as technical exceptions. The staged file is
removed on failure, and an existing destination remains intact.

The destination directory must exist. Publication uses an atomic hard link
when `overwrite` is false and an atomic replacement when it is true. The
default is false. Concurrent runs targeting a free name in that mode have one
winner, and the other runs raise `FileExistsError`. Each run checks the name
before staging and raises the same error for an occupied path, including a
dangling symbolic link. The source and destination must designate different
files, including through symbolic and hard links. Relative paths are resolved
from the working directory at compilation.

The default registry contains the two built-in expressions. To use Core
expressions alongside approved extensions, build a registry with
`PluginRegistry.with_core(allowed_external_ids={"example.quantity"})` and pass
it to `Pipeline(config, registry=registry)`. An explicitly supplied registry
defines the whole plugin set. The engine executes row-preserving, streamable
Polars expressions. See the [plugin API](plugins.md) for entry point discovery
and issue mask behavior.

## Row counts and large inputs

The native Parquet sink counts the rows it writes. Issue masks form a native
validation key in the same streaming query. The sink opens an output file
only for valid rows and aborts when it encounters a failing key. An unresolved
`null` mask raises `PluginExecutionError` with the step, plugin and rule code.
Within a row, this takes priority over a rule that returns `true`. Validation
and counting use the same scan as writing.

Enable the `big-index` extra for files above the default Polars limit of
2³²−1 rows. This selects the 64-bit index and writer counters before the
scan. The 32-bit reader rejects files beyond its index range.

```bash
uv sync --frozen --extra big-index
uv run --frozen --no-sync python -c "import polars; assert polars.get_index_type() == polars.UInt64"
```

See the [performance and qualification record](benchmarks.md) for the measured
limits, run settings and reproducible commands.
