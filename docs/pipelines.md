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
| `core.cast` | `String` | `Int64` | Requires `dtype: "Int64"`. With `strict: true` (default), empty, unreadable and out-of-range non-null values trigger `CAST_INVALID` and follow the configured error action. With `strict: false`, these values become null. Input nulls are valid in both modes. |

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

The default registry contains the two built-in expressions. To use Core
expressions alongside approved extensions, build a registry with
`PluginRegistry.with_core(allowed_external_ids={"example.quantity"})` and pass
it to `Pipeline(config, registry=registry)`. An explicitly supplied registry
defines the whole plugin set. The engine executes row-preserving, streamable
Polars expressions. See the [plugin API](plugins.md) for entry point discovery
and issue mask behavior.

## Reject individual rows

Add this property to the pipeline JSON to keep valid rows and write issues
to a local file.

```json
{
  "error_handling": {
    "action": "reject_row",
    "include_raw_value": false,
    "sink": {"format": "ndjson", "path": "errors.ndjson", "overwrite": false}
  }
}
```

Each step evaluates every rule on that step's input, even if it writes over
an input column. A true mask emits one event. The engine removes each matching
row once at the end of the step and passes the remaining rows to the next step
in source order. A null mask raises `PluginExecutionError`, including on a row
where another rule returns true. Invalid files, plugin failures and write
errors abort the run. The compiler requires deterministic, row-preserving,
streamable Polars expressions in this mode.

On success, `report.input_rows == report.output_rows + report.rejected_rows`.
`error_count` counts events, and `error_counts_by_code` adds occurrences of
the same code across rules and steps. Its values sum to `error_count`. Omit
`sink` to skip diagnostic serialization with the same results and counts.
In that case `report.error_file` is `None`.

### Diagnostic schema v1

| Field | Parquet type | NDJSON value |
| --- | --- | --- |
| `record_index` | `UInt64` | Nonnegative JSON integer |
| `step_id`, `plugin`, `code`, `message` | String | JSON string |
| `field`, `raw_value` | Nullable String | JSON string or `null` |

Set `format` to `parquet` or `ndjson`. A configured sink writes one record
per event in unspecified order. The zero-based `record_index` identifies the
row in the original Parquet file across row groups, batches and previous
rejects. NDJSON is UTF-8 with one object per line. Use a decoder that preserves
64-bit integers for indices above the exact range of IEEE 754 doubles. Zero
events produce a zero-byte NDJSON file or a zero-row Parquet file with the
full schema.

`include_raw_value` defaults to false. With both a sink and explicit opt-in,
the engine reads the plugin's `raw_value` expression on the input to that step,
casts it to String and keeps its first 256 Unicode code points (at most
1,024 UTF-8 bytes before serialization). A rule without a raw expression or
with a null raw expression result produces `null`. The built-in strict cast
supplies its input value. The error file is created with mode `0600` on POSIX.

### Target publication

Destination directories must exist. Relative paths resolve from the working
directory at compilation. The source, result and error sink must designate
distinct files, including through symbolic and hard links.
When both targets are free in the same directory, `run()` probes the
filesystem's filename matching in a temporary location before staging.
`compile()` and `explain()` create no files.

Each target has its own `overwrite` setting and defaults to false. An occupied
target, including a dangling symbolic link, causes `FileExistsError` before
staging when overwrite is disabled. Publication to a free name uses an
atomic hard link. With overwrite enabled, an existing target can be replaced
atomically if its version still matches the one seen at the start of the run.
Concurrent DataMorph publishers in the same destination directory serialize
the version check and replacement with an OS-managed lock. The operating
system releases ownership when the writer exits, including after a hard kill.

The engine writes both artifacts to private files before publishing either
one, then publishes the result first. Each path is published independently.
If the error file fails to publish, `PartialPublicationError` provides
`output_file` for the published result and `error_file` for the attempted
destination. Its cause is the publication error. The engine leaves the
published result and any competing artifact in place.

## Row counts and large inputs

In `abort` mode, the native Parquet sink counts the rows it writes. Issue masks form a native
validation key in the same streaming query. The sink opens an output file
only for valid rows and aborts when it encounters a failing key. An unresolved
`null` mask raises `PluginExecutionError` with the step, plugin and rule code.
Within a row, this takes priority over a rule that returns `true`. Validation
and counting use the same scan as writing.

In `reject_row` mode, each step with rules streams its transformed columns,
original row indices and Boolean masks into a private Parquet checkpoint.
Counting, filtering and optional diagnostics read those materialized masks.
Each step is evaluated once per run. At most two adjacent checkpoints coexist,
and plans with multiple issue-producing steps also stage one Parquet fragment
per step when a diagnostic sink is configured. The final diagnostic writer
streams those fragments into one file. Plan the disk budget for these files
as well as the staged outputs and any existing destinations. The data and
diagnostic records travel through native Polars batches.

`explain()` lists the planned source scan, checkpoint writers, readers for
counting and valid rows, and any diagnostic readers, fragments and sinks.
These are logical I/O operations. Physical device I/O depends on projection,
predicate pushdown, caching and the filesystem. The benchmark reports device
measurements separately.

Enable the `big-index` extra for files above the default Polars limit of
2³²−1 rows. This selects the 64-bit index and writer counters before the
scan. The 32-bit reader rejects files beyond its index range.

```bash
uv sync --frozen --extra big-index
uv run --frozen --no-sync python -c "import polars; assert polars.get_index_type() == polars.UInt64"
```

See the [performance and qualification record](benchmarks.md) for the measured
limits, run settings and reproducible commands.
