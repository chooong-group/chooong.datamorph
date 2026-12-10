# DataMorph examples

Run the examples from the repository root after `uv sync --frozen`. Each script
uses a few rows, prints its results, and removes its temporary output files
when it exits.

```bash
uv run --frozen --no-sync python examples/orders/run.py
uv run --frozen --no-sync python examples/error_handling.py
uv run --frozen --no-sync python examples/formats/run.py
uv run --frozen --no-sync python examples/datasift_export.py
uv run --frozen --no-sync python examples/custom_expression.py
```

## Try each Core plugin

```bash
uv run --frozen --no-sync python examples/core_plugins.py --list
uv run --frozen --no-sync python examples/core_plugins.py --plugin core.money.parse
uv run --frozen --no-sync python examples/core_plugins.py --all
```

Each example shows the JSON step, the input, the result, and any row diagnostics.
Add `--explain` to print the execution plan. The
[Core configuration guide](../docs/pipelines.md#regional-and-reference-operations)
lists the input types, parameters and error codes.

You can also select `reference.rust.increment` or
`reference.python_batch.increment` with `--plugin`. For the Python batch
example, install the fixture package as described below.

## Clean an order export

[orders.csv](orders/orders.csv) contains six orders. The JSON
[pipeline](orders/pipeline.json) combines Core plugins to trim and uppercase
customer names, build labels, parse quantities, fill missing quantities, and
select and rename the columns for the Parquet result. Required labels and the
inclusive quantity range `0…10` are checked along the way.

| order_id | customer_label | units (`Int64`) |
| --- | --- | ---: |
| 1001 | STRASSE / DE | 2 |
| 1002 | ADA / NL | 0 |
| 1006 | KAI / AT | 10 |

The NDJSON diagnostics show one event each for `CAST_INVALID`,
`REQUIRED_VALUE_MISSING` and `VALUE_OUT_OF_RANGE`. A diagnostic's zero-based
`record_index` points to the original CSV data row, excluding the header.
For example, the invalid quantity `12x` is on record index `2`. Raw values
are explicitly enabled for this synthetic dataset. Add `--explain` to the
command to see the compiled steps, streaming mode and planned I/O.

## Choose how invalid quantities are handled

[error_handling.py](error_handling.py) runs the same Parquet input through four
configurations.

| Configuration | What happens to `12x` |
| --- | --- |
| Strict cast with the default `abort` action | Raises `PipelineAbort` with `CAST_INVALID`. The previous result remains `[99]`, even with `overwrite: true`. |
| `reject_row` with no error sink | Keeps `[2, null]` and reports one error in memory. |
| `reject_row` with a Parquet error sink | Keeps `[2, null]` and writes an issue for record index `1`. The raw value is `null` because raw values are disabled by default. |
| Cast with `strict: false` | Keeps all three rows as `[2, null, null]`. |

## Convert invoices between file formats

[formats/run.py](formats/run.py) converts three [invoices](formats/invoices.ndjson)
from NDJSON to Parquet, then to semicolon-delimited CSV and back to NDJSON.
The script prints the Parquet schema and the intermediate CSV. The explicit
text schema preserves a `UInt128` identifier, a `Decimal(38,4)` amount and the
nanosecond instant. The text writer renders the instant in UTC. The CSV's
`MISSING` marker keeps null distinct from the empty note on invoice `2`.

## Transform a DataSift export

[datasift_export.py](datasift_export.py) reads the repository's checked-in flat
DataSift NDJSON export into Parquet. It casts `ID` to `Int64` and keeps the
comma-decimal `Amount` values as text. Use a matching explicit schema for your
own flat export. See the [format guide](../docs/pipelines.md#datasift-exports)
for the DataSift export modes and their limits.

## Add a Polars expression plugin

[custom_expression.py](custom_expression.py) registers a local plugin that checks
the per-order limit and available stock. It uses typed input roles and a
Pydantic parameter model. The first order passes. The second order is rejected
once and produces two events, `ORDER_LIMIT_EXCEEDED` and `INSUFFICIENT_STOCK`.

## Run Rust and Python batch plugins

The bundled Rust plugin requires Polars **1.44.2**, pinned by `uv.lock`. Build
and install the external Python example into the same environment first.

```bash
uv build --wheel --out-dir dist/plugin-example tests/fixtures/batch_plugin
uv pip install --no-deps dist/plugin-example/datamorph_batch_example-0.1.0-py3-none-any.whl
uv run --frozen --no-sync python examples/plugin_backends.py
```

For the 64-bit Polars index runtime, use `uv sync --frozen --extra big-index`
for the initial sync and then run the same plugin setup and example.

[plugin_backends.py](plugin_backends.py) runs both plugins on the same input.
Each increments `0` to `1`, preserves null and rejects the maximum `Int64` with
`INT64_OVERFLOW`. The host approves the installed entry point by ID and the
pipeline opts into Python batches with a maximum of two rows per callback.
Read the [batch callback](../tests/fixtures/batch_plugin/src/datamorph_batch_example/__init__.py)
and the [plugin API](../docs/plugins.md) to build your own.
