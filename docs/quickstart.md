# Run a pipeline

This example reads a CSV, trims and converts the `quantity` column, writes
valid records to NDJSON and records the rejected row in a second NDJSON file.
It uses built-in plugins included in DataMorph. [Installation](installation.md)

Save the script as `example.py`. In an application environment run
`python example.py`. From the repository's `.venv`, run
`uv run --frozen --no-sync python example.py`.

```python
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from chooong.datamorph import Pipeline, PipelineConfig

with TemporaryDirectory() as directory:
    work = Path(directory)
    source = work / "input.csv"
    target = work / "result.ndjson"
    diagnostics = work / "errors.ndjson"
    source.write_text("id,quantity\n001, 42 \n002,bad\n003,7\n", encoding="utf-8")

    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {
                "format": "csv",
                "path": source,
                "schema": [
                    {"name": "id", "dtype": "String"},
                    {"name": "quantity", "dtype": "String"},
                ],
            },
            "steps": [
                {
                    "id": "trim_quantity",
                    "plugin": "core.text.strip",
                    "inputs": {"value": "quantity"},
                    "output": "quantity",
                },
                {
                    "id": "parse_quantity",
                    "plugin": "core.cast",
                    "inputs": {"value": "quantity"},
                    "output": "quantity",
                    "params": {"dtype": "Int64"},
                },
            ],
            "sink": {"format": "ndjson", "path": target},
            "error_handling": {
                "action": "reject_row",
                "sink": {"format": "ndjson", "path": diagnostics},
            },
        }
    )
    report = Pipeline(config).compile().run()
    print(report.output_file.read_text(encoding="utf-8"), end="")
    assert report.error_file is not None
    error = json.loads(report.error_file.read_text(encoding="utf-8"))
    print("Rejected row:", error["record_index"], error["code"])
```

Expected output

```text
{"id":"001","quantity":42}
{"id":"003","quantity":7}
Rejected row: 1 CAST_INVALID
```

## What the configuration does

| Field | Role in this example |
| --- | --- |
| `source` | Selects the CSV reader and declares the input columns in file order. `id` and `quantity` are read as `String`. |
| `steps` | Runs `core.text.strip` first, then `core.cast`. Both steps use the `value` role bound to `quantity`. Writing to the same column makes the previous result available to the next step. |
| `sink` | Writes the remaining rows as NDJSON, one JSON object per line. `id` retains its leading zeroes. |
| `error_handling` | Rejects just the row where the cast fails. The separate diagnostics contain `record_index`, `step_id`, `plugin`, `code`, `message`, `field` and `raw_value`. |

`compile()` checks the configuration, resolves plugins and validates the
schema. `run()` reads and processes the data and returns an `ExecutionReport`.
Use `plan.explain()` before `run()` to inspect the compiled plan. The sample
uses temporary files so you can run it repeatedly. In an application, set
`source.path` and `sink.path` to your own files.

## Load configuration from JSON

The same `source`, `steps`, `sink` and `error_handling` fields can live in a
UTF-8 JSON file. Instead of calling `model_validate()` on a Python mapping,
read the complete file with `PipelineConfig.model_validate_json()` and pass
that config to `Pipeline`. The [Parquet walkthrough](pipelines.md#parquet-example)
shows a complete JSON file and a Python launcher. Relative file paths are
resolved from the process working directory.

Next, learn how to [choose and activate plugins](using-plugins.md) or
[combine text columns in a specific order](pipelines.md#combine-text-columns).
