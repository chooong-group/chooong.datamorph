# Run a pipeline

[Install DataMorph](installation.md) in your application's Python environment.
The standard registry exposes the IDs in the [plugin catalog](plugin-catalog.md).
List the IDs available in your installation.

```bash
python -I -c "from chooong.datamorph.plugins import PluginRegistry; print(*PluginRegistry.with_core().plugin_ids, sep='\n')"
```

This example checks two synthetic VINs with the bundled
[`automotive.vin.validate` plugin](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/automotive/README.md#automotivevinvalidate)
and the US check-digit profile. Start from any directory outside the
DataMorph checkout and create a fresh working directory.

```bash
mkdir datamorph-demo
cd datamorph-demo
```

Save the following as `validate_vins.py`.

```python
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from chooong.datamorph import Pipeline, PipelineConfig

with TemporaryDirectory() as directory:
    work = Path(directory)
    source = work / "vehicles.csv"
    source.write_text("vehicle_vin\n1M8GDM9AXKP042788\n1M8GDM9A8KP042788\n", encoding="utf-8")
    config = PipelineConfig.model_validate({
        "schema_version": 1,
        "source": {
            "format": "csv",
            "path": source,
            "schema": [{"name": "vehicle_vin", "dtype": "String"}],
        },
        "steps": [
            {
                "id": "check_vin",
                "plugin": "automotive.vin.validate",
                "inputs": {"vin": "vehicle_vin"},
                "output": "checked_vin",
                "params": {"profile": "us"},
            },
        ],
        "sink": {"format": "ndjson", "path": work / "checked.ndjson"},
        "error_handling": {
            "action": "reject_row",
            "sink": {"format": "ndjson", "path": work / "errors.ndjson"},
        },
    })
    report = Pipeline(config).compile().run()
    print(f"Input: {report.input_rows}, written: {report.output_rows}, rejected: {report.rejected_rows}")
    print(f"Events: {report.error_count}, by code: {json.dumps(dict(report.error_counts_by_code))}")

    for line in report.output_file.read_text(encoding="utf-8").splitlines():
        print("Checked VIN matches input:", json.loads(line)["checked_vin"] == "1M8GDM9AXKP042788")

    assert report.error_file is not None
    for line in report.error_file.read_text(encoding="utf-8").splitlines():
        event = json.loads(line)
        print(f"Record {event['record_index']}: {event['code']} ({event['field']})")
```

Run it with the Python interpreter in the environment where you installed
DataMorph.

```bash
python -I validate_vins.py
```

Expected output

```text
Input: 2, written: 1, rejected: 1
Events: 1, by code: {"VIN_CHECKSUM_INVALID": 1}
Checked VIN matches input: True
Record 1: VIN_CHECKSUM_INVALID (vehicle_vin)
```

The `vin` input role refers to the source column `vehicle_vin`.
`compile()` resolves the plugin and checks the configuration and schemas.
`run()` writes the result and diagnostic files. You can call
`plan.explain()` on the compiled plan before running it.

Record indices start at zero and exclude the CSV header, so `1`
identifies the second input record. Here it generated one event. Some
plugins report several events for a single rejected row. The `reject_row`
action keeps the remaining rows. The configured `error_handling.sink`
writes the events to a separate file. See the [report fields](python-api.md#execution-report)
and [diagnostic schema](pipelines.md#diagnostic-schema-v1).

The script removes its temporary files when it exits. In an application,
set `source.path`, `sink.path` and any diagnostic destination to your own
paths. For configuration stored as JSON, load it with
`PipelineConfig.from_json(...)`. The [Parquet walkthrough](pipelines.md#parquet-example)
shows a complete JSON config and launcher.

Next, [configure other plugins](using-plugins.md) or
[download a standalone example](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/README.md).

## Run from the CLI

Save these files in the same working directory.

`vehicles.csv`

```csv
vehicle_vin
1M8GDM9AXKP042788
1M8GDM9A8KP042788
```

`pipeline.json`

```json
{
  "schema_version": 1,
  "source": {
    "format": "csv",
    "path": "vehicles.csv",
    "schema": [{"name": "vehicle_vin", "dtype": "String"}]
  },
  "steps": [
    {
      "id": "check_vin",
      "plugin": "automotive.vin.validate",
      "inputs": {"vin": "vehicle_vin"},
      "output": "checked_vin",
      "params": {"profile": "us"}
    }
  ],
  "sink": {"format": "ndjson", "path": "checked.ndjson"},
  "error_handling": {
    "action": "reject_row",
    "sink": {"format": "ndjson", "path": "errors.ndjson"}
  }
}
```

```bash
datamorph validate pipeline.json
datamorph run pipeline.json
```

`checked.ndjson` contains one row. `errors.ndjson` contains one
`VIN_CHECKSUM_INVALID` event at record index `1`. The output files
must be absent before you run the example again.
