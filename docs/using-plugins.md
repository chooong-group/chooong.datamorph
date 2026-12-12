# Use plugins

A pipeline runs plugin steps in the order they appear in `steps`. Use the
[plugin catalog](plugin-catalog.md) to find a plugin ID, its package and an
example. The [quickstart](quickstart.md) shows a full run with built-in plugins.

## Configure a step

| Field | Meaning |
| --- | --- |
| `id` | A unique name within the pipeline. Diagnostics use it to identify the step. |
| `plugin` | The exact plugin ID registered for this run, such as `core.text.strip`. |
| `inputs` | Maps each required input role to a column name, such as `{"value": "quantity"}`. The plugin defines the role names and accepted types. |
| `output` | Names the result column. You can create a column or replace a named column. |
| `params` | Plugin-specific options, such as a rounding mode, a column list or an inline reference snapshot. |

An expression step binds the columns available at that point in the pipeline.
Later steps see changes made by earlier steps. Plugins such as `core.text.concat`
read their column list from `params`. Projection and deduplication steps take
column names through `params` and omit top-level `inputs` and `output`.
See the [plugin contracts](plugins.md) and [concat examples](pipelines.md#combine-text-columns).

## Built-in plugins

`Pipeline(config)` uses the bundled registry. Inspect the IDs from the
current installation with the public registry API.

```python
from chooong.datamorph.plugins import PluginRegistry

registry = PluginRegistry.with_core()
print("core.text.strip" in registry.plugin_ids)
```

Expected output

```text
True
```

`privacy.pseudonymize` ships in the base wheel and becomes available when the
host supplies its own key. It also requires Python batch opt-in. The
[privacy reference](standard-plugins.md#privacy) describes the key and scope.

## Use an integration plugin

Build and install its separate wheel, approve the ID in application code,
and use that ID in the step. For this example, run the following commands
from the checkout after the [base installation](installation.md#install-from-a-checkout).

```bash
uv build --wheel --out-dir dist/plugins integrations/banking-commerce
uv pip install --find-links dist/plugins chooong.datamorph-domains==0.1.0
```

Save the example as `gtin_example.py` and run
`uv run --frozen --no-sync python gtin_example.py`.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

plugin_id = "commerce.gtin.normalize"
registry = PluginRegistry.with_core(allowed_external_ids={plugin_id}, trusted_distributions={"chooong.datamorph-domains": "0.1.0"})

with TemporaryDirectory() as directory:
    work = Path(directory)
    source = work / "products.csv"
    target = work / "products.ndjson"
    source.write_text("gtin\n036000291452\n036000291453\n", encoding="utf-8")

    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {
                "format": "csv",
                "path": source,
                "schema": [{"name": "gtin", "dtype": "String"}],
            },
            "steps": [
                {
                    "id": "normalize_gtin",
                    "plugin": plugin_id,
                    "inputs": {"value": "gtin"},
                    "output": "gtin14",
                }
            ],
            "sink": {"format": "ndjson", "path": target},
            "error_handling": {"action": "reject_row"},
        }
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(report.output_file.read_text(encoding="utf-8"), end="")
    print("Rejected rows:", report.rejected_rows)
```

Expected output

```text
{"gtin":"036000291452","gtin14":"00036000291452"}
Rejected rows: 1
```

The input `gtin` is a String, so it retains the leading zero. The plugin
writes a 14-digit result to `gtin14`. DataMorph rejects the second row in this
configuration and counts it in `report.rejected_rows`. Add an
`error_handling.sink` when you also need a diagnostics file.

## Enable Python batch execution

Plugins with the Python batch backend require the execution flag in the
pipeline configuration. For an external batch plugin, the wheel must also
be installed and the host must approve its ID. Python batch callbacks process
bounded row batches. The [catalog](plugin-catalog.md) marks the affected
plugins, and the [batch API](plugins.md#external-python-batches) describes
batch-size configuration and contracts.

```json
{"execution": {"allow_python_batch": true, "python_batch_size": 1024}}
```

## Diagnose a plugin that does not run

| Symptom | Check |
| --- | --- |
| `unknown plugin` during compilation | Check the exact ID in `registry.plugin_ids`. For an integration, confirm that you installed the wheel into the Python environment running the pipeline, approved the ID, and passed that registry to `Pipeline`. |
| Installed ID missing from the registry | Inspect `importlib.metadata.entry_points(group="chooong.datamorph.plugins")` in that environment. An installed entry point describes what can be approved. The registry snapshot describes what is approved for the run. |
| Python batch disabled | Enable `execution.allow_python_batch` for the pipeline that uses the backend. |
| Missing role, column or wrong dtype | Compare the step to its plugin contract, including columns produced or renamed by earlier steps. For CSV and NDJSON, check the declared source schema. |
| Row-specific problem such as `GTIN_CHECKSUM_INVALID` | Inspect `report.error_counts_by_code` or the [configured diagnostic sink](pipelines.md#reject-individual-rows). The default `abort` action raises `PipelineAbort` at a rule failure. |

Only approve packages whose code you trust. Loading an entry point imports
the package into the host Python process. To implement a new plugin or to
register a plugin instance in Python, see the [plugin authoring API](plugins.md).
