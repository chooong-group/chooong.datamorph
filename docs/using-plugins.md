# Use plugins

A pipeline runs plugin steps in the order they appear in `steps`.
Find the public ID in the [plugin catalog](plugin-catalog.md), or list the
registered IDs using `PluginRegistry.with_core().plugin_ids`. For a full
run from an installed wheel, follow the [quickstart](quickstart.md).

## Configure a step

| Field | Meaning |
| --- | --- |
| `id` | Unique name within the pipeline. Diagnostics identify the step by this name. |
| `plugin` | Exact public ID registered for the run, such as `automotive.vin.validate`. |
| `inputs` | Maps plugin roles to available columns. For example, `{"vin": "vehicle_vin"}` supplies the plugin's `vin` role from the `vehicle_vin` column. |
| `output` | Names the result column. You can create a column or replace an existing one. |
| `params` | Plugin-specific options, such as a validation profile or a reference snapshot. Omit for plugins with no required parameters. |

An expression step binds to the schema at that point. Later steps see
earlier output columns. Plugins such as `core.text.concat` read their column
list from `params`. Projection and deduplication steps take column names
through `params` and omit top-level `inputs` and `output`.
See [plugin contracts](plugins.md) and [concat examples](pipelines.md#combine-text-columns).

`execution` and `error_handling` are pipeline settings.
Use `execution` for backend opt-in and resource controls.
Use `error_handling` to choose between aborting and rejecting rows and
to configure the optional diagnostics file.
[Execution budgets](pipelines.md#resource-budgets) · [Row diagnostics](pipelines.md#reject-individual-rows)

## Use an integration plugin

`Pipeline(config)` uses the standard registry, which already contains the
official integrations as part of the DataMorph wheel. Selecting one takes
its ID and step configuration. `allowed_external_ids` and
`trusted_distributions` are for installed third-party entry points.
Follow the [VIN quickstart](quickstart.md) for a complete integration run.

The bundled `privacy.pseudonymize` plugin requires a host key at registry
creation and Python batch opt-in. See the [privacy reference](standard-plugins.md#privacy).

## Enable Python batch execution

For a plugin with the Python batch backend, set
`execution.allow_python_batch` to `true` in the pipeline configuration.
Optional `python_batch_size` is 1–65,536, default 16,384. Callbacks run in
bounded row batches. The [catalog](plugin-catalog.md) shows how to inspect
the backend, and the [batch API](plugins.md#external-python-batches)
describes the contract.

```json
{"execution": {"allow_python_batch": true, "python_batch_size": 1024}}
```

## Load a third-party plugin

The host installs the plugin's distribution and explicitly approves both
the entry-point ID in `allowed_external_ids` and its distribution's exact
version in `trusted_distributions`. Pass the resulting registry to
`Pipeline(config, registry=registry)`. Approve only trusted code. Loading an entry point imports it into the
host Python process.
[Installed entry points and trust](plugins.md#installed-plugins)

## Diagnose a plugin that does not run

| Symptom | Check |
| --- | --- |
| `unknown plugin` during compilation | Check the exact ID in `registry.plugin_ids`. For a third-party plugin, check the installed distribution and the host approvals. |
| Python batch disabled | Enable `execution.allow_python_batch` for the pipeline that uses the backend. |
| Missing role, column or wrong dtype | Compare the step to its plugin contract, including columns produced or renamed by earlier steps. For CSV and NDJSON, check the declared source schema. |
| Row-specific problem such as `VIN_CHECKSUM_INVALID` | Inspect the [report counters or diagnostics file](pipelines.md#reject-individual-rows). The default action raises `PipelineAbort` when a plugin rule matches. |
