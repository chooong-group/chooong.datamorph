# DataMorph

Transform local CSV, NDJSON and Parquet files in Python. A pipeline reads an
input file, runs your chosen plugins in order and writes the result in the
format you select.
{ .datamorph-lead }

[Run a pipeline](quickstart.md){ .md-button .md-button--primary }
[Install DataMorph](installation.md){ .md-button }
[Browse the plugin catalog](plugin-catalog.md){ .md-button }

## Find a workflow

| Task | Guide |
| --- | --- |
| Install the base package or an integration wheel | [Installation](installation.md) |
| Read a CSV, convert a value and inspect the output | [Quickstart](quickstart.md) |
| Configure a step or activate a separately installed plugin | [Use plugins](using-plugins.md) |
| Reorder text columns and insert a fixed separator, prefix or suffix | [Combine text columns](pipelines.md#combine-text-columns) |
| Convert between CSV, NDJSON and Parquet | [File formats](pipelines.md#csv-and-ndjson-example) |
| Retain valid rows and write separate diagnostics | [Reject individual rows](pipelines.md#reject-individual-rows) |
| Apply standard arithmetic, contact, country, units, duplicate or privacy rules | [Standard plugins](standard-plugins.md) |
| Validate currency scale or match a historical FX rate | [Finance plugins](finance-plugins.md) |
| Validate VAT, reproject coordinates or extract XML orders | [Tax, Geo and Industry](specialized-plugins.md) |
| Move extracted spreadsheet rows from DataSift into a pipeline | [DataSift exports](pipelines.md#datasift-exports) |

## How a run works

`PipelineConfig` describes the source, ordered steps, sink and error handling.
`Pipeline.compile()` checks the configuration against the source schema and
a plugin registry. `ExecutionPlan.run()` writes the result and returns a
report with accepted and rejected row counts and output paths.
[Python API](python-api.md)

The base wheel includes the bundled plugins. Install optional integration
wheels alongside it and approve the IDs you want your application to run.
[Install and activate integrations](using-plugins.md#use-an-integration-plugin)
