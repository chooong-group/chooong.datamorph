# Command line

The wheel installs `datamorph`. It can also be run with
`python -m chooong.datamorph`. Run it from the directory against which
relative paths in the pipeline should resolve.

```bash
datamorph validate pipeline.json
datamorph explain pipeline.json
datamorph run pipeline.json
```

| Command | Result |
| --- | --- |
| `run CONFIG` | Runs the pipeline and reports row counts, diagnostic counts and artifact paths. A completed run can contain rejected rows. |
| `validate CONFIG` | Compiles the pipeline, checks schemas and returns the output schema. |
| `explain CONFIG` | Returns the execution plan. The plan can contain filenames and configured expression literals. |
| `plugins list` | Lists registered plugin IDs. |
| `plugins inspect ID` | Returns the plugin's parameter JSON Schema, input types, capabilities and approved distribution when applicable. |
| `schema` | Prints the versioned pipeline configuration JSON Schema. |
| `cleanup PARENT --min-age-seconds 86400` | Removes owned, inactive workspaces in one parent directory on POSIX. |
| `recover MANIFEST` | Verifies the committed generation's checksums and prints its manifest on POSIX. |
| `version` | Prints the installed distribution version. |

`validate` and `explain` inspect the source schema without running a sink.
Use `run` to validate the records. The CLI accepts local JSON configuration
files up to 8 MiB. The wheel's CLI and the standalone runner use the same
Rust file engine. Existing version 1 configuration files work with either
entry point. See [publication and recovery](pipelines.md#target-publication).

## Native CLI

Build the standalone runner from a checkout with the pinned Rust toolchain.

```bash
cargo build --manifest-path datamorph-core/Cargo.toml --release --locked --no-default-features --bin datamorph-native
```

The binary is in `datamorph-core/target/release/` and is named
`datamorph-native.exe` on Windows.

`datamorph-native plugins list` returns the sorted IDs available to a native
pipeline. The default list contains the bundled native plugins. Supply
`--pseudonymization-key-file PATH` for `privacy.pseudonymize` and
`--edifact-archive PATH` for the two plugins that use the UNECE D.96A directory.
Use the same options when you run a pipeline with those plugins. Use
`plugins inspect ID` to inspect an active plugin. The native catalog reports
`rust` as its backend.

To load an installed Python plugin, set `DATAMORPH_PYTHON` to the absolute path
of a Python interpreter with the DataMorph wheel and the plugin installed.
On Windows, use the path to `python.exe`. Invoke `datamorph-native` with both
`--allow-plugin ID` and `--trust-distribution NAME==VERSION`. These options work
with `run`, `validate`, `explain`, `plugins list` and `plugins inspect`.
The installed Python package checks entry-point IDs, exact distribution
versions and `execution.allow_python_batch` for batch plugins. Pipelines
using bundled plugins and approved row-preserving, streamable Python
expressions or batch plugins run through the Rust file plan.
Commands without `--allow-plugin` start no Python process.

For offline AI file steps, add `--features ai-gate` to the native build
and pass `--ai-config PATH` to `run`, `validate` or `explain`. The
separate versioned host file binds each step ID to a provider, its approved
columns, result schema and limits. Use `String` for `ai.text`. For
`ai.column`, choose `Boolean`, `Int64`, `UInt64`, `NullableString`
or `Json`. `Json` writes validated JSON as text in a String column.
The native CLI loads mock providers and checks the declared result
schema at runtime. Use `--ai-config` with native steps only.
[Offline AI example](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/README.md#run-offline-ai-steps).
See [AI Gate](ai-gate.md) for build features and Rust host integration.

Each host step takes either `operation` plus `output_schema`, or a
`profile`. A parameterized profile is an object keyed by operation,
for example `{"classify":{"labels":["lighting","tools"]}}`. The two
parameter-free profiles are `"validate"` and `"detect_anomaly"`. A
`repair` profile writes its proposal to a new column at that step.
Set `mask_input_pii: true` on a host step binding to mask recognized
email addresses, international phone numbers and bearer values from its
approved input column before sending it to the provider.

Set `log_versions` on a host step binding to emit a structured JSON event
on stderr for each completed gate attempt. For example, use
`{"model":"fixture-v1","prompt":"classify-v2","schema":"category-v1"}`.
Use short ASCII identifiers made of letters, digits, dots, hyphens and
underscores. The command keeps its normal report on stdout. Logs use
counts, elapsed time and stable batch errors and omit record contents.
[All 12 standard operations](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/README.md#run-all-standard-ai-operations).

`datamorph-native schema` exports the v1 configuration JSON Schema.
`run` reports row counts and the paths it published. Failures are JSON on
stderr. On POSIX, `recover` verifies a committed generation and `cleanup`
removes expired workspaces owned by the current account.

When changing a v1 schema, refresh the embedded CLI export with
`python scripts/export_cli_contract.py D96A.zip datamorph-core/data/cli-v1.json`
using a current installation from the checkout.

### Authenticated AI providers

Build the native CLI with `--features ai-provider-http` to register
authenticated HTTPS providers in the trusted host file. The feature
includes the offline AI gate. Add `http_providers` alongside `registry`
and `steps`. An HTTP provider ID must be unique across both registries.
For example, this entry can be referenced by a step with
`"provider":"catalog"` and operation `classify`.

```json
{
  "id": "catalog",
  "backend": {"open_ai": {}},
  "model": "YOUR_SCHEMA_CAPABLE_MODEL",
  "operation": "classify",
  "instructions": "Classify each listing using the approved catalog categories.",
  "max_output_tokens": 64,
  "credential_env": "DATAMORPH_AI_CATALOG_KEY"
}
```

The `open_ai` backend uses the adapter's fixed OpenAI endpoint. To use
vLLM, set `"backend":{"vllm":{"origin":"https://your-provider.example"}}`
with your approved HTTPS origin. It accepts an optional `private_ca_pem`
containing public CA certificates and a `pinned_peer` IP address for an
approved private service. Both are scoped to that registration.

Provision the named `DATAMORPH_AI_*` environment variable in the CLI
process. The host file stores only its name. `validate` and `explain`
compile the bindings offline. `run` resolves the credential before an
outbound request. A missing or malformed credential produces
`AI_SECURITY_VIOLATION` and the row follows the configured error policy.
The adapter sends the configured output-token limit and the gate
enforces the step's byte limits, deadline and result schema. [Provider trust model](https://github.com/chooong-group/chooong.datamorph/blob/main/SECURITY.md#ai-providers).

## Mapping assistant

Build the native CLI with `--features ai-gate`. Run the mapping commands
from the same working directory as the final pipeline. The [mapping
example](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/README.md#draft-and-approve-a-mapping)
includes a project, source rows, a mock provider and expected output.

| Command after `datamorph-native mapping` | Result |
| --- | --- |
| `suggest PROJECT [--provider REGISTRY ID]` | Returns a draft, findings and unused source fields. An explicitly configured provider sees schema metadata only. |
| `validate DRAFT` | Compiles the native configuration and reports the output schema, required plugins and executed synthetic checks. |
| `dry-run DRAFT` | Runs the native plan in a private temporary directory and returns counts. This run is limited to 120 seconds and 256 MiB of serialized output. |
| `diff BEFORE AFTER` | Reports source and sink changes, target order and changed field assignments or definitions. |
| `approve DRAFT STORE` | Validates and dry-runs the draft, then saves the approved native configuration in an existing operator-controlled directory and returns its revision ID. |
| `export STORE REVISION` | Verifies the revision checksum and prints the native configuration. |
| `rollback STORE CURRENT PREVIOUS` | Verifies both revisions and prints the selected previous configuration. Redirect it to a new file to use it. |

The project JSON has `version: "1"`, native `source` and `sink` objects,
and an ordered `target` list. Each target has a `name`, a native
[cast type](pipelines.md#casting-columns) in `dtype`, and optional
`aliases`, `required` and `format`. CSV and NDJSON use their configured
schema. Parquet uses the file schema. The assistant checks an exact name
first, then normalized names and configured aliases. The optional
`map` provider suggests names for unmatched fields. The native CLI can use
an offline mock registry. A Rust host can supply a registered provider.

A draft contains `project`, the observed `source_schema`, and the list
of `assignments` with `target` and `source` names. Review findings and
edit assignments before approval. Each target requires a source column.
One source can feed several targets. Ambiguous assignments, unsupported conversions, changes to the
source schema and invalid values block approval. Conversions use strict
native casts, with explicit patterns for parsing dates and timestamps
from text or formatting a date to text. Required fields reject nulls.
Unmapped source columns are omitted from the output. Projects support up
to 256 fields per schema.

An approved revision is a standard pipeline JSON file named by its
SHA-256 checksum. Repeated approval of identical bytes returns the same
revision. The store is append-only through the assistant. Directory
permissions control who can approve. Select the revision explicitly when
exporting or rolling back. The exported configuration runs with
`datamorph-native run` from the same directory with any standard build.
Runtime input checks still apply to the current source rows.

## Host options

- On Linux, restrict pipeline paths with `--source-root DIR`,
  `--output-root DIR` and `--scratch-root DIR` on `run`, `validate` or
  `explain`. Supply all three options to enable the policy. Repeat an option
  to allow several roots for that category. Roots must be existing absolute
  directories controlled by the service account or root. The output roots
  also cover diagnostic sinks and publication manifests. Without an explicit
  `execution.scratch_directory`, intermediate work stays beside the output.
  See the [filesystem policy](pipelines.md#restricted-paths-and-scratch-files)
  and the [trust model](https://github.com/chooong-group/chooong.datamorph/blob/main/SECURITY.md#trust-model).
- Use `--diagnostic-key-file PATH` on pipeline commands for diagnostic HMAC.
  Use `--pseudonymization-key-file PATH` for the `privacy.pseudonymize` plugin.
  The files contain 32–4,096 raw bytes, with no newline stripping. Restrict
  their access to the operating account.
- An external entry point requires both `--allow-plugin ID` and
  `--trust-distribution NAME==VERSION`. Approved entry points execute as
  trusted code. Use the [Python sandbox adapter](plugins.md#isolated-batch-plugins)
  when the plugin needs process isolation.
- Use `--edifact-archive PATH` to enable generic EDIFACT extraction and
  transformation. The default `--edifact-version` is `96A`. Provision the
  original verified archive on the host. For custom EDIFACT business
  profiles, pass the profile to the registry in Python.

Registry options also apply to `plugins list` and `plugins inspect`.

For scheduled runs, use a dedicated working directory and service account.
Keep configuration and keys in their own files. Give the service account
access to the input plus the result, diagnostic and scratch directories it
needs. Use a generation manifest when consumers need one commit point for
the result and diagnostics. Configure retention for completed runs in the
hosting environment. [Publication and resource budgets](pipelines.md#target-publication)

## Output and exit codes

Successful commands write one JSON object to stdout. Failed commands
write `{"error": {...}}` to stderr. The error object has a stable `code`
and includes available operation, record, field, step and artifact context.
For configuration errors, `config_path` can identify the first failing
location as an array of keys and zero-based indexes, for example
`["steps", 0, "params", "dtype"]`. An empty array refers to the document
root and `null` means no location is available. `step_id` and `plugin_id`
identify the affected step where available. The error omits record and
parameter values.
`--help` prints command syntax.

| Status | Meaning |
| --- | --- |
| 0 | Completed, including runs configured to reject individual rows |
| 1 | Operation failed, for example a source read or resource limit |
| 2 | Invalid arguments, invalid configuration, or failed plan validation |
| 3 | A pipeline validation rule aborted the run |
| 4 | Publication or generation recovery failed |
| 130 | Interrupted with Ctrl-C |
| 143 | Interrupted by SIGTERM |

Use the error code and context to handle individual cases.
[Python error categories](python-api.md#errors)
