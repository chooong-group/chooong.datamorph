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
files up to 8 MiB. It uses the same [publication and recovery guarantees](pipelines.md#target-publication)
as Python.

## Host options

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
