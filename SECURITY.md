# Security

Security fixes are developed on `main` before the first release. After the
first release, security fixes target the latest published minor version
until its successor is published. Older releases require an upgrade.

Email [github@chooong.com](mailto:github@chooong.com) for confidential vulnerability
reports. Include the affected commit, impact and a minimal synthetic reproducer.
Do not include credentials or personal data, or disclose exploit details in public
issues. The maintainers will coordinate triage and disclosure through that address.

Use the [issue tracker](https://github.com/chooong-group/chooong.datamorph/issues)
for non-sensitive bugs.

## Trust model

Only run or compile pipeline configurations supplied or reviewed by a trusted
operator. This includes the CLI's `validate` and `explain` commands, which
read the source schema and invoke plugin code while building the plan.
Configurations choose source, output, diagnostic and scratch paths, can enable
overwrite and raw diagnostics, and specify which configured plugins run.
Treat configuration files, keys and reference resources as host-controlled.

Install and approve external plugins only when you trust their code and
distribution. Approved entry points and in-process plugins run with the
service account's privileges. For external batch execution requiring process
isolation, use the [Linux sandbox adapter](docs/plugins.md#isolated-batch-plugins).

Run with a dedicated, least-privilege account. On Linux, restrict the paths
managed by the pipeline with [`FileSystemPolicy`](docs/pipelines.md#restricted-paths-and-scratch-files)
in Python or the [root options](docs/cli.md#host-options) in the CLI. This
policy covers pipeline sources, destinations, manifests and explicit scratch
directories. Use OS-level isolation to constrain the process and its plugins.
Use [resource budgets](docs/pipelines.md#resource-budgets) for data sources
that may contain malformed or oversized records.
