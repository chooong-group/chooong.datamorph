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


## AI providers

Treat provider registrations, endpoints, allowed fields, instructions and
output schemas as operator configuration. Pipeline records supply user data
only. The native file binding projects its single approved column before
dispatch. Use `FieldDisclosureProvider` as the outer wrapper for other callers,
before cache, recording and transport. Declared sensitive fields can be
redacted in full. Optional text masking recognizes common email addresses,
international phone numbers and bearer values. Use explicit data classification
for other sensitive values. The mask is a heuristic.

Providers put instructions and output schemas in their own message role.
The model sees record JSON as user data. The gate checks schema, write access
and host business rules before applying values. Native providers default to
JSON output, and the optional result-tool mode only decodes its fixed result
object. Neither provider executes generated content.

Rust HTTP providers disable redirects, environment proxies, transport retries
and decompression. Public HTTPS resolution checks the actual addresses supplied
to the connector. To reach a private service, bind an exact HTTPS address with
`EndpointOptions::pin_peer`. The original hostname remains subject to normal
certificate verification. Optional private CA bundles and client identities
are scoped to that endpoint. Literal loopback HTTP is supported for local
calls without credentials. Also apply egress policy at the deployment boundary.
The native CLI loads authenticated providers only with the
`ai-provider-http` feature and a separate trusted host file. Restrict write
access to that file and to the process environment. A registration names
one credential variable and binds it to the configured HTTPS destination.
Use separate, narrowly scoped credentials for each destination. Treat
CA overrides and address pins as deployment policy. The pipeline and model
output cannot select a destination or credential variable. Validation and
explain do not resolve credentials or contact the provider.

The standalone sidecar requires a bearer token, explicit input fields and an
approved output schema on its TLS listener. Its optional client CA requires a
client certificate in addition to the bearer token.

Create a separate registry, cache, checkpoint directory and audit sink for
each authenticated tenant. The host resolves the tenant before building or
selecting the binding. The wire protocol contains no tenant selector. Use
`AuditedProvider` with a host-owned append sink to retain only operation,
correlation, counts and outcome codes. An event with no terminal result
requires reconciliation. Transport errors and sidecar traces omit credentials,
model messages and raw provider exceptions.

Set cache TTL and size limits. Schedule `purge_expired` if an idle cache has
to release expired entries promptly. If you retain checkpoints, set a fixed
resume deadline per run and persist that deadline in the host's run metadata.
After the expiry, close all workers using the store and delete the entire
retired run directory under the host's retention policy. Keep the retired run
identity unavailable for reuse. Removing individual claims from a resumable
run can cause duplicate provider calls. The host is responsible for expiring
exports, audit records, diagnostic artifacts and backups.
