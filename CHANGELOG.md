# Changelog

## Unreleased

### Security

- Check native provider connection addresses and support endpoint-scoped TLS
  trust and client certificates. The sidecar requires approved input fields
  and an output schema for authenticated listeners.
- Mask sensitive data before AI dispatch when configured, bound JSON
  serialization and transport chunks, and provide payload-free provider audit
  events and checkpoint resume deadlines.

### Added

- Add opt-in authenticated OpenAI and vLLM registrations to the native file
  runner. A trusted host configuration selects the provider and names the
  environment variable that supplies its credential.

- Add opt-in AI gate logs, OpenTelemetry spans and Prometheus metrics for
  provider latency, tokens and cost, caching, batching, retries and quality.

- Draft, compare, dry-run and approve schema mappings with the optional native
  mapping assistant. Approved revisions export as regular pipeline JSON.

- Validate provider results offline in the standalone Rust AI contract
  using host-supplied Draft 2020-12 JSON Schemas.
- Configure mock and host-approved replay providers from versioned JSON
  in the standalone Rust AI contract.
- Resume completed provider batches using host-managed checkpoints and
  suppress redispatch while the prior outcome is unknown.
- Provide durable POSIX checkpoint storage for Rust hosts using the optional
  AI Gate feature.
- Bind an AI text step to a native Rust file plan through explicit host
  approval, with the existing result and diagnostic publication.
- Bind Boolean, Int64 and UInt64 AI output columns with explicit host types,
  and pass approved scalar input columns without converting them to text.
- Enable offline AI file steps in feature-enabled native CLI builds with
  an explicit versioned host configuration.
- Add an optional asynchronous HTTP transport for Rust provider adapters with
  connection reuse, invocation deadlines and bounded response reads.
- Let Rust hosts register a provider for OpenAI-compatible Chat Completions
  endpoints with JSON mode and local result validation.
- Add native OpenAI, Anthropic, Azure OpenAI, Ollama, vLLM and llama.cpp
  providers with host-managed credentials, structured result modes and
  token reporting.
- Add a separately installable Pydantic AI sidecar and Rust HTTP binding
  for protocol v1, with structured validation, bounded batches and deadlines.
- Add profiles for all 12 standard AI operations, with approved labels,
  routes and match IDs, and offline CLI support for nullable text and
  lossless JSON result columns.
- Add a standalone Local ML crate with checksum-verified ONNX embeddings,
  exact cosine search, classical classifiers and anomaly detection.
- Publish AI review and quarantine diagnostics with results and errors in
  POSIX file plans. Rust and Python recovery verify all four artifacts.
- Run provider batches through the standalone Rust AI Gate to validate result
  schemas, writable fields and business rules before returning field updates.
- Enforce batch deadlines while waiting for provider I/O and let Rust hosts
  cancel an in-flight batch without exposing partial updates.
- Stream AI Gate batches with bounded concurrency, upstream backpressure
  and a choice of input or completion order.
- Form AI Gate batches from streaming records and flush by record count,
  maximum wait or end of input.
- Document and verify graceful shutdown of the standalone Rust AI Gate.
  Input admission stops while accepted batches and buffered records drain.
- Offer opt-in provider retries for pre-execution rate-limit rejections,
  with exponential backoff, jitter and a shared batch deadline.
- Offer a per-provider circuit breaker with a failure threshold, cooldown
  and a single recovery probe.
- Limit invocation starts in a rolling window per AI provider registration,
  including individual retry attempts.
- Reserve shared token and cost allowances before invoking budgeted Rust AI
  providers and refund unused capacity from validated usage.
- Reuse successful AI provider results within a bounded, expiring in-memory
  cache while preserving current record correlation and gate validation.
- Share concurrent equivalent AI requests with independent waiter cancellation
  and a limit on distinct active requests.
- Restrict disclosed AI inputs to explicitly approved top-level fields before
  caching, recording or dispatch.
- Split streamed AI batches at the request byte limit and report oversized
  records without interrupting subsequent records.
- Route or skip AI records through host-selected gates with shared concurrency
  and record-level results.
- Write redacted AI diagnostics to host-selected error, review and quarantine
  NDJSON sinks.
- Decode streamed AI provider responses under the configured byte limit and
  stop reading as soon as a chunk would exceed it.
- Expose the Rust AI Gate to Core hosts through the optional `ai-gate` feature.

- Run version 1 file pipelines without Python using `datamorph-native`.
  The native runner supports external Parquet files, typed text sources,
  checkpointed processing, diagnostic sinks and POSIX generation recovery.
- Check the native output schema with `datamorph-native validate` and inspect
  the plan with `datamorph-native explain` before running a pipeline.
- List active native plugin IDs with `datamorph-native plugins list` and read
  validated plugin manifests from the Rust registry.
- Export configuration and parameter schemas, inspect native plugins, and clean
  up expired POSIX workspaces from the native CLI. File runs report published
  paths and return structured JSON errors with command exit codes.
- Use `--allow-plugin` and `--trust-distribution` with `datamorph-native` to
  run or inspect explicitly approved Python plugins through the installed
  Python CLI. Set `DATAMORPH_PYTHON` to its interpreter.
- Select the shared Rust file executor from Python with
  `Pipeline.compile_native()` for bundled plugins. The plan reports its schema
  and supports repeated runs while the source is unchanged.
- Run approved Python batch plugins in the shared Rust file plan through
  `Pipeline.compile_native()` and `datamorph-native`. The bridge checks row
  order, output types and masks before Rust processes diagnostics or
  publishes results.
- Run registered Python expression plugins in the Rust file plan, including
  their issue masks and configured raw-value diagnostics.
- Preserve cross-batch Python expressions and explicitly registered
  replacements of bundled plugin IDs in the Rust file plan. Row-local
  expressions can opt into bounded batch execution.
- Preserve text error details in Python runs backed by Rust, including
  record positions, invalid column types and CSV null-marker collisions.
- Report native text record limits, invalid JSON values, timestamp ranges
  and plugin parameter failures through the corresponding Python errors.
- Bind and execute all bundled plugin IDs from Rust on Arrow batches, including
  optional EDIFACT transformations and keyed pseudonymization. Native UBL
  validation uses the bundled OASIS schemas and the host's libxml2 library.

### Changed

- Use one Rust file engine for all supported Python and standalone CLI
  pipelines. Existing version 1 configurations, public Python entry points
  and approved Python plugins keep their configuration and admission rules.
- Compile CSV and NDJSON conversions without steps directly for Rust in
  abort mode, without constructing a Polars plan.
- Use the Rust executor from `Pipeline.compile()` for file pipelines with
  bundled or supported registered plugins, including text inputs in abort
  mode. The public `ExecutionPlan` type and compilation checks remain
  available.
- Avoid intermediate Parquet checkpoints between row-preserving native steps
  without issue rules in Parquet reject pipelines that have no scratch limit.
- Stream Rust-only abort pipelines that preserve rows without intermediate
  Parquet files when no scratch limit is configured.
- Serialize CSV and NDJSON results in Rust with the existing file formats and
  record limits. Decode more flat text records directly into Arrow batches,
  including fixed-point and nanosecond values.
- Decode nested NDJSON records and JSON cells in CSV directly into typed
  Arrow batches in Rust, preserving large integers, fixed-point values and
  the existing diagnostic behavior.
- Encode typed CSV and NDJSON output batches, and read and write Parquet
  checkpoints and their ordered diagnostic events in Rust.
- Apply POSIX output permissions and Windows staging and replacement ACLs in Rust.
- Apply raw diagnostic value policies in the Rust text reader.

### Fixed

- Match the Python CLI's exit status and diagnostics in the native CLI for
  unsupported wide Parquet integers, denied pipeline paths, duplicate step
  IDs and unexpected parameters on parameterless plugins.

- Reuse a registered Python expression and its issue rules in the Rust
  executor when both planners see the same input schema.
- Enforce Parquet source row counts during execution, with an early upper-bound
  check when compiling stateful steps.
- Bind registered Python plugin parameters once per compilation when
  `Pipeline.compile()` delegates execution to Rust.
- Check a configured source digest once per Rust-backed run before staging
  output. Compilation does not read the entire source to check the digest.
- Preserve conventional Windows paths in Python file errors and use the
  approved Python UBL adapter when the system libxml2 is unavailable.
- Preserve the operating-system error as the cause of a partial publication
  or a post-commit durability failure in the Rust-backed Python plan.
- Report invalid currency snapshots, exchange rates and minor-unit settings
  as well as invalid date formats and calendar settings with their configuration
  context in the Rust-backed Python plan.
- Identify invalid column selections, patterns and snapshot parameters when
  binding bundled plugins through the Rust-backed Python plan.
- Keep Python batch opt-in checks for bundled plugins in the Rust-backed
  Python plan. Report source changes, incompatible input columns and path
  aliases through the existing Python errors.
- List the Rust plan's checkpoint reads and writes in `explain()`.
- Identify the invalid replacement or numeric range bound when compiling
  `core.fill_null` and `core.validate.range` through the Rust-backed Python plan.
- Report CSV encoding failures in headers and rows as `UnicodeEncodeError`
  in both Python execution routes, with the original character span and
  redacted input. Consumers that caught the previous row-level `TypeError`
  should catch `UnicodeEncodeError`.
- Clean up the staged generation when a competing publication wins.
- Prevent a late Parquet partition writer from recreating the staging directory
  after a pipeline aborts.

## 0.1.0

### Added

- Install the `datamorph` CLI for pipeline validation, execution, plugin
  inspection, schema export, workspace cleanup and generation recovery.
- Allow Linux CLI callers to restrict source, output and scratch directories
  with repeatable root options. Document the pipeline configuration trust model.

- Validate all 65 UBL 2.1 document types offline with `industry.xml.validate`
  and `profile: "ubl_2_1"`. Add Python utilities for bounded XML parsing,
  XPath selection, local XSD catalogs and streaming document containers.
- Add an offline invoice validator for host-provisioned XRechnung, Peppol
  BIS Billing and Factur-X/ZUGFeRD release packs, including hybrid PDF.
- Add a Python reader and serializer for EDIFACT batch interchanges,
  including functional groups, repeated elements and control validation.
- Validate all 125 published D.96A message structures using a locally
  provisioned original UNECE archive. Validate ISO 9735-4 CONTRL 4:1
  service acknowledgements separately.
- Validate D.96A dates, times and line totals and apply versioned partner rules
  and external code lists loaded from local files.
- Add `industry.edifact.extract` and `industry.edifact.transform` for pipelines
  with a host-provisioned directory. Read UNOW and registered UNOX encodings
  from byte interchanges. Move the basic ORDERS profile to the shared parser.
- Honor the S001 wire encoding, including UCS and legacy code pages.
  Support ISO 2022 graphic tables supplied by the host and the ISO/IEC 10646
  switches and implementation levels.
- Add an explicit VIES client with request budgets, retries, rate limiting
  and a circuit breaker. New VIES snapshots can store the source and capture
  date for offline replay.

- Add loss-checked casts, nested NDJSON and CSV JSON cells, additional scalar
  types, CSV encoding and BOM options, and configurable source checks.
- Add run budgets and an optional Linux process sandbox for batch plugins
  using a versioned JSON protocol.


- Add POSIX generation publication with an atomic manifest, row counts,
  SHA-256 digests and recovery verification.
- Add a host-supplied Linux filesystem allowlist and separate scratch storage
  for reject checkpoints. Clean up marked, inactive POSIX workspaces.
- Add field-level diagnostic masking, exclusion and keyed pseudonymization.
- Expose structured configuration, I/O, resource and publication errors.
  Add `PipelineConfig.from_json()` for callers that use DataMorph errors.
- Add an opt-in CSV spreadsheet export that prefixes formula-leading text with
  `text: ` and preserves typed numeric values.

- Importable `chooong.datamorph` package and `chooong.datamorph.rust` native module
  within the shared `chooong` namespace.
- Locked Python/Rust development tooling, quality checks, native wheel builds
  and isolated wheel/sdist import checks.
- Version 1 plugin contracts for Polars expressions, lazy pipelines and
  independent error masks, with an immutable registry and host-approved entry points.
- JSON-configured streaming Parquet pipelines with `core.text.strip` and
  `core.cast`, strict-cast errors, atomic publication and execution reports.
- Optional `big-index` extra for the 64-bit Polars runtime.
- `PluginRegistry.with_core()` combines built-in plugins and host-approved entry points.
- Opt-in `reject_row` action with per-code counts and optional NDJSON or Parquet
  diagnostics. Each event identifies its source row and step. Raw values
  require explicit opt-in and are length-limited.
- `PartialPublicationError` reports both paths when the result is published
  and publishing the configured diagnostics fails.
- CSV and NDJSON sources and result sinks with explicit text schemas, strict
  record validation and lossless mappings for supported scalar types.
- Core plugins for uppercase text, ordered concatenation, exact typed null
  replacement, column selection and simultaneous renaming, required values,
  and inclusive numeric ranges. Column operations preserve row identity and
  pending diagnostics in both error modes.
- Add Core plugins for exact regional decimals and money, Gregorian date
  operations, explicit time-zone policies, inline reference data, conditional
  selection, text cleanup, structural transforms and cross-field validation.
- Add `core.date.convert_calendar` for Gregorian ↔ Persian dates in the
  officially verified range, using pinned ICU4X year boundaries.
- Add a standalone script under `examples/plugins/` for each Core plugin
  and both reference backends.
- Bundled native Polars expression `reference.rust.increment` for checked
  `Int64 + 1` on Polars 1.44.2.
- Bounded external Python batch expressions with host-approved entry points,
  explicit execution opt-in and validation of row IDs, values and issue masks.
- Runnable examples for Core transformations, file formats, diagnostics,
  DataSift interoperability and Polars, Rust and Python batch plugins.
- Add P1 standard plugins for arithmetic, countries, contact data, units,
  exact duplicate detection and removal, masking, field suppression and
  host-keyed HMAC pseudonymization. Reports include `duplicate_rows_removed`.
- Add banking and commerce plugins for IBAN, BIC, GTIN and
  versioned supplier SKU lookups.
- Add specialized plugins with EU and XI VAT
  checks, WGS 84 point validation, Haversine distance, GeoJSON points and
  a bounded UN/EDIFACT ORDERS D.96A profile with typed order lines.
- Add `core.date.business_days` and `core.date.fiscal_period` for explicit
  work calendars and fiscal year labels.
- Add `core.currency.minor_units` and `core.currency.convert` for exact
  conversions with versioned currency and directed rate snapshots.
- Add finance plugins with currency exponent
  lookup, exact amount scale validation and dated FX conversion with
  snapshot provenance.
- Add EPSG:4326 ↔ EPSG:3857 reprojection,
  local UBL 2.1 Order XML validation and extraction, and explicit online VIES
  checks with reproducible pipeline replay.
- Add plugins for insurance policies and claims, automotive VINs and
  odometer readings, and electronics parts and declaration metadata.

### Changed

- Document the single-distribution setup, a bundled VIN quickstart and the
  step and diagnostic contracts for all official integrations.
- **Packaging change**. The `chooong.datamorph` distribution now installs all
  six official integration families. The default registry exposes their
  existing plugin IDs, and their Python imports and pipeline configuration
  stay compatible. Recreate your environment or uninstall the six former
  wheels before installing the unified wheel. Remove the former distribution
  requirements and their official plugin approvals.
  [Migration instructions](docs/installation.md#upgrade-from-separate-integration-wheels)

- Decode flat UTF-8 CSV and NDJSON batches with Rust and transfer them to
  Polars through Arrow. The general reader handles other records and types.
- Reuse the strict JSON decoder across text batches and check NDJSON sink
  chunks in bulk when their size fits the record limit.
- Split text-source reject checkpoints into valid rows and the columns needed
  for diagnostics. A final step with rules can stream valid rows directly into
  a staged CSV or NDJSON result, reducing scratch usage.
- Installed plugins now require exact distribution versions in the host's
  `trusted_distributions` map alongside the existing plugin ID allowlist.
  Configuration files keep schema version 1.
- Parquet sinks reject signed and unsigned 128-bit integers, including in
  nested fields. Use an explicit cast or set `sink.wide_integers: "string"`
  to retain the full value as decimal text.
- Stateful duplicate processing requires `source.max_rows` or a hard memory budget.
- File and process adapters are separate from the core. Integration modules
  use the exported plugin API and authoring contracts.

### Fixed

- Report configuration locations and failing step and plugin IDs in CLI
  errors without including parameter values.
- Run the format conversion example with exact text storage for wide Parquet
  identifiers and restore `UInt128` on the CSV read.

- Install the IANA time zone data on Windows for date and time plugins.
- Parse String-to-Float32 casts at the target width in nearest mode and return
  exact Float32 casts through the pipeline without a Polars schema error.
- Allow exact Decimal-to-Decimal casts across precisions and scales.
- Check D.96A section markers, required document identification, and
  header parties in ORDRSP and PRICAT. Apply the IFTIAG change reference,
  INVRPT package scope and REMADV settlement currency and date requirements.
- Keep valid D.96A directory codes with combined UNECE change indicators.
- Reject an all-zero Polish NIP in the offline VAT check.
- Restore the Win32 ACL structure layout used when overwriting result and diagnostic files.
- Preserve extended access ACLs when replacing output and diagnostic files
  on macOS and Windows. Protect staging ancestors from inherited ACLs.

- Route invalid CSV and NDJSON field values through `reject_row` before
  evaluating pipeline steps. Keep the original record indices.
- Preserve existing POSIX output and diagnostic file permissions on overwrite.
  New files publish with mode `0600`.
- Repair direct execution of the email and phone plugin examples.

- Keep the calendar-enabled release wheel importable on macOS 27 by avoiding
  rustc's Mach-O strip pass.
- Text readers cap batches by input bytes as well as row count. Parquet
  results and checkpoints from text sources size row groups by data width.
- CSV and NDJSON results enforce the serialized record limit before publication.
  The limit also applies to the CSV header.
- CSV and NDJSON readers stop at an 8 MiB input record limit and report the
  record position without publishing partial results.
- Runs with `overwrite=False` reject occupied output paths before staging.
- Null issue masks raise a plugin contract error with step, plugin and rule context.
- Interrupted overwrites release their publication lock on process exit.
- Reject runs check whether two free sink names alias on the destination
  filesystem before staging. Their explanations show checkpoint and diagnostic I/O.
- Parquet inputs with unsupported decimal precision fail at compile time with
  the column path, including decimals inside lists and structs.
- A late Parquet partition open during abort cleanup no longer leaves a
  staged result or masks the original error.
