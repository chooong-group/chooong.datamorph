# Changelog

## Unreleased

## 0.1.0

### Added

- Python API and `datamorph` CLI for version 1 JSON pipelines. Validate and
  explain a plan, run it, list or inspect plugins, and export JSON schemas.
- CSV, NDJSON and Parquet input and output through the Rust engine, with typed
  text schemas, nested JSON, loss-checked casts and optional 64-bit Polars
  indexing. Parquet sinks can retain 128-bit integers as decimal strings.
- Row-level rejection with NDJSON or Parquet diagnostics, source record indices
  and per-code counts. Diagnostic policies can mask, omit or pseudonymize values.
- Staged result publication, POSIX generation manifests and recovery, Linux
  filesystem allowlists, and configurable input and execution budgets.
- Core plugins for text, arithmetic, dates and calendars, currency, units,
  reference data, duplicates and cross-field validation. Custom plugins can use
  Polars expressions, native Rust expressions or explicitly enabled Python
  batches. Installed third-party plugins require host approval for both the
  plugin ID and distribution version.
- Six bundled integration families for banking and commerce, insurance,
  automotive, electronics, finance, and tax, geo and industry. The industry
  plugins cover UBL 2.1 XSD validation, EDIFACT processing with a supplied UNECE
  directory, and invoice validation with supplied reference packs. VAT checks
  support offline rules, archived VIES snapshots and explicit online requests.
- ABI3 wheels for CPython 3.12–3.14 on Linux and macOS (x86-64 and ARM64) and
  Windows (x86-64), plus a source distribution.

### Source checkout

The PyPI package omits the AI Gate and `datamorph-native`. Build both from
a source checkout.

- Standalone Rust CLI with file pipeline execution, schema checks, plugin
  inspection, and POSIX recovery and workspace cleanup.
- Optional AI Gate for native pipelines and Rust hosts. Host configuration
  selects providers, approved input fields, output schemas and writable
  results. Supports offline mock and replay, bounded streaming batches,
  checkpoints, review and quarantine outputs, and opt-in audit events and
  metrics. See the [AI Gate guide](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/ai-gate.md)
  for build features and provider setup.
- Mapping assistant with draft, compare, dry-run and approval commands.
  Approved mappings export as version 1 pipeline JSON.
