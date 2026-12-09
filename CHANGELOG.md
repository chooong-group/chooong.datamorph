# Changelog

## Unreleased

### Added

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

### Fixed

- Runs with `overwrite=False` reject occupied output paths before staging.
- Null issue masks raise a plugin contract error with step, plugin and rule context.
- Interrupted overwrites release their publication lock on process exit.
- Reject runs check whether two free sink names alias on the destination
  filesystem before staging. Their explanations show checkpoint and diagnostic I/O.
