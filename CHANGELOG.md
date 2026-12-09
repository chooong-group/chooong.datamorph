# Changelog

## Unreleased

### Added

- Native file inspection and bounded physical XLSX/XLSM/CSV previews with immutable
  typed models, explicit unverified dimensions, exact numeric values and formula modes.

### Fixed

- Join the initial multiline named header before normalization and alias lookup.
  Preserve complete original labels and their column positions in scan explanations.

- Preserve non-anchor text columns in later automatically discovered XLSX/XLSM
  tables, including shifted headers and headers beside active table data. Keep
  ordinary data decoding selective and ignore corrupt unbound shared-string indices.
- Allow formula-text-only previews to ignore malformed cached values while retaining
  stored cell kinds and parser limits. Reject excess shared strings before growing
  the table beyond its entry limit.
- Bound streaming XML tokens, shared-string counts, ZIP metadata and CSV field/record
  buffers before large allocations, including skipped preview input.
- CSV input whose decoded size ends exactly at the scan byte limit now reaches
  EOF and yields its final record, including one without a trailing newline,
  instead of failing with `CSV scan byte limit exceeded`. Exceeding the limit
  still fails.
- Streaming XLSX/XLSM XML whose size ends exactly at its byte budget (shared
  strings, preview and inspection prefixes) now reaches EOF instead of failing,
  and text tokens of exactly 4 MiB are accepted like tags. Exceeding either
  budget still fails; budget errors name the exceeded limit instead of `byte 0`.

### Changed

- CSV record positions are 64-bit end to end: records, table names, table
  explanations, diagnostics, NDJSON and Parquet keep exact positions above
  4294967295 instead of failing with `Too many CSV rows`. XLSX/XLSM keep the
  1048576-row worksheet limit; Parquet `row` stays Int64 and rejects larger values.
- Reuse the CSV parser output buffer per reader and move decoded CSV fields
  instead of copying them.
- Filter comparison constants (`eq`, `ne`, `in`, `gt`, `gte`, `lt`, `lte`) are
  prepared once per compiled filter instead of being reparsed for every row.
  Results, reasons and validation errors are unchanged.
- Parquet export closes row groups at an approximately 16 MiB buffered-size
  target instead of after every batch. Long exports retain metadata for far
  fewer row groups, so memory no longer grows with every batch.
- Simplify CI and tag-triggered PyPI releases while retaining native wheels for
  Linux x86_64/ARM64, macOS x86_64/ARM64 and Windows x86_64.
- Consolidate bundled third-party license notices and remove custom release tooling.

## 0.1.0

### Added

- Streaming XLSX/XLSM and CSV input with deterministic multi-file/glob ordering.
- Automatic table discovery, worksheet selection, repeated/normalized headers,
  adjacent and stacked tables, explicit column bindings and source windows.
- Composable filters, ordered projection, required/default/type rules and
  explicit row classification, with exact Decimal, Money and temporal values.
- Typed Python models, immutable matching rows, closeable batches and ordered
  matched/rejected records with source metadata, reasons and scan statistics.
- Native NDJSON/Parquet export and CLI, with staged output, journaled commit and
  recovery bound to caller destinations and an independently trusted journal hash.
- CPython 3.12–3.14 support using a native Python 3.12 stable ABI extension.

### Fixed

- Accept equivalent absolute Windows parent paths when validating recovery journals.
