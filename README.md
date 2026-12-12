# chooong.datamorph

DataMorph compiles JSON pipeline configurations and streams local CSV, NDJSON
and Parquet files through Polars expressions. The source and result formats
are configured independently. Core plugins cover text, regional decimals and
money, exact currency and minor-unit conversion, Gregorian dates, business
and fiscal calendars, Gregorian/Persian calendar conversion, time zones,
reference mappings, and validation. Standard plugins add arithmetic, country
normalization, contact data, unit conversion, duplicate processing and privacy
transformations. Optional wheels add Banking, Commerce, historical Finance
conversions, VAT checks with optional VIES lookup, WGS 84 and Web Mercator
operations, UN/EDIFACT and UBL XML orders, policy and claim data, vehicle and
odometer checks, and electronics part catalogs.
A pipeline can reject individual rows, count their issues and write diagnostics
to a separate NDJSON or Parquet file.
The wheel includes a native Rust expression. The registry also supports
separately installed Python batch plugins with host approval and execution opt-in.

Run a [standalone example for any plugin](examples/README.md#standalone-plugin-examples).
The [pipeline guide](docs/pipelines.md) covers file and error handling. The
[plugin API](docs/plugins.md) covers plugin contracts and entry points. The
[Standard plugin reference](docs/standard-plugins.md) lists all standard operations and
explains how to install the domain wheel. The [Finance reference](docs/finance-plugins.md)
covers currency and dated rate snapshots. The [Tax, Geo and Industry reference](docs/specialized-plugins.md)
covers those profiles. Each optional wheel has a development README with
roles, configuration and expected examples.

| Source directory | Wheel package |
| --- | --- |
| [banking-commerce](integrations/banking-commerce/README.md) | `chooong.datamorph-domains` |
| [finance](integrations/finance/README.md) | `chooong.datamorph-finance` |
| [tax-geo-industry](integrations/tax-geo-industry/README.md) | `chooong.datamorph-specialized` |
| [insurance](integrations/insurance/README.md) | `chooong.datamorph-insurance` |
| [automotive](integrations/automotive/README.md) | `chooong.datamorph-automotive` |
| [electronics](integrations/electronics/README.md) | `chooong.datamorph-electronics` |

## Package layout

- `core/` contains pipeline execution, configuration, file I/O, the plugin
  registry, and diagnostics.
- `plugins/` groups bundled operations by domain, including `text/`, `date/`,
  `number/`, `money/`, `mapping/`, `validate/`, and `columns/`.
- `integrations/` discovers separately installed plugins that the host has
  approved. Domain-specific extension packages use the plugin entry point.

Import pipeline types from `chooong.datamorph` and plugin types from
`chooong.datamorph.plugins`.

## Development

Requires CPython 3.12–3.14, uv 0.11.21, Rust 1.95.0, Cargo and a native linker.
With rustup, `rust-toolchain.toml` selects Rust, rustfmt and Clippy automatically.
With another toolchain manager, install the same versions and components.

```bash
uv sync --frozen
uv run --frozen --no-sync python -c "import chooong.datamorph; import chooong.datamorph.rust"
```

`src/chooong/` is a shared implicit namespace package. It intentionally has no
`__init__.py`, so other `chooong` distributions can share the namespace.

See [Contributing](CONTRIBUTING.md) for quality checks and isolated artifact
validation. CI builds native ABI3 wheels for Linux and macOS (x86_64/ARM64) and
Windows (x86_64), tests imports on Python 3.12–3.14 and rebuilds the sdist.
The installed-wheel checks exercise both plugin backends with Polars
`UInt32` and `UInt64`.

[Changelog](CHANGELOG.md) · [Security](SECURITY.md) · [Apache-2.0 license](LICENSE) ·
[Third-party notices](THIRD_PARTY_NOTICES.txt)
