# chooong.datamorph

DataMorph compiles JSON pipeline configurations and streams a local Parquet
input to Parquet using native Polars expressions. Start with the
[Parquet example](docs/pipelines.md) or see the [plugin API](docs/plugins.md)
for expression contracts and entry-point registration. A pipeline can reject
individual rows, count their issues and write diagnostics to NDJSON or Parquet.
The package includes the PyO3 module `chooong.datamorph.rust`.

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

[Changelog](CHANGELOG.md) · [Security](SECURITY.md) · [Apache-2.0 license](LICENSE) ·
[Third-party notices](THIRD_PARTY_NOTICES.txt)
