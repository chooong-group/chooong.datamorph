# chooong.datamorph

DataMorph defines versioned plugins that turn validated configuration into
Polars expressions or lazy plans with input-relative error masks. See the
[plugin guide](docs/plugins.md) for the public API and entry-point registration.
The package includes the native PyO3 module `chooong.datamorph.rust`.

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
