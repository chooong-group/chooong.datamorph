# DataMorph

DataMorph builds lazy Polars plans through versioned Python plugins. See the
[plugin guide](plugins.md) for the public contracts and host registration.
The package also ships the PyO3 module `chooong.datamorph.rust`.

## Development setup

Install CPython 3.12–3.14, uv 0.11.21, Rust 1.95.0 (including rustfmt and Clippy),
Cargo and a native linker. From the repository root:

```bash
uv sync --frozen
uv run --frozen --no-sync python -c "import chooong.datamorph; import chooong.datamorph.rust"
uv run --frozen --no-sync mkdocs build --strict
```

The [contributor guide](https://github.com/chooong-group/chooong.datamorph/blob/main/CONTRIBUTING.md)
lists quality checks and isolated wheel/sdist validation commands.
