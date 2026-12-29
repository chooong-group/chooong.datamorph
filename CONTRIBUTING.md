# Contributing

Work on a feature branch and submit a focused pull request. Never commit secrets,
local environments or generated build output. Use CPython 3.12–3.14 and [uv](https://docs.astral.sh/uv/getting-started/installation/).
A native source build needs Cargo, a linker and the version in
[`rust-toolchain.toml`](rust-toolchain.toml).

## Setup and checks

```bash
git clone https://github.com/chooong-group/chooong.datamorph.git
cd chooong.datamorph
uv sync --frozen --python 3.14
uv lock --check
uv build --wheel --out-dir dist/plugins tests/fixtures/batch_plugin
uv pip install --no-deps dist/plugins/*.whl
uv run --frozen --no-sync ruff check src tests
uv run --frozen --no-sync ruff format --check src tests
uv run --frozen --no-sync mypy src tests
uv run --frozen --no-sync pytest --cov --cov-report=term-missing
cargo fmt --manifest-path datamorph-core/Cargo.toml -- --check
cargo clippy --manifest-path datamorph-core/Cargo.toml --locked --all-targets -- -D warnings
cargo test --manifest-path datamorph-core/Cargo.toml --locked
cargo test --manifest-path datamorph-core/Cargo.toml --locked --no-default-features
uv run --frozen --no-sync mkdocs build --strict
git diff --check
```

Optional local hooks: `uv run --frozen pre-commit install`.

CI runs the full test suite on each CPython minor version supported by
`project.requires-python` in `pyproject.toml`. It measures branch coverage on
Python 3.14, which traces Python callbacks in Polars worker threads. For local
compatibility checks, select the desired interpreter with `uv sync --frozen
--python 3.12` (or `3.13`), reinstall the external batch fixture, then run
`uv run --frozen --no-sync pytest`.

The `rust-coverage` job measures the native Core test suite with AI HTTP
enabled and publishes an LCOV artifact. Python branch coverage is reported
separately. To produce the Rust report locally, install the pinned tool
with `cargo install cargo-llvm-cov --version 0.6.21 --locked` and add
the toolchain component with `rustup component add llvm-tools-preview`.

```sh
cargo llvm-cov --manifest-path datamorph-core/Cargo.toml --locked \
  --no-default-features --features ai-provider-http --lcov --output-path rust-coverage.lcov
```

To run the same CLI contract tests against an alternative executable, set
`DATAMORPH_TEST_CLI` to its absolute path and run `pytest tests/test_cli.py`.
Use an executable built from the same package version and provision the
external batch fixture if the executable supports the Python plugin adapter.

The core test with `--no-default-features` exercises the shared calendar,
Parquet and flat text code using Cargo alone. The installed-wheel tests
exercise the same code through the Python bindings.

The [provider contract](crates/datamorph-ai-contract/README.md) and
[AI Gate runtime](crates/datamorph-ai-runtime/README.md) have separate Cargo
manifests and lockfiles. Run their checks independently of the Python build.
The Core integration test enables `ai-gate` without enabling Python.

```sh
cargo test --locked --manifest-path datamorph-core/Cargo.toml \
  --no-default-features --features ai-gate --test ai_gate
```

## Build and validate distributions

These commands build the single distribution as a wheel and an sdist, then
rebuild the sdist. Each wheel is installed in a fresh environment outside
the checkout and used to validate an order against the packaged UBL schema.

```bash
example="$PWD/examples/integrations/industry/xml_validate.py"
validation_dir=$(mktemp -d)
uv build --sdist --wheel --out-dir "$validation_dir/dist"
uv build "$validation_dir"/dist/*.tar.gz --wheel --out-dir "$validation_dir/from-sdist"
uv run --frozen --no-sync twine check --strict "$validation_dir"/dist/* "$validation_dir"/from-sdist/*.whl
for wheel_dir in "$validation_dir/dist" "$validation_dir/from-sdist"; do
  test_env=$(mktemp -d "$validation_dir/venv.XXXXXX")
  uv venv --python 3.13 "$test_env"
  test_python="$test_env/bin/python"
  if [ -f "$test_env/Scripts/python.exe" ]; then test_python="$test_env/Scripts/python.exe"; fi
  uv pip install --python "$test_python" "$wheel_dir"/*.whl
  uv pip check --python "$test_python"
  (cd "$validation_dir" && "$test_python" -I "$example")
done
```

Review package contents and update third-party notices when changing native
dependencies or Rust. Update relevant documentation and `CHANGELOG.md`, and list
executed checks and platform gaps in the PR. A PR does not authorize a merge,
tag or publication.

In an integration guide, document each plugin ID with a step configuration,
its observable result and a link to the standalone script. Keep the complete
pipeline in the script.
