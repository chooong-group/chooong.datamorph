# Contributing

Work on a feature branch and submit a focused pull request. Never commit secrets,
local environments or generated build output. Use the versions listed in
[README.md](README.md).

## Setup and checks

```bash
uv sync --frozen
uv lock --check
uv build --wheel --out-dir dist/domains integrations/banking-commerce
uv pip install --no-deps dist/domains/chooong_datamorph_domains-*.whl
uv build --wheel --out-dir dist/specialized integrations/tax-geo-industry
uv pip install --no-deps dist/specialized/chooong_datamorph_specialized-*.whl
uv build --wheel --out-dir dist/finance integrations/finance
uv pip install --no-deps dist/finance/chooong_datamorph_finance-*.whl
uv run --frozen --no-sync ruff check src integrations tests
uv run --frozen --no-sync ruff format --check src integrations tests
uv run --frozen --no-sync mypy src integrations/banking-commerce/src integrations/tax-geo-industry/src integrations/finance/src tests
uv run --frozen --no-sync pytest --cov --cov-report=term-missing
cargo fmt --manifest-path datamorph-core/Cargo.toml -- --check
cargo clippy --manifest-path datamorph-core/Cargo.toml --locked --all-targets -- -D warnings
cargo test --manifest-path datamorph-core/Cargo.toml --locked
uv run --frozen --no-sync mkdocs build --strict
git diff --check
```

Optional local hooks: `uv run --frozen pre-commit install`.

## Build and validate distributions

From the repository root, the following Bash commands build both distributions
and rebuild the sdist into a wheel. Each wheel is then installed in a separate
fresh environment outside the checkout. The isolated interpreter ignores the
checkout and `PYTHONPATH`.

```bash
uv build --sdist --wheel --out-dir dist
validation_dir=$(mktemp -d)
uv build dist/*.tar.gz --wheel --out-dir "$validation_dir/from-sdist"
uv run --frozen --no-sync twine check --strict dist/* "$validation_dir"/from-sdist/*.whl
for wheel_dir in "$PWD/dist" "$validation_dir/from-sdist"; do
  test_env=$(mktemp -d "$validation_dir/venv.XXXXXX")
  uv venv --python 3.13 "$test_env"
  test_python="$test_env/bin/python"
  if [ -f "$test_env/Scripts/python.exe" ]; then test_python="$test_env/Scripts/python.exe"; fi
  uv pip install --python "$test_python" "$wheel_dir"/*.whl
  uv pip check --python "$test_python"
  (cd "$validation_dir" && "$test_python" -I -c "from chooong.datamorph.plugins import PluginRegistry, Step; import chooong.datamorph.rust")
done
```

Review package contents and update third-party notices when changing native
dependencies or Rust. Update relevant documentation and `CHANGELOG.md`, and list
executed checks and platform gaps in the PR. A PR does not authorize a merge,
tag or publication.
