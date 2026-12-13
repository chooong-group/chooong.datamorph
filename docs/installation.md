# Installation

Use CPython **3.12, 3.13 or 3.14**. The `chooong.datamorph` distribution
includes the native Rust extension and all official plugins. A compatible
prebuilt wheel runs without a Rust compiler.
A source build requires Rust, Cargo and a native linker. The repository's
`rust-toolchain.toml` pins the Rust toolchain.

## Install from a checkout

The commands below use the repository as the package source. Install
[uv](https://docs.astral.sh/uv/getting-started/installation/) first.

```bash
git clone https://github.com/chooong-group/chooong.datamorph.git
cd chooong.datamorph
uv sync --frozen --no-dev
uv run --frozen --no-sync python -c "from chooong.datamorph import Pipeline; print(Pipeline.__name__)"
```

Expected output

```text
Pipeline
```

Use the checkout's `.venv` for the [quickstart](quickstart.md). Running
`uv sync --frozen` without `--no-dev` also installs the repository's test
and documentation tools.

## Install a wheel in an application

Build from the checkout, or use a compatible wheel supplied to you.

```bash
uv build --wheel --python 3.13 --out-dir dist
```

Install the built wheel in the target application's virtual environment.

```bash
python -m pip install /path/to/chooong.datamorph/dist/chooong_datamorph-*.whl
```

The installer resolves the dependencies for the complete package. Inspect
the [available plugins](plugin-catalog.md) with the standard registry.
[Distribution builds](https://github.com/chooong-group/chooong.datamorph/blob/main/.github/RELEASING.md)

## Upgrade from separate integration wheels

Create a fresh virtual environment for the unified wheel. If you reuse an
environment, uninstall the six old integration distributions **before**
installing the unified wheel because they own overlapping Python files.

```bash
python -m pip uninstall chooong.datamorph-domains chooong.datamorph-finance \
  chooong.datamorph-specialized chooong.datamorph-insurance \
  chooong.datamorph-automotive chooong.datamorph-electronics
```

Replace the old distribution requirements in your application's dependency
file. Existing integration plugin IDs, step parameters and Python imports
continue to work. Remove the official IDs and former distribution names
from the host's entry-point allowlist. Keep explicit approvals for
[third-party plugins](plugins.md#installed-plugins).
