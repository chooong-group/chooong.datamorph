# Installation

Use CPython **3.12, 3.13 or 3.14**. The base distribution is
`chooong.datamorph`. It installs Polars and Pydantic and contains a native
Rust module. A compatible prebuilt wheel runs without a Rust compiler.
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

## Install wheels in an application

Build the base wheel from the DataMorph checkout. Build an integration
wheel from the same revision whenever you need one. This example builds
Banking and Commerce alongside the base package.

```bash
uv build --wheel --python 3.13 --out-dir dist/core
uv build --wheel --out-dir dist/plugins integrations/banking-commerce
```

In the target application's virtual environment, point the package installer
at those wheel directories. Replace the paths with the actual location of your
checkout. The version constraints select the packages built by this revision.

```bash
python -m pip install \
  --find-links /path/to/chooong.datamorph/dist/core \
  --find-links /path/to/chooong.datamorph/dist/plugins \
  chooong.datamorph==0.1.0 chooong.datamorph-domains==0.1.0
```

The local build is one way to get the artifacts. If you have been given a
compatible wheel, install that file directly instead. The workflow for a
versioned release publishes the base package artifacts. The integration
wheels are separate builds, and the repository's CI uses them for installed
plugin tests. See [distribution builds](https://github.com/chooong-group/chooong.datamorph/blob/main/.github/RELEASING.md).

## What each package contains

| Installable package | Source directory | Plugins |
| --- | --- | --- |
| `chooong.datamorph` | Repository root | Core, bundled standard plugins and the native reference operation. |
| `chooong.datamorph-domains` | `integrations/banking-commerce` | Banking and Commerce. |
| `chooong.datamorph-finance` | `integrations/finance` | Currency exponents, amount scale checks and dated FX. |
| `chooong.datamorph-specialized` | `integrations/tax-geo-industry` | Tax, geospatial operations, EDIFACT and UBL XML. |
| `chooong.datamorph-insurance` | `integrations/insurance` | Policy and claim data. |
| `chooong.datamorph-automotive` | `integrations/automotive` | VINs and odometer readings. |
| `chooong.datamorph-electronics` | `integrations/electronics` | Part numbers, BOMs, component values and declaration metadata. |

Each top-level `integrations/` directory has its own `pyproject.toml` and
builds its own wheel. The Python module `chooong.datamorph.integrations` in
the base wheel handles entry-point discovery. The application approves IDs and exact distribution versions in
[its registry configuration](plugins.md#installed-plugins).

For the checkout's own environment, build the chosen wheel as above and
install it into `.venv`. For Banking and Commerce, run the following command.

```bash
uv pip install --find-links dist/plugins chooong.datamorph-domains==0.1.0
```

Run examples with `uv run --frozen --no-sync` to keep the manually installed
integration wheels available. A normal `uv sync` reconciles the environment
to the project's lockfile.

The [plugin catalog](plugin-catalog.md) maps each ID to its wheel and example.
The [plugin guide](using-plugins.md#use-an-integration-plugin) shows the whole
installation and activation workflow for one plugin.
