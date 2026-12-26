# Installation

Use CPython **3.12, 3.13 or 3.14**. The `chooong.datamorph` distribution
includes the native extension and all six official integrations.
A compatible prebuilt wheel runs without Rust or other build tools.

## Install from PyPI after publication

`chooong.datamorph` is pending publication on PyPI. After publication,
run this command in your application's virtual environment.

```bash
python -m pip install chooong.datamorph
```

The release builds wheels for Linux (manylinux_2_28, x86-64 and ARM64),
macOS (x86-64 and ARM64) and Windows (x86-64). Use a wheel matching your
platform and architecture. The installer resolves the runtime dependencies.
For files above the default Polars index limit, select the optional
`chooong.datamorph[big-index]` extra.
[Distribution build targets](https://github.com/chooong-group/chooong.datamorph/blob/main/.github/RELEASING.md) ·
[Row counts and large inputs](pipelines.md#row-counts-and-large-inputs)

## Install a supplied wheel

If you have a compatible wheel, install it in the application's virtual
environment using its filename. The filename below is for macOS ARM64.

```bash
python -m pip install /path/to/chooong_datamorph-0.1.0-cp312-abi3-macosx_11_0_arm64.whl
```

Then [run the quickstart](quickstart.md). For building from a checkout or
validating release artifacts, see the
[developer instructions](https://github.com/chooong-group/chooong.datamorph/blob/main/CONTRIBUTING.md).

## Upgrade to the shared Rust engine

Install the updated wheel in your application's virtual environment. Keep your
version 1 pipeline files and recompile plans created through the Python API.
Run `datamorph validate pipeline.json` from the directory your relative paths
refer to before running the upgraded pipeline. The wheel already contains the
engine. To install the standalone runner for use without Python, follow the
[native CLI build instructions](cli.md#native-cli).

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
