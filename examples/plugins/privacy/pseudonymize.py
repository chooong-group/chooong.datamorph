"""Pseudonymize synthetic identifiers with a host-provided key."""

# ruff: noqa: T201

from pathlib import Path
from secrets import token_bytes
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry


def main() -> None:
    source = pl.DataFrame({"value": ["sample-12", "sample-12", "sample-13", None]})
    step = {
        "id": "p1",
        "plugin": "privacy.pseudonymize",
        "inputs": {"value": "value"},
        "output": "value",
        "params": {"scope": "example"},
    }
    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        source.write_parquet(input_file)
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": input_file},
                "steps": [step],
                "sink": {"format": "parquet", "path": root / "output.parquet"},
                "execution": {"allow_python_batch": True},
            }
        )
        # The example uses an ephemeral key. The host supplies a persistent key for stable IDs.
        registry = PluginRegistry.with_core(pseudonymization_key=token_bytes(32))
        report = Pipeline(config, registry=registry).compile().run()
        print(pl.read_parquet(report.output_file))


if __name__ == "__main__":
    main()
