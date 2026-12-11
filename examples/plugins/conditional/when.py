"""Use the preferred code when the Boolean flag is true."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame(
        {
            "preferred": ["A", "B", "C"],
            "fallback": ["X", "Y", "Z"],
            "use_preferred": [True, False, None],
        }
    )
    step = {
        "id": "when",
        "plugin": "core.conditional.when",
        "inputs": {"condition": "use_preferred", "otherwise": "fallback", "then": "preferred"},
        "output": "chosen_code",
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
            }
        )
        report = Pipeline(config).compile().run()
        print("Input", source, sep="\n")
        print("Output", pl.read_parquet(report.output_file), sep="\n")


if __name__ == "__main__":
    main()
