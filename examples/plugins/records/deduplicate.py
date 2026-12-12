"""Keep the last occurrence of each key in source order."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    source = pl.DataFrame({"key": ["A", "B", "A"], "revision": [1, 1, 2]})
    step = {
        "id": "p1",
        "plugin": "records.deduplicate",
        "params": {"columns": ["key"], "keep": "last"},
    }
    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        source.write_parquet(input_file)
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": input_file, "max_rows": source.height},
                "steps": [step],
                "sink": {"format": "parquet", "path": root / "output.parquet"},
            }
        )
        report = Pipeline(config).compile().run()
        print(pl.read_parquet(report.output_file))
        print(f"Removed {report.duplicate_rows_removed} duplicate row(s)")


if __name__ == "__main__":
    main()
