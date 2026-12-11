"""Use a flat DataSift export as input to DataMorph."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    repository = Path(__file__).resolve().parents[1]
    source = repository / "tests" / "fixtures" / "formats" / "datasift-flat.ndjson"
    with TemporaryDirectory() as workdir:
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {
                    "format": "ndjson",
                    "path": source,
                    "schema": [
                        {"name": "ID", "dtype": "String"},
                        {"name": "Amount", "dtype": "String"},
                        {"name": "Country", "dtype": "String"},
                    ],
                },
                "steps": [
                    {
                        "id": "parse_id",
                        "plugin": "core.cast",
                        "inputs": {"value": "ID"},
                        "output": "ID",
                        "params": {"dtype": "Int64"},
                    }
                ],
                "sink": {"format": "parquet", "path": Path(workdir) / "sales.parquet"},
            }
        )
        report = Pipeline(config).compile().run()
        # Amount retains its comma decimal separator as text.
        print(pl.read_parquet(report.output_file))


if __name__ == "__main__":
    main()
