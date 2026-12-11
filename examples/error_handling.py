"""Compare an abort, a reject report and a non-strict cast."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineAbort, PipelineConfig


def quantity_pipeline(
    directory: Path,
    *,
    strict: bool = True,
    error_handling: dict[str, object] | None = None,
) -> Pipeline:
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": directory / "input.parquet"},
            "steps": [
                {
                    "id": "parse_quantity",
                    "plugin": "core.cast",
                    "inputs": {"value": "quantity"},
                    "output": "quantity",
                    "params": {"dtype": "Int64", "strict": strict},
                }
            ],
            "sink": {
                "format": "parquet",
                "path": directory / "result.parquet",
                "overwrite": True,
            },
            "error_handling": error_handling or {},
        }
    )
    return Pipeline(config)


def main() -> None:
    with TemporaryDirectory() as workdir:
        directory = Path(workdir)
        pl.DataFrame({"quantity": ["2", "12x", None]}).write_parquet(directory / "input.parquet")
        result_path = directory / "result.parquet"
        pl.DataFrame({"quantity": [99]}).write_parquet(result_path)

        try:
            quantity_pipeline(directory).compile().run()
        except PipelineAbort as error:
            print(f"Abort: {error.code} in {error.step_id}, field {error.field}")
            print(f"Previous result: {pl.read_parquet(result_path)['quantity'].to_list()}")
        else:
            raise RuntimeError("The strict cast should have aborted.")

        counted = quantity_pipeline(directory, error_handling={"action": "reject_row"})
        report = counted.compile().run()
        print(f"Counts only: {dict(report.error_counts_by_code)}, error file: {report.error_file}")

        explained = quantity_pipeline(
            directory,
            error_handling={
                "action": "reject_row",
                "sink": {"format": "parquet", "path": directory / "issues.parquet"},
            },
        )
        report = explained.compile().run()
        print(pl.read_parquet(report.output_file))
        print(
            pl.read_parquet(directory / "issues.parquet").select(
                "record_index", "code", "raw_value"
            )
        )

        lenient = quantity_pipeline(directory, strict=False).compile().run()
        print(f"Non-strict cast: {pl.read_parquet(lenient.output_file)['quantity'].to_list()}")


if __name__ == "__main__":
    main()
