"""Clean a small order export and inspect its row-level errors."""

# ruff: noqa: T201

import json
from argparse import ArgumentParser
from contextlib import chdir
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--explain", action="store_true", help="Show the compiled pipeline plan")
    args = parser.parse_args()
    sample_dir = Path(__file__).resolve().parent
    config = PipelineConfig.model_validate_json(
        (sample_dir / "pipeline.json").read_text(encoding="utf-8")
    )
    with TemporaryDirectory() as workdir, chdir(workdir):
        copyfile(sample_dir / "orders.csv", "orders.csv")
        # Relative paths in pipeline.json resolve from this working directory.
        plan = Pipeline(config).compile()
        if args.explain:
            print(plan.explain())
        report = plan.run()

        print(pl.read_parquet(report.output_file))
        print(f"Accepted {report.output_rows}/{report.input_rows} orders.")
        print(f"Errors by code: {json.dumps(dict(report.error_counts_by_code), sort_keys=True)}")
        print(Path("errors.ndjson").read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
