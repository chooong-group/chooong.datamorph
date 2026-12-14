"""Move invoice data through Parquet and CSV with an explicit text schema."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig

SCHEMA = [
    {"name": "invoice_id", "dtype": "UInt128"},
    {"name": "amount", "dtype": "Decimal(38,4)"},
    {"name": "received_at", "dtype": "Datetime(ns, Europe/Berlin)"},
    {"name": "paid", "dtype": "Boolean"},
    {"name": "note", "dtype": "String"},
]


def convert(source: dict[str, object], sink: dict[str, object]) -> None:
    config = PipelineConfig.model_validate(
        {"schema_version": 1, "source": source, "steps": [], "sink": sink}
    )
    report = Pipeline(config).compile().run()
    print(f"{report.output_rows} invoices → {report.output_file.name}")


def main() -> None:
    source = Path(__file__).with_name("invoices.ndjson").resolve()
    csv_dialect = {"delimiter": ";", "null_marker": "MISSING"}
    with TemporaryDirectory() as workdir:
        parquet_path = Path(workdir) / "invoices.parquet"
        csv_path = Path(workdir) / "invoices.csv"
        ndjson_path = Path(workdir) / "roundtrip.ndjson"

        convert(
            {"format": "ndjson", "path": source, "schema": SCHEMA},
            {"format": "parquet", "path": parquet_path, "wide_integers": "string"},
        )
        print(pl.read_parquet_schema(parquet_path))
        convert(
            {"format": "parquet", "path": parquet_path},
            {"format": "csv", "path": csv_path, **csv_dialect},
        )
        print(csv_path.read_text(encoding="utf-8"), end="")
        convert(
            {"format": "csv", "path": csv_path, "schema": SCHEMA, **csv_dialect},
            {"format": "ndjson", "path": ndjson_path},
        )
        print(ndjson_path.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
