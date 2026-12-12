"""Measure installed UBL Order and EDIFACT parsing under Linux cgroup v2."""

import argparse
import json
from dataclasses import asdict, dataclass
from datetime import date
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from time import perf_counter
from typing import Final

import polars as pl

from benchmarks.measurements import Measurement, digest
from benchmarks.parquet_engine import CGROUP, bytes_or_none, sample_staging
from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

DATE: Final = date(2026, 12, 12)
QUANTITY: Final = Decimal("2.125")
XML_PROFILE: Final = "ubl_order_2_1"
MAX_LINES: Final = 64
MIN_INTERVAL: Final = 2


class Format(StrEnum):
    XML = "xml"
    EDIFACT = "edifact"


@dataclass(frozen=True, slots=True)
class Case:
    format: Format
    rows: int
    lines: int
    invalid_every: int
    batch_size: int

    @property
    def error(self) -> str:
        return "XML_SYNTAX_INVALID" if self.format is Format.XML else "EDI_SYNTAX_INVALID"

    @property
    def rejected(self) -> int:
        return (self.rows + self.invalid_every - 1) // self.invalid_every


@dataclass(frozen=True, slots=True)
class Document:
    before_id: str
    after_id: str
    invalid: str


def document(case: Case) -> Document:
    if case.format is Format.EDIFACT:
        lines = "".join(
            f"LIN+{number}++SKU-{number}:SA'QTY+21:2.125:PCE'"
            for number in range(1, case.lines + 1)
        )
        start = "UNH+42+ORDERS:D:96A:UN'BGM+220+PO-"
        end = f"+9'DTM+137:20261212:102'{lines}UNS+S'UNT+{5 + 2 * case.lines}+42'"
        return Document(start, end, "INVALID")
    lines = "".join(
        f"<cac:OrderLine><cac:LineItem><cbc:ID>{number}</cbc:ID>"
        '<cbc:Quantity unitCode="PCE">2.125</cbc:Quantity>'
        f"<cac:Item><cac:SellersItemIdentification><cbc:ID>SKU-{number}</cbc:ID>"
        "</cac:SellersItemIdentification></cac:Item></cac:LineItem></cac:OrderLine>"
        for number in range(1, case.lines + 1)
    )
    start = (
        '<Order xmlns="urn:oasis:names:specification:ubl:schema:xsd:Order-2" '
        'xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2" '
        'xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2">'
        "<cbc:UBLVersionID>2.1</cbc:UBLVersionID><cbc:ID>PO-"
    )
    end = (
        f"</cbc:ID><cbc:IssueDate>{DATE}</cbc:IssueDate>"
        f"<cac:BuyerCustomerParty/><cac:SellerSupplierParty/>{lines}</Order>"
    )
    return Document(start, end, "<Order")


def generate_input(path: Path, case: Case) -> None:
    doc = document(case)
    index = pl.col("id")
    (
        pl.LazyFrame()
        .select(pl.int_range(case.rows, dtype=pl.Int64).alias("id"))
        .with_columns(
            pl.when(index % case.invalid_every == 0)
            .then(pl.lit(doc.invalid))
            .otherwise(pl.concat_str(pl.lit(doc.before_id), index, pl.lit(doc.after_id)))
            .alias("document")
        )
        .sink_parquet(path, compression="uncompressed", row_group_size=4096, engine="streaming")
    )


def steps(format: Format) -> list[Step]:
    if format is Format.EDIFACT:
        return [
            Step(
                id="parse",
                plugin="industry.edifact.orders.parse",
                inputs={"message": "document"},
                output="order",
                params={"profile": "d96a_basic"},
            )
        ]
    return [
        Step(
            id="validate",
            plugin="industry.xml.validate",
            inputs={"document": "document"},
            output="document",
            params={"profile": XML_PROFILE},
        ),
        Step(
            id="extract",
            plugin="industry.xml.extract",
            inputs={"document": "document"},
            output="order",
            params={"profile": XML_PROFILE},
        ),
    ]


def make_config(directory: Path, source: Path, case: Case, diagnostic_sink: bool) -> PipelineConfig:
    errors: dict[str, object] = {"action": "reject_row"}
    if diagnostic_sink:
        errors["sink"] = {"format": "parquet", "path": directory / "issues.parquet"}
    return PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "sink": {"format": "parquet", "path": directory / "output.parquet"},
            "steps": steps(case.format),
            "error_handling": errors,
            "execution": {"allow_python_batch": True, "python_batch_size": case.batch_size},
        }
    )


def verify_rows(output: Path, case: Case) -> None:
    index, order = pl.col("id"), pl.col("order")
    lines = order.struct.field("lines")
    xml = case.format is Format.XML
    line = pl.element()
    model = (
        (line.struct.field("quantity") == QUANTITY)
        & (line.struct.field("unit") == "PCE")
        & (
            line.struct.field("seller_item_id" if xml else "item_code")
            == pl.concat_str(pl.lit("SKU-"), line.struct.field("line_id" if xml else "line_number"))
        )
    )
    valid = (
        index.is_between(0, case.rows - 1)
        & (index % case.invalid_every != 0)
        & (index.diff() > 0).fill_null(True)
        & (
            order.struct.field("order_id" if xml else "order_number")
            == pl.concat_str(pl.lit("PO-"), index)
        )
        & (order.struct.field("issue_date" if xml else "order_date") == DATE)
        & (lines.list.len() == case.lines)
        & lines.list.eval(model.fill_null(False)).list.all()
    )
    if (
        not pl.scan_parquet(output)
        .select(valid.fill_null(False).all())
        .collect(engine="streaming")
        .item()
    ):
        raise ValueError("Industry output disagrees with the generated document model")


def verify_diagnostics(errors: Path, case: Case) -> None:
    index = pl.col("record_index")
    matches = (
        index.is_between(0, case.rows - 1)
        & (index % case.invalid_every == 0)
        & (pl.col("code") == case.error)
    )
    ok, rows, distinct = (
        pl.scan_parquet(errors)
        .select(matches.fill_null(False).all().alias("valid"), pl.len(), index.n_unique())
        .collect(engine="streaming")
        .row(0)
    )
    if not ok or rows != case.rejected or distinct != case.rejected:
        raise ValueError("Unexpected Industry diagnostic codes or original positions")


def measure_run(directory: Path, source: Path, case: Case, diagnostics: bool) -> None:
    limit = bytes_or_none(CGROUP / "memory.max")
    if limit is None or bytes_or_none(CGROUP / "memory.swap.max") != 0:
        raise ValueError("Measurement requires a fixed cgroup memory.max with swap disabled")
    config = make_config(directory, source, case, diagnostics)
    registry = PluginRegistry.with_core(
        allowed_external_ids={step.plugin for step in config.steps},
        trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
    )
    errors = None if config.error_handling.sink is None else config.error_handling.sink.path
    with sample_staging(config.sink.path, errors, enabled=True) as staged:
        measurement = Measurement.start()
        report = Pipeline(config, registry=registry).compile().run()
        elapsed = perf_counter() - measurement.started
        metrics = measurement.finish(report.input_rows)
    peak = bytes_or_none(CGROUP / "memory.peak")
    if (
        report.input_rows != case.rows
        or report.rejected_rows != case.rejected
        or report.output_rows != case.rows - case.rejected
        or report.error_counts_by_code != {case.error: case.rejected}
    ):
        raise ValueError(f"Unexpected Industry execution counts: {report.error_counts_by_code}")
    verify_rows(report.output_file, case)
    if report.error_file is not None:
        verify_diagnostics(report.error_file, case)
    utf8_bytes = (
        pl.scan_parquet(source)
        .select(pl.col("document").str.len_bytes().cast(pl.UInt64).sum())
        .collect(engine="streaming")
        .item()
    )
    print(  # noqa: T201
        json.dumps(
            {
                **metrics,
                **asdict(case),
                "diagnostics": diagnostics,
                "rejected": case.rejected,
                "utf8_bytes": utf8_bytes,
                "physical_input_bytes": source.stat().st_size,
                "input_sha256": digest(source),
                "elapsed_seconds": elapsed,
                "rows_per_second": case.rows / elapsed,
                "utf8_bytes_per_second": utf8_bytes / elapsed,
                "cgroup_limit_bytes": limit,
                "cgroup_peak_bytes": peak,
                "sampled_staging_bytes": staged().total_bytes,
                "output_bytes": report.output_file.stat().st_size,
                "output_sha256": digest(report.output_file),
                "diagnostic_sha256": digest(report.error_file) if report.error_file else None,
                "exit_status": 0,
            }
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("generate", "measure"))
    parser.add_argument("directory", type=Path)
    parser.add_argument("--format", type=Format, required=True)
    parser.add_argument("--rows", type=int, required=True)
    parser.add_argument("--lines", type=int, default=1)
    parser.add_argument("--invalid-every", type=int, default=997)
    parser.add_argument("--batch-size", type=int, default=2048)
    parser.add_argument("--diagnostics", action="store_true")
    parser.add_argument("--input", type=Path)
    args = parser.parse_args()
    if args.rows < 1 or args.invalid_every < MIN_INTERVAL or not 1 <= args.lines <= MAX_LINES:
        parser.error("Require positive rows, at least two rows per error, and 1 to 64 order lines")
    case = Case(args.format, args.rows, args.lines, args.invalid_every, args.batch_size)
    args.directory.mkdir(parents=True, exist_ok=True)
    path = args.input if args.input is not None else args.directory / "input.parquet"
    if args.action == "generate":
        generate_input(path, case)
    else:
        measure_run(args.directory, path, case, args.diagnostics)


if __name__ == "__main__":
    main()
