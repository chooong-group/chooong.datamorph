"""Try an individual DataMorph plugin or run all bundled Core examples."""

# ruff: noqa: T201

from argparse import ArgumentParser
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Final

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

RUST_INCREMENT: Final = "reference.rust.increment"
PYTHON_INCREMENT: Final = "reference.python_batch.increment"


@dataclass(frozen=True, slots=True)
class Example:
    source: pl.DataFrame
    step: Step


def expression(
    plugin: str,
    data: pl.DataFrame | pl.Series,
    params: dict[str, object] | None = None,
    *,
    inputs: dict[str, str] | None = None,
) -> Example:
    columns = data.to_frame() if isinstance(data, pl.Series) else data
    step = Step.model_validate(
        {
            "id": "demo",
            "plugin": f"core.{plugin}",
            "inputs": {"value": "value"} if inputs is None else inputs,
            "output": "result",
            "params": {} if params is None else params,
        }
    )
    return Example(columns, step)


def projection(plugin: str, data: pl.DataFrame, params: dict[str, object]) -> Example:
    return Example(
        data,
        Step.model_validate({"id": "demo", "plugin": f"core.columns.{plugin}", "params": params}),
    )


def text_examples() -> tuple[Example, ...]:
    words = pl.Series("value", ["  Straße  ", "e\u0301", None, ""], dtype=pl.String)
    stock = pl.Series("value", ["SKU-123", "SKU-x", None], dtype=pl.String)
    labels = pl.DataFrame({"first": ["Ada", None], "last": ["Lovelace", "Hopper"]})
    return (
        expression("text.strip", words),
        expression("text.upper", words),
        expression("text.lower", words),
        expression("text.normalize", words, {"form": "NFC"}),
        expression(
            "text.replace",
            stock,
            {"pattern": r"SKU-([0-9]+)", "replacement": "${1}", "regex": True},
        ),
        expression(
            "text.concat", labels, {"columns": ["first", "last"], "separator": " "}, inputs={}
        ),
        expression("null.normalize", words, {"values": ["", "N/A"]}),
        expression("validate.regex", stock, {"pattern": r"\ASKU-[0-9]+\z"}),
    )


def numeric_examples() -> tuple[Example, ...]:
    quantity = pl.Series("value", [2, None, 12], dtype=pl.Int64)
    amounts = pl.Series(
        "value", [Decimal("1234.565"), Decimal("-1.235"), None], dtype=pl.Decimal(10, 3)
    )
    german: dict[str, object] = {"decimal_separator": ",", "grouping_separator": "."}
    euro: dict[str, object] = {**german, "currency": "EUR", "symbol": "€", "placement": "suffix"}
    return (
        expression("cast", pl.Series("value", ["2", "12x", None]), {"dtype": "Int64"}),
        expression("fill_null", quantity, {"value": 0}),
        expression("validate.required", quantity),
        expression("validate.range", quantity, {"minimum": 0, "maximum": 10}),
        expression(
            "number.parse_decimal",
            pl.Series("value", ["1.234,50", "12.34,50", None]),
            {**german, "precision": 10, "scale": 2},
        ),
        expression(
            "money.parse",
            pl.Series("value", ["1.234,50 €", "1.234,50 $", None]),
            {**euro, "precision": 10, "scale": 2},
        ),
        expression("money.format", amounts, euro),
        expression("money.round", amounts, {"scale": 2, "mode": "half_to_even"}),
        expression(
            "currency.normalize",
            pl.Series("value", [" eur ", "€", "US Dollar", "?", None]),
            {"aliases": {"€": "EUR", "US Dollar": "USD"}},
        ),
    )


def temporal_examples() -> tuple[Example, ...]:
    calendar = pl.Series("value", [date(2026, 1, 31), date(2026, 12, 31), None], dtype=pl.Date)
    dates = pl.DataFrame(
        {"ordered": calendar, "shipped": [date(2026, 2, 1), date(2026, 12, 30), None]}
    )
    local_times = pl.Series(
        "value",
        [
            datetime.fromisoformat(value)
            for value in ("2026-03-29T02:30", "2026-10-25T02:30", "2026-12-31T15:30")
        ],
        dtype=pl.Datetime("us"),
    )
    instants = pl.Series(
        "value", [datetime(2026, 12, 31, 14, 30, tzinfo=UTC), None], dtype=pl.Datetime("us", "UTC")
    )
    return (
        expression(
            "date.parse",
            pl.Series("value", ["31.12.2026", "31.02.2026", None]),
            {"format": "%d.%m.%Y"},
        ),
        expression("date.format", calendar, {"format": "%d.%m.%Y"}),
        expression("date.add", calendar, {"months": 1}),
        expression("date.diff", dates, inputs={"start": "ordered", "end": "shipped"}),
        expression("date.extract", calendar, {"part": "iso_week"}),
        expression(
            "datetime.parse",
            pl.Series("value", ["2026-12-31T15:30:00+01:00", "2026-12-31T13:30:00Z", None]),
            {"format": "%Y-%m-%dT%H:%M:%S%:z"},
        ),
        expression(
            "timezone.localize",
            local_times,
            {"timezone": "Europe/Berlin", "ambiguous": "earliest", "nonexistent": "error"},
        ),
        expression("timezone.convert", instants, {"timezone": "Europe/Berlin"}),
        expression(
            "validate.compare",
            dates,
            {"operator": "ge"},
            inputs={"value": "shipped", "other": "ordered"},
        ),
    )


def structure_examples() -> tuple[Example, ...]:
    articles = pl.Series("value", ["A-01", "A-02", "?", None], dtype=pl.String)
    labels = pl.DataFrame({"id": [1, 2], "name": ["Ada", "Grace"]})
    decisions = pl.DataFrame(
        {
            "primary": ["A", "B", "C"],
            "fallback": ["X", "Y", "Z"],
            "take_primary": [True, False, None],
        }
    )
    records = pl.DataFrame(
        {"value": [{"country": "DE", "region": "BE"}, None]},
        schema={"value": pl.Struct({"country": pl.String, "region": pl.String})},
    )
    return (
        expression("mapping.replace", articles, {"mapping": {"A-01": "ERP-1"}}),
        expression(
            "lookup",
            articles,
            {"version": "2026-12", "mapping": {"A-01": "ERP-1", "A-02": "ERP-2"}},
        ),
        expression(
            "conditional.when",
            decisions,
            inputs={"condition": "take_primary", "then": "primary", "otherwise": "fallback"},
        ),
        projection("rename", labels, {"mapping": {"name": "customer"}}),
        projection("select", labels, {"columns": ["name"]}),
        expression("columns.split", articles, {"separator": "-", "fields": ["group", "article"]}),
        expression("struct.field", records, {"field": "country"}),
    )


def increment_example(plugin: str) -> Example:
    source = pl.DataFrame({"value": [0, None, 2**63 - 1]}, schema={"value": pl.Int64})
    step = Step.model_validate(
        {"id": "demo", "plugin": plugin, "inputs": {"value": "value"}, "output": "result"}
    )
    return Example(source, step)


def run(example: Example, *, explain: bool) -> None:
    external = example.step.plugin == PYTHON_INCREMENT
    registry = PluginRegistry.with_core(allowed_external_ids={PYTHON_INCREMENT} if external else ())
    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        source = root / "input.parquet"
        example.source.write_parquet(source)
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": source},
                "steps": [example.step],
                "sink": {"format": "parquet", "path": root / "output.parquet"},
                "error_handling": {
                    "action": "reject_row",
                    "sink": {"format": "ndjson", "path": root / "errors.ndjson"},
                },
                "execution": {"allow_python_batch": external},
            }
        )
        print(f"\n{example.step.plugin}\n{example.step.model_dump_json(indent=2)}")
        print(example.source)
        plan = Pipeline(config, registry=registry).compile()
        if explain:
            print(plan.explain())
        report = plan.run()
        print(pl.read_parquet(report.output_file))
        counts = {str(code): count for code, count in report.error_counts_by_code.items()}
        print(f"Accepted {report.output_rows}/{report.input_rows}; issues: {counts}")
        print((root / "errors.ndjson").read_text(encoding="utf-8"), end="")


def main(argv: Sequence[str] | None = None) -> None:
    core = (*text_examples(), *numeric_examples(), *temporal_examples(), *structure_examples())
    examples = {example.step.plugin: example for example in core}
    examples.update(
        {plugin: increment_example(plugin) for plugin in (RUST_INCREMENT, PYTHON_INCREMENT)}
    )
    parser = ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--list", action="store_true", help="List example plugin IDs")
    action.add_argument("--all", action="store_true", help="Run all Core plugins")
    action.add_argument("--plugin", choices=sorted(examples), help="Run one example")
    parser.add_argument("--explain", action="store_true", help="Show the compiled pipeline plan")
    args = parser.parse_args(argv)
    if args.list:
        print("\n".join(sorted(examples)))
    elif args.all:
        for example in core:
            run(example, explain=args.explain)
    else:
        if (
            args.plugin == PYTHON_INCREMENT
            and PYTHON_INCREMENT
            not in PluginRegistry.with_core(allowed_external_ids={PYTHON_INCREMENT}).plugin_ids
        ):
            parser.error("install the external batch plugin first (see docs/plugins.md)")
        run(examples[args.plugin], explain=args.explain)


if __name__ == "__main__":
    main()
