"""Write a Polars expression plugin that checks both limits on an order."""

# ruff: noqa: T201

from collections.abc import Mapping
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl
from pydantic import BaseModel

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import (
    PLUGIN_API_VERSION,
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBackend,
    PluginKind,
    PluginManifest,
    PluginRegistry,
)


class OrderLimits(BaseModel):
    max_per_order: int


def check_order(inputs: Mapping[str, pl.Expr], params: OrderLimits) -> ExpressionResult:
    requested = inputs["requested"]
    field = requested.meta.output_name()
    return ExpressionResult(
        value=requested,
        issues=(
            IssueRule(
                (requested > params.max_per_order).fill_null(False),
                "ORDER_LIMIT_EXCEEDED",
                "Quantity exceeds the per-order limit",
                field=field,
                raw_value=requested,
            ),
            IssueRule(
                (requested > inputs["stock"]).fill_null(False),
                "INSUFFICIENT_STOCK",
                "Quantity exceeds available stock",
                field=field,
                raw_value=requested,
            ),
        ),
    )


order_limits = ExpressionPlugin(
    manifest=PluginManifest(
        name="example.order_limits",
        api_version=PLUGIN_API_VERSION,
        kind=PluginKind.EXPRESSION,
        backend=PluginBackend.POLARS,
        params_model=OrderLimits,
        input_roles=("requested", "stock"),
        input_dtypes=(InputDType("requested", pl.Int64()), InputDType("stock", pl.Int64())),
        streamable=True,
        deterministic=True,
        row_preserving=True,
        emits_issues=True,
    ),
    build=check_order,
)


def main() -> None:
    with TemporaryDirectory() as workdir:
        directory = Path(workdir)
        source = directory / "orders.parquet"
        pl.DataFrame({"quantity": [2, 8], "available": [3, 4]}).write_parquet(source)

        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": source},
                "steps": [
                    {
                        "id": "check_order",
                        "plugin": "example.order_limits",
                        "inputs": {"requested": "quantity", "stock": "available"},
                        "output": "quantity",
                        "params": {"max_per_order": 5},
                    }
                ],
                "sink": {"format": "parquet", "path": directory / "accepted.parquet"},
                "error_handling": {"action": "reject_row"},
            }
        )
        registry = PluginRegistry([order_limits])
        report = Pipeline(config, registry=registry).compile().run()
        print(f"Accepted {report.output_rows}, rejected {report.rejected_rows}.")
        print(f"{report.error_count} issues: {dict(report.error_counts_by_code)}")


if __name__ == "__main__":
    main()
