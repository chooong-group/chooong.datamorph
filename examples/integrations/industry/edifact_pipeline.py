"""Use a local UNECE directory to change and extract a purchase-order item."""

# ruff: noqa: T201

from argparse import ArgumentParser
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry
from chooong.datamorph_specialized.edifact_directory import load_d96a

ORDER = (
    "UNB+UNOC:3+SUPPLIER+BUYER+261213:1200+I1'"
    "UNH+42+ORDERS:D:96A:UN'BGM+220+PO-42+9'DTM+137:20261213:102'"
    "LIN+1++SEAL-25:SA'QTY+21:2:PCE'UNS+S'CNT+2:1'UNT+8+42'UNZ+1+I1'"
)


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, help="Local original d96a.zip")
    args = parser.parse_args()
    registry = PluginRegistry.with_core(edifact_directory=load_d96a(args.archive))
    supplier_item = {"segment": "LIN", "element": 3, "qualifier": "SA", "qualifier_component": 2}
    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_path = root / "orders.parquet"
        pl.DataFrame({"wire": [ORDER, ORDER.replace("CNT+2:1", "CNT+2:9")]}).write_parquet(
            input_path
        )
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": input_path},
                "sink": {"format": "parquet", "path": root / "items.parquet"},
                "execution": {"allow_python_batch": True},
                "error_handling": {"action": "reject_row"},
                "steps": [
                    {
                        "id": "set_item",
                        "plugin": "industry.edifact.transform",
                        "inputs": {"message": "wire"},
                        "output": "updated_order",
                        "params": {
                            "replacements": [{"field": supplier_item, "value": "SEAL+EPDM-25"}]
                        },
                    },
                    {
                        "id": "extract_item",
                        "plugin": "industry.edifact.extract",
                        "inputs": {"message": "updated_order"},
                        "output": "item_codes",
                        "params": {"field": supplier_item},
                    },
                ],
            }
        )
        report = Pipeline(config, registry).compile().run()
        print(pl.read_parquet(report.output_file)["item_codes"].to_list())
        print(report.error_counts_by_code)


if __name__ == "__main__":
    main()
