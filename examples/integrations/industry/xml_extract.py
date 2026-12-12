"""Extract an order with a Date and Decimal line amounts."""

# ruff: noqa: T201

from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

ORDER = """<Order xmlns="urn:oasis:names:specification:ubl:schema:xsd:Order-2"
       xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2"
       xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2">
  <cbc:UBLVersionID>2.1</cbc:UBLVersionID>
  <cbc:ID>00042</cbc:ID><cbc:IssueDate>2026-12-11</cbc:IssueDate>
  <cac:BuyerCustomerParty/><cac:SellerSupplierParty/>
  <cac:OrderLine><cac:LineItem>
    <cbc:ID>001</cbc:ID><cbc:Quantity unitCode="C62">2.125</cbc:Quantity>
    <cac:Item><cac:SellersItemIdentification><cbc:ID>SKU-01</cbc:ID>
      </cac:SellersItemIdentification></cac:Item>
  </cac:LineItem></cac:OrderLine>
</Order>"""


def main() -> None:
    source = pl.DataFrame({"xml": [ORDER, ORDER.replace("<cbc:ID>00042</cbc:ID>", ""), None]})
    plugin = "industry.xml.extract"
    step = {
        "id": "order",
        "plugin": plugin,
        "inputs": {"document": "xml"},
        "output": "result",
        "params": {"profile": "ubl_order_2_1"},
    }
    with TemporaryDirectory() as workdir:
        root = Path(workdir)
        input_file = root / "input.parquet"
        errors = root / "issues.ndjson"
        source.write_parquet(input_file)
        config = PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": input_file},
                "steps": [step],
                "execution": {"allow_python_batch": True},
                "sink": {"format": "parquet", "path": root / "output.parquet"},
                "error_handling": {
                    "action": "reject_row",
                    "sink": {"format": "ndjson", "path": errors},
                },
            }
        )
        registry = PluginRegistry.with_core(
            allowed_external_ids={plugin},
            trusted_distributions={"chooong.datamorph-specialized": "0.1.0"},
        )
        report = Pipeline(config, registry=registry).compile().run()
        print(pl.read_parquet(report.output_file)["result"].to_list())
        print(errors.read_text(encoding="utf-8"), end="")


if __name__ == "__main__":
    main()
