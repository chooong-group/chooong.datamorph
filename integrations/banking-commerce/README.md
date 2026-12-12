# Banking and Commerce plugins

Package `chooong.datamorph-domains`

| Plugin ID | Input roles → output | Rules and diagnostics |
| --- | --- | --- |
| `banking.iban.normalize` | `value: String → String` | Uppercases ASCII letters and removes spaces. Set `spaces: "ascii"` for ASCII space only. The default also removes NBSP and narrow NBSP. Empty output or forbidden characters report `IBAN_FORMAT_INVALID`. |
| `banking.iban.validate` | `value: String → String` | Checks canonical syntax, national BBAN layout and Mod-97. Takes `registry_version` and `formats` with `country` and `bban` per entry. Returns the original IBAN. Codes `IBAN_FORMAT_INVALID`, `IBAN_COUNTRY_UNSUPPORTED`, `IBAN_CHECKSUM_INVALID`. |
| `banking.bic.validate` | `value: String → String` | Checks an 8-character BIC or 11-character BIC with branch code and an assigned ISO 3166-1 country. Returns the original BIC. Codes `BIC_FORMAT_INVALID`, `BIC_COUNTRY_UNSUPPORTED`. |
| `commerce.gtin.validate` | `value: String → String` | Checks 8, 12, 13 or 14 ASCII digits and the GS1 check digit. Preserves width and leading zeros. Codes `GTIN_FORMAT_INVALID`, `GTIN_CHECKSUM_INVALID`. |
| `commerce.gtin.normalize` | `value: String → String` | Validates the GTIN and pads it to 14 digits with leading zeros. Uses the same error codes as validation. |
| `commerce.sku.lookup` | `supplier: String`, `sku: String → String` | Resolves the exact pair using `catalog_version` and `entries` with `supplier`, `sku` and `product`. Duplicate pairs fail compilation. An absent pair reports `SKU_UNKNOWN`. |

## Run from the checkout

```bash
uv sync --frozen
uv build --wheel --out-dir dist/domains integrations/banking-commerce
uv pip install --no-deps dist/domains/chooong_datamorph_domains-*.whl
```

The host passes the registry to `Pipeline(config, registry=registry)`. Use the
same plugin ID in the step's `plugin` field. All six plugins use native Polars
expressions and propagate nulls. Banking diagnostics omit raw input values.

## Validate IBANs from a Parquet file

Save this as `example.py` and run `uv run --frozen --no-sync python example.py`.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

plugin_id = "banking.iban.validate"
registry = PluginRegistry.with_core(allowed_external_ids={plugin_id})

with TemporaryDirectory() as directory:
    source = Path(directory) / "input.parquet"
    target = Path(directory) / "output.parquet"
    pl.DataFrame({"iban": ["DE89370400440532013000", "DE88370400440532013000"]}).write_parquet(
        source
    )

    step = Step(
        id="checked_iban",
        plugin=plugin_id,
        inputs={"value": "iban"},
        output="checked_iban",
        params={
            "registry_version": "example-de",
            "formats": [{"country": "DE", "bban": "18!n"}],
        },
    )
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "steps": [step],
            "sink": {"format": "parquet", "path": target},
            "error_handling": {"action": "reject_row"},
        }
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["checked_iban"].to_list())
    print(
        "Errors by code:", {str(code): count for code, count in report.error_counts_by_code.items()}
    )
```

Expected output

```text
['DE89370400440532013000']
Errors by code: {'IBAN_CHECKSUM_INVALID': 1}
```

## Standalone examples

| Script | Result and diagnostics |
| --- | --- |
| [IBAN normalization](../../examples/integrations/banking/iban_normalize.py) | `de89 3704 0044 0532 0130 00` becomes `DE89370400440532013000`. A hyphenated value reports `IBAN_FORMAT_INVALID`. |
| [IBAN validation](../../examples/integrations/banking/iban_validate.py) | The valid GB IBAN passes through. The changed check digits report `IBAN_CHECKSUM_INVALID`. |
| [BIC validation](../../examples/integrations/banking/bic_validate.py) | `A1BCDE00` and `ABCDGB00XXX` pass through. The `ZZ` country reports `BIC_COUNTRY_UNSUPPORTED`. |
| [GTIN validation](../../examples/integrations/commerce/gtin_validate.py) | `036000291452` keeps its original width. The changed 13-digit GTIN reports `GTIN_CHECKSUM_INVALID`. |
| [GTIN normalization](../../examples/integrations/commerce/gtin_normalize.py) | GTIN-8 `96385074` becomes `00000096385074`. |
| [SKU lookup](../../examples/integrations/commerce/sku_lookup.py) | SKU `001` resolves to `P-100` for supplier A and `P-200` for supplier B. An unlisted pair reports `SKU_UNKNOWN`. |

National IBAN formats are supplied by the host. For the BBAN notation and
reference sources, see the [Banking and Commerce reference](../../docs/standard-plugins.md#banking-and-commerce).
