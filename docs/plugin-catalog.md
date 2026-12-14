# Plugin catalog

Query the installed registry for plugin IDs, execution backends and parameter
schemas. Use the registry passed to your pipeline when you configure a
pseudonymization key, supply an EDIFACT directory or approve third-party plugins.

```python
from chooong.datamorph.plugins import PluginRegistry

registry = PluginRegistry.with_core()
for plugin_id in registry.plugin_ids:
    manifest = registry.manifest(plugin_id)
    print(plugin_id, manifest.backend.value)

schema = registry.manifest("commerce.gtin.normalize").params_model.model_json_schema()
print(schema)
```

| Area | Guides |
| --- | --- |
| Core transformations | [Pipelines](pipelines.md) and [standard plugins](standard-plugins.md) |
| Banking and commerce | [IBAN, BIC, GTIN and supplier SKU](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/banking-commerce/README.md) |
| Finance | [Amount precision and historical FX](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/finance/README.md) |
| Tax, geo and industry | [VAT, coordinates, EDIFACT and UBL XML](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/tax-geo-industry/README.md) |
| Insurance | [Policies and claims](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/insurance/README.md) |
| Automotive | [VINs and odometers](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/automotive/README.md) |
| Electronics | [Part numbers, BOMs, component values and declarations](https://github.com/chooong-group/chooong.datamorph/blob/main/integrations/electronics/README.md) |
| Reference plugins | [Rust and third-party Python batch](plugins.md#checked-int64-increment) |

The [example index](https://github.com/chooong-group/chooong.datamorph/blob/main/examples/README.md)
links each ID to a runnable script with sample data. Python batch plugins
require [execution opt-in](using-plugins.md#enable-python-batch-execution).
