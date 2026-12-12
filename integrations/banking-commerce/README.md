# DataMorph Banking and Commerce plugins

This optional wheel registers entry points for offline IBAN, BIC, GTIN and
supplier SKU processing. The host must approve each plugin ID with
`PluginRegistry.with_core(allowed_external_ids={...})` before running a
pipeline that references it.

Build from the DataMorph checkout with `uv build --wheel integrations/banking-commerce`.
Install the resulting wheel alongside the matching `chooong.datamorph` wheel.
The [Banking and Commerce plugin reference](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/standard-plugins.md)
documents parameters, reference data and diagnostics.
