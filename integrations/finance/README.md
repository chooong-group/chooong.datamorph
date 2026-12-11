# DataMorph Finance plugins

This optional wheel registers entry points for currency exponents, amount
scale validation and dated exchange rates. Finance uses the same Core
fixed-point implementation and expects the matching `chooong.datamorph`
wheel built from the same revision. The host approves each plugin ID and
provides the reference snapshots.

Build from the checkout with `uv build --wheel integrations/finance`. The
[Finance reference](https://github.com/chooong-group/chooong.datamorph/blob/main/docs/finance-plugins.md)
documents the schemas, error codes and snapshot configuration.
