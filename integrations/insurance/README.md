# Insurance plugins

Package `chooong.datamorph-insurance`

| Plugin ID | Input roles → output | Rules and diagnostics |
| --- | --- | --- |
| `insurance.policy.id.normalize` | `policy_id: String → String` | Applies one insurer's ID profile and preserves leading zeros. `POLICY_ID_INVALID` marks a malformed ID. Distinct reference IDs that normalize to the same value fail compilation. |
| `insurance.policy.period.validate` | `valid_from`, `valid_until` as `Date → Date` | Returns `valid_from`. `end_inclusive` sets whether equal start and end form a one-day period or an empty interval. `allow_open_end` controls whether a null end is allowed. Codes `POLICY_PERIOD_START_MISSING`, `POLICY_PERIOD_END_MISSING`, `POLICY_PERIOD_INVALID`. |
| `insurance.policy.lookup` | `insurer_id`, `policy_id` as `String`, `reference_date: Date → Struct` | Selects the revision in effect for the exact insurer, policy ID and date. Returns `policy_key: String`, `revision: String`, `valid_from: Date`, nullable `valid_until: Date` and `snapshot_version: String`. Codes `POLICY_UNKNOWN`, `POLICY_REVISION_MISSING`. |
| `insurance.claim.dates.validate` | `event_date`, `reported_on`, `valid_from`, `valid_until` as `Date → Date` | Returns the event date. Checks it against each available boundary and checks whether the report predates it. An event can produce both `CLAIM_EVENT_OUTSIDE_PERIOD` and `CLAIM_REPORTED_BEFORE_EVENT`. |

## Run from the checkout

```bash
uv sync --frozen
uv build --wheel --out-dir dist/insurance integrations/insurance
uv pip install --no-deps dist/insurance/chooong_datamorph_insurance-*.whl
```

Use the selected ID in the step's `plugin` field. Pass
`PluginRegistry.with_core(allowed_external_ids={"insurance.policy.lookup"})`
to `Pipeline(config, registry=...)`. Include `execution.allow_python_batch`
for the lookup. Use Parquet for the revision struct. Row diagnostics omit
raw values.

## Profiles and snapshots

For ID normalization, set `params.profile.insurer_id` and `version`. Optional
`trim`, `uppercase`, `prefix` and `remove_hyphens` apply in that order. A
configured `prefix` must be present. The optional `pattern` is a full-match
Polars regex checked against the canonical ID. Supply `reference_ids` to
check the same normalization for collisions before a run. Configure one
normalization step per insurer profile.

Set `end_inclusive` explicitly for period validation, revision lookup and
claim checks. The start is inclusive. A null end in a revision represents an
open interval. The lookup takes a `snapshot` with `source`, `version` and
up to 16,384 `entries`. Each entry supplies `insurer_id`, `policy_id`,
`policy_key`, `revision`, `valid_from` and optionally `valid_until`.
Snapshot dates use `YYYY-MM-DD`. Overlapping intervals for the same key fail
compilation. Prepare cancellation and amendment boundaries in the source
snapshot. The result identifies the effective record and snapshot used.

## Look up the policy revision in effect on a date

Save this as `example.py` and run `uv run --frozen --no-sync python example.py`.

```python
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

plugin_id = "insurance.policy.lookup"
registry = PluginRegistry.with_core(allowed_external_ids={plugin_id})

with TemporaryDirectory() as directory:
    source = Path(directory) / "input.parquet"
    target = Path(directory) / "output.parquet"
    pl.DataFrame(
        {
            "insurer": ["INS-A"] * 3,
            "policy": ["0042", "0042", "9999"],
            "as_of": [date(2025, 2, 28), date(2025, 3, 1), date(2025, 3, 1)],
        }
    ).write_parquet(source)

    step = Step(
        id="effective_revision",
        plugin=plugin_id,
        inputs={"insurer_id": "insurer", "policy_id": "policy", "reference_date": "as_of"},
        output="effective_revision",
        params={
            "end_inclusive": False,
            "snapshot": {
                "source": "example",
                "version": "policies-1",
                "entries": [
                    {
                        "insurer_id": "INS-A",
                        "policy_id": "0042",
                        "policy_key": "policy-42",
                        "revision": "r1",
                        "valid_from": "2025-01-01",
                        "valid_until": "2025-03-01",
                    },
                    {
                        "insurer_id": "INS-A",
                        "policy_id": "0042",
                        "policy_key": "policy-42",
                        "revision": "r2",
                        "valid_from": "2025-03-01",
                    },
                ],
            },
        },
    )
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "steps": [step],
            "sink": {"format": "parquet", "path": target},
            "error_handling": {"action": "reject_row"},
            "execution": {"allow_python_batch": True},
        }
    )
    report = Pipeline(config, registry=registry).compile().run()
    for row in pl.read_parquet(report.output_file).to_dicts():
        revision = row["effective_revision"]
        print(
            row["as_of"], revision["policy_key"], revision["revision"], revision["snapshot_version"]
        )
    print(
        "Errors by code:", {str(code): count for code, count in report.error_counts_by_code.items()}
    )
```

Expected output

```text
2025-02-28 policy-42 r1 policies-1
2025-03-01 policy-42 r2 policies-1
Errors by code: {'POLICY_UNKNOWN': 1}
```

## Standalone examples

| Script | Result and diagnostics |
| --- | --- |
| [Policy ID](../../examples/integrations/insurance/policy_id_normalize.py) | ` ab-00-42 ` becomes `0042`. An ID without the configured prefix reports `POLICY_ID_INVALID`. |
| [Policy period](../../examples/integrations/insurance/policy_period_validate.py) | The open-ended interval returns `2025-01-01`. An equal exclusive end reports `POLICY_PERIOD_INVALID`. |
| [Policy lookup](../../examples/integrations/insurance/policy_lookup.py) | On `2025-03-01`, policy `0042` resolves to revision `r2`, with an open end and snapshot `policies-1`. The missing policy reports `POLICY_UNKNOWN`. |
| [Claim dates](../../examples/integrations/insurance/claim_dates_validate.py) | One event passes. An event at the exclusive end with an earlier report generates both claim codes. |
| [Vehicle claim](../../examples/integrations/insurance/vehicle_claim.py) | With the automotive wheel installed, the staged row has validated vehicle key `1M8GDM9AXKP042788` and revision `r2`. A second row reports `CLAIM_REPORTED_BEFORE_EVENT`. |
