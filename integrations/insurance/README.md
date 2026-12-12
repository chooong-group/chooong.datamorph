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
`PluginRegistry.with_core(allowed_external_ids={"insurance.policy.lookup"}, trusted_distributions={"chooong.datamorph-insurance": "0.1.0"})`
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

## Examples

Copy any Python block to `example.py` and run `uv run --frozen --no-sync python example.py`.

| Plugin ID | Example | Script |
| --- | --- | --- |
| `insurance.policy.id.normalize` | [Policy ID](#policy-id) | [`policy_id_normalize.py`](../../examples/integrations/insurance/policy_id_normalize.py) |
| `insurance.policy.period.validate` | [Policy period](#policy-period) | [`policy_period_validate.py`](../../examples/integrations/insurance/policy_period_validate.py) |
| `insurance.policy.lookup` | [Policy lookup](#policy-lookup) | [`policy_lookup.py`](../../examples/integrations/insurance/policy_lookup.py) |
| `insurance.claim.dates.validate` | [Claim dates](#claim-dates) | [`claim_dates_validate.py`](../../examples/integrations/insurance/claim_dates_validate.py) |

- [Vehicle claim](../../examples/integrations/insurance/vehicle_claim.py) · With the automotive wheel installed, the staged row has validated vehicle key `1M8GDM9AXKP042788` and revision `r2`. A second row reports `CLAIM_REPORTED_BEFORE_EVENT`.

### Policy ID

<details>
<summary>Python and expected output</summary>

```python
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame({"policy": [" ab-00-42 ", "NO-7"]})
plugin_id = "insurance.policy.id.normalize"
step = {
    "id": "policy_id_normalize",
    "plugin": plugin_id,
    "inputs": {"policy_id": "policy"},
    "output": "result",
    "params": {
        "profile": {
            "insurer_id": "INS-A",
            "pattern": "[0-9]{4}",
            "prefix": "AB-",
            "remove_hyphens": True,
            "trim": True,
            "uppercase": True,
            "version": "ids-1",
        }
    },
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-insurance": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["result"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
['0042']
Errors by code: {'POLICY_ID_INVALID': 1}
```

</details>

### Policy period

<details>
<summary>Python and expected output</summary>

```python
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame(
    {"start": [date(2025, 1, 1), date(2025, 1, 1)], "end": [None, date(2025, 1, 1)]}
)
plugin_id = "insurance.policy.period.validate"
step = {
    "id": "policy_period_validate",
    "plugin": plugin_id,
    "inputs": {"valid_from": "start", "valid_until": "end"},
    "output": "result",
    "params": {"allow_open_end": True, "end_inclusive": False},
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-insurance": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["result"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
[datetime.date(2025, 1, 1)]
Errors by code: {'POLICY_PERIOD_INVALID': 1}
```

</details>

### Policy lookup

<details>
<summary>Python and expected output</summary>

```python
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry, Step

plugin_id = "insurance.policy.lookup"
registry = PluginRegistry.with_core(
    allowed_external_ids={plugin_id}, trusted_distributions={"chooong.datamorph-insurance": "0.1.0"}
)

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
        id="policy_lookup",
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

</details>

### Claim dates

<details>
<summary>Python and expected output</summary>

```python
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from chooong.datamorph import Pipeline, PipelineConfig
from chooong.datamorph.plugins import PluginRegistry

source = pl.DataFrame(
    {
        "event": [date(2025, 2, 1), date(2025, 3, 1)],
        "reported": [date(2025, 2, 2), date(2025, 2, 28)],
        "start": [date(2025, 1, 1)] * 2,
        "end": [date(2025, 3, 1)] * 2,
    }
)
plugin_id = "insurance.claim.dates.validate"
step = {
    "id": "claim_dates_validate",
    "plugin": plugin_id,
    "output": "result",
    "inputs": {
        "event_date": "event",
        "reported_on": "reported",
        "valid_from": "start",
        "valid_until": "end",
    },
    "params": {"end_inclusive": False},
}

with TemporaryDirectory() as directory:
    input_file = Path(directory) / "input.parquet"
    output_file = Path(directory) / "output.parquet"
    source.write_parquet(input_file)
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": input_file},
            "steps": [step],
            "sink": {"format": "parquet", "path": output_file},
            "error_handling": {"action": "reject_row"},
        }
    )
    registry = PluginRegistry.with_core(
        allowed_external_ids={plugin_id},
        trusted_distributions={"chooong.datamorph-insurance": "0.1.0"},
    )
    report = Pipeline(config, registry=registry).compile().run()
    print(pl.read_parquet(report.output_file)["result"].to_list())
    errors = {str(code): count for code, count in sorted(report.error_counts_by_code.items())}
    print("Errors by code:", errors)
```

Expected output

```text
[datetime.date(2025, 2, 1)]
Errors by code: {'CLAIM_EVENT_OUTSIDE_PERIOD': 1, 'CLAIM_REPORTED_BEFORE_EVENT': 1}
```

</details>
