# Insurance plugins

Normalize insurer-specific identifiers, validate policy intervals, select
a dated revision and check claim dates. Policy rules and snapshots belong
to the importing application. Start with the
[installation and pipeline quickstart](../../docs/quickstart.md).
See [row diagnostics](../../docs/pipelines.md#reject-individual-rows)
and the [Python API](../../docs/python-api.md). Insurance issue rules omit raw input.

Identifiers in profiles and snapshots use 1–128 ASCII characters, starting
with a letter or digit and continuing with letters, digits or `._/-`.
Workflow dates are Gregorian calendar dates. Supply Date columns to the
steps and `YYYY-MM-DD` strings for dates inside JSON parameters.

## insurance.policy.id.normalize

Map required `policy_id: String` to the imported identifier. Output is a
canonical `String` with leading zeros preserved. Set required `profile`
with `insurer_id` and `version` identifiers. The optional Booleans `trim`,
`uppercase` and `remove_hyphens` each default to false. The plugin trims
ASCII spaces, tabs, CR and LF if configured, then accepts 1–256 ASCII
letters, digits or `._/-`. It applies uppercase, requires and removes the
exact `prefix` when configured, then removes hyphens if requested. `prefix`
is an optional identifier (default null). The result must satisfy the
identifier syntax above and the optional full-match Polars regex
`pattern` (1–128 characters, default null).

A null yields null. A non-null empty ID, invalid input/result, absent
configured prefix or regex mismatch emits `POLICY_ID_INVALID`.
Optional `reference_ids` defaults to an empty list and accepts up to
16,384 strings of 1–256 characters. Compilation rejects invalid reference
IDs or collisions between distinct reference IDs. Use one profile per
insurer; the reference list checks collisions only within that list.

```json
{"id":"clean_policy","plugin":"insurance.policy.id.normalize","inputs":{"policy_id":"imported_id"},
 "output":"policy","params":{"profile":{"insurer_id":"EXAMPLE","version":"v1","trim":true,
 "uppercase":true,"prefix":"EX-","remove_hyphens":true,"pattern":"[0-9]+"}}}
```

`" ex-00-42 "` becomes `"0042"`. `"ZZ-0042"` emits `POLICY_ID_INVALID`.
[Run policy_id_normalize.py](../../examples/integrations/insurance/policy_id_normalize.py)

## insurance.policy.period.validate

Map required `valid_from: Date` and `valid_until: Date` to the policy bounds.
The output is the start as `Date`. Both `end_inclusive` and `allow_open_end`
are required Booleans. A non-null end equal to the start is a one-day
period when inclusive and an empty interval when exclusive. A null end
represents an open interval only when allowed.

- `POLICY_PERIOD_START_MISSING` when the start is null.
- `POLICY_PERIOD_END_MISSING` when the end is null and open ends are disallowed.
- `POLICY_PERIOD_INVALID` when both bounds exist and the end precedes the
  start, or equals it under the exclusive convention.

Both missing-bound events can occur on one row.

```json
{"id":"check_period","plugin":"insurance.policy.period.validate","inputs":{"valid_from":"start","valid_until":"end"},
 "output":"checked_start","params":{"end_inclusive":false,"allow_open_end":true}}
```

Start `2025-01-01` and null end yield `2025-01-01`. The same date in
both columns emits `POLICY_PERIOD_INVALID`.
[Run policy_period_validate.py](../../examples/integrations/insurance/policy_period_validate.py)

## insurance.policy.lookup

Map required `insurer_id: String`, `policy_id: String` and
`reference_date: Date` to an exact, case-sensitive pair and the date
on which the revision must apply. Enable `execution.allow_python_batch`.
The output `Struct` contains `policy_key: String`, `revision: String`,
`valid_from: Date`, nullable `valid_until: Date` and `snapshot_version: String`.

Supply required `end_inclusive` (Boolean) and `snapshot`. The snapshot
has required `source` (up to 128 characters with at least one non-whitespace
character), `version` (identifier) and `entries` (0–16,384 entries).
Each entry requires the identifiers `insurer_id`, `policy_id`,
`policy_key`, `revision` and the date `valid_from`. `valid_until` is an
optional date (null by default). Starts are inclusive. Compilation rejects
reversed, empty or overlapping intervals for a key under the selected end
convention. The selected revision is determined solely by the snapshot,
key and date; prepare policy changes and cancellations in the snapshot.

Any null input yields null. `POLICY_UNKNOWN` means the non-null key pair
is absent, including an empty key. `POLICY_REVISION_MISSING` means the pair
exists but the date precedes the first interval, falls in a gap or
follows the last covered date.

```json
{"id":"find_revision","plugin":"insurance.policy.lookup","output":"policy_revision",
 "inputs":{"insurer_id":"insurer","policy_id":"policy","reference_date":"as_of"},
 "params":{"end_inclusive":false,"snapshot":{"source":"Example","version":"policies-1","entries":[
   {"insurer_id":"EXAMPLE","policy_id":"0042","policy_key":"policy-42","revision":"r2","valid_from":"2025-03-01"}]}}}
```

`(EXAMPLE, 0042, 2025-03-01)` yields revision `r2`, a null end and
`snapshot_version: "policies-1"`. For the same key on `2025-02-28` the
step emits `POLICY_REVISION_MISSING`.
[Run policy_lookup.py](../../examples/integrations/insurance/policy_lookup.py)

## insurance.claim.dates.validate

Map required `event_date`, `reported_on`, `valid_from` and `valid_until`
to `Date` columns. The output is the event date as `Date`. Required Boolean
`end_inclusive` controls the upper bound. The lower bound is inclusive.
Comparisons involving a null are skipped individually. A null event
yields null. Validate period consistency with the period plugin if needed.

- `CLAIM_EVENT_OUTSIDE_PERIOD` when the event is earlier than the available
  start or later than the available end (at or later than it for an exclusive end).
- `CLAIM_REPORTED_BEFORE_EVENT` when both dates exist and the report precedes the event.

These checks are independent and may both emit an event for the same row.

```json
{"id":"check_claim","plugin":"insurance.claim.dates.validate","output":"checked_date",
 "inputs":{"event_date":"event","reported_on":"reported","valid_from":"start","valid_until":"end"},
 "params":{"end_inclusive":false}}
```

For `[2025-01-01, 2025-03-01)`, an event on `2025-02-01` reported that
day passes. An event on `2025-03-01` reported on `2025-02-28` emits both codes.
[Run claim_dates_validate.py](../../examples/integrations/insurance/claim_dates_validate.py) ·
[Run the combined vehicle claim example](../../examples/integrations/insurance/vehicle_claim.py)
