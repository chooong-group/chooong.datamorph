"""Policy identifier, interval, revision and claim-date operations."""

from bisect import bisect_right
from collections.abc import Mapping
from dataclasses import asdict, dataclass, replace
from datetime import date
from enum import StrEnum
from functools import cached_property
from types import MappingProxyType
from typing import Annotated, Final, Self

import polars as pl
from pydantic import Field, field_validator, model_validator

from chooong.datamorph.core.plugin_api import _PluginBindingError
from chooong.datamorph.plugins import (
    BatchInput,
    BatchIssue,
    BatchResult,
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBackend,
    PythonBatchPlugin,
)
from chooong.datamorph.plugins.common import _check_pattern, _IsoDate, _manifest, _Params

_POLICY: Final = "policy_id"
_INSURER: Final = "insurer_id"
_START: Final = "valid_from"
_END: Final = "valid_until"
_WHEN: Final = "reference_date"
_EVENT: Final = "event_date"
_REPORTED: Final = "reported_on"
_MAX_ENTRIES: Final = 16_384
_IDENTIFIER = Annotated[str, Field(pattern=r"\A[A-Za-z0-9][A-Za-z0-9._/-]{0,127}\z")]
_RAW_ID = Annotated[str, Field(min_length=1, max_length=256)]


class _Code(StrEnum):
    ID_INVALID = "POLICY_ID_INVALID"
    START_MISSING = "POLICY_PERIOD_START_MISSING"
    PERIOD_INVALID = "POLICY_PERIOD_INVALID"
    END_MISSING = "POLICY_PERIOD_END_MISSING"
    UNKNOWN = "POLICY_UNKNOWN"
    REVISION_MISSING = "POLICY_REVISION_MISSING"
    EVENT_OUTSIDE = "CLAIM_EVENT_OUTSIDE_PERIOD"
    REPORTED_EARLY = "CLAIM_REPORTED_BEFORE_EVENT"


class _IdProfile(_Params):
    insurer_id: _IDENTIFIER
    version: _IDENTIFIER
    trim: bool = False
    uppercase: bool = False
    remove_hyphens: bool = False
    prefix: _IDENTIFIER | None = None
    pattern: Annotated[str, Field(min_length=1, max_length=128)] | None = None
    reference_ids: Annotated[list[_RAW_ID], Field(max_length=_MAX_ENTRIES)] = Field(
        default_factory=list
    )

    @field_validator("pattern")
    @classmethod
    def check_pattern(cls, pattern: str | None) -> str | None:
        if pattern is None:
            return None
        full = rf"\A(?:{pattern})\z"
        try:
            _check_pattern(full)
        except _PluginBindingError:
            raise ValueError("The insurer profile contains an invalid regex") from None
        return full


class _IdParams(_Params):
    profile: _IdProfile

    @model_validator(mode="after")
    def check_reference_ids(self) -> Self:
        raw = sorted(set(self.profile.reference_ids))
        if raw:
            normalized = (
                pl.DataFrame({_POLICY: raw})
                .select(_canonical_id(pl.col(_POLICY), self.profile))
                .to_series()
            )
            if normalized.null_count():
                raise ValueError("A reference policy ID fails the configured profile")
            if normalized.n_unique() != len(raw):
                raise ValueError("The profile maps distinct reference policy IDs to the same ID")
        return self


def _canonical_id(value: pl.Expr, profile: _IdProfile) -> pl.Expr:
    normalized = value.str.strip_chars(" \t\r\n") if profile.trim else value
    # Verify ASCII before changing case and before removing optional separators.
    raw_ok = normalized.str.contains(r"\A[A-Za-z0-9._/-]{1,256}\z")
    if profile.uppercase:
        normalized = normalized.str.to_uppercase()
    if profile.prefix is not None:
        raw_ok &= normalized.str.starts_with(profile.prefix)
        normalized = normalized.str.strip_prefix(profile.prefix)
    if profile.remove_hyphens:
        normalized = normalized.str.replace_all("-", "", literal=True)
    shape_ok = normalized.str.contains(r"\A[A-Za-z0-9][A-Za-z0-9._/-]{0,127}\z")
    if profile.pattern is not None:
        shape_ok &= normalized.str.contains(profile.pattern)
    return pl.when(raw_ok & shape_ok).then(normalized)


def _normalize(inputs: Mapping[str, pl.Expr], params: _IdParams) -> ExpressionResult:
    source = inputs[_POLICY]
    result = _canonical_id(source, params.profile)
    return ExpressionResult(
        result,
        (
            IssueRule(
                source.is_not_null() & result.is_null(),
                _Code.ID_INVALID,
                "Policy ID does not match the insurer profile",
                source.meta.output_name(),
            ),
        ),
    )


class _EndConvention(_Params):
    end_inclusive: bool


class _PeriodParams(_EndConvention):
    allow_open_end: bool


def _period(inputs: Mapping[str, pl.Expr], params: _PeriodParams) -> ExpressionResult:
    start, end = inputs[_START], inputs[_END]
    missing_start = start.is_null()
    invalid = ((end < start) if params.end_inclusive else (end <= start)).fill_null(False)
    missing_end = end.is_null() & pl.lit(not params.allow_open_end)
    return ExpressionResult(
        pl.when(~(invalid | missing_end)).then(start),
        (
            IssueRule(
                missing_start,
                _Code.START_MISSING,
                "The policy start date is required",
                start.meta.output_name(),
            ),
            IssueRule(
                invalid,
                _Code.PERIOD_INVALID,
                "The policy period is reversed or empty",
                end.meta.output_name(),
            ),
            IssueRule(
                missing_end,
                _Code.END_MISSING,
                "The policy end date is required by the profile",
                end.meta.output_name(),
            ),
        ),
    )


class _Revision(_Params):
    insurer_id: _IDENTIFIER
    policy_id: _IDENTIFIER
    policy_key: _IDENTIFIER
    revision: _IDENTIFIER
    valid_from: _IsoDate
    valid_until: _IsoDate | None = None


@dataclass(frozen=True, slots=True)
class _History:
    starts: tuple[date, ...]
    revisions: tuple[_Revision, ...]


class _Snapshot(_Params):
    source: Annotated[str, Field(max_length=128, pattern=r"\S")]
    version: _IDENTIFIER
    entries: Annotated[list[_Revision], Field(max_length=_MAX_ENTRIES)]


class _LookupParams(_EndConvention):
    snapshot: _Snapshot

    @model_validator(mode="after")
    def check_history(self) -> Self:
        # Compile and validate the index before the first input batch.
        self.histories
        return self

    @cached_property
    def histories(self) -> Mapping[tuple[str, str], _History]:
        grouped: dict[tuple[str, str], list[_Revision]] = {}
        for entry in self.snapshot.entries:
            grouped.setdefault((entry.insurer_id, entry.policy_id), []).append(entry)
        result: dict[tuple[str, str], _History] = {}
        for key, entries in grouped.items():
            entries.sort(key=lambda entry: entry.valid_from)
            self.check_revisions(entries)
            result[key] = _History(tuple(e.valid_from for e in entries), tuple(entries))
        return MappingProxyType(result)

    def check_revisions(self, entries: list[_Revision]) -> None:
        for entry in entries:
            end = entry.valid_until
            if end is not None and (
                end < entry.valid_from or (end == entry.valid_from and not self.end_inclusive)
            ):
                raise ValueError("The snapshot contains a reversed or empty policy interval")
        for previous, following in zip(entries, entries[1:], strict=False):
            end = previous.valid_until
            next_start = following.valid_from
            if end is None or next_start < end or (next_start == end and self.end_inclusive):
                raise ValueError("The snapshot contains overlapping policy intervals")


@dataclass(frozen=True, slots=True)
class _Selection:
    policy_key: str
    revision: str
    valid_from: date
    valid_until: date | None
    snapshot_version: str


_SELECTION_DTYPE: Final = pl.Struct(
    {
        "policy_key": pl.String(),
        "revision": pl.String(),
        _START: pl.Date(),
        _END: pl.Date(),
        "snapshot_version": pl.String(),
    }
)
_LOOKUP_ISSUES: Final = (
    BatchIssue(_Code.UNKNOWN, "Policy and insurer are absent from the snapshot"),
    BatchIssue(_Code.REVISION_MISSING, "No policy revision covers the reference date"),
)


def _lookup_one(
    insurer: str | None, policy: str | None, when: date | None, params: _LookupParams
) -> _Selection | _Code | None:
    if insurer is None or policy is None or when is None:
        return None
    history = params.histories.get((insurer, policy))
    if history is None:
        return _Code.UNKNOWN
    index = bisect_right(history.starts, when) - 1
    if index < 0:
        return _Code.REVISION_MISSING
    revision = history.revisions[index]
    end = revision.valid_until
    if end is not None and (when > end or (when == end and not params.end_inclusive)):
        return _Code.REVISION_MISSING
    return _Selection(
        revision.policy_key, revision.revision, revision.valid_from, end, params.snapshot.version
    )


def _lookup(batch: BatchInput, params: _LookupParams) -> BatchResult:
    rows: list[dict[str, object] | None] = []
    failures: list[_Code | None] = []
    for insurer, policy, when in zip(
        batch.frame[_INSURER], batch.frame[_POLICY], batch.frame[_WHEN], strict=True
    ):
        result = _lookup_one(insurer, policy, when, params)
        rows.append(asdict(result) if isinstance(result, _Selection) else None)
        failures.append(result if isinstance(result, _Code) else None)
    return BatchResult(
        batch.row_ids,
        pl.Series(rows, dtype=_SELECTION_DTYPE),
        tuple(
            pl.Series([code == issue.code for code in failures], dtype=pl.Boolean())
            for issue in _LOOKUP_ISSUES
        ),
    )


def _claim(inputs: Mapping[str, pl.Expr], params: _EndConvention) -> ExpressionResult:
    event, reported, start, end = (inputs[role] for role in (_EVENT, _REPORTED, _START, _END))
    before = (event < start).fill_null(False)
    after = ((event > end) if params.end_inclusive else (event >= end)).fill_null(False)
    early = (reported < event).fill_null(False)
    return ExpressionResult(
        pl.when(~(before | after | early)).then(event),
        (
            IssueRule(
                before | after,
                _Code.EVENT_OUTSIDE,
                "The event date is outside the policy period",
                event.meta.output_name(),
            ),
            IssueRule(
                early,
                _Code.REPORTED_EARLY,
                "The claim report predates the event",
                reported.meta.output_name(),
            ),
        ),
    )


NORMALIZE_ID = ExpressionPlugin(
    _manifest(
        "insurance.policy.id.normalize",
        _IdParams,
        input_roles=(_POLICY,),
        input_dtypes=(InputDType(_POLICY, pl.String()),),
        emits_issues=True,
    ),
    _normalize,
)
VALIDATE_PERIOD = ExpressionPlugin(
    _manifest(
        "insurance.policy.period.validate",
        _PeriodParams,
        input_roles=(_START, _END),
        input_dtypes=(InputDType(_START, pl.Date()), InputDType(_END, pl.Date())),
        emits_issues=True,
    ),
    _period,
)
LOOKUP = PythonBatchPlugin(
    replace(
        _manifest(
            "insurance.policy.lookup",
            _LookupParams,
            input_roles=(_INSURER, _POLICY, _WHEN),
            input_dtypes=(
                InputDType(_INSURER, pl.String()),
                InputDType(_POLICY, pl.String()),
                InputDType(_WHEN, pl.Date()),
            ),
            emits_issues=True,
        ),
        backend=PluginBackend.PYTHON_BATCH,
    ),
    _SELECTION_DTYPE,
    _lookup,
    _LOOKUP_ISSUES,
)
_CLAIM_ROLES: Final = (_EVENT, _REPORTED, _START, _END)
VALIDATE_CLAIM_DATES = ExpressionPlugin(
    _manifest(
        "insurance.claim.dates.validate",
        _EndConvention,
        input_roles=_CLAIM_ROLES,
        input_dtypes=tuple(InputDType(role, pl.Date()) for role in _CLAIM_ROLES),
        emits_issues=True,
    ),
    _claim,
)
