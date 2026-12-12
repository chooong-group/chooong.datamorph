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

from chooong.datamorph.plugins import (
    BatchInput,
    BatchIssue,
    BatchResult,
    ExpressionPlugin,
    ExpressionResult,
    InputDType,
    IssueRule,
    PluginBackend,
    PluginBindingError,
    PythonBatchPlugin,
)
from chooong.datamorph.plugins.authoring import IsoDate, Params, check_pattern, expression_manifest

POLICY: Final = "policy_id"
INSURER: Final = "insurer_id"
START: Final = "valid_from"
END: Final = "valid_until"
WHEN: Final = "reference_date"
EVENT: Final = "event_date"
REPORTED: Final = "reported_on"
MAX_ENTRIES: Final = 16_384
IDENTIFIER = Annotated[str, Field(pattern=r"\A[A-Za-z0-9][A-Za-z0-9._/-]{0,127}\z")]
RAW_ID = Annotated[str, Field(min_length=1, max_length=256)]


class CurrencyCode(StrEnum):
    ID_INVALID = "POLICY_ID_INVALID"
    START_MISSING = "POLICY_PERIOD_START_MISSING"
    PERIOD_INVALID = "POLICY_PERIOD_INVALID"
    END_MISSING = "POLICY_PERIOD_END_MISSING"
    UNKNOWN = "POLICY_UNKNOWN"
    REVISION_MISSING = "POLICY_REVISION_MISSING"
    EVENT_OUTSIDE = "CLAIM_EVENT_OUTSIDE_PERIOD"
    REPORTED_EARLY = "CLAIM_REPORTED_BEFORE_EVENT"


class IdProfile(Params):
    insurer_id: IDENTIFIER
    version: IDENTIFIER
    trim: bool = False
    uppercase: bool = False
    remove_hyphens: bool = False
    prefix: IDENTIFIER | None = None
    pattern: Annotated[str, Field(min_length=1, max_length=128)] | None = None
    reference_ids: Annotated[list[RAW_ID], Field(max_length=MAX_ENTRIES)] = Field(
        default_factory=list
    )

    @field_validator("pattern")
    @classmethod
    def check_pattern(cls, pattern: str | None) -> str | None:
        if pattern is None:
            return None
        full = rf"\A(?:{pattern})\z"
        try:
            check_pattern(full)
        except PluginBindingError:
            raise ValueError("The insurer profile contains an invalid regex") from None
        return full


class IdParams(Params):
    profile: IdProfile

    @model_validator(mode="after")
    def check_reference_ids(self) -> Self:
        raw = sorted(set(self.profile.reference_ids))
        if raw:
            normalized = (
                pl.DataFrame({POLICY: raw})
                .select(canonical_id(pl.col(POLICY), self.profile))
                .to_series()
            )
            if normalized.null_count():
                raise ValueError("A reference policy ID fails the configured profile")
            if normalized.n_unique() != len(raw):
                raise ValueError("The profile maps distinct reference policy IDs to the same ID")
        return self


def canonical_id(value: pl.Expr, profile: IdProfile) -> pl.Expr:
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


def normalize(inputs: Mapping[str, pl.Expr], params: IdParams) -> ExpressionResult:
    source = inputs[POLICY]
    result = canonical_id(source, params.profile)
    return ExpressionResult(
        result,
        (
            IssueRule(
                source.is_not_null() & result.is_null(),
                CurrencyCode.ID_INVALID,
                "Policy ID does not match the insurer profile",
                source.meta.output_name(),
            ),
        ),
    )


class EndConvention(Params):
    end_inclusive: bool


class PeriodParams(EndConvention):
    allow_open_end: bool


def period(inputs: Mapping[str, pl.Expr], params: PeriodParams) -> ExpressionResult:
    start, end = inputs[START], inputs[END]
    missing_start = start.is_null()
    invalid = ((end < start) if params.end_inclusive else (end <= start)).fill_null(False)
    missing_end = end.is_null() & pl.lit(not params.allow_open_end)
    return ExpressionResult(
        pl.when(~(invalid | missing_end)).then(start),
        (
            IssueRule(
                missing_start,
                CurrencyCode.START_MISSING,
                "The policy start date is required",
                start.meta.output_name(),
            ),
            IssueRule(
                invalid,
                CurrencyCode.PERIOD_INVALID,
                "The policy period is reversed or empty",
                end.meta.output_name(),
            ),
            IssueRule(
                missing_end,
                CurrencyCode.END_MISSING,
                "The policy end date is required by the profile",
                end.meta.output_name(),
            ),
        ),
    )


class Revision(Params):
    insurer_id: IDENTIFIER
    policy_id: IDENTIFIER
    policy_key: IDENTIFIER
    revision: IDENTIFIER
    valid_from: IsoDate
    valid_until: IsoDate | None = None


@dataclass(frozen=True, slots=True)
class History:
    starts: tuple[date, ...]
    revisions: tuple[Revision, ...]


class Snapshot(Params):
    source: Annotated[str, Field(max_length=128, pattern=r"\S")]
    version: IDENTIFIER
    entries: Annotated[list[Revision], Field(max_length=MAX_ENTRIES)]


class LookupParams(EndConvention):
    snapshot: Snapshot

    @model_validator(mode="after")
    def check_history(self) -> Self:
        # Compile and validate the index before the first input batch.
        self.histories
        return self

    @cached_property
    def histories(self) -> Mapping[tuple[str, str], History]:
        grouped: dict[tuple[str, str], list[Revision]] = {}
        for entry in self.snapshot.entries:
            grouped.setdefault((entry.insurer_id, entry.policy_id), []).append(entry)
        result: dict[tuple[str, str], History] = {}
        for key, entries in grouped.items():
            entries.sort(key=lambda entry: entry.valid_from)
            self.check_revisions(entries)
            result[key] = History(tuple(e.valid_from for e in entries), tuple(entries))
        return MappingProxyType(result)

    def check_revisions(self, entries: list[Revision]) -> None:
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
class Selection:
    policy_key: str
    revision: str
    valid_from: date
    valid_until: date | None
    snapshot_version: str


SELECTION_DTYPE: Final = pl.Struct(
    {
        "policy_key": pl.String(),
        "revision": pl.String(),
        START: pl.Date(),
        END: pl.Date(),
        "snapshot_version": pl.String(),
    }
)
LOOKUP_ISSUES: Final = (
    BatchIssue(CurrencyCode.UNKNOWN, "Policy and insurer are absent from the snapshot"),
    BatchIssue(CurrencyCode.REVISION_MISSING, "No policy revision covers the reference date"),
)


def lookup_one(
    insurer: str | None, policy: str | None, when: date | None, params: LookupParams
) -> Selection | CurrencyCode | None:
    if insurer is None or policy is None or when is None:
        return None
    history = params.histories.get((insurer, policy))
    if history is None:
        return CurrencyCode.UNKNOWN
    index = bisect_right(history.starts, when) - 1
    if index < 0:
        return CurrencyCode.REVISION_MISSING
    revision = history.revisions[index]
    end = revision.valid_until
    if end is not None and (when > end or (when == end and not params.end_inclusive)):
        return CurrencyCode.REVISION_MISSING
    return Selection(
        revision.policy_key, revision.revision, revision.valid_from, end, params.snapshot.version
    )


def lookup(batch: BatchInput, params: LookupParams) -> BatchResult:
    rows: list[dict[str, object] | None] = []
    failures: list[CurrencyCode | None] = []
    for insurer, policy, when in zip(
        batch.frame[INSURER], batch.frame[POLICY], batch.frame[WHEN], strict=True
    ):
        result = lookup_one(insurer, policy, when, params)
        rows.append(asdict(result) if isinstance(result, Selection) else None)
        failures.append(result if isinstance(result, CurrencyCode) else None)
    return BatchResult(
        batch.row_ids,
        pl.Series(rows, dtype=SELECTION_DTYPE),
        tuple(
            pl.Series([code == issue.code for code in failures], dtype=pl.Boolean())
            for issue in LOOKUP_ISSUES
        ),
    )


def claim(inputs: Mapping[str, pl.Expr], params: EndConvention) -> ExpressionResult:
    event, reported, start, end = (inputs[role] for role in (EVENT, REPORTED, START, END))
    before = (event < start).fill_null(False)
    after = ((event > end) if params.end_inclusive else (event >= end)).fill_null(False)
    early = (reported < event).fill_null(False)
    return ExpressionResult(
        pl.when(~(before | after | early)).then(event),
        (
            IssueRule(
                before | after,
                CurrencyCode.EVENT_OUTSIDE,
                "The event date is outside the policy period",
                event.meta.output_name(),
            ),
            IssueRule(
                early,
                CurrencyCode.REPORTED_EARLY,
                "The claim report predates the event",
                reported.meta.output_name(),
            ),
        ),
    )


NORMALIZE_ID = ExpressionPlugin(
    expression_manifest(
        "insurance.policy.id.normalize",
        IdParams,
        input_roles=(POLICY,),
        input_dtypes=(InputDType(POLICY, pl.String()),),
        emits_issues=True,
    ),
    normalize,
)
VALIDATE_PERIOD = ExpressionPlugin(
    expression_manifest(
        "insurance.policy.period.validate",
        PeriodParams,
        input_roles=(START, END),
        input_dtypes=(InputDType(START, pl.Date()), InputDType(END, pl.Date())),
        emits_issues=True,
    ),
    period,
)
LOOKUP = PythonBatchPlugin(
    replace(
        expression_manifest(
            "insurance.policy.lookup",
            LookupParams,
            input_roles=(INSURER, POLICY, WHEN),
            input_dtypes=(
                InputDType(INSURER, pl.String()),
                InputDType(POLICY, pl.String()),
                InputDType(WHEN, pl.Date()),
            ),
            emits_issues=True,
        ),
        backend=PluginBackend.PYTHON_BATCH,
    ),
    SELECTION_DTYPE,
    lookup,
    LOOKUP_ISSUES,
)
CLAIM_ROLES: Final = (EVENT, REPORTED, START, END)
VALIDATE_CLAIM_DATES = ExpressionPlugin(
    expression_manifest(
        "insurance.claim.dates.validate",
        EndConvention,
        input_roles=CLAIM_ROLES,
        input_dtypes=tuple(InputDType(role, pl.Date()) for role in CLAIM_ROLES),
        emits_issues=True,
    ),
    claim,
)
