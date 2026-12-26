use std::{
    collections::{HashMap, HashSet},
    sync::LazyLock,
};

use polars_arrow::array::MutablePrimitiveArray;
use polars_arrow::bitmap::MutableBitmap;
use regex::Regex;
use serde::Deserialize;

use super::*;

const POLICY_ID: &str = "policy_id";
const INSURER_ID: &str = "insurer_id";
const START: &str = "valid_from";
const END: &str = "valid_until";
const MAX_ENTRIES: usize = 16_384;

static IDENTIFIER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\A[A-Za-z0-9][A-Za-z0-9._/-]{0,127}\z").expect("valid policy ID regex")
});

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    insurer_id: String,
    version: String,
    #[serde(default)]
    trim: bool,
    #[serde(default)]
    uppercase: bool,
    #[serde(default)]
    remove_hyphens: bool,
    prefix: Option<String>,
    pattern: Option<String>,
    #[serde(default)]
    reference_ids: Vec<String>,
}

struct CanonicalId {
    profile: Profile,
    pattern: Option<Regex>,
}

impl CanonicalId {
    fn new(profile: Profile) -> Result<Self, NativePluginError> {
        if !IDENTIFIER.is_match(&profile.insurer_id)
            || !IDENTIFIER.is_match(&profile.version)
            || profile
                .prefix
                .as_ref()
                .is_some_and(|prefix| !IDENTIFIER.is_match(prefix))
            || profile.reference_ids.len() > MAX_ENTRIES
        {
            return Err(NativePluginError::InvalidParameters);
        }
        let pattern = profile
            .pattern
            .as_deref()
            .map(|pattern| {
                if pattern.is_empty() || pattern.chars().take(129).count() > 128 {
                    return Err(NativePluginError::InvalidParameters);
                }
                Regex::new(&format!(r"\A(?:{pattern})\z"))
                    .map_err(|_| execution("The insurer profile contains an invalid regex"))
            })
            .transpose()?;
        let normalizer = Self { profile, pattern };
        let mut canonical = HashSet::new();
        let raw: HashSet<_> = normalizer.profile.reference_ids.iter().collect();
        for value in raw {
            if !(1..=256).contains(&value.chars().take(257).count()) {
                return Err(NativePluginError::InvalidParameters);
            }
            let normalized = normalizer.apply(value).ok_or_else(|| {
                invalid_parameter(
                    Some("profile"),
                    "A reference policy ID fails the configured profile",
                )
            })?;
            if !canonical.insert(normalized) {
                return Err(invalid_parameter(
                    Some("profile"),
                    "The profile maps distinct reference policy IDs to the same ID",
                ));
            }
        }
        Ok(normalizer)
    }

    fn apply<'a>(&self, raw: &'a str) -> Option<Cow<'a, str>> {
        let raw = if self.profile.trim {
            raw.trim_matches([' ', '\t', '\r', '\n'])
        } else {
            raw
        };
        if !(1..=256).contains(&raw.len())
            || !raw.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'/' | b'-')
            })
        {
            return None;
        }
        let mut value =
            if self.profile.uppercase && raw.bytes().any(|byte| byte.is_ascii_lowercase()) {
                Cow::Owned(raw.to_ascii_uppercase())
            } else {
                Cow::Borrowed(raw)
            };
        if let Some(prefix) = self.profile.prefix.as_deref() {
            value = match value {
                Cow::Borrowed(text) => Cow::Borrowed(text.strip_prefix(prefix)?),
                Cow::Owned(mut text) => {
                    if !text.starts_with(prefix) {
                        return None;
                    }
                    text.drain(..prefix.len());
                    Cow::Owned(text)
                }
            };
        }
        if self.profile.remove_hyphens && value.contains('-') {
            value.to_mut().retain(|character| character != '-');
        }
        (IDENTIFIER.is_match(&value)
            && self
                .pattern
                .as_ref()
                .is_none_or(|pattern| pattern.is_match(&value)))
        .then_some(value)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IdParams {
    profile: Profile,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PeriodParams {
    end_inclusive: bool,
    allow_open_end: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClaimParams {
    end_inclusive: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Revision {
    insurer_id: String,
    policy_id: String,
    policy_key: String,
    revision: String,
    valid_from: String,
    valid_until: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    source: String,
    version: String,
    entries: Vec<Revision>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LookupParams {
    snapshot: Snapshot,
    end_inclusive: bool,
}

struct BoundRevision {
    key: String,
    revision: String,
    start: i32,
    end: Option<i32>,
}

struct Histories {
    version: String,
    histories: HashMap<String, HashMap<String, Vec<BoundRevision>>>,
    end_inclusive: bool,
}

enum LookupError {
    Unknown,
    MissingRevision,
}

fn outside(when: i32, end: i32, inclusive: bool) -> bool {
    when > end || (!inclusive && when == end)
}

impl Histories {
    fn new(params: LookupParams) -> Result<Self, NativePluginError> {
        let snapshot = params.snapshot;
        if snapshot.source.trim().is_empty()
            || snapshot.source.chars().take(129).count() > 128
            || !IDENTIFIER.is_match(&snapshot.version)
            || snapshot.entries.len() > MAX_ENTRIES
        {
            return Err(NativePluginError::InvalidParameters);
        }
        let date = |text: &str| -> Result<i32, NativePluginError> {
            let days = temporal::parse_date(text).map_err(execution)?;
            i32::try_from(days).map_err(execution)
        };
        let mut histories: HashMap<String, HashMap<String, Vec<BoundRevision>>> = HashMap::new();
        for entry in snapshot.entries {
            if ![
                &entry.insurer_id,
                &entry.policy_id,
                &entry.policy_key,
                &entry.revision,
            ]
            .into_iter()
            .all(|value| IDENTIFIER.is_match(value))
            {
                return Err(NativePluginError::InvalidParameters);
            }
            let start = date(&entry.valid_from)?;
            let end = entry.valid_until.as_deref().map(date).transpose()?;
            if end.is_some_and(|end| outside(start, end, params.end_inclusive)) {
                return Err(execution(
                    "The snapshot contains a reversed or empty policy interval",
                ));
            }
            histories
                .entry(entry.insurer_id)
                .or_default()
                .entry(entry.policy_id)
                .or_default()
                .push(BoundRevision {
                    key: entry.policy_key,
                    revision: entry.revision,
                    start,
                    end,
                });
        }
        for entries in histories
            .values_mut()
            .flat_map(|policies| policies.values_mut())
        {
            entries.sort_by_key(|revision| revision.start);
            if entries.windows(2).any(|pair| {
                pair[0]
                    .end
                    .is_none_or(|end| !outside(pair[1].start, end, params.end_inclusive))
            }) {
                return Err(execution(
                    "The snapshot contains overlapping policy intervals",
                ));
            }
        }
        Ok(Self {
            version: snapshot.version,
            histories,
            end_inclusive: params.end_inclusive,
        })
    }

    fn lookup(
        &self,
        insurer: &str,
        policy: &str,
        when: i32,
    ) -> Result<&BoundRevision, LookupError> {
        let entries = self
            .histories
            .get(insurer)
            .and_then(|policies| policies.get(policy))
            .ok_or(LookupError::Unknown)?;
        let index = entries.partition_point(|revision| revision.start <= when);
        let result = index
            .checked_sub(1)
            .map(|index| &entries[index])
            .filter(|result| {
                result
                    .end
                    .is_none_or(|end| !outside(when, end, self.end_inclusive))
            });
        result.ok_or(LookupError::MissingRevision)
    }
}

fn lookup(inputs: &[Input<'_>], histories: &Histories) -> Result<NativeResult, NativePluginError> {
    let insurer = inputs[0].array::<Utf8ViewArray>()?;
    let policy = inputs[1].array::<Utf8ViewArray>()?;
    let reference = inputs[2].array::<PrimitiveArray<i32>>()?;
    let len = reference.len();
    let mut keys = MutableBinaryViewArray::<str>::with_capacity(len);
    let mut revisions = MutableBinaryViewArray::<str>::with_capacity(len);
    let mut starts = MutablePrimitiveArray::<i32>::with_capacity_from(len, ArrowDataType::Date32);
    let mut ends = MutablePrimitiveArray::<i32>::with_capacity_from(len, ArrowDataType::Date32);
    let mut versions = MutableBinaryViewArray::<str>::with_capacity(len);
    let mut validity = MutableBitmap::with_capacity(len);
    let mut unknown = MutableBooleanArray::with_capacity(len);
    let mut missing = MutableBooleanArray::with_capacity(len);
    for ((insurer, policy), when) in insurer.iter().zip(policy.iter()).zip(reference.iter()) {
        let entry = insurer
            .zip(policy)
            .zip(when)
            .map(|((insurer, policy), &when)| histories.lookup(insurer, policy, when));
        unknown.push_value(matches!(entry, Some(Err(LookupError::Unknown))));
        missing.push_value(matches!(entry, Some(Err(LookupError::MissingRevision))));
        let entry = entry.and_then(Result::ok);
        validity.push(entry.is_some());
        keys.push(entry.map(|entry| entry.key.as_str()));
        revisions.push(entry.map(|entry| entry.revision.as_str()));
        starts.push(entry.map(|entry| entry.start));
        ends.push(entry.and_then(|entry| entry.end));
        versions.push(entry.map(|_| histories.version.as_str()));
    }
    let fields = [
        ("policy_key", ArrowDataType::Utf8View),
        ("revision", ArrowDataType::Utf8View),
        (START, ArrowDataType::Date32),
        (END, ArrowDataType::Date32),
        ("snapshot_version", ArrowDataType::Utf8View),
    ]
    .map(|(name, dtype)| Field::new(name.into(), dtype, true))
    .into();
    let arrays: Vec<Box<dyn Array>> = vec![
        Box::new(Utf8ViewArray::from(keys)),
        Box::new(Utf8ViewArray::from(revisions)),
        Box::new(PrimitiveArray::from(starts)),
        Box::new(PrimitiveArray::from(ends)),
        Box::new(Utf8ViewArray::from(versions)),
    ];
    let issue = |mask, code, message| NativeIssue {
        mask,
        code: Cow::Borrowed(code),
        message: Cow::Borrowed(message),
        field: None,
        raw_value_field: None,
        raw_values: None,
    };
    Ok(NativeResult {
        value: Box::new(StructArray::new(
            ArrowDataType::Struct(fields),
            len,
            arrays,
            Some(validity.into()),
        )),
        issues: vec![
            issue(
                unknown.into(),
                "POLICY_UNKNOWN",
                "Policy and insurer are absent from the snapshot",
            ),
            issue(
                missing.into(),
                "POLICY_REVISION_MISSING",
                "No policy revision covers the reference date",
            ),
        ],
    })
}

fn period(inputs: &[Input<'_>], params: &PeriodParams) -> Result<NativeResult, NativePluginError> {
    let starts = inputs[0].array::<PrimitiveArray<i32>>()?;
    let ends = inputs[1].array::<PrimitiveArray<i32>>()?;
    let len = starts.len();
    let mut values = MutablePrimitiveArray::<i32>::with_capacity_from(len, ArrowDataType::Date32);
    let mut missing_start = MutableBooleanArray::with_capacity(len);
    let mut invalid = MutableBooleanArray::with_capacity(len);
    let mut missing_end = MutableBooleanArray::with_capacity(len);
    for (start, end) in starts.iter().zip(ends.iter()) {
        let reverse = start
            .zip(end)
            .is_some_and(|(&start, &end)| outside(start, end, params.end_inclusive));
        let missing = end.is_none() && !params.allow_open_end;
        values.push(start.copied().filter(|_| !reverse && !missing));
        missing_start.push_value(start.is_none());
        invalid.push_value(reverse);
        missing_end.push_value(missing);
    }
    Ok(NativeResult {
        value: Box::new(PrimitiveArray::from(values)),
        issues: vec![
            inputs[0].issue(
                missing_start.into(),
                (
                    "POLICY_PERIOD_START_MISSING",
                    "The policy start date is required",
                ),
            ),
            inputs[1].issue(
                invalid.into(),
                (
                    "POLICY_PERIOD_INVALID",
                    "The policy period is reversed or empty",
                ),
            ),
            inputs[1].issue(
                missing_end.into(),
                (
                    "POLICY_PERIOD_END_MISSING",
                    "The policy end date is required by the profile",
                ),
            ),
        ],
    })
}

fn claim(inputs: &[Input<'_>], end_inclusive: bool) -> Result<NativeResult, NativePluginError> {
    let event = inputs[0].array::<PrimitiveArray<i32>>()?;
    let reported = inputs[1].array::<PrimitiveArray<i32>>()?;
    let start = inputs[2].array::<PrimitiveArray<i32>>()?;
    let end = inputs[3].array::<PrimitiveArray<i32>>()?;
    let len = event.len();
    let mut values = MutablePrimitiveArray::<i32>::with_capacity_from(len, ArrowDataType::Date32);
    let mut outside_period = MutableBooleanArray::with_capacity(len);
    let mut reported_early = MutableBooleanArray::with_capacity(len);
    for ((event, reported), (start, end)) in event
        .iter()
        .zip(reported.iter())
        .zip(start.iter().zip(end.iter()))
    {
        let not_covered = event.zip(start).is_some_and(|(event, start)| event < start)
            || event
                .zip(end)
                .is_some_and(|(&event, &end)| outside(event, end, end_inclusive));
        let early = event
            .zip(reported)
            .is_some_and(|(event, reported)| reported < event);
        values.push(event.copied().filter(|_| !not_covered && !early));
        outside_period.push_value(not_covered);
        reported_early.push_value(early);
    }
    Ok(NativeResult {
        value: Box::new(PrimitiveArray::from(values)),
        issues: vec![
            inputs[0].issue(
                outside_period.into(),
                (
                    "CLAIM_EVENT_OUTSIDE_PERIOD",
                    "The event date is outside the policy period",
                ),
            ),
            inputs[1].issue(
                reported_early.into(),
                (
                    "CLAIM_REPORTED_BEFORE_EVENT",
                    "The claim report predates the event",
                ),
            ),
        ],
    })
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    super::register(
        registry,
        "insurance.policy.id.normalize",
        &[(POLICY_ID, Some(ArrowDataType::Utf8View))],
        super::IssueMode::Declared,
        |params: IdParams| {
            let normalizer = CanonicalId::new(params.profile)?;
            Ok(move |inputs: &[Input<'_>]| {
                contact(
                    inputs,
                    |value| normalizer.apply(value),
                    (
                        "POLICY_ID_INVALID",
                        "Policy ID does not match the insurer profile",
                    ),
                )
            })
        },
    );
    super::register(
        registry,
        "insurance.policy.period.validate",
        &[
            (START, Some(ArrowDataType::Date32)),
            (END, Some(ArrowDataType::Date32)),
        ],
        super::IssueMode::Declared,
        |params: PeriodParams| Ok(move |inputs: &[Input<'_>]| period(inputs, &params)),
    );
    super::register(
        registry,
        "insurance.claim.dates.validate",
        &[
            ("event_date", Some(ArrowDataType::Date32)),
            ("reported_on", Some(ArrowDataType::Date32)),
            (START, Some(ArrowDataType::Date32)),
            (END, Some(ArrowDataType::Date32)),
        ],
        super::IssueMode::Declared,
        |params: ClaimParams| Ok(move |inputs: &[Input<'_>]| claim(inputs, params.end_inclusive)),
    );
    super::register(
        registry,
        "insurance.policy.lookup",
        &[
            (INSURER_ID, Some(ArrowDataType::Utf8View)),
            (POLICY_ID, Some(ArrowDataType::Utf8View)),
            ("reference_date", Some(ArrowDataType::Date32)),
        ],
        super::IssueMode::Declared,
        |params: LookupParams| {
            let histories = Histories::new(params)?;
            Ok(move |inputs: &[Input<'_>]| lookup(inputs, &histories))
        },
    );
}
