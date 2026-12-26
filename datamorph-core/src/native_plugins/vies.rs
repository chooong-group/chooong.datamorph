use std::collections::HashMap;

use polars_arrow::array::MutablePrimitiveArray;
use polars_arrow::bitmap::MutableBitmap;
use serde::Deserialize;

use super::*;

pub(super) const COUNTRIES: &[&str] = &[
    "AT", "BE", "BG", "CY", "CZ", "DE", "DK", "EE", "EL", "ES", "FI", "FR", "HR", "HU", "IE", "IT",
    "LT", "LU", "LV", "MT", "NL", "PL", "PT", "RO", "SE", "SI", "SK", "XI",
];
const TEST_NUMBERS: &[&str] = &[
    "100", "200", "201", "202", "300", "301", "302", "400", "401", "500", "501", "600", "601",
];

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Environment {
    Production,
    Test,
}

impl Environment {
    fn name(self) -> &'static str {
        match self {
            Self::Production => "production",
            Self::Test => "test",
        }
    }

    fn accepts(self, value: &str) -> bool {
        let bytes = value.as_bytes();
        (4..=15).contains(&bytes.len())
            && bytes
                .iter()
                .all(|byte| byte.is_ascii_digit() || byte.is_ascii_uppercase())
            && COUNTRIES.contains(&&value[..2])
            && TEST_NUMBERS.contains(&&value[2..]) == (self == Self::Test)
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Status {
    Valid,
    Invalid,
    Unavailable,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Source {
    EuropeanCommissionVies,
    Synthetic,
}

impl Source {
    fn name(self) -> &'static str {
        match self {
            Self::EuropeanCommissionVies => "european_commission_vies",
            Self::Synthetic => "synthetic",
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    value: String,
    status: Status,
    request_date: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: String,
    environment: Environment,
    entries: Vec<Entry>,
    source: Option<Source>,
    captured_on: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    snapshot: Snapshot,
}

struct Evidence {
    status: Status,
    day: Option<i32>,
}

struct Replay {
    entries: HashMap<String, Evidence>,
    version: String,
    environment: Environment,
    provenance: Option<(Source, i32)>,
}

impl Replay {
    fn new(snapshot: Snapshot) -> Result<Self, NativePluginError> {
        let name = snapshot
            .version
            .strip_suffix('\n')
            .unwrap_or(&snapshot.version);
        let mut bytes = name.bytes();
        if name.len() > 80
            || !bytes
                .next()
                .is_some_and(|byte| byte.is_ascii_alphanumeric())
            || !bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
            || snapshot.entries.len() > 16_384
        {
            return Err(NativePluginError::InvalidParameters);
        }
        let date = |value: &str| {
            let days = temporal::parse_date(value).map_err(execution)?;
            i32::try_from(days).map_err(execution)
        };
        let captured = snapshot.captured_on.as_deref().map(date).transpose()?;
        if snapshot.source.is_some() != captured.is_some() {
            return Err(invalid_parameter(
                Some("snapshot"),
                "VIES snapshot source and capture date must appear together",
            ));
        }
        if snapshot.source == Some(Source::Synthetic) && snapshot.environment != Environment::Test {
            return Err(invalid_parameter(
                Some("snapshot"),
                "Synthetic VIES evidence requires the test environment",
            ));
        }
        let mut entries = HashMap::with_capacity(snapshot.entries.len());
        for entry in snapshot.entries {
            if !snapshot.environment.accepts(&entry.value) {
                return Err(invalid_parameter(
                    Some("snapshot"),
                    "Expected a VIES identifier for the snapshot environment",
                ));
            }
            let day = entry.request_date.as_deref().map(date).transpose()?;
            if day.is_none() != matches!(entry.status, Status::Unavailable) {
                return Err(invalid_parameter(
                    Some("snapshot"),
                    "A VIES request date is required for a definitive response only",
                ));
            }
            if day
                .zip(captured)
                .is_some_and(|(day, captured)| day > captured)
            {
                return Err(invalid_parameter(
                    Some("snapshot"),
                    "VIES request date is after snapshot capture date",
                ));
            }
            if entries
                .insert(
                    entry.value,
                    Evidence {
                        status: entry.status,
                        day,
                    },
                )
                .is_some()
            {
                return Err(invalid_parameter(
                    Some("snapshot"),
                    "Duplicate VAT ID in VIES snapshot",
                ));
            }
        }
        Ok(Self {
            entries,
            version: snapshot.version,
            environment: snapshot.environment,
            provenance: snapshot.source.zip(captured),
        })
    }

    fn apply(&self, inputs: &[Input<'_>]) -> Result<NativeResult, NativePluginError> {
        let source = &inputs[0];
        let values = source.array::<Utf8ViewArray>()?;
        let len = values.len();
        let mut dates =
            MutablePrimitiveArray::<i32>::with_capacity_from(len, ArrowDataType::Date32);
        let mut valid = MutableBitmap::with_capacity(len);
        let mut missing = MutableBooleanArray::with_capacity(len);
        let mut unavailable = MutableBooleanArray::with_capacity(len);
        let mut invalid = MutableBooleanArray::with_capacity(len);
        for value in values.iter() {
            let evidence = value.and_then(|value| self.entries.get(value));
            let status = evidence.map(|item| item.status);
            valid.push(matches!(status, Some(Status::Valid)));
            missing.push_value(value.is_some() && evidence.is_none());
            unavailable.push_value(matches!(status, Some(Status::Unavailable)));
            invalid.push_value(matches!(status, Some(Status::Invalid)));
            dates.push(evidence.and_then(|item| item.day));
        }
        let text =
            |value| Box::new(Utf8ViewArray::from_slice_values(vec![value; len])) as Box<dyn Array>;
        let mut arrays = vec![
            values.to_boxed(),
            Box::new(PrimitiveArray::from(dates)),
            text(self.version.as_str()),
            text(self.environment.name()),
        ];
        let mut names = vec!["vat_id", "request_date", "snapshot_version", "environment"];
        if let Some((source, captured)) = self.provenance {
            arrays.push(text(source.name()));
            arrays.push(Box::new(
                PrimitiveArray::from_vec(vec![captured; len]).to(ArrowDataType::Date32),
            ));
            names.extend(["source", "captured_on"]);
        }
        let fields = names
            .into_iter()
            .zip(&arrays)
            .map(|(name, array)| Field::new(name.into(), array.dtype().clone(), true))
            .collect();
        Ok(NativeResult {
            value: Box::new(StructArray::new(
                ArrowDataType::Struct(fields),
                len,
                arrays,
                Some(valid.into()),
            )),
            issues: vec![
                source.issue(
                    missing.into(),
                    (
                        "VIES_NOT_CHECKED",
                        "VAT ID is absent from the VIES snapshot",
                    ),
                ),
                source.issue(
                    unavailable.into(),
                    (
                        "VIES_UNAVAILABLE",
                        "The VIES lookup produced no definitive response",
                    ),
                ),
                source.issue(
                    invalid.into(),
                    ("VIES_INVALID", "VIES reported the VAT ID as invalid"),
                ),
            ],
        })
    }
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    super::register(
        registry,
        "tax.vat.vies.validate",
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: Params| {
            let replay = Replay::new(params.snapshot)?;
            Ok(move |inputs: &[Input<'_>]| replay.apply(inputs))
        },
    );
}
