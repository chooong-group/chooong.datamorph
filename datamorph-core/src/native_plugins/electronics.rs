use std::collections::HashMap;

use polars_arrow::array::MutablePrimitiveArray;
use polars_arrow::bitmap::{Bitmap, MutableBitmap};
use regex::Regex;
use serde::Deserialize;

use super::*;

const MANUFACTURER: &str = "manufacturer_id";
const MPN: &str = "mpn";
const PART_ROLES: Roles = &[
    (MANUFACTURER, Some(ArrowDataType::Utf8View)),
    (MPN, Some(ArrowDataType::Utf8View)),
];
const METADATA: [&str; 6] = [
    "issuer",
    "reference",
    "document_version",
    MANUFACTURER,
    MPN,
    "issued_on",
];
const LIMIT: usize = 16_384;

fn label(value: &str) -> bool {
    let bytes = value.as_bytes();
    (1..=128).contains(&bytes.len())
        && bytes.iter().all(|byte| matches!(byte, b' '..=b'~'))
        && bytes[0] != b' '
        && bytes[bytes.len() - 1] != b' '
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Version {
    source: String,
    version: String,
}

impl Version {
    fn validate(&self) -> Result<(), NativePluginError> {
        if self.source.trim().is_empty()
            || self.source.chars().take(129).count() > 128
            || !label(&self.version)
        {
            return Err(NativePluginError::InvalidParameters);
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manufacturer {
    manufacturer_id: String,
    pattern: String,
    #[serde(default)]
    trim: bool,
    #[serde(default)]
    uppercase: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MpnParams {
    #[serde(flatten)]
    version: Version,
    profiles: Vec<Manufacturer>,
}

struct ManufacturerRule {
    pattern: Regex,
    trim: bool,
    uppercase: bool,
}

impl ManufacturerRule {
    fn apply<'a>(&self, raw: &'a str) -> Option<Cow<'a, str>> {
        let raw = if self.trim {
            raw.trim_matches([' ', '\t', '\r', '\n'])
        } else {
            raw
        };
        if !label(raw) {
            return None;
        }
        let value = if self.uppercase {
            Cow::Owned(raw.to_ascii_uppercase())
        } else {
            Cow::Borrowed(raw)
        };
        self.pattern.is_match(&value).then_some(value)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Part {
    manufacturer_id: String,
    mpn: String,
    product_id: String,
    package_code: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BomParams {
    #[serde(flatten)]
    version: Version,
    entries: Vec<Part>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "lowercase")]
enum System {
    Metric,
    Imperial,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Alias {
    label: String,
    package_code: String,
    measurement_system: Option<System>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PackageParams {
    #[serde(flatten)]
    version: Version,
    measurement_system: Option<System>,
    entries: Vec<Alias>,
}

fn structure(names: &[&str], arrays: Vec<Box<dyn Array>>, validity: Bitmap) -> NativeResult {
    let dtype = ArrowDataType::Struct(
        names
            .iter()
            .zip(&arrays)
            .map(|(name, array)| Field::new((*name).into(), array.dtype().clone(), true))
            .collect(),
    );
    plain_value(StructArray::new(
        dtype,
        validity.len(),
        arrays,
        Some(validity),
    ))
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Family {
    Resistance,
    Capacitance,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ComponentParams {
    family: Family,
    #[serde(default)]
    allow_embedded_marker: bool,
    #[serde(default)]
    allow_implicit_unit: bool,
}

#[derive(Clone, Copy)]
enum ComponentIssue {
    Format,
    Unit,
    Overflow,
}

fn prefix(value: &str) -> Option<i32> {
    Some(match value {
        "" => 0,
        "p" => -12,
        "n" => -9,
        "u" | "µ" | "μ" => -6,
        "m" => -3,
        "k" => 3,
        "M" => 6,
        "G" => 9,
        "T" => 12,
        _ => return None,
    })
}

fn exact_component(whole: &str, fraction: &str, exponent: i32) -> Option<i128> {
    let digits = whole.chars().chain(fraction.chars()).collect::<String>();
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Some(0);
    }
    let shift = 18 + exponent - i32::try_from(fraction.len()).ok()?;
    let (digits, zeros) = if shift < 0 {
        let length = digits.len().checked_sub(shift.unsigned_abs() as usize)?;
        let (kept, removed) = digits.split_at(length);
        if !removed.bytes().all(|byte| byte == b'0') {
            return None;
        }
        (kept, 0)
    } else {
        (digits, shift as u32)
    };
    if digits.len() + zeros as usize > 38 {
        return None;
    }
    digits.parse::<i128>().ok()?.checked_mul(10_i128.pow(zeros))
}

fn component(
    text: &str,
    params: &ComponentParams,
    inline: &Regex,
    suffix: &Regex,
) -> Result<i128, ComponentIssue> {
    use ComponentIssue::{Format, Overflow, Unit};
    if text.len() > 128 {
        return Err(Format);
    }
    let resistance = matches!(params.family, Family::Resistance);
    let (whole, fraction, exponent) = if let Some(parts) = inline.captures(text) {
        if !resistance || !params.allow_embedded_marker {
            return Err(Format);
        }
        let [whole, marker, fraction] = parts.extract().1;
        let exponent = if marker == "R" {
            0
        } else {
            prefix(marker).ok_or(Unit)?
        };
        (whole, fraction, exponent)
    } else {
        let parts = suffix.captures(text).ok_or(Format)?;
        let number = parts.get(1).ok_or(Format)?.as_str();
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        let exponent = if let Some(suffix) = parts.get(2) {
            let units: &[&str] = if resistance {
                &["Ω", "Ohm", "ohm"]
            } else {
                &["F"]
            };
            units
                .iter()
                .find_map(|unit| suffix.as_str().strip_suffix(unit))
                .and_then(prefix)
                .ok_or(Unit)?
        } else if params.allow_implicit_unit {
            0
        } else {
            return Err(Unit);
        };
        (whole, fraction, exponent)
    };
    exact_component(whole, fraction, exponent).ok_or(Overflow)
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    super::register(
        registry,
        "electronics.component_value.parse",
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: ComponentParams| {
            let inline =
                Regex::new(r"\A([0-9]+)([RmkMGT])([0-9]+)\z").expect("valid inline value pattern");
            let suffix = Regex::new(r"\A([0-9]+(?:\.[0-9]+)?)(?: ?([^0-9\s.]+))?\z")
                .expect("valid suffixed value pattern");
            let unit = match params.family {
                Family::Resistance => "Ω",
                Family::Capacitance => "F",
            };
            Ok(move |inputs: &[Input<'_>]| {
                let source = inputs[0].array::<Utf8ViewArray>()?;
                let len = source.len();
                let mut amounts = MutablePrimitiveArray::<i128>::with_capacity_from(
                    len,
                    ArrowDataType::Decimal(38, 18),
                );
                let mut units = MutableBinaryViewArray::<str>::with_capacity(len);
                let mut valid = MutableBitmap::with_capacity(len);
                let mut invalid = MutableBooleanArray::with_capacity(len);
                let mut unsupported = MutableBooleanArray::with_capacity(len);
                let mut overflow = MutableBooleanArray::with_capacity(len);
                for value in source.iter() {
                    let result = value.map(|value| component(value, &params, &inline, &suffix));
                    invalid.push_value(matches!(result, Some(Err(ComponentIssue::Format))));
                    unsupported.push_value(matches!(result, Some(Err(ComponentIssue::Unit))));
                    overflow.push_value(matches!(result, Some(Err(ComponentIssue::Overflow))));
                    let amount = result.and_then(Result::ok);
                    valid.push(amount.is_some());
                    units.push(amount.map(|_| unit));
                    amounts.push(amount);
                }
                let mut result = structure(
                    &["amount", "unit"],
                    vec![
                        Box::new(PrimitiveArray::from(amounts)),
                        Box::new(Utf8ViewArray::from(units)),
                    ],
                    valid.into(),
                );
                result.issues = [
                    (
                        invalid,
                        "COMPONENT_VALUE_INVALID",
                        "Component value does not match the configured notation",
                    ),
                    (
                        unsupported,
                        "COMPONENT_UNIT_UNSUPPORTED",
                        "Component unit is absent or unsupported by the configured family",
                    ),
                    (
                        overflow,
                        "COMPONENT_VALUE_OVERFLOW",
                        "Component value cannot be represented exactly as Decimal(38,18)",
                    ),
                ]
                .map(|(mask, code, message)| NativeIssue {
                    mask: mask.into(),
                    code: Cow::Borrowed(code),
                    message: Cow::Borrowed(message),
                    field: None,
                    raw_value_field: None,
                    raw_values: None,
                })
                .into();
                Ok(result)
            })
        },
    );
    super::register(
        registry,
        "electronics.mpn.normalize",
        PART_ROLES,
        super::IssueMode::Declared,
        |params: MpnParams| {
            params.version.validate()?;
            if !(1..=32).contains(&params.profiles.len()) {
                return Err(NativePluginError::InvalidParameters);
            }
            let mut profiles = HashMap::new();
            for profile in params.profiles {
                if !label(&profile.manufacturer_id)
                    || !(1..=128).contains(&profile.pattern.chars().take(129).count())
                {
                    return Err(NativePluginError::InvalidParameters);
                }
                let pattern =
                    Regex::new(&format!(r"\A(?:{})\z", profile.pattern)).map_err(|_| {
                        invalid_parameter(
                            Some("profiles"),
                            "An MPN profile contains an invalid regex",
                        )
                    })?;
                let rule = ManufacturerRule {
                    pattern,
                    trim: profile.trim,
                    uppercase: profile.uppercase,
                };
                if profiles.insert(profile.manufacturer_id, rule).is_some() {
                    return Err(execution(
                        "The MPN snapshot contains duplicate manufacturer profiles",
                    ));
                }
            }
            Ok(move |inputs: &[Input<'_>]| {
                let manufacturers = inputs[0].array::<Utf8ViewArray>()?;
                let numbers = inputs[1].array::<Utf8ViewArray>()?;
                let len = numbers.len();
                let mut values = MutableBinaryViewArray::<str>::with_capacity(len);
                let mut unknown = MutableBooleanArray::with_capacity(len);
                let mut invalid = MutableBooleanArray::with_capacity(len);
                for (manufacturer, number) in manufacturers.iter().zip(numbers.iter()) {
                    let present = manufacturer.is_some() && number.is_some();
                    let rule = manufacturer.and_then(|key| profiles.get(key));
                    let value = rule
                        .zip(number)
                        .and_then(|(rule, number)| rule.apply(number));
                    unknown.push_value(present && rule.is_none());
                    invalid.push_value(present && rule.is_some() && value.is_none());
                    values.push(value.as_deref());
                }
                Ok(NativeResult {
                    value: Box::new(Utf8ViewArray::from(values)),
                    issues: vec![
                        inputs[0].issue(
                            unknown.into(),
                            (
                                "MPN_PROFILE_UNKNOWN",
                                "No MPN profile for this manufacturer",
                            ),
                        ),
                        inputs[1].issue(
                            invalid.into(),
                            (
                                "MPN_FORMAT_INVALID",
                                "Part number does not match the manufacturer profile",
                            ),
                        ),
                    ],
                })
            })
        },
    );
    super::register(
        registry,
        "electronics.bom.lookup",
        PART_ROLES,
        super::IssueMode::Declared,
        |params: BomParams| {
            params.version.validate()?;
            if params.entries.len() > LIMIT {
                return Err(NativePluginError::InvalidParameters);
            }
            let mut entries: HashMap<String, HashMap<String, (String, String)>> = HashMap::new();
            for entry in params.entries {
                if ![
                    &entry.manufacturer_id,
                    &entry.mpn,
                    &entry.product_id,
                    &entry.package_code,
                ]
                .iter()
                .all(|value| label(value))
                {
                    return Err(NativePluginError::InvalidParameters);
                }
                if entries
                    .entry(entry.manufacturer_id)
                    .or_default()
                    .insert(entry.mpn, (entry.product_id, entry.package_code))
                    .is_some()
                {
                    return Err(invalid_parameter(
                        Some("entries"),
                        "The BOM contains duplicate manufacturer and MPN pairs",
                    ));
                }
            }
            Ok(move |inputs: &[Input<'_>]| {
                let manufacturer = inputs[0].array::<Utf8ViewArray>()?;
                let mpn = inputs[1].array::<Utf8ViewArray>()?;
                let len = mpn.len();
                let mut products = MutableBinaryViewArray::<str>::with_capacity(len);
                let mut packages = MutableBinaryViewArray::<str>::with_capacity(len);
                let mut versions = MutableBinaryViewArray::<str>::with_capacity(len);
                let mut valid = polars_arrow::bitmap::MutableBitmap::with_capacity(len);
                let mut unknown = MutableBooleanArray::with_capacity(len);
                for (manufacturer, mpn) in manufacturer.iter().zip(mpn.iter()) {
                    let key = manufacturer.zip(mpn);
                    let found =
                        key.and_then(|(manufacturer, mpn)| entries.get(manufacturer)?.get(mpn));
                    products.push(found.map(|(product, _)| product.as_str()));
                    packages.push(found.map(|(_, package)| package.as_str()));
                    versions.push(found.map(|_| params.version.version.as_str()));
                    valid.push(found.is_some());
                    unknown.push_value(key.is_some() && found.is_none());
                }
                let mut result = structure(
                    &["product_id", "package_code", "snapshot_version"],
                    [products, packages, versions]
                        .into_iter()
                        .map(|array| Box::new(Utf8ViewArray::from(array)) as Box<dyn Array>)
                        .collect(),
                    valid.into(),
                );
                result.issues.push(inputs[1].issue(
                    unknown.into(),
                    (
                        "ELECTRONICS_PART_UNKNOWN",
                        "Manufacturer and MPN are absent from the BOM snapshot",
                    ),
                ));
                Ok(result)
            })
        },
    );
    super::register(
        registry,
        "electronics.package.normalize",
        &[("package_label", Some(ArrowDataType::Utf8View))],
        super::IssueMode::Declared,
        |params: PackageParams| {
            params.version.validate()?;
            if !(1..=LIMIT).contains(&params.entries.len()) {
                return Err(NativePluginError::InvalidParameters);
            }
            let mut entries: HashMap<String, HashMap<Option<System>, String>> = HashMap::new();
            for entry in params.entries {
                if !label(&entry.label) || !label(&entry.package_code) {
                    return Err(NativePluginError::InvalidParameters);
                }
                let mapping = entries.entry(entry.label).or_default();
                if mapping
                    .insert(entry.measurement_system, entry.package_code)
                    .is_some()
                {
                    return Err(invalid_parameter(
                        Some("entries"),
                        "The package snapshot contains duplicate aliases",
                    ));
                }
                if mapping.len() > 1 && mapping.contains_key(&None) {
                    return Err(invalid_parameter(
                        Some("entries"),
                        "An alias cannot be both unit-independent and unit-specific",
                    ));
                }
            }
            Ok(move |inputs: &[Input<'_>]| {
                let source = &inputs[0];
                let labels = source.array::<Utf8ViewArray>()?;
                let mut values = MutableBinaryViewArray::<str>::with_capacity(labels.len());
                let mut ambiguous = MutableBooleanArray::with_capacity(labels.len());
                let mut unknown = MutableBooleanArray::with_capacity(labels.len());
                for label in labels.iter() {
                    let candidates = label.and_then(|label| entries.get(label));
                    let selected = candidates.and_then(|entries| {
                        entries
                            .get(&None)
                            .or_else(|| entries.get(&params.measurement_system))
                    });
                    let needs_system = params.measurement_system.is_none()
                        && candidates.is_some()
                        && selected.is_none();
                    values.push(selected.map(String::as_str));
                    ambiguous.push_value(needs_system);
                    unknown.push_value(label.is_some() && selected.is_none() && !needs_system);
                }
                Ok(NativeResult {
                    value: Box::new(Utf8ViewArray::from(values)),
                    issues: vec![
                        source.issue(
                            ambiguous.into(),
                            (
                                "PACKAGE_CODE_AMBIGUOUS",
                                "This package label requires a measurement system",
                            ),
                        ),
                        source.issue(
                            unknown.into(),
                            (
                                "PACKAGE_CODE_UNKNOWN",
                                "Package label is absent from the configured profile",
                            ),
                        ),
                    ],
                })
            })
        },
    );
    super::register(
        registry,
        "electronics.declaration.validate_metadata",
        &[
            (METADATA[0], Some(ArrowDataType::Utf8View)),
            (METADATA[1], Some(ArrowDataType::Utf8View)),
            (METADATA[2], Some(ArrowDataType::Utf8View)),
            (METADATA[3], Some(ArrowDataType::Utf8View)),
            (METADATA[4], Some(ArrowDataType::Utf8View)),
            (METADATA[5], Some(ArrowDataType::Date32)),
        ],
        super::IssueMode::Declared,
        |params: Version| {
            params.validate()?;
            Ok(move |inputs: &[Input<'_>]| {
                let len = inputs[0].values.len();
                let masks: Vec<BooleanArray> = inputs
                    .iter()
                    .enumerate()
                    .map(|(index, source)| {
                        if index == 5 {
                            Ok(nulls::required_mask(source.values))
                        } else {
                            let array = source.array::<Utf8ViewArray>()?;
                            Ok(BooleanArray::from_trusted_len_values_iter(
                                array
                                    .iter()
                                    .map(|value| value.is_none_or(|value| value.trim().is_empty())),
                            ))
                        }
                    })
                    .collect::<Result<_, NativePluginError>>()?;
                let valid: Bitmap = (0..len)
                    .map(|row| !masks.iter().any(|mask| mask.value(row)))
                    .collect();
                let mut arrays: Vec<_> = inputs
                    .iter()
                    .map(|source| source.values.to_boxed())
                    .collect();
                arrays.push(Box::new(Utf8ViewArray::from_slice_values(vec![
                    params
                        .version
                        .as_str(
                        );
                    len
                ])));
                arrays.push(Box::new(BooleanArray::new(
                    ArrowDataType::Boolean,
                    std::iter::repeat_n(true, len).collect(),
                    None,
                )));
                let names = [
                    METADATA[0],
                    METADATA[1],
                    METADATA[2],
                    METADATA[3],
                    METADATA[4],
                    METADATA[5],
                    "profile_version",
                    "metadata_complete",
                ];
                let mut result = structure(&names, arrays, valid);
                result.issues = inputs
                    .iter()
                    .zip(masks)
                    .map(|(source, mask)| {
                        source.issue(
                            mask,
                            (
                                "DECLARATION_METADATA_REQUIRED",
                                "Required declaration metadata is missing",
                            ),
                        )
                    })
                    .collect();
                Ok(result)
            })
        },
    );
}
