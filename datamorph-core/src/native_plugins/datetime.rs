use polars_arrow::array::{
    MutableBooleanArray, MutablePrimitiveArray, PrimitiveArray, Utf8ViewArray,
};
use polars_arrow::datatypes::ArrowDataType;
use serde::Deserialize;

use super::{
    Input, NativePluginError, NativeResult, Plugin, PluginRegistry, VALUE, VALUE_STRING,
    checked_value, invalid_parameter, plain_value, register as register_expression,
    register_with_schema,
};
use crate::datetime::{self, Ambiguous, DatetimeParser, Localized, Nonexistent};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ParseParams {
    format: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ZoneParams {
    timezone: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalizeParams {
    timezone: String,
    ambiguous: Ambiguous,
    nonexistent: Nonexistent,
}

pub(super) fn register(registry: &mut PluginRegistry<&'static str, Plugin>) {
    register_expression(
        registry,
        datetime::PARSE_ID,
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: ParseParams| {
            let parser = DatetimeParser::new(&params.format)
                .map_err(|error| invalid_parameter(Some("format"), error))?;
            Ok(move |inputs: &[Input<'_>]| {
                let source = &inputs[0];
                let input = source.array::<Utf8ViewArray>()?;
                let mut values =
                    MutablePrimitiveArray::<i64>::with_capacity_from(input.len(), parser.dtype());
                let mut invalid = MutableBooleanArray::with_capacity(input.len());
                for value in input.iter() {
                    let parsed = value.and_then(|value| parser.parse(value));
                    invalid.push_value(value.is_some() && parsed.is_none());
                    values.push(parsed);
                }
                Ok(checked_value(
                    PrimitiveArray::from(values),
                    source.issue(invalid.into(), datetime::INVALID),
                ))
            })
        },
    );

    register_with_schema(
        registry,
        datetime::CONVERT_ID,
        &[(VALUE, None)],
        super::IssueMode::None,
        |params: ZoneParams, fields| {
            let (_, field) = &fields[0];
            let ArrowDataType::Timestamp(unit, Some(_)) = field.dtype() else {
                return Err(NativePluginError::UnexpectedDtype(field.name.to_string()));
            };
            let zone = datetime::zone(&params.timezone)
                .map_err(|error| invalid_parameter(Some("timezone"), error))?;
            let dtype = ArrowDataType::Timestamp(*unit, Some(zone.name().into()));
            Ok(move |inputs: &[Input<'_>]| {
                let source = inputs[0].array::<PrimitiveArray<i64>>()?;
                Ok(plain_value(source.clone().to(dtype.clone())))
            })
        },
    );

    register_with_schema(
        registry,
        datetime::LOCALIZE_ID,
        &[(VALUE, None)],
        super::IssueMode::Declared,
        |params: LocalizeParams, fields| {
            let (_, field) = &fields[0];
            let ArrowDataType::Timestamp(unit, None) = *field.dtype() else {
                return Err(NativePluginError::UnexpectedDtype(field.name.to_string()));
            };
            let zone = datetime::zone(&params.timezone)
                .map_err(|error| invalid_parameter(Some("timezone"), error))?;
            let dtype = ArrowDataType::Timestamp(unit, Some(zone.name().into()));
            Ok(move |inputs: &[Input<'_>]| {
                let source = &inputs[0];
                let input = source.array::<PrimitiveArray<i64>>()?;
                let mut values =
                    MutablePrimitiveArray::<i64>::with_capacity_from(input.len(), dtype.clone());
                let mut invalid = MutableBooleanArray::with_capacity(input.len());
                let mut outside = MutableBooleanArray::with_capacity(input.len());
                for value in input.iter() {
                    let localized = value.map_or(Localized::Null, |&ticks| {
                        datetime::localize(ticks, unit, zone, params.ambiguous, params.nonexistent)
                    });
                    invalid.push_value(matches!(localized, Localized::Invalid));
                    outside.push_value(matches!(localized, Localized::OutsideRange));
                    values.push(match localized {
                        Localized::Value(ticks) => Some(ticks),
                        _ => None,
                    });
                }
                Ok(NativeResult {
                    value: Box::new(PrimitiveArray::from(values)),
                    issues: vec![
                        source
                            .issue(invalid.into(), datetime::LOCAL_INVALID)
                            .with_raw_value(),
                        source
                            .issue(outside.into(), datetime::OUTSIDE_RANGE)
                            .with_raw_value(),
                    ],
                })
            })
        },
    );
}
