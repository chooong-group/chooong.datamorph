use super::*;

use serde::Deserialize;

fn is_identifier(value: &str) -> bool {
    !value.trim().is_empty()
}

pub(super) fn register_batch_plugins(registry: &mut PluginRegistry<&'static str, Plugin>) {
    use crate::{column_concat, projection};

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SelectParams {
        columns: Vec<String>,
    }
    register_batch(
        registry,
        projection::SELECT_ID,
        PluginKind::Pipeline,
        super::RowContract::PreserveBatch,
        |params: SelectParams, schema| {
            if !params.columns.iter().all(|name| is_identifier(name)) {
                return Err(NativePluginError::InvalidParameters);
            }
            let names: Vec<_> = schema.iter().map(|field| field.name.as_str()).collect();
            let projection = projection::Projection::select(&names, &params.columns)
                .map_err(|error| invalid_parameter(Some("columns"), error))?;
            Ok(move |batch: &StructArray| {
                projection.apply(batch).map(plain_value).map_err(execution)
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct RenameParams {
        mapping: BTreeMap<String, String>,
    }
    register_batch(
        registry,
        projection::RENAME_ID,
        PluginKind::Pipeline,
        super::RowContract::PreserveBatch,
        |params: RenameParams, schema| {
            if !params
                .mapping
                .iter()
                .all(|(from, to)| is_identifier(from) && is_identifier(to))
            {
                return Err(NativePluginError::InvalidParameters);
            }
            let names: Vec<_> = schema.iter().map(|field| field.name.as_str()).collect();
            let mapping: Vec<_> = params.mapping.into_iter().collect();
            let projection = projection::Projection::rename(&names, &mapping)
                .map_err(|error| invalid_parameter(Some("mapping"), error))?;
            Ok(move |batch: &StructArray| {
                projection.apply(batch).map(plain_value).map_err(execution)
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ConcatParams {
        columns: Vec<String>,
        #[serde(default)]
        separator: String,
    }
    register_batch(
        registry,
        column_concat::CONCAT_ID,
        PluginKind::Expression,
        super::RowContract::PreserveBatch,
        |params: ConcatParams, schema| {
            if !params.columns.iter().all(|name| is_identifier(name)) {
                return Err(NativePluginError::InvalidParameters);
            }
            let fields = schema.iter().map(|field| {
                (
                    field.name.as_str(),
                    field.dtype() == &ArrowDataType::Utf8View,
                )
            });
            let columns = column_concat::ConcatColumns::bind(fields, params.columns)
                .map_err(|error| invalid_parameter(Some("columns"), error))?;
            Ok(move |batch: &StructArray| {
                columns
                    .apply(batch, &params.separator)
                    .map(plain_value)
                    .map_err(execution)
            })
        },
    );
}

pub(super) fn register_configured(registry: &mut PluginRegistry<&'static str, Plugin>) {
    use crate::comparison;
    use crate::units;
    use serde::Deserialize;

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct MaskParams {
        #[serde(default)]
        keep_last: usize,
    }
    register(
        registry,
        "privacy.mask",
        VALUE_STRING,
        super::IssueMode::None,
        |params: MaskParams| {
            if params.keep_last > 128 {
                return Err(NativePluginError::InvalidParameters);
            }
            Ok(move |inputs: &[Input<'_>]| {
                let source = inputs[0].array::<Utf8ViewArray>()?;
                let mut values = MutableBinaryViewArray::<str>::with_capacity(source.len());
                let mut masked = String::new();
                for value in source.iter() {
                    let Some(value) = value else {
                        values.push_null();
                        continue;
                    };
                    let chars = value.chars().count();
                    let keep = if chars > params.keep_last {
                        params.keep_last
                    } else {
                        0
                    };
                    masked.clear();
                    masked.extend(std::iter::repeat_n('*', chars - keep));
                    if keep > 0 {
                        let suffix = value
                            .char_indices()
                            .rev()
                            .nth(keep - 1)
                            .expect("suffix is within string")
                            .0;
                        masked.push_str(&value[suffix..]);
                    }
                    values.push_value(&masked);
                }
                Ok(plain_value(Utf8ViewArray::from(values)))
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct CountryParams {
        #[serde(default)]
        output_code: crate::country::CodeFormat,
        #[serde(default)]
        aliases: Vec<crate::country::Alias>,
    }
    register(
        registry,
        crate::country::NORMALIZE_ID,
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: CountryParams| {
            use crate::country::{CountryLookup, UNKNOWN};
            let country = CountryLookup::new(params.output_code, params.aliases)
                .map_err(|error| invalid_parameter(Some("aliases"), error))?;
            Ok(move |inputs: &[Input<'_>]| {
                let source = &inputs[0];
                let values = source.array::<Utf8ViewArray>()?;
                let mut output = MutableBinaryViewArray::<str>::with_capacity(values.len());
                let mut unknown = MutableBooleanArray::with_capacity(values.len());
                for value in values.iter() {
                    let code = value.and_then(|value| country.lookup(value));
                    output.push(code);
                    unknown.push_value(value.is_some() && code.is_none());
                }
                Ok(checked_value(
                    Utf8ViewArray::from(output),
                    source.issue(unknown.into(), UNKNOWN),
                ))
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct UnitParams {
        from_unit: units::Unit,
        to_unit: units::Unit,
    }
    register(
        registry,
        units::CONVERT_ID,
        &[(VALUE, Some(ArrowDataType::Float64))],
        super::IssueMode::Declared,
        |params: UnitParams| {
            let conversion = units::Conversion::new(params.from_unit, params.to_unit)
                .map_err(|error| invalid_parameter(None, error))?;
            Ok(move |inputs: &[Input<'_>]| {
                let source = &inputs[0];
                let input = source.array::<PrimitiveArray<f64>>()?;
                let mut values =
                    polars_arrow::array::MutablePrimitiveArray::<f64>::with_capacity(input.len());
                let mut invalid = MutableBooleanArray::with_capacity(input.len());
                for value in input.iter() {
                    let converted = value.and_then(|&value| conversion.apply(value));
                    invalid.push_value(value.is_some() && converted.is_none());
                    values.push(converted);
                }
                Ok(checked_value(
                    PrimitiveArray::from(values),
                    source.issue(invalid.into(), units::NON_FINITE),
                ))
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct CalendarParams {
        source_calendar: crate::calendar::Calendar,
        target_calendar: crate::calendar::Calendar,
    }
    register(
        registry,
        crate::calendar::CONVERT_ID,
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: CalendarParams| {
            use crate::calendar::{
                CalendarConverter, ConversionError, INVALID_DATE, OUTSIDE_RANGE,
            };
            if params.source_calendar == params.target_calendar {
                return Err(invalid_parameter(
                    Some("target_calendar"),
                    "source_calendar and target_calendar must differ",
                ));
            }
            let converter = CalendarConverter::new(params.source_calendar).map_err(execution)?;
            Ok(move |inputs: &[Input<'_>]| {
                let source = &inputs[0];
                let input = source.array::<Utf8ViewArray>()?;
                let mut values = MutableBinaryViewArray::<str>::with_capacity(input.len());
                let mut invalid = MutableBooleanArray::with_capacity(input.len());
                let mut outside = MutableBooleanArray::with_capacity(input.len());
                for value in input.iter() {
                    let result = value.map(|value| converter.convert(value));
                    invalid.push_value(matches!(result, Some(Err(ConversionError::InvalidDate))));
                    outside.push_value(matches!(result, Some(Err(ConversionError::OutsideRange))));
                    values.push(result.and_then(Result::ok));
                }
                Ok(NativeResult {
                    value: Box::new(Utf8ViewArray::from(values)),
                    issues: vec![
                        source.issue(invalid.into(), INVALID_DATE).with_raw_value(),
                        source.issue(outside.into(), OUTSIDE_RANGE).with_raw_value(),
                    ],
                })
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct CompareParams {
        operator: comparison::Comparison,
    }
    register_with_schema(
        registry,
        comparison::VALIDATE_COMPARE_ID,
        &[(VALUE, None), ("other", None)],
        super::IssueMode::Declared,
        |params: CompareParams, fields| {
            comparison::validate_dtypes(fields[0].1.dtype(), fields[1].1.dtype())
                .map_err(execution)?;
            Ok(move |inputs: &[Input<'_>]| {
                let source = &inputs[0];
                let invalid = params
                    .operator
                    .failure_mask(source.values, inputs[1].values)
                    .map_err(execution)?;
                Ok(NativeResult {
                    value: source.values.to_boxed(),
                    issues: vec![
                        source
                            .issue(
                                invalid,
                                (
                                    comparison::COMPARISON_FAILED,
                                    comparison::COMPARISON_FAILED_MESSAGE,
                                ),
                            )
                            .with_raw_value(),
                    ],
                })
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct FieldParams {
        field: String,
    }
    register_with_schema(
        registry,
        crate::projection::STRUCT_FIELD_ID,
        &[(VALUE, None)],
        super::IssueMode::None,
        |params: FieldParams, fields| {
            let (_, source) = &fields[0];
            let ArrowDataType::Struct(children) = source.dtype() else {
                return Err(NativePluginError::UnexpectedDtype(source.name.to_string()));
            };
            let field = crate::projection::StructField::bind(
                children.iter().map(|field| field.name.as_str()),
                params.field,
            )
            .ok_or_else(|| execution("the configured Struct field does not exist"))?;
            Ok(move |inputs: &[Input<'_>]| {
                Ok(NativeResult {
                    value: field.apply(inputs[0].array()?).map_err(execution)?,
                    issues: vec![],
                })
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct CalculateParams {
        operation: crate::math::Operation,
    }
    register(
        registry,
        crate::math::MATH_CALCULATE_ID,
        &[
            ("left", Some(ArrowDataType::Float64)),
            ("right", Some(ArrowDataType::Float64)),
        ],
        super::IssueMode::Declared,
        |params: CalculateParams| {
            Ok(move |inputs: &[Input<'_>]| {
                let [left, right] = inputs else {
                    return Err(NativePluginError::ChangedSchema);
                };
                let out = params
                    .operation
                    .calculate(left.array()?, right.array()?)
                    .map_err(execution)?;
                let unbound_issue = |mask, (code, message)| NativeIssue {
                    mask,
                    code: Cow::Borrowed(code),
                    message: Cow::Borrowed(message),
                    field: None,
                    raw_value_field: None,
                    raw_values: None,
                };
                Ok(NativeResult {
                    value: Box::new(out.values),
                    issues: vec![
                        unbound_issue(out.non_finite_input, crate::math::MATH_NON_FINITE_INPUT),
                        right.issue(out.zero_divisor, crate::math::MATH_ZERO_DIVISOR),
                        unbound_issue(out.non_finite_result, crate::math::MATH_NON_FINITE_RESULT),
                    ],
                })
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct IbanNormalize {
        #[serde(default)]
        spaces: crate::iban::Spacing,
    }
    register(
        registry,
        crate::iban::NORMALIZE_ID,
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: IbanNormalize| {
            Ok(move |inputs: &[Input<'_>]| {
                contact(
                    inputs,
                    |value| params.spaces.normalize(value),
                    crate::iban::INVALID_AFTER_NORMALIZATION,
                )
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct IbanValidate {
        registry_version: String,
        formats: Vec<crate::iban::CountryFormat>,
    }
    register(
        registry,
        crate::iban::VALIDATE_ID,
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: IbanValidate| {
            use crate::iban::{self, Issue};
            let validator = iban::Validator::new(&params.registry_version, params.formats)
                .map_err(|error| invalid_parameter(None, error))?;
            Ok(move |inputs: &[Input<'_>]| {
                let source = &inputs[0];
                let input = source.array::<Utf8ViewArray>()?;
                let mut format = MutableBooleanArray::with_capacity(input.len());
                let mut country = MutableBooleanArray::with_capacity(input.len());
                let mut checksum = MutableBooleanArray::with_capacity(input.len());
                for value in input.iter() {
                    let issue = value.and_then(|value| validator.issue(value));
                    format.push_value(matches!(issue, Some(Issue::Format)));
                    country.push_value(matches!(issue, Some(Issue::Country)));
                    checksum.push_value(matches!(issue, Some(Issue::Checksum)));
                }
                Ok(NativeResult {
                    value: source.values.to_boxed(),
                    issues: vec![
                        source.issue(format.into(), iban::INVALID_FORMAT),
                        source.issue(country.into(), iban::UNKNOWN_COUNTRY),
                        source.issue(checksum.into(), iban::INVALID_CHECKSUM),
                    ],
                })
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SkuParams {
        catalog_version: String,
        entries: Vec<crate::sku::Entry>,
    }
    register(
        registry,
        crate::sku::SKU_LOOKUP_ID,
        &[
            ("supplier", Some(ArrowDataType::Utf8View)),
            ("sku", Some(ArrowDataType::Utf8View)),
        ],
        super::IssueMode::Declared,
        |params: SkuParams| {
            let catalog = crate::sku::Catalog::new(&params.catalog_version, params.entries)
                .map_err(|error| {
                    use crate::sku::CatalogError;
                    let name = match error {
                        CatalogError::InvalidVersion => "catalog_version",
                        _ => "entries",
                    };
                    invalid_parameter(Some(name), error)
                })?;
            Ok(move |inputs: &[Input<'_>]| {
                let supplier = inputs[0].array::<Utf8ViewArray>()?;
                let sku = inputs[1].array::<Utf8ViewArray>()?;
                let mut values = MutableBinaryViewArray::<str>::with_capacity(sku.len());
                let mut unknown = MutableBooleanArray::with_capacity(sku.len());
                for (supplier, sku) in supplier.iter().zip(sku.iter()) {
                    let key = supplier.zip(sku);
                    let product = key.and_then(|(supplier, sku)| catalog.product(supplier, sku));
                    values.push(product);
                    unknown.push_value(key.is_some() && product.is_none());
                }
                Ok(NativeResult {
                    value: Box::new(Utf8ViewArray::from(values)),
                    issues: vec![inputs[1].issue(unknown.into(), crate::sku::SKU_UNKNOWN)],
                })
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Offset {
        #[serde(default)]
        months: i32,
        #[serde(default)]
        days: i32,
    }
    register(
        registry,
        date_arithmetic::DATE_ADD_ID,
        VALUE_DATE,
        super::IssueMode::Declared,
        |params: Offset| {
            let offset =
                date_arithmetic::DateOffset::new(params.months, params.days).map_err(execution)?;
            Ok(move |inputs: &[Input<'_>]| {
                let input = &inputs[0];
                let result = offset.apply(input.array()?).map_err(execution)?;
                Ok(checked_value(
                    result.values,
                    input.issue(
                        result.out_of_range,
                        (
                            date_arithmetic::DATE_OUT_OF_RANGE,
                            date_arithmetic::DATE_ADD_OUT_OF_RANGE_MESSAGE,
                        ),
                    ),
                ))
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Extract {
        part: date_arithmetic::DatePart,
    }
    register(
        registry,
        date_arithmetic::DATE_EXTRACT_ID,
        VALUE_DATE,
        super::IssueMode::Declared,
        |params: Extract| {
            Ok(move |inputs: &[Input<'_>]| {
                let input = &inputs[0];
                let result = params.part.apply(input.array()?).map_err(execution)?;
                Ok(checked_value(
                    result.values,
                    input.issue(
                        result.out_of_range,
                        (
                            date_arithmetic::DATE_OUT_OF_RANGE,
                            date_arithmetic::DATE_OUT_OF_RANGE_MESSAGE,
                        ),
                    ),
                ))
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Fiscal {
        start_month: i8,
        year_label: date_arithmetic::YearLabel,
    }
    register(
        registry,
        date_arithmetic::FISCAL_PERIOD_ID,
        VALUE_DATE,
        super::IssueMode::Declared,
        |params: Fiscal| {
            let calendar =
                date_arithmetic::FiscalCalendar::new(params.start_month, params.year_label)
                    .map_err(|error| invalid_parameter(Some("start_month"), error))?;
            Ok(move |inputs: &[Input<'_>]| {
                let input = &inputs[0];
                let result = calendar.apply(input.array()?).map_err(execution)?;
                Ok(NativeResult {
                    value: Box::new(result.values),
                    issues: vec![input.issue(
                        result.out_of_range,
                        (
                            date_arithmetic::DATE_OUT_OF_RANGE,
                            date_arithmetic::FISCAL_OUT_OF_RANGE_MESSAGE,
                        ),
                    )],
                })
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Business {
        #[serde(default = "default_weekend")]
        weekend: Vec<u8>,
        #[serde(default)]
        holidays: Vec<String>,
    }
    fn default_weekend() -> Vec<u8> {
        vec![6, 7]
    }
    register(
        registry,
        business_days::BUSINESS_DAYS_ID,
        DATE_PAIR,
        super::IssueMode::Declared,
        |params: Business| {
            let holidays = params
                .holidays
                .iter()
                .map(|day| {
                    let days = temporal::parse_date(day)
                        .map_err(|error| invalid_parameter(Some("holidays"), error))?;
                    i32::try_from(days).map_err(|error| invalid_parameter(Some("holidays"), error))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let calendar = business_days::BusinessCalendar::new(&params.weekend, holidays)
                .map_err(|error| {
                    use business_days::BusinessCalendarError;
                    let parameter = match error {
                        BusinessCalendarError::InvalidWeekend => "weekend",
                        BusinessCalendarError::DuplicateHolidays
                        | BusinessCalendarError::InvalidHoliday => "holidays",
                    };
                    invalid_parameter(Some(parameter), error)
                })?;
            Ok(move |inputs: &[Input<'_>]| {
                let result = calendar
                    .apply(inputs[0].array()?, inputs[1].array()?)
                    .map_err(execution)?;
                let diagnostic = (
                    date_arithmetic::DATE_OUT_OF_RANGE,
                    date_arithmetic::FISCAL_OUT_OF_RANGE_MESSAGE,
                );
                Ok(NativeResult {
                    value: Box::new(result.values),
                    issues: vec![
                        inputs[0].issue(result.invalid_start, diagnostic),
                        inputs[1].issue(result.invalid_end, diagnostic),
                    ],
                })
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct DateFormat {
        format: String,
    }
    register(
        registry,
        date_text::DATE_PARSE_ID,
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: DateFormat| {
            let parser = date_text::DateParser::new(&params.format)
                .map_err(|error| invalid_parameter(Some("format"), error))?;
            Ok(move |inputs: &[Input<'_>]| {
                let input = &inputs[0];
                let result = parser.apply(input.array()?);
                Ok(checked_value(
                    result.values,
                    input.issue(
                        result.invalid,
                        (date_text::DATE_INVALID, date_text::DATE_INVALID_MESSAGE),
                    ),
                ))
            })
        },
    );
    register(
        registry,
        date_text::DATE_FORMAT_ID,
        VALUE_DATE,
        super::IssueMode::Declared,
        |params: DateFormat| {
            let formatter = date_text::DateFormatter::new(&params.format).map_err(execution)?;
            Ok(move |inputs: &[Input<'_>]| {
                let input = &inputs[0];
                let result = formatter.apply(input.array()?).map_err(execution)?;
                Ok(checked_value(
                    result.values,
                    input.issue(
                        result.out_of_range,
                        (
                            date_arithmetic::DATE_OUT_OF_RANGE,
                            date_arithmetic::DATE_OUT_OF_RANGE_MESSAGE,
                        ),
                    ),
                ))
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Split {
        separator: String,
        fields: Vec<String>,
    }
    register(
        registry,
        column_split::SPLIT_ID,
        VALUE_STRING,
        super::IssueMode::None,
        |params: Split| {
            let split = column_split::ColumnSplit::new(params.separator, params.fields).map_err(
                |error| {
                    use column_split::SplitError;
                    let parameter = match error {
                        SplitError::EmptySeparator => "separator",
                        SplitError::FieldCount
                        | SplitError::BlankField
                        | SplitError::DuplicateField => "fields",
                    };
                    invalid_parameter(Some(parameter), error)
                },
            )?;
            Ok(move |inputs: &[Input<'_>]| Ok(plain_value(split.apply(inputs[0].array()?))))
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Pattern {
        pattern: String,
    }
    register(
        registry,
        text_transform::VALIDATE_REGEX_ID,
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: Pattern| {
            let regex = text_transform::TextRegex::new(&params.pattern)
                .map_err(|error| invalid_parameter(Some("pattern"), error))?;
            Ok(move |inputs: &[Input<'_>]| {
                let input = &inputs[0];
                let mask = regex.mismatch_mask(input.array()?);
                Ok(NativeResult {
                    value: input.values.to_boxed(),
                    issues: vec![
                        input
                            .issue(
                                mask,
                                (
                                    text_transform::REGEX_MISMATCH,
                                    text_transform::REGEX_MISMATCH_MESSAGE,
                                ),
                            )
                            .with_raw_value(),
                    ],
                })
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Replace {
        pattern: String,
        replacement: String,
        #[serde(default)]
        regex: bool,
    }
    register(
        registry,
        text_transform::REPLACE_ID,
        VALUE_STRING,
        super::IssueMode::None,
        |params: Replace| {
            let replace =
                text_transform::TextReplace::new(params.pattern, params.replacement, params.regex)
                    .map_err(|error| invalid_parameter(Some("pattern"), error))?;
            Ok(move |inputs: &[Input<'_>]| {
                let value = replace.apply(inputs[0].array()?).map_err(execution)?;
                Ok(plain_value(value))
            })
        },
    );
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct AliasParams {
        aliases: BTreeMap<String, String>,
    }
    register(
        registry,
        crate::currency::CURRENCY_NORMALIZE_ID,
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: AliasParams| {
            let aliases = crate::currency::CurrencyAliases::new(params.aliases)
                .map_err(|error| invalid_parameter(Some("aliases"), error))?;
            Ok(move |inputs: &[Input<'_>]| {
                let input = &inputs[0];
                let out = aliases.apply(input.array()?);
                Ok(checked_value(
                    out.values,
                    input.issue(
                        out.unknown,
                        (
                            crate::currency::CURRENCY_UNKNOWN,
                            crate::currency::CURRENCY_UNKNOWN_MESSAGE,
                        ),
                    ),
                ))
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct MapParams {
        mapping: std::collections::HashMap<String, String>,
    }
    register(
        registry,
        crate::mapping::MAPPING_REPLACE_ID,
        VALUE_STRING,
        super::IssueMode::None,
        |params: MapParams| {
            let mapping = crate::mapping::StringMapping::new(params.mapping).map_err(execution)?;
            Ok(move |inputs: &[Input<'_>]| Ok(plain_value(mapping.replace(inputs[0].array()?))))
        },
    );
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct LookupParams {
        mapping: std::collections::HashMap<String, String>,
        version: String,
    }
    register(
        registry,
        crate::mapping::LOOKUP_ID,
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: LookupParams| {
            let mapping = crate::mapping::StringMapping::new(params.mapping).map_err(execution)?;
            let lookup =
                crate::mapping::VersionedLookup::new(params.version, mapping).map_err(execution)?;
            Ok(move |inputs: &[Input<'_>]| {
                let input = &inputs[0];
                let out = lookup.apply(input.array()?);
                Ok(checked_value(
                    out.values,
                    input.issue(
                        out.unknown,
                        (
                            crate::mapping::LOOKUP_KEY_UNKNOWN,
                            crate::mapping::LOOKUP_KEY_UNKNOWN_MESSAGE,
                        ),
                    ),
                ))
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct NullParams {
        values: Vec<String>,
    }
    register(
        registry,
        nulls::NULL_NORMALIZE_ID,
        VALUE_STRING,
        super::IssueMode::None,
        |params: NullParams| {
            let markers = nulls::NullMarkers::new(params.values).map_err(execution)?;
            Ok(move |inputs: &[Input<'_>]| Ok(plain_value(markers.apply(inputs[0].array()?))))
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct NormalizeParams {
        #[serde(default)]
        form: text_transform::UnicodeForm,
    }
    register(
        registry,
        text_transform::NORMALIZE_ID,
        VALUE_STRING,
        super::IssueMode::None,
        |params: NormalizeParams| {
            Ok(move |inputs: &[Input<'_>]| {
                let value = params.form.apply(inputs[0].array()?).map_err(execution)?;
                Ok(plain_value(value))
            })
        },
    );

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct DecimalParams {
        decimal_separator: crate::regional_decimal::DecimalMark,
        grouping_separator: Option<crate::regional_decimal::GroupingMark>,
        precision: u8,
        scale: u8,
    }
    register(
        registry,
        crate::regional_decimal::PARSE_DECIMAL_ID,
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: DecimalParams| {
            let parser = crate::regional_decimal::RegionalDecimal::new(
                params.decimal_separator,
                params.grouping_separator,
                params.precision,
                params.scale,
            )
            .map_err(|error| invalid_parameter(None, error))?;
            Ok(move |inputs: &[Input<'_>]| {
                let input = &inputs[0];
                let out = parser.apply(input.array()?);
                Ok(checked_value(
                    out.values,
                    input.issue(
                        out.invalid,
                        (
                            crate::regional_decimal::NUMBER_INVALID,
                            crate::regional_decimal::NUMBER_INVALID_MESSAGE,
                        ),
                    ),
                ))
            })
        },
    );
}

pub(super) fn register_money(registry: &mut PluginRegistry<&'static str, Plugin>) {
    use crate::{money, regional_decimal};
    use serde::Deserialize;

    fn default_separator() -> String {
        " ".into()
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct FormatParams {
        decimal_separator: regional_decimal::DecimalMark,
        grouping_separator: Option<regional_decimal::GroupingMark>,
        currency: String,
        symbol: Option<String>,
        placement: money::Placement,
        #[serde(default = "default_separator")]
        separator: String,
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ParseParams {
        #[serde(flatten)]
        format: FormatParams,
        precision: u8,
        scale: u8,
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct RoundParams {
        scale: u8,
        mode: money::Rounding,
    }

    fn decimal_scale(fields: &BoundFields) -> Result<usize, NativePluginError> {
        let (_, field) = &fields[0];
        money::decimal_scale(field.dtype())
            .ok_or_else(|| NativePluginError::UnexpectedDtype(field.name.to_string()))
    }

    register(
        registry,
        money::MONEY_PARSE_ID,
        VALUE_STRING,
        super::IssueMode::Declared,
        |params: ParseParams| {
            let format = params.format;
            let amount = regional_decimal::RegionalDecimal::new(
                format.decimal_separator,
                format.grouping_separator,
                params.precision,
                params.scale,
            )
            .map_err(execution)?;
            let parser = money::MoneyParser::new(
                amount,
                format.currency,
                format.symbol.as_deref(),
                format.placement,
                &format.separator,
            )
            .map_err(execution)?;
            Ok(move |inputs: &[Input<'_>]| {
                let input = &inputs[0];
                let out = parser.apply(input.array()?);
                Ok(checked_value(
                    out.values,
                    input.issue(
                        out.invalid,
                        (money::MONEY_INVALID, money::MONEY_INVALID_MESSAGE),
                    ),
                ))
            })
        },
    );
    register_with_schema(
        registry,
        money::MONEY_FORMAT_ID,
        &[(VALUE, None)],
        super::IssueMode::None,
        |params: FormatParams, fields| {
            decimal_scale(fields)?;
            let formatter = money::MoneyFormatter::new(
                params.decimal_separator,
                params.grouping_separator,
                &params.currency,
                params.symbol.as_deref(),
                params.placement,
                &params.separator,
            )
            .map_err(execution)?;
            Ok(move |inputs: &[Input<'_>]| {
                let value = formatter.apply(inputs[0].array()?).map_err(execution)?;
                Ok(plain_value(value))
            })
        },
    );
    register_with_schema(
        registry,
        money::MONEY_ROUND_ID,
        &[(VALUE, None)],
        super::IssueMode::None,
        |params: RoundParams, fields| {
            if usize::from(params.scale) > decimal_scale(fields)? {
                return Err(execution(money::MONEY_ROUND_SCALE_ERROR));
            }
            Ok(move |inputs: &[Input<'_>]| {
                let value = money::round_money(inputs[0].array()?, params.scale, params.mode)
                    .map_err(execution)?;
                Ok(plain_value(value))
            })
        },
    );
}
