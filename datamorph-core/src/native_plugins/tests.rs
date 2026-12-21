use super::*;

#[test]
fn vat_requires_canonical_national_format_and_preserves_issue_categories() {
    let registry = NativePlugins::default();
    let inputs = BTreeMap::from([(VALUE.to_owned(), "input".to_owned())]);
    let schema = vec![Field::new("input".into(), ArrowDataType::Utf8View, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        8,
        vec![Box::new(Utf8ViewArray::from_slice([
            Some("DE136695976"),
            Some("XI123456782"),
            Some("DE136695977"),
            Some("GB123456782"),
            Some("IE6004430AY"),
            Some("BE697449992"),
            Some("PL0000000000"),
            None,
        ]))],
        None,
    );
    let result = registry
        .bind("tax.vat.validate", &inputs, &Parameters::new(), &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    assert_eq!(result.value.as_ref(), batch.values()[0].as_ref());
    for (issue, expected) in result.issues.iter().zip([
        [false, false, false, false, true, true, true, false],
        [false, false, false, true, false, false, false, false],
        [false, false, true, false, false, false, false, false],
    ]) {
        assert_eq!(issue.mask, BooleanArray::from_slice(expected));
        assert!(issue.raw_value_field.is_none());
    }
}

#[test]
fn orders_profile_reads_custom_una_and_rejects_bad_envelopes() {
    use polars_arrow::array::ListArray;

    let standard = concat!(
        "UNH+42+ORDERS:D:96A:UN'\r\nBGM+220+PO?+42+9'\r\nDTM+137:20240229:102'",
        "LIN+01++ITEM?:A:BP'QTY+21:2.125:PCE'LIN+2++ITEM??B:SA'QTY+21:4'",
        "UNS+S'CNT+2:2'UNT+10+42'",
    );
    let custom = concat!(
        "UNA;|,! ~UNH|7|ORDERS;D;96A;UN~BGM|220|PO!~X|9~DTM|137;20261211;102~",
        "LIN|15||SKU!|01;SA~QTY|21;2,125;PCE~UNS|S~UNT|7|7~",
    );
    let broken = standard.replace("UNT+10+42", "UNT+9+42");
    let schema = vec![Field::new("source".into(), ArrowDataType::Utf8View, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        4,
        vec![Box::new(Utf8ViewArray::from_slice([
            Some(standard),
            Some(custom),
            Some(broken.as_str()),
            None,
        ]))],
        None,
    );
    let inputs = BTreeMap::from([("message".to_owned(), "source".to_owned())]);
    let params = Parameters::from_iter([("profile".into(), "d96a_basic".into())]);
    let result = NativePlugins::default()
        .bind("industry.edifact.orders.parse", &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let orders = result.value.as_any().downcast_ref::<StructArray>().unwrap();
    let expected = Utf8ViewArray::from_slice([Some("PO+42"), Some("PO~X"), None, None]);
    assert_eq!(orders.values()[1].as_ref(), &expected as &dyn Array);
    let lines = orders.values()[3]
        .as_any()
        .downcast_ref::<ListArray<i64>>()
        .unwrap();
    let details = lines
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let expected = Utf8ViewArray::from_slice_values(["ITEM:A", "ITEM?B", "SKU|01"]);
    assert_eq!(details.values()[1].as_ref(), &expected as &dyn Array);
    let expected =
        PrimitiveArray::from_vec(vec![2125_i128, 4000, 2125]).to(ArrowDataType::Decimal(18, 3));
    assert_eq!(details.values()[3].as_ref(), &expected as &dyn Array);
    assert_eq!(
        result.issues[0].mask,
        BooleanArray::from_slice([false, false, true, false])
    );
    assert!(
        result
            .issues
            .iter()
            .all(|issue| issue.raw_value_field.is_none())
    );
}

#[test]
fn records_keep_last_preserves_row_order_and_marks_all_matching_keys() {
    let schema = vec![
        Field::new("key".into(), ArrowDataType::Float64, true),
        Field::new("row".into(), ArrowDataType::Int64, true),
    ];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        6,
        vec![
            Box::new(PrimitiveArray::from([
                Some(-0.0),
                None,
                Some(0.0),
                Some(1.0),
                None,
                Some(2.0),
            ])),
            Box::new(PrimitiveArray::from_vec(vec![0_i64, 1, 2, 3, 4, 5])),
        ],
        None,
    );
    let registry = NativePlugins::default();
    let inputs = BTreeMap::new();
    let mut params = Parameters::from_iter([("columns".into(), serde_json::json!(["key"]))]);
    params.insert("output".into(), "duplicate".into());
    let marked = registry
        .bind("dedup.mark", &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let marked = marked.value.as_any().downcast_ref::<StructArray>().unwrap();
    let expected = BooleanArray::from_slice([true, true, true, false, true, false]);
    assert_eq!(marked.values()[2].as_ref(), &expected as &dyn Array);

    params.remove("output");
    params.insert("keep".into(), "last".into());
    let reduced = registry
        .bind("records.deduplicate", &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let reduced = reduced
        .value
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let expected = PrimitiveArray::from_vec(vec![2_i64, 3, 4, 5]);
    assert_eq!(reduced.values()[1].as_ref(), &expected as &dyn Array);
}

#[test]
fn optional_pseudonymization_matches_the_reference_and_preserves_nulls() {
    let mut registry = NativePlugins::default();
    let inputs = BTreeMap::from([(VALUE.to_owned(), "input".to_owned())]);
    let schema = vec![Field::new("input".into(), ArrowDataType::Utf8View, true)];
    let params = Parameters::from_iter([("scope".into(), "case:test".into())]);
    let id = "privacy.pseudonymize";
    assert!(matches!(
        registry.bind(id, &inputs, &params, &schema),
        Err(NativePluginError::UnknownPlugin)
    ));
    assert!(registry.enable_pseudonymization(&[0xAA; 31]).is_err());
    registry.enable_pseudonymization(&[0xAA; 32]).unwrap();
    assert!(registry.enable_pseudonymization(&[0xBB; 32]).is_err());
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        2,
        vec![Box::new(Utf8ViewArray::from_slice([
            Some("test-value"),
            None,
        ]))],
        None,
    );
    let result = registry
        .bind(id, &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected = Utf8ViewArray::from_slice([
        Some("964f53cec9a4ae7864dcc1adaf02dc82f138d6d165cefa98d1205b6db6f136ec"),
        None,
    ]);
    assert_eq!(result.value.as_ref(), &expected as &dyn Array);
    assert!(result.issues.is_empty());
}

#[test]
fn vies_replay_distinguishes_unavailable_invalid_and_unknown() {
    let registry = NativePlugins::default();
    let inputs = BTreeMap::from([(VALUE.to_owned(), "input".to_owned())]);
    let schema = vec![Field::new("input".into(), ArrowDataType::Utf8View, true)];
    let params = Parameters::from_iter([(
        "snapshot".into(),
        serde_json::json!({
            "version": "test-v1", "environment": "test", "source": "synthetic",
            "captured_on": "2024-12-01",
            "entries": [
                {"value": "DE100", "status": "valid", "request_date": "2024-12-01"},
                {"value": "DE200", "status": "invalid", "request_date": "2024-12-01"},
                {"value": "DE201", "status": "unavailable"},
            ]
        }),
    )]);
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        5,
        vec![Box::new(Utf8ViewArray::from_slice([
            Some("DE100"),
            Some("DE200"),
            Some("DE201"),
            Some("DE202"),
            None,
        ]))],
        None,
    );
    let result = registry
        .bind("tax.vat.vies.validate", &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let evidence = result.value.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(
        evidence.validity().unwrap().iter().collect::<Vec<_>>(),
        [true, false, false, false, false]
    );
    assert_eq!(
        evidence
            .fields()
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>(),
        [
            "vat_id",
            "request_date",
            "snapshot_version",
            "environment",
            "source",
            "captured_on"
        ]
    );
    for (issue, expected) in result.issues.iter().zip([
        [false, false, false, true, false],
        [false, false, true, false, false],
        [false, true, false, false, false],
    ]) {
        assert_eq!(issue.mask, BooleanArray::from_slice(expected));
        assert!(issue.raw_value_field.is_none());
    }
}

#[test]
fn local_timezone_policy_distinguishes_fold_gap_and_valid_instants() {
    use polars_arrow::datatypes::TimeUnit;

    let registry = NativePlugins::default();
    let inputs = BTreeMap::from([(VALUE.to_owned(), "input".to_owned())]);
    let text_schema = vec![Field::new("input".into(), ArrowDataType::Utf8View, true)];
    let text = StructArray::new(
        ArrowDataType::Struct(text_schema.clone()),
        3,
        vec![Box::new(Utf8ViewArray::from_slice_values([
            "27.10.2024 02:30:00.002",
            "31.03.2024 02:30:00.000",
            "27.10.2024 04:30:00.000",
        ]))],
        None,
    );
    let params = Parameters::from_iter([("format".into(), "%d.%m.%Y %H:%M:%S%.3f".into())]);
    let parsed = registry
        .bind(crate::datetime::PARSE_ID, &inputs, &params, &text_schema)
        .unwrap()
        .apply(&text)
        .unwrap();
    assert_eq!(
        parsed.issues[0].mask,
        BooleanArray::from_slice([false, false, false])
    );
    let schema = vec![Field::new(
        "input".into(),
        ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
        true,
    )];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        3,
        vec![parsed.value],
        None,
    );
    let params = Parameters::from_iter([
        ("timezone".into(), "Europe/Berlin".into()),
        ("ambiguous".into(), "earliest".into()),
        ("nonexistent".into(), "error".into()),
    ]);
    let result = registry
        .bind(crate::datetime::LOCALIZE_ID, &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected = PrimitiveArray::from([
        Some(1_729_989_000_002_000_i64),
        None,
        Some(1_729_999_800_000_000),
    ])
    .to(ArrowDataType::Timestamp(
        TimeUnit::Microsecond,
        Some("Europe/Berlin".into()),
    ));
    assert_eq!(result.value.as_ref(), &expected as &dyn Array);
    assert_eq!(
        result.issues[0].mask,
        BooleanArray::from_slice([false, true, false])
    );
    assert_eq!(
        result.issues[1].mask,
        BooleanArray::from_slice([false, false, false])
    );
}

#[test]
fn numeric_literals_keep_wide_integers_and_reject_inexact_float_bounds() {
    let registry = NativePlugins::default();
    let inputs = BTreeMap::from([(VALUE.to_owned(), "input".to_owned())]);
    let integer_schema = vec![Field::new("input".into(), ArrowDataType::UInt128, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(integer_schema.clone()),
        2,
        vec![Box::new(PrimitiveArray::from([None, Some(u128::MAX - 1)]))],
        None,
    );
    let params =
        serde_json::from_str(r#"{"value":340282366920938463463374607431768211455}"#).unwrap();
    let result = registry
        .bind(nulls::FILL_NULL_ID, &inputs, &params, &integer_schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected = PrimitiveArray::from_vec(vec![u128::MAX, u128::MAX - 1]);
    assert_eq!(result.value.as_ref(), &expected as &dyn Array);

    let float_schema = vec![Field::new("input".into(), ArrowDataType::Float64, true)];
    let invalid = serde_json::from_str(r#"{"minimum":9007199254740993}"#).unwrap();
    assert!(matches!(
        registry.bind(
            crate::numeric_range::VALIDATE_RANGE_ID,
            &inputs,
            &invalid,
            &float_schema
        ),
        Err(NativePluginError::InvalidParameter {
            name: Some("minimum"),
            ..
        })
    ));
}

#[test]
fn iban_validation_matches_the_configured_country_and_separates_diagnostics() {
    let schema = vec![Field::new("source".into(), ArrowDataType::Utf8View, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        5,
        vec![Box::new(Utf8ViewArray::from_slice([
            Some("DE89370400440532013000"),
            Some("DE88370400440532013000"),
            Some("DE89AB0400440532013000"),
            Some("ZZ89370400440532013000"),
            None,
        ]))],
        None,
    );
    let inputs = BTreeMap::from([(VALUE.to_owned(), "source".to_owned())]);
    let params = Parameters::from_iter([
        ("registry_version".into(), "test-v1".into()),
        (
            "formats".into(),
            serde_json::json!([{"country": "DE", "bban": "18!n"}]),
        ),
    ]);
    let result = NativePlugins::default()
        .bind(crate::iban::VALIDATE_ID, &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    assert_eq!(result.value.as_ref(), batch.values()[0].as_ref());
    for (issue, expected) in result.issues.iter().zip([
        [false, false, true, false, false],
        [false, false, false, true, false],
        [false, true, false, false, false],
    ]) {
        assert_eq!(issue.mask, BooleanArray::from_slice(expected));
        assert!(issue.raw_value_field.is_none());
    }
}

#[test]
fn country_aliases_use_the_assigned_iso_codes_and_nfc_lookup() {
    let schema = vec![Field::new("source".into(), ArrowDataType::Utf8View, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        3,
        vec![Box::new(Utf8ViewArray::from_slice([
            Some(" A\u{30a}LAND ISLANDS "),
            Some(" Nordic test "),
            Some("ZZ"),
        ]))],
        None,
    );
    let inputs = BTreeMap::from([(VALUE.to_owned(), "source".to_owned())]);
    let params = Parameters::from_iter([
        ("output_code".into(), "alpha3".into()),
        (
            "aliases".into(),
            serde_json::json!([{"name": "Nordic TEST", "alpha2": "SE"}]),
        ),
    ]);
    let result = NativePlugins::default()
        .bind(crate::country::NORMALIZE_ID, &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected = Utf8ViewArray::from_slice([Some("ALA"), Some("SWE"), None]);
    assert_eq!(result.value.as_ref(), &expected as &dyn Array);
    assert_eq!(
        result.issues[0].mask,
        BooleanArray::from_slice([false, false, true])
    );
}

#[test]
fn projection_and_concat_bind_to_the_batch_schema() {
    let schema = vec![
        Field::new("left".into(), ArrowDataType::Utf8View, true),
        Field::new("right".into(), ArrowDataType::Utf8View, true),
    ];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        2,
        vec![
            Box::new(Utf8ViewArray::from_slice([Some("A"), None])),
            Box::new(Utf8ViewArray::from_slice([Some("B"), Some("C")])),
        ],
        None,
    );
    let registry = NativePlugins::default();
    let roles = BTreeMap::new();
    let params = Parameters::from_iter([("columns".into(), serde_json::json!(["right", "left"]))]);
    let select = registry
        .bind(crate::projection::SELECT_ID, &roles, &params, &schema)
        .unwrap();
    assert!(select.kind == PluginKind::Pipeline);
    let selected = select.apply(&batch).unwrap();
    let selected = selected
        .value
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(selected.fields(), &[schema[1].clone(), schema[0].clone()]);

    let params = Parameters::from_iter([("mapping".into(), serde_json::json!({"right": "new"}))]);
    let rename = registry
        .bind(
            crate::projection::RENAME_ID,
            &roles,
            &params,
            selected.fields(),
        )
        .unwrap();
    let renamed = rename.apply(selected).unwrap();
    let renamed = renamed
        .value
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(renamed.fields()[0].name.as_str(), "new");

    let params = Parameters::from_iter([
        ("columns".into(), serde_json::json!(["new", "left", "new"])),
        ("separator".into(), "/".into()),
    ]);
    let concat = registry
        .bind(
            crate::column_concat::CONCAT_ID,
            &roles,
            &params,
            renamed.fields(),
        )
        .unwrap();
    assert!(concat.kind == PluginKind::Expression);
    let result = concat.apply(renamed).unwrap();
    let expected = Utf8ViewArray::from_slice([Some("B/A/B"), None]);
    assert_eq!(result.value.as_ref(), &expected as &dyn Array);
    assert!(matches!(
        concat.apply(selected),
        Err(NativePluginError::ChangedSchema)
    ));
}

#[test]
fn calendar_conversion_distinguishes_invalid_and_unsupported_dates() {
    let schema = vec![Field::new("date".into(), ArrowDataType::Utf8View, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        4,
        vec![Box::new(Utf8ViewArray::from_slice([
            Some("1403-01-01"),
            Some("1403-02-32"),
            Some("1250-01-01"),
            None,
        ]))],
        None,
    );
    let inputs = BTreeMap::from([(VALUE.to_owned(), "date".to_owned())]);
    let params = Parameters::from_iter([
        ("source_calendar".into(), "persian".into()),
        ("target_calendar".into(), "gregorian".into()),
    ]);
    let registry = NativePlugins::default();
    let result = registry
        .bind(crate::calendar::CONVERT_ID, &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected = Utf8ViewArray::from_slice([Some("2024-03-20"), None, None, None]);
    assert_eq!(result.value.as_ref(), &expected as &dyn Array);
    assert_eq!(
        result.issues[0].mask,
        BooleanArray::from_slice([false, true, false, false])
    );
    assert_eq!(
        result.issues[1].mask,
        BooleanArray::from_slice([false, false, true, false])
    );

    let params = Parameters::from_iter([
        ("source_calendar".into(), "gregorian".into()),
        ("target_calendar".into(), "persian".into()),
    ]);
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        1,
        vec![Box::new(expected.sliced(0, 1))],
        None,
    );
    let result = registry
        .bind(crate::calendar::CONVERT_ID, &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected = Utf8ViewArray::from_slice_values(["1403-01-01"]);
    assert_eq!(result.value.as_ref(), &expected as &dyn Array);
}

#[test]
fn iban_spacing_modes_preserve_nulls_and_select_permitted_separators() {
    let schema = vec![Field::new("source".into(), ArrowDataType::Utf8View, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        3,
        vec![Box::new(Utf8ViewArray::from_slice([
            Some("xx 01\u{202f}ab"),
            Some("xx\t01ab"),
            None,
        ]))],
        None,
    );
    let inputs = BTreeMap::from([(VALUE.to_owned(), "source".to_owned())]);
    let registry = NativePlugins::default();
    for (params, normalized, first_invalid) in [
        (Parameters::new(), Some("XX01AB"), false),
        (
            Parameters::from_iter([("spaces".into(), "ascii".into())]),
            None,
            true,
        ),
    ] {
        let result = registry
            .bind(crate::iban::NORMALIZE_ID, &inputs, &params, &schema)
            .unwrap()
            .apply(&batch)
            .unwrap();
        let expected = Utf8ViewArray::from_slice([normalized, None, None]);
        assert_eq!(result.value.as_ref(), &expected as &dyn Array);
        assert_eq!(
            result.issues[0].mask,
            BooleanArray::from_slice([first_invalid, true, false])
        );
        assert_eq!(result.issues[0].raw_value_field, None);
    }
}

#[test]
fn money_binding_accepts_flat_configuration_and_rejects_unknown_fields() {
    let schema = vec![Field::new("source".into(), ArrowDataType::Utf8View, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        3,
        vec![Box::new(Utf8ViewArray::from_slice([
            Some("EUR 1.234,56"),
            Some("EUR1234,56"),
            None,
        ]))],
        None,
    );
    let inputs = BTreeMap::from([(VALUE.to_owned(), "source".to_owned())]);
    let mut params: Parameters = serde_json::from_value(serde_json::json!({
        "currency": "EUR",
        "placement": "prefix",
        "decimal_separator": ",",
        "grouping_separator": ".",
        "precision": 8,
        "scale": 2
    }))
    .unwrap();
    let registry = NativePlugins::default();
    let result = registry
        .bind(crate::money::MONEY_PARSE_ID, &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let values = result.value.as_any().downcast_ref::<StructArray>().unwrap();
    let amounts = values.values()[0]
        .as_any()
        .downcast_ref::<PrimitiveArray<i128>>()
        .unwrap();
    assert_eq!(
        amounts
            .iter()
            .map(|value| value.copied())
            .collect::<Vec<_>>(),
        [Some(123_456), None, None]
    );
    assert_eq!(
        result.issues[0].mask,
        BooleanArray::from_slice([false, true, false])
    );
    params.insert("currency_typo".into(), "EUR".into());
    assert!(matches!(
        registry.bind(crate::money::MONEY_PARSE_ID, &inputs, &params, &schema),
        Err(NativePluginError::InvalidParameters)
    ));
}

#[test]
fn sku_lookup_keeps_keys_distinct_and_reports_only_present_unknown_keys() {
    let schema = vec![
        Field::new("supplier_id".into(), ArrowDataType::Utf8View, true),
        Field::new("sku_id".into(), ArrowDataType::Utf8View, true),
    ];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        4,
        vec![
            Box::new(Utf8ViewArray::from_slice([
                Some("a:"),
                Some("a"),
                Some("a"),
                None,
            ])),
            Box::new(Utf8ViewArray::from_slice_values(["x", ":x", "x", "x"])),
        ],
        None,
    );
    let inputs = BTreeMap::from([
        ("supplier".to_owned(), "supplier_id".to_owned()),
        ("sku".to_owned(), "sku_id".to_owned()),
    ]);
    let params: Parameters = serde_json::from_value(serde_json::json!({
        "catalog_version": "test-v1",
        "entries": [
            {"supplier": "a:", "sku": "x", "product": "first"},
            {"supplier": "a", "sku": ":x", "product": "second"},
        ]
    }))
    .unwrap();
    let result = NativePlugins::default()
        .bind(crate::sku::SKU_LOOKUP_ID, &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected = Utf8ViewArray::from_slice([Some("first"), Some("second"), None, None]);
    assert_eq!(result.value.as_ref(), &expected as &dyn Array);
    assert_eq!(
        result.issues[0].mask,
        BooleanArray::from_slice([false, false, true, false])
    );
    assert_eq!(result.issues[0].field.as_deref(), Some("sku_id"));
    assert_eq!(result.issues[0].raw_value_field, None);
}

#[test]
fn configured_plugin_checks_parameters_then_evaluates_bound_input() {
    let schema = vec![Field::new("source".into(), ArrowDataType::Utf8View, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        3,
        vec![Box::new(Utf8ViewArray::from_slice([
            Some("29.02.2024"),
            Some("29.02.2023"),
            None,
        ]))],
        None,
    );
    let inputs = BTreeMap::from([(VALUE.to_owned(), "source".to_owned())]);
    let registry = NativePlugins::default();
    let params = Parameters::from_iter([("format".into(), "%d.%m.%Y".into())]);
    let result = registry
        .bind(date_text::DATE_PARSE_ID, &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected = PrimitiveArray::from([Some(19_782_i32), None, None]).to(ArrowDataType::Date32);
    assert_eq!(result.value.as_ref(), &expected as &dyn Array);
    assert_eq!(
        result.issues[0].mask,
        BooleanArray::from_slice([false, true, false])
    );
    assert_eq!(result.issues[0].raw_value_field.as_deref(), Some("source"));
    let unknown = Parameters::from_iter([("pattern".into(), "%d.%m.%Y".into())]);
    assert!(matches!(
        registry.bind(date_text::DATE_PARSE_ID, &inputs, &unknown, &schema),
        Err(NativePluginError::InvalidParameterPath(path))
            if path == [crate::config::ConfigLocation::Key("pattern".to_owned())]
    ));
}

#[test]
fn native_registry_binds_portable_kernels_and_preserves_diagnostics() {
    let original = Utf8ViewArray::from_slice([Some("96385074"), Some("96385075"), Some("x"), None]);
    let field = Field::new("source".into(), ArrowDataType::Utf8View, true);
    let batch = StructArray::new(
        ArrowDataType::Struct(vec![field.clone()]),
        4,
        vec![Box::new(original)],
        None,
    );
    let registry = NativePlugins::default();
    let inputs = BTreeMap::from([(VALUE.to_owned(), "source".to_owned())]);
    let result = registry
        .bind(
            gtin::NORMALIZE_ID,
            &inputs,
            &Default::default(),
            batch.fields(),
        )
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected =
        Utf8ViewArray::from_slice([Some("00000096385074"), Some("00000096385075"), None, None]);
    assert_eq!(result.value.as_ref(), &expected as &dyn Array);
    assert_eq!(
        result.issues[0].mask,
        BooleanArray::from_slice([false, false, true, false])
    );
    assert_eq!(
        result.issues[1].mask,
        BooleanArray::from_slice([false, true, false, false])
    );
    assert_eq!(result.issues[0].field.as_deref(), Some("source"));
    assert!(matches!(
        registry.bind(
            reference::INCREMENT_ID,
            &inputs,
            &Default::default(),
            batch.fields()
        ),
        Err(NativePluginError::UnexpectedDtype(_))
    ));
}

#[test]
fn native_contacts_match_offline_normalization_and_skip_nulls() {
    let registry = NativePlugins::default();
    let field = Field::new("value".into(), ArrowDataType::Utf8View, true);
    let inputs = BTreeMap::from([(VALUE.to_owned(), field.name.to_string())]);
    for (id, source, expected) in [
        (
            contact::PHONE_ID,
            [Some("0049 (30) 123456"), Some("+49 (0) 30 123"), None],
            [Some("+4930123456"), None, None],
        ),
        (
            contact::EMAIL_ID,
            [
                Some(" Ada+Demo@Example.COM "),
                Some("a..b@example.net"),
                None,
            ],
            [Some("Ada+Demo@example.com"), None, None],
        ),
    ] {
        let batch = StructArray::new(
            ArrowDataType::Struct(vec![field.clone()]),
            3,
            vec![Box::new(Utf8ViewArray::from_slice(source))],
            None,
        );
        let result = registry
            .bind(id, &inputs, &Default::default(), batch.fields())
            .unwrap()
            .apply(&batch)
            .unwrap();
        assert_eq!(
            result.value.as_ref(),
            &Utf8ViewArray::from_slice(expected) as &dyn Array
        );
        assert_eq!(
            result.issues[0].mask,
            BooleanArray::from_slice([false, true, false])
        );
    }
}

#[cfg(unix)]
#[test]
fn ubl_profiles_validate_normative_schema_and_extract_exact_lines() {
    use polars_arrow::array::ListArray;

    let order = r#"<?xml version="1.0" encoding="UTF-8"?>
<Order xmlns="urn:oasis:names:specification:ubl:schema:xsd:Order-2"
       xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2"
       xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2">
  <cbc:UBLVersionID>2.1</cbc:UBLVersionID>
  <cbc:ID>00042</cbc:ID><cbc:IssueDate>2024-02-29</cbc:IssueDate>
  <cac:BuyerCustomerParty/><cac:SellerSupplierParty/>
  <cac:OrderLine><cac:LineItem>
    <cbc:ID>001</cbc:ID><cbc:Quantity unitCode="C62">2.125</cbc:Quantity>
    <cac:Item><cbc:Name>Größe 42</cbc:Name><cac:SellersItemIdentification>
      <cbc:ID>SKU-01</cbc:ID></cac:SellersItemIdentification></cac:Item>
  </cac:LineItem></cac:OrderLine>
</Order>"#;
    let invalid = order.replace("<cac:BuyerCustomerParty/>", "");
    let forbidden = order.replace("<Order", "<!DOCTYPE Order>\n<Order");
    let schema = vec![Field::new("source".into(), ArrowDataType::Utf8View, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        4,
        vec![Box::new(Utf8ViewArray::from_slice([
            Some(order),
            Some(&invalid),
            Some(&forbidden),
            None,
        ]))],
        None,
    );
    let registry = NativePlugins::default();
    let inputs = BTreeMap::from([("document".to_owned(), "source".to_owned())]);
    let params = Parameters::from_iter([("profile".into(), "ubl_order_2_1".into())]);
    let validated = registry
        .bind("industry.xml.validate", &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected = Utf8ViewArray::from_slice([Some(order), None, None, None]);
    assert_eq!(validated.value.as_ref(), &expected as &dyn Array);
    assert_eq!(
        validated.issues[0].mask,
        BooleanArray::from_slice([false, false, true, false])
    );
    assert_eq!(
        validated.issues[2].mask,
        BooleanArray::from_slice([false, true, false, false])
    );
    let extracted = registry
        .bind("industry.xml.extract", &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let order = extracted
        .value
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let expected = Utf8ViewArray::from_slice([Some("00042"), None, None, None]);
    assert_eq!(order.values()[0].as_ref(), &expected as &dyn Array);
    let lines = order.values()[2]
        .as_any()
        .downcast_ref::<ListArray<i64>>()
        .unwrap();
    let lines = lines
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let expected = PrimitiveArray::from_vec(vec![2125_i128]).to(ArrowDataType::Decimal(18, 3));
    assert_eq!(lines.values()[2].as_ref(), &expected as &dyn Array);
}

#[test]
fn cast_rejects_loss_and_handles_float32_rounding_at_target_width() {
    let registry = NativePlugins::default();
    let inputs = BTreeMap::from([(VALUE.to_owned(), "source".to_owned())]);
    let schema = vec![Field::new("source".into(), ArrowDataType::Float64, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        5,
        vec![Box::new(PrimitiveArray::from([
            Some(127.0),
            Some(128.0),
            Some(-0.0),
            Some(1.5),
            None,
        ]))],
        None,
    );
    let params = Parameters::from_iter([("dtype".into(), "Int8".into())]);
    let result = registry
        .bind("core.cast", &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    assert_eq!(
        result.value.as_ref(),
        &PrimitiveArray::from([Some(127_i8), None, None, None, None]) as &dyn Array
    );
    assert_eq!(
        result.issues[0].mask,
        BooleanArray::from_slice([false, true, true, true, false])
    );
    assert_eq!(
        result.issues[0].message,
        "Non-null value cannot be cast to Int8 without loss"
    );

    let schema = vec![Field::new("source".into(), ArrowDataType::Utf8View, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        5,
        vec![Box::new(Utf8ViewArray::from_slice_values([
            "1.5",
            "1.000000059604644775390625",
            "1.000000059604644775390626",
            "-0.0",
            "1e-46",
        ]))],
        None,
    );
    let mut params = Parameters::from_iter([("dtype".into(), "Float32".into())]);
    let exact = registry
        .bind("core.cast", &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected = PrimitiveArray::from([Some(1.5_f32), None, None, Some(-0.0), None]);
    assert_eq!(exact.value.as_ref(), &expected as &dyn Array);
    params.insert("float_rounding".into(), "nearest".into());
    let nearest = registry
        .bind("core.cast", &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected = PrimitiveArray::from([
        Some(1.5_f32),
        Some(1.0),
        Some(1.0 + f32::EPSILON),
        Some(-0.0),
        None,
    ]);
    assert_eq!(nearest.value.as_ref(), &expected as &dyn Array);
}

#[test]
fn edifact_transforms_and_revalidates_qualified_fields_with_original_layout() {
    // The pinned normative archive is host-provisioned, as in the Python tests.
    let Some(path) = std::env::var_os("DATAMORPH_EDIFACT_TEST_D96A") else {
        return;
    };
    let directory =
        crate::edifact_native::EdifactDirectory::from_d96a(std::fs::File::open(path).unwrap())
            .unwrap();
    let mut registry = NativePlugins::default();
    let wire = concat!(
        "UNB+UNOC:3+SUPPLIER+BUYER+261213:1200+I1'\r\n",
        "UNH+42+ORDERS:D:96A:UN'BGM+220+PO-42+9'DTM+137:20261213:102'",
        "LIN+1++GASKET-EPDM:SA'QTY+21:2:PCE'UNS+S'CNT+2:1'UNT+8+42'UNZ+1+I1'",
    );
    let invalid = wire.replace("CNT+2:1", "CNT+2:9");
    let schema = vec![Field::new("source".into(), ArrowDataType::Utf8View, true)];
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        3,
        vec![Box::new(Utf8ViewArray::from_slice([
            Some(wire),
            Some(&invalid),
            None,
        ]))],
        None,
    );
    let inputs = BTreeMap::from([("message".to_owned(), "source".to_owned())]);
    let selector =
        serde_json::json!({"segment":"LIN","element":3,"qualifier":"SA","qualifier_component":2});
    let params = Parameters::from_iter([(
        "replacements".into(),
        serde_json::json!([{"field":selector,"value":"SEAL+EPDM"}]),
    )]);
    assert!(matches!(
        registry.bind("industry.edifact.transform", &inputs, &params, &schema),
        Err(NativePluginError::UnknownPlugin)
    ));
    use crate::edifact_native::{CodeListAsset, EdifactProfile};
    use sha2::{Digest, Sha256};

    let codes = br#"{"id":"parts","version":"v1","codes":["GASKET-EPDM","SEAL+EPDM"]}"#;
    let profile = serde_json::to_vec(&serde_json::json!({
        "id":"orders","version":"v1","directory":"96A","message":"ORDERS",
        "sender":"SUPPLIER","receiver":"BUYER","source":"test",
        "rules":[{"kind":"codes","field":selector,"code_list":{"id":"parts","version":"v1"}}]
    }))
    .unwrap();
    assert!(
        EdifactProfile::from_json(
            &profile,
            &[CodeListAsset {
                document: codes,
                sha256: &[0; 32],
            }]
        )
        .is_err()
    );
    let digest: [u8; 32] = Sha256::digest(codes).into();
    let profile = EdifactProfile::from_json(
        &profile,
        &[CodeListAsset {
            document: codes,
            sha256: &digest,
        }],
    )
    .unwrap();
    registry.enable_edifact(directory, Some(profile)).unwrap();
    let mapped = registry
        .bind("industry.edifact.transform", &inputs, &params, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    let expected =
        Utf8ViewArray::from_slice([Some(wire.replace("GASKET-EPDM", "SEAL?+EPDM")), None, None]);
    assert_eq!(mapped.value.as_ref(), &expected as &dyn Array);
    let issues: Vec<_> = mapped
        .issues
        .iter()
        .filter(|issue| issue.mask.values().set_bits() > 0)
        .collect();
    assert_eq!(issues.len(), 1);
    assert_eq!(issues[0].code, "EDI_DIRECTORY_TOTAL_MISMATCH");
    assert_eq!(
        issues[0].mask,
        BooleanArray::from_slice([false, true, false])
    );
    assert!(issues[0].raw_value_field.is_none());

    let failing = Parameters::from_iter([(
        "replacements".into(),
        serde_json::json!([{"field":selector,"value":"UNKNOWN"}]),
    )]);
    let rejected = registry
        .bind("industry.edifact.transform", &inputs, &failing, &schema)
        .unwrap()
        .apply(&batch)
        .unwrap();
    assert_eq!(rejected.value.null_count(), 3);
    let code = rejected
        .issues
        .iter()
        .find(|issue| issue.code == "EDI_DIRECTORY_CODE_UNKNOWN")
        .unwrap();
    assert_eq!(code.mask, BooleanArray::from_slice([true, false, false]));

    let mapped = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        3,
        vec![mapped.value],
        None,
    );
    let params = Parameters::from_iter([("field".into(), selector)]);
    let extracted = registry
        .bind("industry.edifact.extract", &inputs, &params, &schema)
        .unwrap()
        .apply(&mapped)
        .unwrap();
    let list = extracted
        .value
        .as_any()
        .downcast_ref::<polars_arrow::array::ListArray<i64>>()
        .unwrap();
    assert_eq!(
        list.validity().unwrap().iter().collect::<Vec<_>>(),
        [true, false, false]
    );
    let expected = Utf8ViewArray::from_slice_values(["SEAL+EPDM"]);
    assert_eq!(list.value(0).as_ref(), &expected as &dyn Array);
}

#[test]
fn cast_applies_to_nested_values_and_rejects_decimal_scale_loss() {
    use polars_arrow::array::{FixedSizeListArray, ListArray};
    use polars_arrow::offset::OffsetsBuffer;

    let registry = NativePlugins::default();
    let inputs = BTreeMap::from([(VALUE.to_owned(), "source".to_owned())]);
    let list_type = ArrowDataType::LargeList(Box::new(Field::new(
        "item".into(),
        ArrowDataType::Int64,
        true,
    )));
    let schema = vec![Field::new("source".into(), list_type.clone(), true)];
    let offsets = OffsetsBuffer::try_from(vec![0_i64, 2, 3, 5, 5]).unwrap();
    let list = ListArray::<i64>::new(
        list_type,
        offsets,
        Box::new(PrimitiveArray::from([
            Some(1_i64),
            None,
            Some(1),
            Some(1),
            Some(200),
        ])),
        Some([true, true, true, false].into_iter().collect()),
    );
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        4,
        vec![Box::new(list)],
        None,
    );
    let params = Parameters::from_iter([("dtype".into(), "Array(Int8,2)".into())]);
    let (result, issues) = registry
        .bind("core.cast", &inputs, &params, &schema)
        .unwrap()
        .apply_step(&batch, Some("result"))
        .unwrap();
    let cast = result.values()[1]
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .unwrap();
    assert_eq!(
        cast.value(0).as_ref(),
        &PrimitiveArray::from([Some(1_i8), None]) as &dyn Array
    );
    assert_eq!(
        issues[0].mask,
        BooleanArray::from_slice([false, true, true, false])
    );

    let dtype = ArrowDataType::Decimal(9, 3);
    let schema = vec![Field::new("source".into(), dtype.clone(), true)];
    let values = PrimitiveArray::from([
        Some(12_340_i128),
        Some(-12_345),
        Some(99_990),
        Some(100_000),
        None,
    ])
    .to(dtype);
    let batch = StructArray::new(
        ArrowDataType::Struct(schema.clone()),
        5,
        vec![Box::new(values)],
        None,
    );
    let params = Parameters::from_iter([("dtype".into(), "Decimal(4,2)".into())]);
    let (result, issues) = registry
        .bind("core.cast", &inputs, &params, &schema)
        .unwrap()
        .apply_step(&batch, Some("source"))
        .unwrap();
    let expected = PrimitiveArray::from([Some(1234_i128), None, Some(9999), None, None])
        .to(ArrowDataType::Decimal(4, 2));
    assert_eq!(result.values()[0].as_ref(), &expected as &dyn Array);
    assert_eq!(
        issues[0].mask,
        BooleanArray::from_slice([false, true, false, true, false])
    );
}
