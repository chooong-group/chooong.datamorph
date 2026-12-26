"""P1 plugin contracts through the public pipeline API."""

import hmac
from pathlib import Path
from secrets import token_bytes

import polars as pl
import pytest

from chooong.datamorph import Pipeline, PipelineAbort, PipelineConfig, ResourceLimitError
from chooong.datamorph.plugins import PluginRegistry, StepValidationError

IBAN_FORMATS: dict[str, object] = {
    "registry_version": "SWIFT 103, 2026-09 (test subset)",
    "formats": [
        {"country": "DE", "bban": "18!n"},
        {"country": "GB", "bban": "4!a14!n"},
        {"country": "FR", "bban": "10!n11!c2!n"},
    ],
}


def make_config(
    path: Path,
    steps: list[dict[str, object]],
    *,
    reject: bool = True,
    batch: bool = False,
    batch_size: int = 1024,
) -> PipelineConfig:
    errors: dict[str, object] = {"action": "abort"}
    if reject:
        errors = {
            "action": "reject_row",
            "include_raw_value": True,
            "sink": {"format": "parquet", "path": path / "issues.parquet", "overwrite": True},
        }
    return PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "max_rows": 100, "path": path / "source.parquet"},
            "steps": steps,
            "sink": {"format": "parquet", "path": path / "result.parquet", "overwrite": True},
            "error_handling": errors,
            "execution": {"allow_python_batch": batch, "python_batch_size": batch_size},
        }
    )


def make_step(
    plugin: str,
    params: dict[str, object] | None = None,
    *,
    inputs: dict[str, str] | None = None,
    output: str = "value",
    id: str | None = None,
) -> dict[str, object]:
    return {
        "id": id or plugin,
        "plugin": plugin,
        "inputs": inputs if inputs is not None else {"value": "value"},
        "output": output,
        "params": params or {},
    }


@pytest.fixture
def domains() -> PluginRegistry:
    return PluginRegistry.with_core()


@pytest.mark.parametrize(
    ("operation", "expected"),
    [
        ("add", 10.0),
        ("subtract", 6.0),
        ("multiply", 16.0),
        ("divide", 4.0),
        ("modulo", 0.0),
        ("power", 64.0),
    ],
)
def test_math_operations(tmp_path: Path, operation: str, expected: float) -> None:
    pl.DataFrame({"a": [8.0, None], "b": [2.0, 0.0]}).write_parquet(tmp_path / "source.parquet")
    step = make_step("math.calculate", {"operation": operation}, inputs={"left": "a", "right": "b"})
    report = Pipeline(make_config(tmp_path, [step])).compile().run()
    assert report.error_count == 0
    assert pl.read_parquet(report.output_file)["value"].to_list() == [expected, None]


def test_math_reports_disjoint_failures(tmp_path: Path) -> None:
    pl.DataFrame(
        {"a": [float("nan"), 1.0, 1e308, None], "b": [0.0, -0.0, 1e-308, 0.0]}
    ).write_parquet(tmp_path / "source.parquet")
    step = make_step("math.calculate", {"operation": "divide"}, inputs={"left": "a", "right": "b"})
    report = Pipeline(make_config(tmp_path, [step])).compile().run()
    assert report.error_counts_by_code == {
        "MATH_NON_FINITE_INPUT": 1,
        "MATH_ZERO_DIVISOR": 1,
        "MATH_NON_FINITE_RESULT": 1,
    }
    assert pl.read_parquet(report.output_file)["value"].to_list() == [None]


@pytest.mark.parametrize(
    ("source", "target", "number", "expected"),
    [
        ("mm", "m", 1_000.0, 1.0),
        ("cm", "m", 100.0, 1.0),
        ("km", "m", 1.0, 1_000.0),
        ("in", "cm", 1.0, 2.54),
        ("ft", "m", 1.0, 0.3048),
        ("yd", "m", 1.0, 0.9144),
        ("mg", "kg", 1_000_000.0, 1.0),
        ("g", "kg", 1_000.0, 1.0),
        ("t", "kg", 1.0, 1_000.0),
        ("oz", "g", 1.0, 28.349523125),
        ("lb", "kg", 1.0, 0.45359237),
        ("mL", "L", 1_000.0, 1.0),
        ("m3", "L", 1.0, 1_000.0),
        ("degF", "degC", 32.0, 0.0),
        ("degC", "degF", 100.0, 212.0),
        ("K", "degF", 273.15, 32.0),
        ("mi", "km", 1.0, 1.609344),
        ("gal_us", "L", 1.0, 3.785411784),
        ("K", "K", 0.0, 0.0),
    ],
)
def test_units(tmp_path: Path, source: str, target: str, number: float, expected: float) -> None:
    pl.DataFrame({"value": [number, None, float("inf")]}).write_parquet(tmp_path / "source.parquet")
    config = make_config(
        tmp_path, [make_step("units.convert", {"from_unit": source, "to_unit": target})]
    )
    report = Pipeline(config).compile().run()
    assert report.error_counts_by_code == {"UNIT_NON_FINITE": 1}
    values = pl.read_parquet(report.output_file)["value"].to_list()
    assert values == [pytest.approx(expected), None]


def test_native_units_preserves_non_finite_diagnostics(tmp_path: Path) -> None:
    pl.DataFrame({"value": [1.0, float("inf"), float("-inf"), float("nan")]}).write_parquet(
        tmp_path / "source.parquet"
    )
    step = make_step("units.convert", {"from_unit": "km", "to_unit": "m"})
    pipeline = Pipeline(make_config(tmp_path, [step]))
    expected = pipeline.compile().run()
    assert expected.error_file is not None
    expected_issues = pl.read_parquet(expected.error_file)
    native = pipeline.compile_native().run()
    assert native.error_file is not None
    assert native.error_counts_by_code == {"UNIT_NON_FINITE": 3}
    assert pl.read_parquet(native.error_file).equals(expected_issues)
    assert pl.read_parquet(native.output_file)["value"].to_list() == [1000.0]


@pytest.mark.parametrize("native", [False, True])
def test_units_reject_cross_dimension_parameters_at_compile(tmp_path: Path, native: bool) -> None:
    pl.DataFrame({"value": [1.0]}).write_parquet(tmp_path / "source.parquet")
    pipeline = Pipeline(
        make_config(tmp_path, [make_step("units.convert", {"from_unit": "m", "to_unit": "kg"})])
    )
    with pytest.raises(StepValidationError, match="same dimension"):
        pipeline.compile_native() if native else pipeline.compile()


def test_country_names_codes_and_aliases(tmp_path: Path) -> None:
    pl.DataFrame(
        {"value": [" DEU ", "276", "Germany", "Deutschland", "a\u030aland Islands", "DＥ", None]}
    ).write_parquet(tmp_path / "source.parquet")
    step = make_step(
        "country.normalize",
        {"output_code": "numeric", "aliases": [{"name": "Deutschland", "alpha2": "DE"}]},
    )
    report = Pipeline(make_config(tmp_path, [step])).compile().run()
    assert report.error_counts_by_code == {"COUNTRY_UNKNOWN": 1}
    assert pl.read_parquet(report.output_file)["value"].to_list() == ["276"] * 4 + ["248", None]
    conflicting = make_step("country.normalize", {"aliases": [{"name": "deu", "alpha2": "FR"}]})
    with pytest.raises(StepValidationError, match="unique nonempty names"):
        Pipeline(make_config(tmp_path, [conflicting])).compile()


@pytest.mark.parametrize(
    ("plugin", "values", "expected", "code"),
    [
        (
            "contact.phone.normalize",
            ["0049 (30) 123456", "+1\u202f202-555-0101", "+49 (0) 30 123", "+1 ２０２", None],
            ["+4930123456", "+12025550101", None],
            "PHONE_FORMAT_INVALID",
        ),
        (
            "contact.email.normalize",
            [" Ada+Demo@Example.COM ", "a..b@example.net", "x@example.org\n", None],
            ["Ada+Demo@example.com", None],
            "EMAIL_FORMAT_INVALID",
        ),
    ],
)
def test_contact_syntax_and_redacted_diagnostics(
    tmp_path: Path, plugin: str, values: list[str | None], expected: list[str | None], code: str
) -> None:
    pl.DataFrame({"value": values}).write_parquet(tmp_path / "source.parquet")
    report = Pipeline(make_config(tmp_path, [make_step(plugin)])).compile().run()
    assert report.error_counts_by_code == {code: 2}
    assert pl.read_parquet(report.output_file)["value"].to_list() == expected
    assert report.error_file is not None
    assert pl.read_parquet(report.error_file).select("field", "raw_value").rows() == [
        ("value", None),
        ("value", None),
    ]


def remove(keep: str) -> dict[str, object]:
    return {
        "id": "remove",
        "plugin": "records.deduplicate",
        "params": {"columns": ["key"], "keep": keep},
    }


@pytest.mark.parametrize(("keep", "indices"), [("first", [0, 1, 3]), ("last", [1, 2, 4])])
def test_mark_and_deduplicate_across_row_groups(
    tmp_path: Path, keep: str, indices: list[int]
) -> None:
    pl.DataFrame(
        {"key": ["dupe", "unique", "dupe", None, None], "row": list(range(5))}
    ).write_parquet(tmp_path / "source.parquet", row_group_size=1)
    mark: dict[str, object] = {
        "id": "mark",
        "plugin": "dedup.mark",
        "params": {"columns": ["key"], "output": "__datamorph_issue_0"},
    }
    plan = Pipeline(make_config(tmp_path, [mark, remove(keep)])).compile()
    assert "global duplicate processing" in plan.explain()
    report = plan.run()
    assert (report.input_rows, report.output_rows, report.duplicate_rows_removed) == (5, 3, 2)
    assert report.rejected_rows == report.error_count == 0
    assert pl.read_parquet(report.output_file).select("row", "__datamorph_issue_0").rows() == [
        (index, index != 1) for index in indices
    ]


def test_deduplicate_observes_error_checkpoints_and_source_indices(tmp_path: Path) -> None:
    pl.DataFrame(
        {"key": ["same", "other", "same", "third", "other"], "value": [None, "x", "y", "z", "z"]}
    ).write_parquet(tmp_path / "source.parquet")
    required = make_step("core.validate.required")
    check = make_step("core.validate.regex", {"pattern": "[xy]"})
    report = Pipeline(make_config(tmp_path, [required, remove("last"), check])).compile().run()
    assert (
        report.input_rows,
        report.output_rows,
        report.rejected_rows,
        report.duplicate_rows_removed,
    ) == (5, 1, 3, 1)
    assert report.error_file is not None
    assert sorted(pl.read_parquet(report.error_file)["record_index"].to_list()) == [0, 3, 4]
    assert pl.read_parquet(report.output_file)["value"].to_list() == ["y"]

    original = report.output_file.read_bytes()
    with pytest.raises(PipelineAbort) as error:
        Pipeline(make_config(tmp_path, [required, remove("last")], reject=False)).compile().run()
    assert error.value.step_id == "core.validate.required"
    assert report.output_file.read_bytes() == original


def test_deduplicate_empty_and_invalid_columns(tmp_path: Path) -> None:
    source = pl.DataFrame(schema={"key": pl.String, "value": pl.String})
    source.write_parquet(tmp_path / "source.parquet")
    report = Pipeline(make_config(tmp_path, [remove("first")], reject=False)).compile().run()
    assert (report.input_rows, report.output_rows, report.duplicate_rows_removed) == (0, 0, 0)
    assert pl.read_parquet(report.output_file).schema == source.schema
    source.select("value").write_parquet(tmp_path / "source.parquet")
    with pytest.raises(StepValidationError, match="missing duplicate key columns"):
        Pipeline(make_config(tmp_path, [remove("first")])).compile()


def test_native_deduplicate_checks_parquet_row_budget_at_compile(tmp_path: Path) -> None:
    pl.DataFrame({"key": list(range(101))}).write_parquet(tmp_path / "source.parquet")
    pipeline = Pipeline(make_config(tmp_path, [remove("first")]))
    with pytest.raises(ResourceLimitError, match="budget of 100"):
        pipeline.compile_native()
    assert not (tmp_path / "result.parquet").exists()


def test_privacy_transformations(tmp_path: Path) -> None:
    pl.DataFrame({"value": ["A\n📞Z", "AB", None, "A\n📞Z", ""]}).write_parquet(
        tmp_path / "source.parquet"
    )
    key = token_bytes(32)
    registry = PluginRegistry.with_core(pseudonymization_key=key)
    mask = make_step("privacy.mask", {"keep_last": 2}, output="masked")
    anonymize = make_step("privacy.anonymize", output="suppressed")
    pseudonym = make_step("privacy.pseudonymize", {"scope": "orders"})
    other = make_step("privacy.pseudonymize", {"scope": "support"}, output="other", id="other")
    with pytest.raises(StepValidationError, match="unknown plugin"):
        Pipeline(make_config(tmp_path, [pseudonym], batch=True)).compile()
    with pytest.raises(StepValidationError, match="allow_python_batch"):
        Pipeline(make_config(tmp_path, [pseudonym]), registry).compile()
    expected = hmac.new(
        key, b"chooong.datamorph/privacy.pseudonymize/v1\0orders\0" + "A\n📞Z".encode(), "sha256"
    ).hexdigest()
    results = []
    for size, native in ((1, False), (64, False), (1, True)):
        config = make_config(
            tmp_path, [mask, anonymize, other, pseudonym], batch=True, batch_size=size
        )
        pipeline = Pipeline(config, registry)
        plan = pipeline.compile_native() if native else pipeline.compile()
        result = pl.read_parquet(plan.run().output_file)
        assert result["masked"].to_list() == ["**📞Z", "**", None, "**📞Z", ""]
        assert result["suppressed"].to_list() == [None] * 5
        assert result["value"][0] == result["value"][3] == expected
        assert result["value"][0] != result["other"][0]
        assert result["value"][2] is None
        results.append(result)
    assert all(results[0].equals(result) for result in results[1:])


def test_iban_pipeline_checks_snapshot_and_redacts_values(
    tmp_path: Path, domains: PluginRegistry
) -> None:
    pl.DataFrame(
        {
            "value": [
                "de89 3704\u00a00044 0532 0130 00",
                "GB82WEST12345698765432",
                "FR1420041010050500013M02606",
                "GB83WEST12345698765432",
                "GB821EST12345698765432",
                "ZZ0012345",
                "DE89ß",
                "",
                None,
            ]
        }
    ).write_parquet(tmp_path / "source.parquet")
    normalize = make_step("banking.iban.normalize")
    validate = make_step("banking.iban.validate", IBAN_FORMATS)
    report = Pipeline(make_config(tmp_path, [normalize, validate]), domains).compile().run()
    assert report.error_counts_by_code == {
        "IBAN_CHECKSUM_INVALID": 1,
        "IBAN_FORMAT_INVALID": 3,
        "IBAN_COUNTRY_UNSUPPORTED": 1,
    }
    assert pl.read_parquet(report.output_file)["value"].to_list() == [
        "DE89370400440532013000",
        "GB82WEST12345698765432",
        "FR1420041010050500013M02606",
        None,
    ]
    assert report.error_file is not None
    events = pl.read_parquet(report.error_file).sort("record_index")
    assert events["record_index"].to_list() == [3, 4, 5, 6, 7]
    assert events["field"].to_list() == ["value"] * 5
    assert events["raw_value"].to_list() == [None] * 5

    original = report.output_file.read_bytes()
    with pytest.raises(PipelineAbort) as error:
        Pipeline(
            make_config(tmp_path, [normalize, validate], reject=False), domains
        ).compile().run()
    assert "DE89" not in str(error.value)
    assert report.output_file.read_bytes() == original


def test_bic_iso_structure_and_country(tmp_path: Path, domains: PluginRegistry) -> None:
    pl.DataFrame(
        {"value": ["A1BCDE00", "ABCDGB00XXX", "ABCDZZ00", "abcdDE00", "ABCDDE00XX", None]}
    ).write_parquet(tmp_path / "source.parquet")
    report = (
        Pipeline(make_config(tmp_path, [make_step("banking.bic.validate")]), domains)
        .compile()
        .run()
    )
    assert report.error_counts_by_code == {"BIC_FORMAT_INVALID": 2, "BIC_COUNTRY_UNSUPPORTED": 1}
    assert pl.read_parquet(report.output_file)["value"].to_list() == [
        "A1BCDE00",
        "ABCDGB00XXX",
        None,
    ]
    assert report.error_file is not None
    assert pl.read_parquet(report.error_file)["raw_value"].to_list() == [None] * 3


def test_iban_snapshot_changes_membership_and_rejects_bad_profiles(
    tmp_path: Path, domains: PluginRegistry
) -> None:
    pl.DataFrame({"value": ["GB82WEST12345698765432"]}).write_parquet(tmp_path / "source.parquet")
    plugin = "banking.iban.validate"
    first = make_config(tmp_path, [make_step(plugin, IBAN_FORMATS)])
    assert Pipeline(first, domains).compile().run().output_rows == 1
    german = {"country": "DE", "bban": "18!n"}
    params: dict[str, object] = {"registry_version": "DE subset", "formats": [german]}
    second = make_config(tmp_path, [make_step(plugin, params)])
    report = Pipeline(second, domains).compile().run()
    assert report.error_counts_by_code == {"IBAN_COUNTRY_UNSUPPORTED": 1}
    for formats in ([german, german], [{"country": "GB", "bban": "31!n"}]):
        invalid = make_config(tmp_path, [make_step(plugin, {**params, "formats": formats})])
        with pytest.raises(StepValidationError, match="params"):
            Pipeline(invalid, domains).compile()


def test_gtin_all_widths_and_idempotence(tmp_path: Path, domains: PluginRegistry) -> None:
    valid = ["96385074", "036000291452", "6291041500213", "10012345000017"]
    invalid = [item[:-1] + str((int(item[-1]) + 1) % 10) for item in valid]
    pl.DataFrame({"value": [*valid, *invalid, "６291041500213", None]}).write_parquet(
        tmp_path / "source.parquet"
    )
    validate = make_step("commerce.gtin.validate", output="original")
    normalize = make_step("commerce.gtin.normalize")
    replay = make_step("commerce.gtin.normalize", output="again", id="replay")
    report = Pipeline(make_config(tmp_path, [validate, normalize, replay]), domains).compile().run()
    assert report.error_counts_by_code == {"GTIN_FORMAT_INVALID": 1, "GTIN_CHECKSUM_INVALID": 4}
    output = pl.read_parquet(report.output_file)
    assert output["original"].to_list() == [*valid, None]
    assert output["value"].to_list() == [*(item.zfill(14) for item in valid), None]
    assert output["again"].equals(output["value"])
    direct_report = Pipeline(make_config(tmp_path, [normalize]), domains).compile().run()
    assert direct_report.error_counts_by_code == report.error_counts_by_code


def test_supplier_sku_lookup_uses_exact_compound_key(
    tmp_path: Path, domains: PluginRegistry
) -> None:
    pl.DataFrame(
        {"supplier": ["a", "a:", "a", "é", "a"], "sku": [":x", "x", "x", "x", None]}
    ).write_parquet(tmp_path / "source.parquet")
    entries = [
        {"supplier": "a", "sku": ":x", "product": "one"},
        {"supplier": "a:", "sku": "x", "product": "two"},
        {"supplier": "é", "sku": "x", "product": "three"},
    ]
    roles = {"supplier": "supplier", "sku": "sku"}
    params: dict[str, object] = {"catalog_version": "2026-12", "entries": entries}
    step = make_step("commerce.sku.lookup", params, inputs=roles)
    report = Pipeline(make_config(tmp_path, [step]), domains).compile().run()
    assert report.error_counts_by_code == {"SKU_UNKNOWN": 1}
    assert pl.read_parquet(report.output_file)["value"].to_list() == ["one", "two", "three", None]
    conflicting = {**params, "entries": [*entries, entries[0]]}
    step = make_step("commerce.sku.lookup", conflicting, inputs=roles)
    with pytest.raises(StepValidationError, match="duplicate keys"):
        Pipeline(make_config(tmp_path, [step]), domains).compile()
