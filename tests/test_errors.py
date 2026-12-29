"""Verify structured errors at public pipeline entry points."""

from pathlib import Path

import polars as pl
import pytest
from pydantic import ValidationError

from chooong.datamorph import (
    ConfigurationError,
    ErrorContext,
    ErrorOperation,
    MissingFileError,
    Pipeline,
    PipelineConfig,
    PublicationConflictError,
)


def build_pipeline(source: Path, sink: Path) -> Pipeline:
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {"format": "parquet", "path": source},
            "steps": [],
            "sink": {"format": "parquet", "path": sink},
        }
    )
    return Pipeline(config)


def test_json_config_preserves_validation_cause_without_reflecting_input() -> None:
    with pytest.raises(ConfigurationError, match="invalid pipeline configuration") as error:
        PipelineConfig.from_json('{"schema_version":"private text"}')
    failure = error.value
    assert failure.code == "CONFIGURATION_ERROR"
    assert failure.context == ErrorContext(
        ErrorOperation.CONFIGURE, config_path=("schema_version",)
    )
    assert "private text" not in str(failure)
    assert isinstance(failure.__cause__, ValidationError)


def test_invalid_csv_dialect_keeps_the_sink_error_path() -> None:
    config = """{
        "schema_version": 1,
        "source": {"format": "parquet", "path": "source.parquet"},
        "steps": [],
        "sink": {"format": "csv", "path": "result.csv", "null_marker": "private,value"}
    }"""
    with pytest.raises(ConfigurationError) as error:
        PipelineConfig.from_json(config)
    failure = error.value
    assert failure.code == "CONFIGURATION_ERROR"
    assert failure.context == ErrorContext(ErrorOperation.CONFIGURE, config_path=("sink",))
    assert isinstance(failure.__cause__, ValidationError)
    assert "private,value" not in str(failure.__cause__)


@pytest.mark.parametrize(
    ("source", "error_handling", "path"),
    [
        (
            '{"format":"ndjson","path":"source.ndjson","schema":['
            '{"name":"private-value","dtype":"String"},{"name":"private-value","dtype":"Int64"}]}',
            "{}",
            ("source",),
        ),
        (
            '{"format":"parquet","path":"source.parquet"}',
            '{"action":"reject_row","sink":{"format":"ndjson","path":"errors.ndjson"},'
            '"raw_value_rules":[{"field":"private-value","action":"mask"},'
            '{"field":"private-value","action":"exclude"}]}',
            ("error_handling",),
        ),
        (
            '{"format":"parquet","path":"source.parquet"}',
            '{"action":"reject_row","sink":{"format":"ndjson","path":"errors.ndjson"},'
            '"raw_value_rules":[{"field":"private-value","action":"pseudonymize"}]}',
            ("error_handling", "raw_value_rules", 0),
        ),
    ],
)
def test_invalid_text_schema_and_diagnostics_keep_error_paths(
    source: str, error_handling: str, path: tuple[str | int, ...]
) -> None:
    config = (
        f'{{"schema_version":1,"source":{source},"steps":[],'
        f'"sink":{{"format":"parquet","path":"out.parquet"}},"error_handling":{error_handling}}}'
    )
    with pytest.raises(ConfigurationError) as error:
        PipelineConfig.from_json(config)
    failure = error.value
    assert failure.context == ErrorContext(ErrorOperation.CONFIGURE, config_path=path)
    assert isinstance(failure.__cause__, ValidationError)
    assert "private-value" not in str(failure.__cause__)


def test_missing_source_and_occupied_sink_have_distinct_codes(tmp_path: Path) -> None:
    source, sink = tmp_path / "source.parquet", tmp_path / "sink.parquet"
    flow = build_pipeline(source, sink)
    with pytest.raises(MissingFileError) as missing:
        flow.compile()
    assert isinstance(missing.value, FileNotFoundError)
    assert missing.value.context == ErrorContext(ErrorOperation.READ_SOURCE, source.resolve())
    pl.DataFrame({"value": [1]}).write_parquet(source)
    sink.touch()
    with pytest.raises(PublicationConflictError) as occupied:
        flow.compile().run()
    assert isinstance(occupied.value, FileExistsError)
    assert occupied.value.context == ErrorContext(ErrorOperation.PUBLISH, sink.resolve())
