"""Verify the host-controlled Linux filesystem policy through Pipeline."""

import os
import sys
from pathlib import Path

import pytest

from chooong.datamorph import FileSystemPolicy, PathPolicyError, Pipeline, PipelineConfig

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Linux filesystem policy")


def _pipeline(root: Path, source: Path) -> Pipeline:
    allowed = root / "allowed"
    allowed.mkdir(exist_ok=True)
    filesystem = FileSystemPolicy((allowed,), (allowed,), (allowed,))
    return Pipeline(
        PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {
                    "format": "csv",
                    "path": source,
                    "schema": [{"name": "id", "dtype": "Int64"}],
                },
                "steps": [],
                "sink": {"format": "ndjson", "path": allowed / "result.ndjson"},
                "error_handling": {"action": "reject_row"},
                "execution": {"scratch_directory": allowed},
            }
        ),
        filesystem=filesystem,
    )


def test_restricted_run_keeps_real_paths_under_roots(tmp_path: Path) -> None:
    source = tmp_path / "allowed" / "records.csv"
    pipeline = _pipeline(tmp_path, source)
    source.write_text("id\n1\nbad\n2\n", encoding="utf-8")
    report = pipeline.compile().run()
    assert report.output_file.read_text(encoding="utf-8") == '{"id":1}\n{"id":2}\n'
    assert (report.input_rows, report.rejected_rows) == (3, 1)


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "fifo", "parent", "outside"])
def test_restricted_filesystem_rejects_unsafe_sources(tmp_path: Path, kind: str) -> None:
    source = tmp_path / "allowed" / "records.csv"
    outside = tmp_path / "outside.csv"
    outside.write_text("id\n1\n", encoding="utf-8")
    if kind == "parent":
        source = source.parent / ".." / outside.name
    elif kind == "outside":
        source = outside
    pipeline = _pipeline(tmp_path, source)
    if kind == "symlink":
        source.symlink_to(outside)
    elif kind == "hardlink":
        source.hardlink_to(outside)
    elif kind == "fifo":
        os.mkfifo(source)
    with pytest.raises(PathPolicyError):
        pipeline.compile()


def test_restricted_filesystem_rechecks_destination_before_run(tmp_path: Path) -> None:
    source = tmp_path / "allowed" / "records.csv"
    pipeline = _pipeline(tmp_path, source)
    source.write_text("id\n1\n", encoding="utf-8")
    plan = pipeline.compile()
    outside = tmp_path / "outside"
    plan.output_file.symlink_to(outside)
    with pytest.raises(PathPolicyError, match="without links"):
        plan.run()
    assert not outside.exists()
