"""Verify the host-controlled Linux filesystem policy through Pipeline."""

import errno
import os
import struct
import sys
from pathlib import Path

import pytest

from chooong.datamorph import FileSystemPolicy, PathPolicyError, Pipeline, PipelineConfig

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Linux filesystem policy")


def build_pipeline(root: Path, source: Path) -> Pipeline:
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
    pipeline = build_pipeline(tmp_path, source)
    source.write_text("id\n1\nbad\n2\n", encoding="utf-8")
    report = pipeline.compile().run()
    assert report.output_file.read_text(encoding="utf-8") == '{"id":1}\n{"id":2}\n'
    assert (report.input_rows, report.rejected_rows) == (3, 1)


@pytest.mark.parametrize(
    "kind", ["symlink", "hardlink", "fifo", "parent", "outside", "double-slash", "writable"]
)
def test_restricted_filesystem_rejects_unsafe_sources(tmp_path: Path, kind: str) -> None:
    source = tmp_path / "allowed" / "records.csv"
    outside = tmp_path / "outside.csv"
    outside.write_text("id\n1\n", encoding="utf-8")
    if kind == "parent":
        source = source.parent / ".." / outside.name
    elif kind == "outside":
        source = outside
    elif kind == "double-slash":
        source = Path(f"/{source}")
    pipeline = build_pipeline(tmp_path, source)
    if kind == "symlink":
        source.symlink_to(outside)
    elif kind == "hardlink":
        source.hardlink_to(outside)
    elif kind == "fifo":
        os.mkfifo(source)
    elif kind == "double-slash":
        source.write_text("id\n1\n", encoding="utf-8")
    elif kind == "writable":
        source.write_text("id\n1\n", encoding="utf-8")
        source.chmod(0o622)
    with pytest.raises(PathPolicyError):
        pipeline.compile()


def test_restricted_filesystem_rechecks_destination_before_run(tmp_path: Path) -> None:
    source = tmp_path / "allowed" / "records.csv"
    pipeline = build_pipeline(tmp_path, source)
    source.write_text("id\n1\n", encoding="utf-8")
    plan = pipeline.compile()
    outside = tmp_path / "outside"
    plan.output_file.symlink_to(outside)
    with pytest.raises(PathPolicyError, match="without links"):
        plan.run()
    assert not outside.exists()


if sys.platform == "linux":

    @pytest.mark.parametrize("keep_acl", [False, True])
    def test_overwrite_preserves_explicit_linux_acl(tmp_path: Path, keep_acl: bool) -> None:
        source = tmp_path / "allowed" / "records.csv"
        pipeline = build_pipeline(tmp_path, source)
        source.write_text("id\n1\n", encoding="utf-8")
        # Linux POSIX ACL xattr v2. The default grants a named uid read access.
        acl = struct.pack("<I", 2) + b"".join(
            struct.pack("<HHI", tag, permission, uid)
            for tag, permission, uid in (
                (1, 7, 0xFFFFFFFF),
                (2, 4, 17_201),
                (4, 0, 0xFFFFFFFF),
                (16, 4, 0xFFFFFFFF),
                (32, 0, 0xFFFFFFFF),
            )
        )
        try:
            os.setxattr(source.parent, "system.posix_acl_default", acl)
        except OSError as exc:
            if exc.errno == errno.ENOTSUP:
                pytest.skip("test filesystem has no POSIX ACLs")
            raise
        output = pipeline.config.sink.path
        output.touch()
        attribute = "system.posix_acl_access"
        old_acl = os.getxattr(output, attribute)
        if not keep_acl:
            os.removexattr(output, attribute)
        sink = pipeline.config.sink.model_copy(update={"overwrite": True})
        config = pipeline.config.model_copy(update={"sink": sink})
        Pipeline(config, filesystem=pipeline.filesystem).compile().run()
        if keep_acl:
            assert os.getxattr(output, attribute) == old_acl
        else:
            assert attribute not in os.listxattr(output)
