"""Verify manifest commits, fault behavior and recovery through the public API."""

import errno
import json
import os
import signal
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from multiprocessing import get_context
from pathlib import Path
from threading import Barrier

import polars as pl
import pytest

from chooong.datamorph import (
    ExecutionPlan,
    Pipeline,
    PipelineConfig,
    cleanup_workspaces,
    recover_publication,
)
from chooong.datamorph.plugins import BatchInput
from tests._native_test_support import with_batch_hook

pytestmark = pytest.mark.skipif(os.name != "posix", reason="POSIX generation publication")


def compile_plan(
    parent: Path, *, overwrite: bool = False, hook: Callable[[BatchInput], None] | None = None
) -> ExecutionPlan:
    source = parent / "input.parquet"
    if not source.exists():
        pl.DataFrame({"value": ["12", "invalid", "34"]}).write_parquet(source)
    pipeline = Pipeline(
        PipelineConfig.model_validate(
            {
                "schema_version": 1,
                "source": {"format": "parquet", "path": source},
                "steps": [
                    {
                        "id": "parse",
                        "plugin": "core.cast",
                        "inputs": {"value": "value"},
                        "output": "value",
                        "params": {"dtype": "Int64"},
                    }
                ],
                "sink": {"format": "parquet", "path": parent / "result.parquet"},
                "publication": {"manifest": parent / "latest.json", "overwrite": overwrite},
                "error_handling": {
                    "action": "reject_row",
                    "sink": {"format": "ndjson", "path": parent / "rejects.ndjson"},
                },
            }
        )
    )
    if hook is not None:
        pipeline = with_batch_hook(pipeline.config, "value", hook)
    return pipeline.compile()


def test_manifest_commits_result_errors_and_metadata(tmp_path: Path) -> None:
    report = compile_plan(tmp_path).run()
    assert report.manifest_file == tmp_path / "latest.json"
    assert report.manifest_file is not None
    manifest = recover_publication(report.manifest_file)
    assert (manifest.input_rows, manifest.output_rows, manifest.rejected_rows) == (3, 2, 1)
    assert manifest.error_counts_by_code == {"CAST_INVALID": 1}
    generation = tmp_path / manifest.generation
    assert report.output_file == generation / "result.parquet"
    assert report.error_file == generation / "rejects.ndjson"
    assert pl.read_parquet(report.output_file)["value"].to_list() == [12, 34]
    assert report.error_file is not None
    assert pl.read_ndjson(report.error_file)["record_index"].to_list() == [1]
    for path in (report.output_file, report.error_file, report.manifest_file):
        assert path.stat().st_mode & 0o777 == 0o600
    report.error_file.write_bytes(b"corrupted")
    with pytest.raises(ValueError, match="integrity verification"):
        recover_publication(report.manifest_file)


def test_recovery_rejects_replaced_artifact_entry(tmp_path: Path) -> None:
    report = compile_plan(tmp_path).run()
    assert report.manifest_file is not None
    twin = tmp_path / "same-bytes.parquet"
    report.output_file.replace(twin)
    report.output_file.symlink_to(twin)
    with pytest.raises(OSError, match="result.parquet") as exc:
        recover_publication(report.manifest_file)
    assert exc.value.errno == errno.ELOOP


def test_recovery_verifies_all_version_two_artifacts(tmp_path: Path) -> None:
    report = compile_plan(tmp_path).run()
    assert report.manifest_file is not None
    manifest_path = report.manifest_file
    manifest = json.loads(manifest_path.read_bytes())
    assert manifest["schema_version"] == 1
    assert "review" not in recover_publication(manifest_path).model_dump(mode="json")
    manifest["schema_version"] = 2
    generation = report.output_file.parent
    for role in ("review", "quarantine"):
        filename = f"{role}.ndjson"
        data = b'{"record_index":1}\n'
        (generation / filename).write_bytes(data)
        manifest[role] = {"name": filename, "size": len(data), "sha256": sha256(data).hexdigest()}
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    assert len(recover_publication(manifest_path).artifacts()) == 4
    (generation / "review.ndjson").write_bytes(b"tampered")
    with pytest.raises(ValueError, match="integrity verification"):
        recover_publication(manifest_path)


def interrupted_publish(parent: Path) -> None:
    def interrupt(batch: BatchInput) -> None:
        os.kill(os.getpid(), signal.SIGKILL)

    compile_plan(parent, overwrite=True, hook=interrupt).run()


def test_hard_kill_before_manifest_replace_leaves_previous_commit(tmp_path: Path) -> None:
    parent = tmp_path.resolve()
    report = compile_plan(parent, overwrite=True).run()
    assert report.manifest_file is not None
    process = get_context("spawn").Process(target=interrupted_publish, args=(parent,))
    process.start()
    try:
        process.join(timeout=20)
        assert process.exitcode == -signal.SIGKILL
    finally:
        if process.is_alive():
            process.kill()
            process.join(timeout=10)
        process.close()
    assert recover_publication(report.manifest_file).generation == report.output_file.parent.name
    assert cleanup_workspaces(parent, min_age_seconds=0)
    assert not list(parent.glob(".datamorph-run-*"))
    assert report.output_file.is_file()
    assert compile_plan(parent, overwrite=True).run().output_file.is_file()


def test_concurrent_generations_do_not_mix_artifacts(tmp_path: Path) -> None:
    first = compile_plan(tmp_path, overwrite=True).run()
    ready = Barrier(2)

    def together(batch: BatchInput) -> None:
        ready.wait(timeout=10)

    plan = compile_plan(tmp_path, overwrite=True, hook=together)
    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(plan.run) for _ in range(2)]
    (winner,) = [job.result() for job in futures if job.exception() is None]
    (loser,) = [job.exception() for job in futures if job.exception() is not None]
    assert isinstance(loser, FileExistsError)
    assert (
        recover_publication(tmp_path / "latest.json").generation == winner.output_file.parent.name
    )
    assert first.output_file.is_file()
    assert first.error_file is not None
    assert first.error_file.is_file()
    assert set(tmp_path.glob("datamorph-generation-*")) == {
        first.output_file.parent,
        winner.output_file.parent,
    }
