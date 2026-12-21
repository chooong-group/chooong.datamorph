"""Verify manifest commits, fault behavior and recovery through the public API."""

import errno
import os
import signal
from concurrent.futures import ThreadPoolExecutor
from multiprocessing import get_context
from pathlib import Path
from threading import Barrier
from unittest.mock import patch

import polars as pl
import pytest

from chooong.datamorph import (
    ExecutionPlan,
    ExecutionReport,
    Pipeline,
    PipelineConfig,
    PublicationDurabilityError,
    PublicationIOError,
    cleanup_workspaces,
    recover_publication,
)
from chooong.datamorph import pipeline as engine
from chooong.datamorph.adapters.checkpoints import Diagnostics
from chooong.datamorph.adapters.filesystem import Destination, SourceVersion
from chooong.datamorph.adapters.generation import sync_directory
from chooong.datamorph.adapters.resources import RunBudget

pytestmark = pytest.mark.skipif(os.name != "posix", reason="POSIX generation publication")


def compile_plan(parent: Path, *, overwrite: bool = False, legacy: bool = False) -> ExecutionPlan:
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
    return pipeline.build_plan() if legacy else pipeline.compile()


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


def test_full_disk_before_commit_keeps_previous_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = compile_plan(tmp_path, overwrite=True, legacy=True)
    first = plan.run()
    marker = tmp_path / "latest.json"
    before = marker.read_bytes()

    def full(path: Path, expression_manifest: object) -> None:
        raise OSError(errno.ENOSPC, "disk full")

    monkeypatch.setattr(engine, "write_manifest", full)
    with pytest.raises(PublicationIOError) as failure:
        plan.run()
    assert failure.value.errno == errno.ENOSPC
    assert isinstance(failure.value.__cause__, OSError)
    assert failure.value.__cause__.errno == errno.ENOSPC
    assert marker.read_bytes() == before
    assert recover_publication(marker).generation == first.output_file.parent.name
    assert list(tmp_path.glob("datamorph-generation-*")) == [first.output_file.parent]


def test_directory_sync_error_after_commit_preserves_visible_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = compile_plan(tmp_path, legacy=True)
    marker = tmp_path / "latest.json"

    def fail_after_commit(path: Path) -> None:
        if path == tmp_path and marker.exists():
            raise OSError(errno.EIO, "directory sync failed")
        sync_directory(path)

    monkeypatch.setattr(engine, "sync_directory", fail_after_commit)
    with pytest.raises(PublicationDurabilityError) as failure:
        plan.run()
    assert failure.value.manifest == marker
    assert recover_publication(marker).output_rows == 2


def interrupted_publish(parent: Path) -> None:
    prepare = Destination.prepare_commit

    def interrupt(
        target: Destination, staged: Path, expected: SourceVersion | None, *, durable: bool
    ) -> bool:
        replace = prepare(target, staged, expected, durable=durable)
        if target.path == parent / "latest.json":
            assert replace
            os.kill(os.getpid(), signal.SIGKILL)
        return replace

    with patch.object(Destination, "prepare_commit", interrupt):
        compile_plan(parent, overwrite=True, legacy=True).run()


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
    assert len(cleanup_workspaces(parent, min_age_seconds=0)) == 1
    assert report.output_file.is_file()
    assert compile_plan(parent, overwrite=True).run().output_file.is_file()


def test_concurrent_generations_do_not_mix_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = compile_plan(tmp_path, overwrite=True, legacy=True)
    first = plan.run()
    ready = Barrier(2)
    write = ExecutionPlan.write_staged

    def together(
        execution: ExecutionPlan,
        staged: Path,
        diagnostics: Diagnostics | None,
        scratch: Path | None,
        budget: RunBudget,
    ) -> ExecutionReport:
        report = write(execution, staged, diagnostics, scratch, budget)
        ready.wait(timeout=10)
        return report

    monkeypatch.setattr(ExecutionPlan, "write_staged", together)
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
