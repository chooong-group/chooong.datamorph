"""Power-cut and recover synthetic DataMorph runs on a disposable ext4 disk."""

# ruff: noqa: T201
from __future__ import annotations

import argparse
import json
import os
import platform
import selectors
import signal
import subprocess
from dataclasses import asdict, dataclass
from enum import StrEnum
from pathlib import Path
from time import monotonic
from typing import Final, Never
from unittest.mock import patch
from uuid import UUID

import polars as pl
from pydantic import TypeAdapter

from chooong.datamorph import Pipeline, PipelineConfig, cleanup_workspaces, recover_publication
from chooong.datamorph.core.engine import _Destination, _SourceVersion

_EVENT: Final = b"DATAMORPH_QUALIFICATION "
_DATA: Final = Path("/work")
_MANIFEST: Final = _DATA / "current.json"
_OLD: Final = (11, 12)
_NEW: Final = (21, 22, 23)


class _Cut(StrEnum):
    INITIAL = "initial_before_manifest"
    BEFORE = "overwrite_before_manifest"
    BETWEEN = "after_rename_before_directory_sync"
    AFTER = "after_directory_sync"


@dataclass(frozen=True, slots=True)
class _CrashEvent:
    cut: _Cut
    old: str | None
    new: str


@dataclass(frozen=True, slots=True)
class _RecoveryEvent:
    cut: _Cut
    visible: str | None
    retry: str
    removed_workspaces: int
    kernel: str
    filesystem: str = "ext4"


def _event(event: _CrashEvent | _RecoveryEvent) -> Never:
    print(_EVENT.decode("ascii") + json.dumps(asdict(event)), flush=True)
    while True:
        signal.pause()


def _publish(which: str) -> UUID:
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": {
                "format": "csv",
                "path": f"/bench/{which}.csv",
                "schema": [{"name": "id", "dtype": "UInt64"}],
            },
            "sink": {"format": "parquet", "path": _DATA / "result.parquet"},
            "steps": [],
            "error_handling": {
                "action": "reject_row",
                "sink": {"format": "ndjson", "path": _DATA / "errors.ndjson"},
            },
            "publication": {"manifest": _MANIFEST, "overwrite": True},
        }
    )
    Pipeline(config).compile().run()
    return recover_publication(_MANIFEST).run_id


def _crash(which: _Cut) -> Never:
    old = None if which is _Cut.INITIAL else str(_publish("old"))
    commit = _Destination.commit

    def interrupt(
        target: _Destination,
        staged: Path,
        expected: _SourceVersion | None,
        *,
        durable: bool = False,
    ) -> None:
        if target.path != _MANIFEST or not durable:
            raise RuntimeError("cut hook reached an unexpected publication target")
        # The pending manifest and renamed generation have already been synced.
        new = json.loads(staged.read_bytes())["run_id"]
        if which in (_Cut.BEFORE, _Cut.INITIAL):
            _event(_CrashEvent(which, old, new))
        commit(target, staged, expected, durable=durable)
        _event(_CrashEvent(which, old, new))

    if which is _Cut.AFTER:
        _event(_CrashEvent(which, old, str(_publish("new"))))
    with patch.object(_Destination, "commit", interrupt):
        _publish("new")
    raise RuntimeError("unreached power-cut checkpoint")


def _verify_generation(ids: tuple[int, ...], run_id: UUID) -> None:
    committed = recover_publication(_MANIFEST)
    if (committed.run_id, committed.input_rows, committed.output_rows, committed.rejected_rows) != (
        run_id,
        len(ids) + 1,
        len(ids),
        1,
    ):
        raise ValueError(f"unexpected manifest after restart: {committed}")
    folder = _DATA / committed.generation
    result = pl.read_parquet(folder / committed.output.name)["id"].to_list()
    if result != list(ids) or committed.errors is None or committed.error_count != 1:
        raise ValueError("the visible generation is missing its expected result or diagnostics")
    diagnostic = json.loads((folder / committed.errors.name).read_bytes())
    if (diagnostic["record_index"], diagnostic["code"], diagnostic["raw_value"]) != (
        1,
        "SOURCE_VALUE_INVALID",
        None,
    ):
        raise ValueError("unexpected restart diagnostic")


def _recover(which: _Cut, old: UUID | None, new: UUID) -> Never:
    visible = None
    if _MANIFEST.exists():
        visible = recover_publication(_MANIFEST).run_id
    allowed = {
        _Cut.INITIAL: (None,),
        _Cut.BEFORE: (old,),
        _Cut.BETWEEN: (old, new),
        _Cut.AFTER: (new,),
    }
    if visible not in allowed[which]:
        raise ValueError(f"unexpected visible generation after {which}: {visible}")
    if visible is not None:
        _verify_generation(_NEW if visible == new else _OLD, visible)

    cleaned = cleanup_workspaces(_DATA, min_age_seconds=0)
    # Verify the full pipeline remains usable on the same recovered filesystem.
    retry = _publish("new")
    _verify_generation(_NEW, retry)
    _event(
        _RecoveryEvent(
            which,
            str(visible) if visible is not None else None,
            str(retry),
            len(cleaned),
            platform.release(),
        )
    )


def _guest() -> Never:
    options = dict(
        argument.split("=", 1)
        for argument in Path("/proc/cmdline").read_text().split()
        if argument.startswith("dm_audit_")
    )
    cut = _Cut(options["dm_audit_cut"])
    if options["dm_audit_action"] == "crash":
        _crash(cut)
    old = options["dm_audit_old"]
    _recover(cut, None if old == "none" else UUID(old), UUID(options["dm_audit_new"]))


def _boot(vm: Path, disk: Path, log: Path, args: str) -> bytes:
    command = [
        "qemu-system-x86_64",
        "-machine",
        "accel=kvm:tcg",
        "-smp",
        "1",
        "-m",
        "1024",
        "-display",
        "none",
        "-serial",
        "stdio",
        "-monitor",
        "none",
        "-nic",
        "none",
        "-no-reboot",
        "-kernel",
        str(vm / "vmlinuz"),
        "-initrd",
        str(vm / "initrd.gz"),
        "-append",
        f"console=ttyS0 panic=1 {args}",
        "-drive",
        f"file={vm / 'guest.ext4'},format=raw,if=virtio,readonly=on",
        "-drive",
        f"file={disk},format=raw,if=virtio,cache=none",
    ]
    with (
        subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as proc,
        log.open("wb") as file,
        selectors.DefaultSelector() as selector,
    ):
        assert proc.stdout is not None
        selector.register(proc.stdout, selectors.EVENT_READ)
        pending = b""
        deadline = monotonic() + 180
        try:
            while (remaining := deadline - monotonic()) > 0 and selector.select(remaining):
                chunk = os.read(proc.stdout.fileno(), 65_536)
                if not chunk:
                    break
                file.write(chunk)
                file.flush()
                *lines, pending = (pending + chunk).split(b"\n")
                for line in lines:
                    if line.startswith(_EVENT):
                        proc.kill()
                        if proc.wait(timeout=10) != -signal.SIGKILL:
                            raise RuntimeError("the qualification VM did not stop through SIGKILL")
                        return line[len(_EVENT) :]
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
    raise RuntimeError(f"guest did not reach its checkpoint. See {log}")


def _host(vm: Path, evidence: Path) -> None:
    results = []
    for cut in _Cut:
        disk = vm / f"{cut}.ext4"
        with disk.open("xb") as file:
            file.truncate(128 << 20)
        subprocess.run(["mkfs.ext4", "-q", "-F", str(disk)], check=True)
        args = f"dm_audit_cut={cut}"
        crash = TypeAdapter(_CrashEvent).validate_json(
            _boot(vm, disk, evidence / f"{cut}-crash.log", args + " dm_audit_action=crash")
        )
        old = crash.old or "none"
        new = crash.new
        recovered = _boot(
            vm,
            disk,
            evidence / f"{cut}-recover.log",
            args + f" dm_audit_action=recover dm_audit_old={old} dm_audit_new={new}",
        )
        outcome = TypeAdapter(_RecoveryEvent).validate_json(recovered)
        if crash.cut != cut or outcome.cut != cut:
            raise RuntimeError("unexpected recovery checkpoint")
        results.append({"before_power_cut": asdict(crash), "after_restart": asdict(outcome)})
        disk.unlink()
    (evidence / "recovery.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(results, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("guest")
    host = commands.add_parser("host")
    host.add_argument("vm", type=Path)
    host.add_argument("evidence", type=Path)
    args = parser.parse_args()
    if args.command == "guest":
        _guest()
    else:
        _host(args.vm, args.evidence)


if __name__ == "__main__":
    main()
