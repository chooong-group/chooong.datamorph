"""Reproduce the Parquet baseline and bounded-memory qualification."""

# ruff: noqa: T201
from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import resource
import shutil
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import perf_counter
from typing import Final

import polars as pl
from polars.io.partition import FileProviderArgs, SinkedPathsCallbackArgs

_CGROUP: Final = Path("/sys/fs/cgroup")
_INPUT_ROW_GROUP: Final = 65_536
_SINK_ROW_GROUP: Final = 8_192
_BASELINE_ROWS: Final = 1_000_000
_MIN_REPEATS: Final = 3
_REJECT_PERIOD: Final = 4
_QUALIFICATION_BYTES: Final = 120_000_000_000
_QUALIFICATION_ROWS: Final = 235_000_000
_QUALIFICATION_PAYLOAD: Final = 512


class _Mode(StrEnum):
    ENGINE = "engine"
    POLARS = "polars"
    REJECT_COUNTS = "reject-counts"
    REJECT_NDJSON = "reject-ndjson"
    REJECT_PARQUET = "reject-parquet"

    @property
    def reject(self) -> bool:
        return self not in (_Mode.ENGINE, _Mode.POLARS)

    @property
    def error_format(self) -> str | None:
        match self:
            case _Mode.REJECT_NDJSON:
                return "ndjson"
            case _Mode.REJECT_PARQUET:
                return "parquet"
        return None


class _InvalidCast(ValueError):
    """The benchmark's reference invalid-cast predicate fired."""


@dataclass(frozen=True, slots=True)
class _Run:
    rows: int = 0
    abort: str | None = None
    rejected_rows: int = 0
    errors: int = 0


@dataclass(frozen=True, slots=True)
class _Staging:
    total_bytes: int = 0
    extra_bytes: int = 0


def _invalid(index: int) -> bool:
    return index % _REJECT_PERIOD != _REJECT_PERIOD - 1


def _amount(index: int) -> int | None:
    return None if index % 17 == 0 else index % 200_001 - 100_000


def _expected(
    start: int, count: int, *, invalid: bool, reject: bool, rows: int
) -> list[str | None]:
    strings: list[str | None] = []
    for index in range(start, start + count):
        if reject and _invalid(index):
            strings.append("12x")
            continue
        value = _amount(index)
        string = None if value is None else f" {value} " if index % 2 else str(value)
        strings.append(string)
    if invalid and start + count == rows:
        strings[-1] = "12x"
    return strings


def _payload(start: int, rows: int, width: int) -> bytes:
    return hashlib.shake_256(f"datamorph:{start}:{width}".encode()).digest(rows * width)


def generate(
    path: Path, rows: int, group: int, width: int, *, invalid: bool, reject: bool = False
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    fields = [("id", pa.int64()), ("menge", pa.string())]
    if width:
        fields.append(("payload", pa.binary()))
    schema = pa.schema(fields)
    # Exclusive creation prevents accidentally truncating a previous qualification input.
    with (
        path.open("xb") as file,
        pq.ParquetWriter(file, schema, compression="zstd", use_dictionary=["menge"]) as writer,
    ):
        for start in range(0, rows, group):
            count = min(group, rows - start)
            arrays = [
                pa.array(range(start, start + count), type=pa.int64()),
                pa.array(
                    _expected(start, count, invalid=invalid, reject=reject, rows=rows),
                    type=pa.string(),
                ),
            ]
            if width:
                data = pa.FixedSizeBinaryArray.from_buffers(
                    pa.binary(width), count, [None, pa.py_buffer(_payload(start, count, width))]
                )
                arrays.append(data.cast(pa.binary()))
            writer.write_batch(pa.record_batch(arrays, schema=schema))


def describe(path: Path) -> None:
    import pyarrow.parquet as pq

    with pq.ParquetFile(path) as file:
        metadata = file.metadata
        groups = [metadata.row_group(i) for i in range(metadata.num_row_groups)]
        info = path.stat()
        print(
            json.dumps(
                {
                    "path": str(path),
                    "physical_bytes": info.st_size,
                    "allocated_bytes": info.st_blocks * 512,
                    "uncompressed_bytes": sum(group.total_byte_size for group in groups),
                    "rows": metadata.num_rows,
                    "row_groups": len(groups),
                    "row_group_min_rows": min((group.num_rows for group in groups), default=0),
                    "row_group_max_rows": max((group.num_rows for group in groups), default=0),
                    "row_group_min_uncompressed_bytes": min(
                        (group.total_byte_size for group in groups), default=0
                    ),
                    "row_group_max_uncompressed_bytes": max(
                        (group.total_byte_size for group in groups), default=0
                    ),
                }
            )
        )


def verify(source: Path, output: Path, minimum_input_bytes: int) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    if source.stat().st_size < minimum_input_bytes:
        raise ValueError(f"{source} is smaller than {minimum_input_bytes} physical bytes")
    with pq.ParquetFile(source) as incoming, pq.ParquetFile(output) as result:
        names = incoming.schema_arrow.names
        expected_schema = pa.schema(
            (name, pa.int64() if name == "menge" else incoming.schema_arrow.field(name).type)
            for name in names
        )
        actual_types = [field.type for field in result.schema_arrow]
        # Arrow can expose the same Parquet BYTE_ARRAY as either binary offset width.
        actual_types = [pa.binary() if kind == pa.large_binary() else kind for kind in actual_types]
        if pa.schema(zip(result.schema_arrow.names, actual_types, strict=True)) != expected_schema:
            raise ValueError(f"unexpected output schema: {result.schema_arrow}")
        if result.metadata.num_rows != incoming.metadata.num_rows:
            raise ValueError("metadata row counts differ")
        start = 0
        source_batches = incoming.iter_batches(batch_size=8192, use_threads=False)
        output_batches = result.iter_batches(batch_size=8192, use_threads=False)
        for before, after in zip(source_batches, output_batches, strict=True):
            count = after.num_rows
            ids = pa.array(range(start, start + count), type=pa.int64())
            qty = pa.array((_amount(i) for i in range(start, start + count)), type=pa.int64())
            if not after.column(0).equals(ids) or not after.column(1).equals(qty):
                raise ValueError(f"wrong order or values at row {start}")
            if "payload" in names and not after.column(2).cast(pa.binary()).equals(
                before.column(2)
            ):
                raise ValueError(f"payload differs at row {start}")
            start += count
        if start != result.metadata.num_rows:
            raise ValueError("decoded row count differs from metadata")
        print(f"Verified schema and all {start} ordered rows in {output}")


def _verify_reject_rows(source: Path, output: Path) -> int:
    import pyarrow as pa
    import pyarrow.parquet as pq

    with pq.ParquetFile(source) as incoming, pq.ParquetFile(output) as result:
        rows = incoming.metadata.num_rows
        columns = incoming.schema_arrow.names
        expected = pa.schema(
            (name, pa.int64() if name == "menge" else incoming.schema_arrow.field(name).type)
            for name in columns
        )
        actual = pa.schema(
            (field.name, pa.binary() if field.type == pa.large_binary() else field.type)
            for field in result.schema_arrow
        )
        if actual != expected or result.metadata.num_rows != rows // _REJECT_PERIOD:
            raise ValueError(f"unexpected reject output schema or row count in {output}")
        source_batch = _SINK_ROW_GROUP * _REJECT_PERIOD
        before_batches = incoming.iter_batches(batch_size=source_batch, use_threads=False)
        after_batches = result.iter_batches(batch_size=_SINK_ROW_GROUP, use_threads=False)
        for batch, before in enumerate(before_batches):
            start = batch * source_batch
            valid = range(_REJECT_PERIOD - 1, before.num_rows, _REJECT_PERIOD)
            if not valid:
                continue
            after = next(after_batches)
            ids = pa.array((start + index for index in valid), type=pa.int64())
            qty = pa.array((_amount(start + index) for index in valid), type=pa.int64())
            if not after.column(0).equals(ids) or not after.column(1).equals(qty):
                raise ValueError(f"wrong ordered results for source batch starting at {start}")
            if "payload" in columns:
                payload = before.column(2).take(pa.array(valid, type=pa.int32()))
                if not after.column(2).cast(pa.binary()).equals(payload):
                    raise ValueError(f"payload differs in source batch starting at {start}")
        if next(after_batches, None) is not None:
            raise ValueError("unexpected extra result batch")
        return rows


_ERROR_FIELDS: Final = {
    "step_id": "parse",
    "plugin": "core.cast",
    "code": "CAST_INVALID",
    "message": "Non-null value cannot be cast to Int64",
    "field": "menge",
    "raw_value": None,
}


def _actual_error_indices(path: Path, mode: _Mode) -> Iterator[int]:
    if mode is _Mode.REJECT_NDJSON:
        with path.open(encoding="utf-8") as file:
            for line in file:
                fields = json.loads(line)
                index = fields.pop("record_index")
                if type(index) is not int or fields != _ERROR_FIELDS:
                    raise ValueError("unexpected NDJSON diagnostic")
                yield index
        return

    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    expected = pa.schema(
        [("record_index", pa.uint64()), *((name, pa.string()) for name in _ERROR_FIELDS)]
    )
    with pq.ParquetFile(path) as file:
        actual = pa.schema(
            (field.name, pa.string() if field.type == pa.large_string() else field.type)
            for field in file.schema_arrow
        )
        if actual != expected:
            raise ValueError(f"unexpected diagnostic schema: {file.schema_arrow}")
        for batch in file.iter_batches(batch_size=_SINK_ROW_GROUP, use_threads=False):
            for name, value in _ERROR_FIELDS.items():
                column = batch.column(name)
                if value is None:
                    correct = column.null_count == batch.num_rows
                else:
                    correct = not column.null_count and pc.all(pc.equal(column, value)).as_py()
                if not correct:
                    raise ValueError(f"wrong diagnostic field {name!r}")
            index_col = batch.column(0)
            if index_col.null_count:
                raise ValueError("unexpected null diagnostic index")
            yield from index_col.to_pylist()


def verify_reject(
    source: Path, output: Path, errors: Path | None, mode: _Mode, minimum_input_bytes: int
) -> None:
    info = source.stat()
    if min(info.st_size, info.st_blocks * 512) < minimum_input_bytes:
        raise ValueError(f"{source} is smaller than {minimum_input_bytes} physical bytes")
    rows = _verify_reject_rows(source, output)
    if errors is not None:
        # One bit per source row verifies exact multiplicity in any event order.
        seen = bytearray((rows + 7) // 8)
        observed = 0
        for index in _actual_error_indices(errors, mode):
            if not 0 <= index < rows or not _invalid(index):
                raise ValueError(f"unexpected diagnostic index {index}")
            byte, bit = divmod(index, 8)
            if seen[byte] & (1 << bit):
                raise ValueError(f"duplicate diagnostic index {index}")
            seen[byte] |= 1 << bit
            observed += 1
        if observed != rows - rows // _REJECT_PERIOD:
            raise ValueError(f"wrong diagnostic count {observed}")
    print(
        f"Verified {rows // _REJECT_PERIOD} ordered results from {rows} input rows"
        f" and {rows - rows // _REJECT_PERIOD if errors is not None else 0} event records"
    )


def capacity(probe: Path, directory: Path) -> None:
    stats = json.loads(probe.read_text())
    rows = stats["rows"] + stats["rejected_rows"]
    if (
        stats["mode"] != _Mode.REJECT_PARQUET
        or stats["error_bytes"] == 0
        or stats["input_bytes"] < rows * _QUALIFICATION_PAYLOAD
    ):
        raise ValueError("capacity requires a reject-parquet probe with the qualification payload")
    scale = _QUALIFICATION_ROWS / rows
    sizes = {
        "input_bytes": max(_QUALIFICATION_BYTES, round(stats["input_bytes"] * scale)),
        **{
            key: round(stats[key] * scale)
            for key in ("output_bytes", "error_bytes", "extra_staging_peak_bytes_sampled")
        },
    }
    required = round(sum(sizes.values()) * 1.05)
    free = shutil.disk_usage(directory).free
    print(json.dumps({**sizes, "required_with_5pct_headroom": required, "free_bytes": free}))
    if free < required:
        raise ValueError("insufficient free space for the 120 GB qualification")


def _config_json(
    source: Path, sink: Path, *, mode: _Mode = _Mode.ENGINE, errors: Path | None = None
) -> str:
    config: dict[str, object] = {
        "schema_version": 1,
        "source": {"format": "parquet", "path": str(source)},
        "steps": [
            {
                "id": "trim",
                "plugin": "core.text.strip",
                "inputs": {"value": "menge"},
                "output": "menge",
            },
            {
                "id": "parse",
                "plugin": "core.cast",
                "inputs": {"value": "menge"},
                "output": "menge",
                "params": {"dtype": "Int64", "strict": True},
            },
        ],
        "sink": {"format": "parquet", "path": str(sink)},
    }
    if mode.reject:
        handling: dict[str, object] = {"action": "reject_row"}
        if errors is not None:
            handling["sink"] = {"format": mode.error_format, "path": str(errors)}
        config["error_handling"] = handling
    return json.dumps(config)


def _reject_driver(
    source: Path, output: Path, mode: _Mode, errors: Path | None
) -> Callable[[], _Run]:
    from pyarrow.parquet import ParquetFile

    from chooong.datamorph import Pipeline, PipelineConfig

    with ParquetFile(source) as file:
        rows = file.metadata.num_rows
    invalid = rows - rows // _REJECT_PERIOD

    def run() -> _Run:
        config = PipelineConfig.model_validate_json(
            _config_json(source, output, mode=mode, errors=errors)
        )
        report = Pipeline(config).compile().run()
        if (
            report.input_rows != rows
            or report.output_rows != rows - invalid
            or report.rejected_rows != invalid
            or report.error_count != invalid
            or report.error_counts_by_code != ({"CAST_INVALID": invalid} if invalid else {})
            or report.output_file != output.resolve()
            or report.error_file != (errors.resolve() if errors is not None else None)
        ):
            raise ValueError(f"unexpected reject report: {report}")
        return _Run(report.output_rows, rejected_rows=invalid, errors=report.error_count)

    return run


def _engine_driver() -> Callable[[Path, Path], int]:
    # Keep package imports outside timing and out of the direct Polars worker.
    from chooong.datamorph import Pipeline, PipelineAbort, PipelineConfig

    def run(source: Path, target: Path) -> int:
        try:
            config = PipelineConfig.model_validate_json(_config_json(source, target))
            return Pipeline(config).compile().run().output_rows
        except PipelineAbort as exc:
            if exc.code != "CAST_INVALID":
                raise
            raise _InvalidCast from exc

    return run


def direct_polars(source: Path, target: Path) -> int:
    frame = pl.scan_parquet(
        source, glob=False, hive_partitioning=False, low_memory=True, parallel="none"
    )
    text = pl.col("menge")
    value = text.cast(pl.Int64, strict=False)
    checked = frame.with_columns(text.str.strip_chars()).with_columns(
        value, (text.is_not_null() & value.is_null()).cast(pl.UInt64).alias("invalid")
    )
    rows = 0

    def finished(args: SinkedPathsCallbackArgs) -> None:
        nonlocal rows
        rows = args.paths[0].num_rows

    def staging_name(args: FileProviderArgs) -> str:
        if args.partition_keys.item():
            raise _InvalidCast
        return "output.parquet"

    with TemporaryDirectory(prefix=".datamorph-", dir=target.parent) as stage:
        partition = pl.PartitionBy(
            stage,
            key="invalid",
            include_key=False,
            approximate_bytes_per_file=None,
            file_path_provider=staging_name,
        )
        checked.sink_parquet(
            partition,
            row_group_size=_SINK_ROW_GROUP,
            engine="streaming",
            sinked_paths_callback=finished,
        )
        os.link(Path(stage) / "output.parquet", target)
    return rows


def _bytes_or_none(path: Path) -> int | None:
    try:
        text = path.read_text().strip()
    except FileNotFoundError:
        return None
    return None if text == "max" else int(text)


def _io() -> tuple[int, int]:
    path = _CGROUP / "io.stat"
    if not path.is_file():
        return 0, 0
    values = [token for line in path.read_text().splitlines() for token in line.split()[1:]]
    return (
        sum(int(token.removeprefix("rbytes=")) for token in values if token.startswith("rbytes=")),
        sum(int(token.removeprefix("wbytes=")) for token in values if token.startswith("wbytes=")),
    )


def _execute(
    run: Callable[[Path, Path], int], source: Path, output: Path, *, expect_abort: bool
) -> _Run:
    try:
        return _Run(run(source, output))
    except _InvalidCast:
        if not expect_abort:
            raise
        return _Run(abort="CAST_INVALID")


def _check_abort(run: _Run, output: Path) -> None:
    if run.abort is None or output.exists() or any(output.parent.glob(".datamorph-*")):
        raise ValueError("late abort failed to leave an empty destination and clean staging")


def _cold_input(source: Path, limit: int | None, swap: int | None) -> None:
    if limit is None or limit >= source.stat().st_size or swap != 0:
        raise ValueError("expected cgroup memory.max below physical input size and swap disabled")
    # Evict only this measurement input, without dropping the host's caches.
    with source.open("rb") as file:
        os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


def _staging_bytes(parents: set[Path]) -> _Staging:
    total = extra = 0
    for parent in parents:
        for file in parent.glob(".datamorph-*/*"):
            with suppress(FileNotFoundError):
                size = file.stat().st_size
                total += size
                if file.name.startswith("step-"):
                    extra += size
    return _Staging(total, extra)


@contextmanager
def _sample_staging(
    output: Path, errors: Path | None, *, enabled: bool
) -> Iterator[Callable[[], _Staging]]:
    peak = _Staging()
    stop = Event()
    parents = {output.parent} if errors is None else {output.parent, errors.parent}

    def sample() -> None:
        nonlocal peak
        while not stop.wait(0.01):
            current = _staging_bytes(parents)
            peak = _Staging(
                max(peak.total_bytes, current.total_bytes),
                max(peak.extra_bytes, current.extra_bytes),
            )

    sampler = Thread(target=sample) if enabled else None
    if sampler is not None:
        sampler.start()
    try:
        yield lambda: peak
    finally:
        stop.set()
        if sampler is not None:
            sampler.join()


def _flush_outputs(output: Path, errors: Path | None) -> None:
    for path in (output, errors):
        if path is not None and path.exists():
            with path.open("rb") as file:
                os.fsync(file.fileno())


def measure(
    mode: _Mode,
    source: Path,
    output: Path,
    *,
    expect_abort: bool,
    require_limit: bool,
    errors: Path | None = None,
) -> None:
    if mode.reject:
        run = _reject_driver(source, output, mode, errors)
    else:
        run_pipeline = _engine_driver() if mode is _Mode.ENGINE else direct_polars

        def run() -> _Run:
            return _execute(run_pipeline, source, output, expect_abort=expect_abort)

    source_size = source.stat().st_size
    limit = _bytes_or_none(_CGROUP / "memory.max")
    swap = _bytes_or_none(_CGROUP / "memory.swap.max")
    if require_limit:
        _cold_input(source, limit, swap)
    before_read, before_written = _io()
    with _sample_staging(output, errors, enabled=require_limit) as staging:
        start = perf_counter()
        result = run()
        elapsed = perf_counter() - start
    sampled = staging()
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform != "darwin":
        peak *= 1024
    if expect_abort:
        _check_abort(result, output)
    if require_limit:
        # Flush the published files after timing for device-level write accounting.
        _flush_outputs(output, errors)
    read, written = _io()
    output_size = output.stat().st_size if output.exists() else 0
    error_size = errors.stat().st_size if errors is not None else 0
    print(
        json.dumps(
            {
                "mode": mode,
                "seconds": elapsed,
                "process_peak_bytes": peak,
                "python": platform.python_version(),
                "machine": platform.machine(),
                "revision": os.getenv("DATAMORPH_BENCHMARK_REVISION"),
                "polars": pl.__version__,
                "index": str(pl.get_index_type()),
                "threads": pl.thread_pool_size(),
                "rows": result.rows,
                "rejected_rows": result.rejected_rows,
                "errors": result.errors,
                "abort": result.abort,
                "input_bytes": source_size,
                "output_bytes": output_size,
                "error_bytes": error_size,
                "input_mb_s": source_size / elapsed / 1e6,
                "rows_s": (result.rows + result.rejected_rows) / elapsed,
                "memory_max_bytes": limit,
                "swap_max_bytes": swap,
                "cgroup_peak_bytes": _bytes_or_none(_CGROUP / "memory.peak"),
                "cgroup_read_bytes": read - before_read,
                "cgroup_written_bytes": written - before_written,
                "staging_peak_bytes_sampled": max(sampled.total_bytes, output_size + error_size),
                "extra_staging_peak_bytes_sampled": sampled.extra_bytes,
            }
        )
    )


def baseline(directory: Path, repeats: int) -> None:
    directory.mkdir()
    source = directory / "input.parquet"
    generate(source, _BASELINE_ROWS, _INPUT_ROW_GROUP, 0, invalid=False)
    describe(source)
    runs: dict[str, list[float]] = {"engine": [], "polars": []}
    peaks: dict[str, list[int]] = {"engine": [], "polars": []}
    for run in range(repeats + 1):
        order = ["engine", "polars"] if run % 2 == 0 else ["polars", "engine"]
        for mode in order:
            target = directory / f"{mode}-{run}.parquet"
            command = [sys.executable, __file__, "measure", mode, str(source), str(target)]
            result = json.loads(subprocess.check_output(command, text=True))
            if result["rows"] != _BASELINE_ROWS:
                raise ValueError("worker report has the wrong row count")
            if run:
                runs[mode].append(result["seconds"])
                peaks[mode].append(result["process_peak_bytes"])
            print(json.dumps({"warmup": run == 0, **result}))
            verify(source, target, 0)
    for mode in runs:
        elapsed = median(runs[mode])
        print(
            json.dumps(
                {
                    "mode": mode,
                    "median_seconds": elapsed,
                    "rows_s": _BASELINE_ROWS / elapsed,
                    "median_peak_mib": median(peaks[mode]) / 2**20,
                    "max_peak_mib": max(peaks[mode]) / 2**20,
                }
            )
        )


def _positive(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return number


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    gen = commands.add_parser("generate")
    gen.add_argument("path", type=Path)
    gen.add_argument("--rows", type=_positive, required=True)
    gen.add_argument("--row-group-size", type=_positive, default=_INPUT_ROW_GROUP)
    gen.add_argument("--payload-bytes", type=int, default=0)
    pattern = gen.add_mutually_exclusive_group()
    pattern.add_argument("--invalid-last", action="store_true")
    pattern.add_argument("--reject", action="store_true")
    commands.add_parser("describe").add_argument("path", type=Path)
    check = commands.add_parser("verify")
    check.add_argument("source", type=Path)
    check.add_argument("output", type=Path)
    check.add_argument("--min-input-bytes", type=int, default=0)
    check_reject = commands.add_parser("verify-reject")
    check_reject.add_argument(
        "mode", type=_Mode, choices=tuple(mode for mode in _Mode if mode.reject)
    )
    check_reject.add_argument("source", type=Path)
    check_reject.add_argument("output", type=Path)
    check_reject.add_argument("--errors", type=Path)
    check_reject.add_argument("--min-input-bytes", type=int, default=0)
    check_space = commands.add_parser("capacity")
    check_space.add_argument("probe", type=Path)
    check_space.add_argument("directory", type=Path)
    met = commands.add_parser("measure")
    met.add_argument("mode", type=_Mode, choices=tuple(_Mode))
    met.add_argument("source", type=Path)
    met.add_argument("output", type=Path)
    met.add_argument("--expect-abort", action="store_true")
    met.add_argument("--require-limit", action="store_true")
    met.add_argument("--errors", type=Path)
    compare = commands.add_parser("baseline")
    compare.add_argument("directory", type=Path)
    compare.add_argument("--repeats", type=int, default=_MIN_REPEATS)
    args = parser.parse_args()
    if args.command in ("verify-reject", "measure") and (
        bool(args.mode.error_format) != (args.errors is not None)
    ):
        parser.error("--errors is required with reject-parquet or reject-ndjson only")
    if args.command == "generate" and args.payload_bytes < 0:
        parser.error("--payload-bytes must be non-negative")
    if args.command == "measure" and args.mode.reject and args.expect_abort:
        parser.error("--expect-abort is unavailable for reject modes")
    if args.command == "baseline" and args.repeats < _MIN_REPEATS:
        parser.error("--repeats must be at least three")
    return args


def main() -> None:
    args = _arguments()
    match args.command:
        case "generate":
            generate(
                args.path,
                args.rows,
                args.row_group_size,
                args.payload_bytes,
                invalid=args.invalid_last,
                reject=args.reject,
            )
        case "describe":
            describe(args.path)
        case "verify":
            verify(args.source, args.output, args.min_input_bytes)
        case "verify-reject":
            verify_reject(args.source, args.output, args.errors, args.mode, args.min_input_bytes)
        case "capacity":
            capacity(args.probe, args.directory)
        case "measure":
            measure(
                args.mode,
                args.source,
                args.output,
                expect_abort=args.expect_abort,
                require_limit=args.require_limit,
                errors=args.errors,
            )
        case "baseline":
            baseline(args.directory, args.repeats)


if __name__ == "__main__":
    main()
