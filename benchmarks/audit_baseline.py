"""Reproduce the Phase 1 clean-input baseline on a capped Linux x86-64 runner."""

# ruff: noqa: T201
from __future__ import annotations

import argparse
import hashlib
import json
import platform
import resource
from itertools import chain
from pathlib import Path
from statistics import median, pstdev, quantiles
from time import perf_counter
from typing import Final

import polars as pl
from text_formats import _Format, _payloads, _verify, generate

from chooong import datamorph
from chooong.datamorph import Pipeline, PipelineConfig

_ROWS: Final = 1_000_000
_CGROUP: Final = Path("/sys/fs/cgroup")
_SCHEMA: Final = {"id": pl.UInt64, "value": pl.String, "payload": pl.String}
_FORMATS: Final = ("csv", "ndjson", "parquet")
_WARM_UP: Final = 0
_MIN_REPEATS: Final = 10


def _read_cgroup(name: str) -> str:
    return (_CGROUP / name).read_text(encoding="ascii").strip()


def _metrics() -> dict[str, int]:
    result = {
        f"memory_{key}": int(value)
        for key, value in (line.split() for line in _read_cgroup("memory.events").splitlines())
    }
    result["cpu_usage_usec"] = int(_read_cgroup("cpu.stat").splitlines()[0].split()[1])
    counters = [item for line in _read_cgroup("io.stat").splitlines() for item in line.split()[1:]]
    for key in ("rbytes", "wbytes"):
        result[key] = sum(
            int(value) for item in counters for name, value in [item.split("=")] if name == key
        )
    return result


def _digest(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def _prepare(root: Path) -> None:
    for kind in _Format:
        generate(kind, root / f"input.{kind}", _ROWS, 0)
    pl.scan_ndjson(root / "input.ndjson", schema=_SCHEMA).sink_parquet(root / "input.parquet")
    (root / "inputs.json").write_text(
        json.dumps({fmt: _digest(root / f"input.{fmt}") for fmt in _FORMATS}) + "\n",
        encoding="utf-8",
    )


def _datamorph(fmt: str, source: Path, target: Path) -> None:
    source_config: dict[str, object] = {"format": fmt, "path": source}
    if fmt != "parquet":
        source_config["schema"] = [
            {"name": name, "dtype": str(dtype)} for name, dtype in _SCHEMA.items()
        ]
    config = PipelineConfig.model_validate(
        {
            "schema_version": 1,
            "source": source_config,
            "steps": [
                {
                    "id": "cast",
                    "plugin": "core.cast",
                    "inputs": {"value": "value"},
                    "output": "value",
                    "params": {"dtype": "Int64"},
                }
            ],
            "sink": {"format": fmt, "path": target},
        }
    )
    report = Pipeline(config).compile().run()
    if (report.input_rows, report.output_rows, report.rejected_rows) != (_ROWS, _ROWS, 0):
        raise ValueError(f"unexpected benchmark row balance: {report}")


def _direct(fmt: str, source: Path, target: Path) -> None:
    match fmt:
        case "csv":
            frame = pl.scan_csv(source, schema=_SCHEMA)
        case "ndjson":
            frame = pl.scan_ndjson(source, schema=_SCHEMA)
        case "parquet":
            frame = pl.scan_parquet(source, glob=False, hive_partitioning=False, parallel="none")
        case _:
            raise ValueError(f"unknown benchmark format: {fmt}")
    checked = frame.with_columns(pl.col("value").cast(pl.Int64, strict=True))
    match fmt:
        case "csv":
            checked.sink_csv(target, quote_style="always", line_terminator="\r\n")
        case "ndjson":
            checked.sink_ndjson(target)
        case "parquet":
            checked.sink_parquet(target, row_group_size=8192, engine="streaming")


def _verify_parquet(target: Path) -> None:
    payloads = _payloads()
    batches = pl.scan_parquet(target, glob=False).collect_batches(engine="streaming")
    rows = chain.from_iterable(batch.iter_rows() for batch in batches)
    for index, row in zip(range(_ROWS), rows, strict=True):
        if row != (index, index + 1, payloads[index % len(payloads)]):
            raise ValueError(f"unexpected Parquet result at record {index}")


def _measure(root: Path, fmt: str, variant: str, revision: str, repeat: int) -> None:
    cpu = _read_cgroup("cpu.max")
    quota, period = map(int, cpu.split())
    memory = int(_read_cgroup("memory.max"))
    swap = int(_read_cgroup("memory.swap.max"))
    if (
        platform.system() != "Linux"
        or platform.machine() != "x86_64"
        or quota != period
        or memory != 1 << 30
        or swap
        or pl.thread_pool_size() != 1
    ):
        raise RuntimeError("expected Linux x86-64, one CPU, one Polars thread, 1 GiB RAM, no swap")
    source, target = root / f"input.{fmt}", root / f"result.{fmt}"
    if variant != "polars" and not Path(str(datamorph.__file__)).is_relative_to(
        Path("/opt") / variant
    ):
        raise RuntimeError(f"benchmark is running the wrong DataMorph wheel for {variant}")
    if target.exists():
        raise FileExistsError(target)
    before = _metrics()
    start = perf_counter()
    (_direct if variant == "polars" else _datamorph)(fmt, source, target)
    seconds = perf_counter() - start
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    peak = int(_read_cgroup("memory.peak"))
    after = _metrics()
    if fmt == "parquet":
        _verify_parquet(target)
    else:
        _verify(_Format(fmt), target, None, _ROWS, 0)
    inputs = json.loads((root / "inputs.json").read_text(encoding="utf-8"))
    print(
        json.dumps(
            {
                "format": fmt,
                "variant": variant,
                "revision": revision,
                "repeat": repeat,
                "warm_up": repeat == _WARM_UP,
                "seconds": seconds,
                "rows_per_second": _ROWS / seconds,
                "rows": _ROWS,
                "rejected": 0,
                "input_bytes": source.stat().st_size,
                "output_bytes": target.stat().st_size,
                "input_sha256": inputs[fmt],
                "output_sha256": _digest(target),
                "process_peak_bytes": rss,
                "cgroup_peak_bytes": peak,
                "cgroup_delta": {key: value - before[key] for key, value in after.items()},
                "cpu_max": cpu,
                "memory_max": memory,
                "swap_max": swap,
                "python": platform.python_version(),
                "polars": pl.__version__,
                "polars_index": str(pl.get_index_type()),
                "polars_threads": pl.thread_pool_size(),
                "system": platform.platform(),
                "cpu_model": next(
                    line.partition(":")[2].strip()
                    for line in Path("/proc/cpuinfo").read_text().splitlines()
                    if line.startswith("model name")
                ),
                "package": "polars" if variant == "polars" else str(datamorph.__file__),
            }
        )
    )
    target.unlink()


def _summarize(path: Path) -> None:
    samples = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    summary = []
    for fmt in _FORMATS:
        for variant in ("baseline", "candidate", "polars"):
            group = [s for s in samples if s["format"] == fmt and s["variant"] == variant]
            measured = [s for s in group if not s["warm_up"]]
            if len(measured) < _MIN_REPEATS or len(group) - len(measured) != 1:
                raise ValueError(f"incomplete benchmark samples for {fmt}/{variant}")
            seconds = [s["seconds"] for s in measured]
            percentiles = quantiles(seconds, n=10, method="inclusive")
            summary.append(
                {
                    "format": fmt,
                    "variant": variant,
                    "n": len(measured),
                    "median_s": median(seconds),
                    "stdev_s": pstdev(seconds),
                    "p10_s": percentiles[0],
                    "p90_s": percentiles[-1],
                    "median_rss_bytes": median(s["process_peak_bytes"] for s in measured),
                }
            )
    print(json.dumps(summary, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("prepare").add_argument("root", type=Path)
    commands.add_parser("summarize").add_argument("samples", type=Path)
    measure = commands.add_parser("measure")
    measure.add_argument("root", type=Path)
    measure.add_argument("format", choices=_FORMATS)
    measure.add_argument("variant", choices=("baseline", "candidate", "polars"))
    measure.add_argument("revision")
    measure.add_argument("repeat", type=int)
    args = parser.parse_args()
    match args.command:
        case "prepare":
            _prepare(args.root)
        case "summarize":
            _summarize(args.samples)
        case "measure":
            _measure(args.root, args.format, args.variant, args.revision, args.repeat)


if __name__ == "__main__":
    main()
