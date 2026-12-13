"""Collect resource counters around verified benchmark workloads."""

from __future__ import annotations

import hashlib
import os
import platform
import sys
from dataclasses import dataclass
from importlib.metadata import version
from pathlib import Path
from time import perf_counter, process_time

import polars as pl

if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    class ProcessMemoryCounters(ctypes.Structure):
        _fields_ = [
            ("cb", wintypes.DWORD),
            ("PageFaultCount", wintypes.DWORD),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    def peak_rss() -> int:
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        current = kernel.GetCurrentProcess
        current.argtypes = []
        current.restype = wintypes.HANDLE
        memory = kernel.K32GetProcessMemoryInfo
        memory.argtypes = [wintypes.HANDLE, ctypes.POINTER(ProcessMemoryCounters), wintypes.DWORD]
        memory.restype = wintypes.BOOL
        counters = ProcessMemoryCounters()
        counters.cb = ctypes.sizeof(counters)
        if not memory(current(), ctypes.byref(counters), counters.cb):
            raise ctypes.WinError(ctypes.get_last_error())
        return int(counters.PeakWorkingSetSize)
else:
    import resource

    def peak_rss() -> int:
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return peak if sys.platform == "darwin" else peak * 1024


def digest(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def cgroup() -> Path | None:
    if platform.system() != "Linux":
        return None
    member = Path("/proc/self/cgroup").read_text(encoding="ascii").splitlines()
    root = Path("/sys/fs/cgroup")
    return next(
        (root / line.removeprefix("0::/") for line in member if line.startswith("0::/")),
        None,
    )


def read(group: Path | None, name: str) -> str | None:
    if group is None:
        return None
    path = group / name
    return path.read_text(encoding="ascii").strip() if path.is_file() else None


def count(group: Path | None, name: str, key: str) -> int | None:
    contents = read(group, name)
    if contents is None:
        return None
    for line in contents.splitlines():
        label, value = line.split()
        if label == key:
            return int(value)
    return None


def device_bytes(group: Path | None, key: str) -> int | None:
    contents = read(group, "io.stat")
    if contents is None:
        return None
    return sum(
        int(field.split("=")[1])
        for line in contents.splitlines()
        for field in line.split()[1:]
        if field.startswith(key + "=")
    )


def difference(after: int | None, before: int | None) -> int | None:
    return None if after is None or before is None else after - before


def cpu_model() -> str | None:
    path = Path("/proc/cpuinfo")
    if not path.is_file():
        return platform.processor() or None
    return next(
        (
            value.strip()
            for line in path.read_text(encoding="ascii").splitlines()
            for name, _, value in [line.partition(":")]
            if name.strip() in {"model name", "Hardware"}
        ),
        platform.processor() or None,
    )


@dataclass(frozen=True, slots=True)
class Measurement:
    group: Path | None
    reads: int | None
    writes: int | None
    oom: int | None
    cpu: float
    started: float

    @classmethod
    def start(cls) -> Measurement:
        group = cgroup()
        return cls(
            group,
            device_bytes(group, "rbytes"),
            device_bytes(group, "wbytes"),
            count(group, "memory.events", "oom_kill"),
            process_time(),
            perf_counter(),
        )

    def finish(self, rows: int) -> dict[str, float | int | str | None]:
        seconds = perf_counter() - self.started
        cpu = process_time() - self.cpu
        group = self.group
        peak = peak_rss()
        group_peak = read(group, "memory.peak")
        return {
            "seconds": seconds,
            "rows_s": rows / seconds,
            "process_cpu_seconds": cpu,
            "process_peak_bytes": peak,
            "revision": os.getenv("DATAMORPH_BENCHMARK_REVISION"),
            "datamorph": version("chooong.datamorph"),
            "python": platform.python_version(),
            "pydantic": version("pydantic"),
            "platform": platform.platform(),
            "machine": platform.machine(),
            "cpu_model": os.getenv("DATAMORPH_BENCHMARK_CPU") or cpu_model(),
            "polars": pl.__version__,
            "index": str(pl.get_index_type()),
            "threads": pl.thread_pool_size(),
            "logical_cpus": os.cpu_count(),
            "cpu_max": read(group, "cpu.max"),
            "memory_max": read(group, "memory.max"),
            "swap_max": read(group, "memory.swap.max"),
            "cgroup_peak_bytes": int(group_peak) if group_peak is not None else None,
            "device_read_bytes": difference(device_bytes(group, "rbytes"), self.reads),
            "device_written_bytes": difference(device_bytes(group, "wbytes"), self.writes),
            "oom_kills": difference(count(group, "memory.events", "oom_kill"), self.oom),
        }
