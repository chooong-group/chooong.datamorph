"""Start one offline, resource-limited worker in Linux namespaces."""

import os
import platform
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from tempfile import TemporaryFile
from time import monotonic, sleep
from typing import Annotated, Final
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field

from chooong.datamorph.core.errors import ResourceLimitError, SecurityError
from chooong.datamorph.core.plugin_api import PluginExecutionError

# Private tmpfs inside the worker, owned by DataMorph maintainers.
# Review this scanner exception before 2027-06-30.
SANDBOX_TMP: Final = "/tmp"  # nosec B108

# The launcher attaches itself before executing bubblewrap. This leaves the parent
# process in its own cgroup and avoids preexec_fn in Polars' multithreaded process.
LAUNCHER: Final = """
import os, resource, sys
cgroup, max_bytes, executable, *args = sys.argv[1:]
with open(cgroup, "w") as control:
    control.write(str(os.getpid()))
limit = int(max_bytes)
resource.setrlimit(resource.RLIMIT_FSIZE, (limit, limit))
resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
os.execv(executable, (executable, *args))
"""


class IsolationLimits(BaseModel):
    """Limits on a single sandboxed batch and its descendants."""

    model_config = ConfigDict(frozen=True, strict=True, extra="forbid")

    memory_bytes: Annotated[int, Field(gt=0)] = 256 * 1024 * 1024
    cpu_millicores: Annotated[int, Field(ge=10, le=1024_000)] = 1000
    tasks: Annotated[int, Field(ge=4)] = 32
    scratch_bytes: Annotated[int, Field(gt=0)] = 8 * 1024 * 1024
    wall_seconds: Annotated[int, Field(gt=0)] = 10
    message_bytes: Annotated[int, Field(gt=0)] = 8 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class LinuxSandbox:
    """A trusted bubblewrap binary, a dedicated runtime tree and a delegated cgroup."""

    bubblewrap: Path
    runtime: Path
    cgroup: Path
    executable: PurePosixPath
    arguments: tuple[str, ...] = ()
    limits: IsolationLimits = IsolationLimits()

    def __post_init__(self) -> None:
        if platform.system() != "Linux":
            raise SecurityError("the Linux sandbox requires Linux")
        runtime = self.runtime.resolve(strict=True)
        cgroup = self.cgroup.resolve(strict=True)
        if runtime == Path("/") or not runtime.is_dir():
            raise SecurityError("provide a dedicated sandbox runtime tree")
        if (
            not cgroup.is_relative_to("/sys/fs/cgroup")
            or not (cgroup / "cgroup.subtree_control").is_file()
        ):
            raise SecurityError("provide a delegated cgroup v2 directory")
        if not self.bubblewrap.is_absolute() or not os.access(self.bubblewrap, os.X_OK):
            raise SecurityError("provide an absolute path to the host's bubblewrap executable")
        if not self.executable.is_absolute() or ".." in self.executable.parts:
            raise SecurityError("the worker executable must be an absolute path inside the runtime")
        object.__setattr__(self, "runtime", runtime)
        object.__setattr__(self, "cgroup", cgroup)

    def __call__(self, request: bytes) -> bytes:
        limits = self.limits
        if len(request) > limits.message_bytes:
            raise ResourceLimitError("sandbox request exceeds the message limit")
        job = self.cgroup / f"datamorph-{uuid4().hex}"
        try:
            job.mkdir(mode=0o700)
            try:
                self.configure(job)
                return self.exchange(request, job)
            finally:
                self.cleanup(job)
        except OSError:
            raise PluginExecutionError(
                "could not configure or clean up the Linux sandbox"
            ) from None

    def configure(self, job: Path) -> None:
        limits = self.limits
        for file, value in (
            ("memory.max", str(limits.memory_bytes)),
            ("memory.swap.max", "0"),
            ("memory.oom.group", "1"),
            ("cpu.max", f"{limits.cpu_millicores * 100} 100000"),
            ("pids.max", str(limits.tasks)),
        ):
            (job / file).write_text(value, encoding="ascii")
        if not os.access(job / "cgroup.kill", os.W_OK):
            raise SecurityError("the delegated group must support cgroup.kill")

    @staticmethod
    def cleanup(job: Path) -> None:
        if "populated 1" in (job / "cgroup.events").read_text(encoding="ascii"):
            (job / "cgroup.kill").write_text("1", encoding="ascii")
            deadline = monotonic() + 2
            while "populated 1" in (job / "cgroup.events").read_text(encoding="ascii"):
                if monotonic() >= deadline:
                    raise PluginExecutionError("sandbox tasks did not exit after cgroup.kill")
                sleep(0.01)
        job.rmdir()

    def exchange(self, request: bytes, job: Path) -> bytes:
        with TemporaryFile() as output:
            try:
                result = subprocess.run(
                    self.command(job),
                    input=request,
                    stdout=output,
                    stderr=subprocess.DEVNULL,
                    env={},
                    cwd="/",
                    timeout=self.limits.wall_seconds,
                    check=False,
                )
            except subprocess.TimeoutExpired:
                raise ResourceLimitError("sandbox batch exceeded its wall-clock limit") from None
            if result.returncode:
                raise PluginExecutionError("sandbox worker exited unsuccessfully")
            output.seek(0)
            payload = output.read(self.limits.message_bytes + 1)
            if len(payload) > self.limits.message_bytes:
                raise ResourceLimitError("sandbox response exceeds the message limit")
            return payload

    def command(self, job: Path) -> tuple[str, ...]:
        limits = self.limits
        return (
            sys.executable,
            "-I",
            "-S",
            "-c",
            LAUNCHER,
            str(job / "cgroup.procs"),
            str(limits.message_bytes + 1),
            str(self.bubblewrap),
            "--unshare-all",
            "--unshare-user",
            "--disable-userns",
            "--die-with-parent",
            "--new-session",
            "--cap-drop",
            "ALL",
            "--clearenv",
            "--setenv",
            "LANG",
            "C.UTF-8",
            "--ro-bind",
            str(self.runtime),
            "/",
            "--proc",
            "/proc",
            "--dev",
            "/dev",
            "--size",
            str(limits.scratch_bytes),
            "--tmpfs",
            SANDBOX_TMP,
            "--chdir",
            "/",
            "--",
            str(self.executable),
            *self.arguments,
        )
