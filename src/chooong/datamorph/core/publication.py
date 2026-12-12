"""Process-owned publication locks and destination name checks."""

import errno
import os
import stat
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from chooong.datamorph.core.acl import _set_extended_acl

if sys.platform == "win32":
    from ctypes import WinDLL, WinError
    from ctypes.wintypes import BOOL, DWORD, HANDLE, LPCWSTR, LPVOID
else:
    from fcntl import LOCK_EX, flock


if sys.platform == "linux":

    def _set_linux_acl(staged: Path, destination: Path | None) -> None:
        attribute = "system.posix_acl_access"
        acl = None
        expected_absence = (errno.ENODATA, errno.ENOTSUP)
        if destination is not None:
            try:
                acl = os.getxattr(destination, attribute, follow_symlinks=False)
            except OSError as exc:
                if exc.errno not in expected_absence:
                    raise
        if acl is not None:
            os.setxattr(staged, attribute, acl, follow_symlinks=False)
            return
        try:
            os.removexattr(staged, attribute, follow_symlinks=False)
        except OSError as exc:
            if exc.errno not in expected_absence:
                raise


def _set_publication_permissions(
    staged: Path, previous: os.stat_result | None, destination: Path
) -> None:
    if os.name != "posix":
        _set_extended_acl(staged, destination if previous is not None else None)
        return
    if previous is None:
        if sys.platform == "linux":
            _set_linux_acl(staged, None)
        staged.chmod(0o600)
        _set_extended_acl(staged, None)
        return
    current = staged.stat()
    if (current.st_uid, current.st_gid) != (previous.st_uid, previous.st_gid):
        os.chown(staged, previous.st_uid, previous.st_gid)
    if sys.platform == "linux":
        _set_linux_acl(staged, destination)
    # A data artifact has no use for setuid, setgid or sticky bits.
    staged.chmod(stat.S_IMODE(previous.st_mode) & 0o777)
    _set_extended_acl(staged, destination)


@contextmanager
def _publication_lock(directory: Path) -> Iterator[None]:
    # Lock the directory identity. All spellings of a target entry must use
    # the same lock, and replacing an entry must not replace its lock.
    if sys.platform == "win32":
        info = directory.stat()
        name = f"Global\\DataMorph.Publish.{info.st_dev:x}.{info.st_ino:x}"
        kernel = WinDLL("kernel32", use_last_error=True)
        kernel.CreateMutexW.argtypes = (LPVOID, BOOL, LPCWSTR)
        kernel.CreateMutexW.restype = HANDLE
        kernel.WaitForSingleObject.argtypes = (HANDLE, DWORD)
        kernel.WaitForSingleObject.restype = DWORD
        kernel.ReleaseMutex.argtypes = (HANDLE,)
        kernel.ReleaseMutex.restype = BOOL
        kernel.CloseHandle.argtypes = (HANDLE,)
        kernel.CloseHandle.restype = BOOL
        mutex = kernel.CreateMutexW(None, False, name)
        if not mutex:
            raise WinError()
        try:
            # WAIT_OBJECT_0 and WAIT_ABANDONED both confer ownership.
            if kernel.WaitForSingleObject(mutex, 0xFFFFFFFF) not in (0, 0x80):
                raise WinError()
            try:
                yield
            finally:
                kernel.ReleaseMutex(mutex)
        finally:
            kernel.CloseHandle(mutex)
    else:
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            flock(fd, LOCK_EX)
            yield
        finally:
            os.close(fd)


def _entry_exists(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def _probe_entry(first: Path, second: Path) -> bool:
    with first.open("xb"):
        pass
    try:
        return _entry_exists(second)
    finally:
        first.unlink()


def _missing_names_alias(directory: Path, first: str, second: str) -> bool:
    # Probe the names with their full spelling inside a private child. Check
    # inheritance with a short mixed-case marker, including on per-directory
    # case-sensitive filesystems.
    with TemporaryDirectory(prefix=".datamorph-Case-", dir=directory) as path:
        private = Path(path)
        parent_folds = _entry_exists(private.with_name(private.name.replace("-Case-", "-case-")))
        child_folds = _probe_entry(private / "Case", private / "case")
        aliases = _probe_entry(private / first, private / second)
        if parent_folds == child_folds:
            return aliases
        # A mount can choose a different default for new directories. Test
        # directly there with an exclusive, randomly namespaced sibling.
        prefix = private.name + "-"
        return _probe_entry(directory / (prefix + first), directory / (prefix + second))
