"""Process-owned publication locks and destination name checks."""

import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

if sys.platform == "win32":
    from ctypes import WinDLL, WinError
    from ctypes.wintypes import BOOL, DWORD, HANDLE, LPCWSTR, LPVOID

    from chooong.datamorph.rust import windows_publication_identity
else:
    from chooong.datamorph.rust import PublicationLock


@contextmanager
def publication_lock(directory: Path) -> Iterator[None]:
    # Lock the directory identity. All spellings of a target entry must use
    # the same lock, and replacing an entry must not replace its lock.
    if sys.platform == "win32":
        volume, file = windows_publication_identity(directory)
        name = f"Global\\DataMorph.Publish.{volume:x}.{file:x}"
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
        lock = PublicationLock(directory)
        try:
            yield
        finally:
            lock.close()
