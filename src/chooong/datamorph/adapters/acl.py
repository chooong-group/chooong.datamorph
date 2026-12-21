"""Preserve filesystem-specific access control before publishing output."""

import errno
import os
import sys
from functools import cache
from pathlib import Path

if sys.platform == "darwin":
    from ctypes import CDLL, c_char_p, c_int, c_void_p, get_errno

    ACL_TYPE_EXTENDED = 0x100
    ACL_UNSUPPORTED = (errno.ENOTSUP, errno.EOPNOTSUPP)

    @cache
    def mac_security() -> CDLL:
        libc = CDLL(None, use_errno=True)
        libc.acl_get_link_np.argtypes = (c_char_p, c_int)
        libc.acl_get_link_np.restype = c_void_p
        libc.acl_set_link_np.argtypes = (c_char_p, c_int, c_void_p)
        libc.acl_set_link_np.restype = c_int
        libc.acl_init.argtypes = (c_int,)
        libc.acl_init.restype = c_void_p
        libc.acl_free.argtypes = (c_void_p,)
        libc.acl_free.restype = c_int
        return libc

    def set_darwin_acl(staged: Path, destination: Path | None = None) -> None:
        libc = mac_security()
        acl = None
        if destination is not None:
            acl = libc.acl_get_link_np(os.fsencode(destination), ACL_TYPE_EXTENDED)
            if not acl:
                status = get_errno()
                if status in ACL_UNSUPPORTED:
                    return
                if status != errno.ENOENT:
                    raise OSError(status, os.strerror(status), destination)
                # APFS also returns ENOENT for an existing file without an ACL.
                destination.lstat()
        copied = bool(acl)
        if not acl:
            acl = libc.acl_init(0)
            if not acl:
                status = get_errno()
                raise OSError(status, os.strerror(status), staged)
        try:
            if libc.acl_set_link_np(os.fsencode(staged), ACL_TYPE_EXTENDED, acl) != 0:
                status = get_errno()
                if copied or status not in ACL_UNSUPPORTED:
                    raise OSError(status, os.strerror(status), staged)
        finally:
            libc.acl_free(acl)


if sys.platform == "win32":
    from chooong.datamorph.rust import copy_windows_acl, private_windows_directory


def secure_workspace(path: Path) -> None:
    if sys.platform == "win32":
        private_windows_directory(path)
    elif sys.platform == "darwin":
        set_darwin_acl(path)


def set_extended_acl(staged: Path, destination: Path | None) -> None:
    if sys.platform == "win32" and destination is not None:
        copy_windows_acl(staged, destination)
    elif sys.platform == "darwin":
        set_darwin_acl(staged, destination)
