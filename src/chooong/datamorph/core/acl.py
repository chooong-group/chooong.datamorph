"""Preserve filesystem-specific access control before publishing output."""

import errno
import os
import sys
from functools import cache
from pathlib import Path

if sys.platform == "darwin":
    from ctypes import CDLL, c_char_p, c_int, c_void_p, get_errno

    _ACL_TYPE_EXTENDED = 0x100
    _ACL_UNSUPPORTED = (errno.ENOTSUP, errno.EOPNOTSUPP)

    @cache
    def _mac_security() -> CDLL:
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

    def _set_darwin_acl(staged: Path, destination: Path | None = None) -> None:
        libc = _mac_security()
        acl = None
        if destination is not None:
            acl = libc.acl_get_link_np(os.fsencode(destination), _ACL_TYPE_EXTENDED)
            if not acl:
                status = get_errno()
                if status in _ACL_UNSUPPORTED:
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
            if libc.acl_set_link_np(os.fsencode(staged), _ACL_TYPE_EXTENDED, acl) != 0:
                status = get_errno()
                if copied or status not in _ACL_UNSUPPORTED:
                    raise OSError(status, os.strerror(status), staged)
        finally:
            libc.acl_free(acl)


if sys.platform == "win32":
    from ctypes import POINTER, WinDLL, WinError, byref, c_void_p
    from ctypes.wintypes import BOOL, DWORD, HLOCAL, LPCWSTR

    _FILE_OBJECT = 1
    _OWNER_INFORMATION = 0x00000001
    _DACL_INFORMATION = 0x00000004
    _PROTECTED_DACL_INFORMATION = 0x80000000
    _SDDL_REVISION = 1

    @cache
    def _windows_security() -> WinDLL:
        api = WinDLL("advapi32", use_last_error=True)
        pointer = POINTER(c_void_p)
        api.GetNamedSecurityInfoW.argtypes = (
            LPCWSTR,
            DWORD,
            DWORD,
            pointer,
            pointer,
            pointer,
            pointer,
            pointer,
        )
        api.GetNamedSecurityInfoW.restype = DWORD
        api.SetNamedSecurityInfoW.argtypes = (
            LPCWSTR,
            DWORD,
            DWORD,
            c_void_p,
            c_void_p,
            c_void_p,
            c_void_p,
        )
        api.SetNamedSecurityInfoW.restype = DWORD
        api.EqualSid.argtypes = (c_void_p, c_void_p)
        api.EqualSid.restype = BOOL
        api.ConvertStringSecurityDescriptorToSecurityDescriptorW.argtypes = (
            LPCWSTR,
            DWORD,
            pointer,
            POINTER(DWORD),
        )
        api.ConvertStringSecurityDescriptorToSecurityDescriptorW.restype = BOOL
        api.GetSecurityDescriptorDacl.argtypes = (
            c_void_p,
            POINTER(BOOL),
            pointer,
            POINTER(BOOL),
        )
        api.GetSecurityDescriptorDacl.restype = BOOL
        return api

    @cache
    def _windows_kernel() -> WinDLL:
        kernel = WinDLL("kernel32", use_last_error=True)
        kernel.LocalFree.argtypes = (HLOCAL,)
        kernel.LocalFree.restype = HLOCAL
        return kernel

    def _apply_windows_dacl(path: Path, dacl: c_void_p, owner: c_void_p | None = None) -> None:
        if not dacl:
            raise OSError(errno.ENOTSUP, "an explicit Windows access ACL is required", path)
        flags = _DACL_INFORMATION | _PROTECTED_DACL_INFORMATION
        if owner is not None:
            flags |= _OWNER_INFORMATION
        error = _windows_security().SetNamedSecurityInfoW(
            os.fspath(path), _FILE_OBJECT, flags, owner, None, dacl, None
        )
        if error:
            raise WinError(error)

    def _read_windows_owner(path: Path, descriptor: c_void_p) -> c_void_p:
        owner = c_void_p()
        error = _windows_security().GetNamedSecurityInfoW(
            os.fspath(path),
            _FILE_OBJECT,
            _OWNER_INFORMATION,
            byref(owner),
            None,
            None,
            None,
            byref(descriptor),
        )
        if error:
            raise WinError(error)
        return owner

    def _copy_windows_acl(staged: Path, destination: Path) -> None:
        api = _windows_security()
        owner, dacl, previous, current = c_void_p(), c_void_p(), c_void_p(), c_void_p()
        error = api.GetNamedSecurityInfoW(
            os.fspath(destination),
            _FILE_OBJECT,
            _OWNER_INFORMATION | _DACL_INFORMATION,
            byref(owner),
            None,
            byref(dacl),
            None,
            byref(previous),
        )
        if error:
            raise WinError(error)
        try:
            staged_owner = _read_windows_owner(staged, current)
            if not owner or not staged_owner:
                raise OSError(
                    errno.ENOTSUP, "the owner SID of a Windows file is required", destination
                )
            _apply_windows_dacl(staged, dacl, None if api.EqualSid(owner, staged_owner) else owner)
        finally:
            _windows_kernel().LocalFree(previous)
            if current:
                _windows_kernel().LocalFree(current)

    def _private_windows_directory(path: Path) -> None:
        api = _windows_security()
        descriptor = c_void_p()
        # The owner and SYSTEM get full access. Files and subdirectories inherit
        # these entries, and the workspace itself stops inheriting from its parent.
        if not api.ConvertStringSecurityDescriptorToSecurityDescriptorW(
            "D:P(A;OICI;FA;;;OW)(A;OICI;FA;;;SY)", _SDDL_REVISION, byref(descriptor), None
        ):
            raise WinError()
        try:
            present, dacl, defaulted = BOOL(), c_void_p(), BOOL()
            if not api.GetSecurityDescriptorDacl(
                descriptor, byref(present), byref(dacl), byref(defaulted)
            ):
                raise WinError()
            _apply_windows_dacl(path, dacl)
        finally:
            _windows_kernel().LocalFree(descriptor)


def _secure_workspace(path: Path) -> None:
    if sys.platform == "win32":
        _private_windows_directory(path)
    elif sys.platform == "darwin":
        _set_darwin_acl(path)


def _set_extended_acl(staged: Path, destination: Path | None) -> None:
    if sys.platform == "win32" and destination is not None:
        _copy_windows_acl(staged, destination)
    elif sys.platform == "darwin":
        _set_darwin_acl(staged, destination)
