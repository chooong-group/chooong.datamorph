"""Preserve filesystem-specific access control before publishing output."""

import errno
import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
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
    from ctypes import (
        POINTER,
        Structure,
        WinDLL,
        WinError,
        byref,
        c_void_p,
        get_last_error,
        sizeof,
        string_at,
    )
    from ctypes.wintypes import BOOL, BYTE, DWORD, HLOCAL, LPCWSTR, WORD

    FILE_OBJECT = 1
    OWNER_INFORMATION = 0x00000001
    DACL_INFORMATION = 0x00000004
    PROTECTED_DACL_INFORMATION = 0x80000000
    SDDL_REVISION = 1
    ACL_SIZE_INFORMATION = 2
    INHERITED_ACE = 0x10

    class AclSize(Structure):
        _fields_ = [("ace_count", DWORD), ("bytes_in_use", DWORD), ("bytes_free", DWORD)]

    class AceHeader(Structure):
        _fields_ = [("type", BYTE), ("flags", BYTE), ("size", WORD)]

    @dataclass(frozen=True, slots=True)
    class FileSecurity:
        owner: c_void_p
        dacl: c_void_p

    @cache
    def windows_security() -> WinDLL:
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
        api.GetAclInformation.argtypes = (c_void_p, POINTER(AclSize), DWORD, DWORD)
        api.GetAclInformation.restype = BOOL
        api.GetAce.argtypes = (c_void_p, DWORD, pointer)
        api.GetAce.restype = BOOL
        return api

    @cache
    def windows_kernel() -> WinDLL:
        kernel = WinDLL("kernel32", use_last_error=True)
        kernel.LocalFree.argtypes = (HLOCAL,)
        kernel.LocalFree.restype = HLOCAL
        return kernel

    def apply_windows_dacl(path: Path, dacl: c_void_p, owner: c_void_p | None = None) -> None:
        if not dacl:
            raise OSError(errno.ENOTSUP, "an explicit Windows access ACL is required", path)
        flags = DACL_INFORMATION | PROTECTED_DACL_INFORMATION
        if owner is not None:
            flags |= OWNER_INFORMATION
        error = windows_security().SetNamedSecurityInfoW(
            os.fspath(path), FILE_OBJECT, flags, owner, None, dacl, None
        )
        if error:
            raise WinError(error)

    @contextmanager
    def windows_file_security(path: Path) -> Iterator[FileSecurity]:
        owner, dacl, descriptor = c_void_p(), c_void_p(), c_void_p()
        error = windows_security().GetNamedSecurityInfoW(
            os.fspath(path),
            FILE_OBJECT,
            OWNER_INFORMATION | DACL_INFORMATION,
            byref(owner),
            None,
            byref(dacl),
            None,
            byref(descriptor),
        )
        if error:
            raise WinError(error)
        try:
            if not owner or not dacl:
                raise OSError(
                    errno.ENOTSUP, "a Windows owner and explicit access ACL are required", path
                )
            yield FileSecurity(owner, dacl)
        finally:
            windows_kernel().LocalFree(descriptor)

    def access_entries(dacl: c_void_p, *, freeze: bool = False) -> tuple[bytes, ...]:
        api = windows_security()
        info = AclSize()
        if not api.GetAclInformation(dacl, byref(info), sizeof(info), ACL_SIZE_INFORMATION):
            raise WinError(get_last_error())
        entries: list[bytes] = []
        for index in range(info.ace_count):
            address = c_void_p()
            if not api.GetAce(dacl, index, byref(address)):
                raise WinError(get_last_error())
            assert address.value is not None
            header = AceHeader.from_address(address.value)
            if freeze:
                # Windows can move entries that still carry inheritance
                # provenance. Make them explicit without changing their order.
                header.flags &= ~INHERITED_ACE
            entries.append(string_at(address, header.size))
        return tuple(entries)

    def copy_windows_acl(staged: Path, destination: Path) -> None:
        with windows_file_security(destination) as old, windows_file_security(staged) as current:
            expected = access_entries(old.dacl, freeze=True)
            owner = None if windows_security().EqualSid(old.owner, current.owner) else old.owner
            apply_windows_dacl(staged, old.dacl, owner)
            with windows_file_security(staged) as verified:
                if access_entries(verified.dacl) != expected or not windows_security().EqualSid(
                    old.owner, verified.owner
                ):
                    raise OSError(
                        errno.EACCES, "Windows did not preserve the access ACL", destination
                    )

    def private_windows_directory(path: Path) -> None:
        api = windows_security()
        descriptor = c_void_p()
        # The owner and SYSTEM get full access. Files and subdirectories inherit
        # these entries, and the workspace itself stops inheriting from its parent.
        if not api.ConvertStringSecurityDescriptorToSecurityDescriptorW(
            "D:P(A;OICI;FA;;;OW)(A;OICI;FA;;;SY)", SDDL_REVISION, byref(descriptor), None
        ):
            raise WinError(get_last_error())
        try:
            present, dacl, defaulted = BOOL(), c_void_p(), BOOL()
            if not api.GetSecurityDescriptorDacl(
                descriptor, byref(present), byref(dacl), byref(defaulted)
            ):
                raise WinError(get_last_error())
            apply_windows_dacl(path, dacl)
        finally:
            windows_kernel().LocalFree(descriptor)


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
