//! POSIX access rules for a staged replacement.

use std::fs::{File, Permissions};
use std::io;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;

pub fn prepare_permissions(
    staged: &File,
    staged_path: &Path,
    previous: Option<&Path>,
    durable: bool,
) -> io::Result<()> {
    let mode = if let Some(previous) = previous {
        let old = previous.symlink_metadata()?;
        if !old.is_file() {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        let current = staged.metadata()?;
        if (current.uid(), current.gid()) != (old.uid(), old.gid()) {
            std::os::unix::fs::fchown(staged, Some(old.uid()), Some(old.gid()))?;
        }
        old.mode() & 0o777
    } else {
        0o600
    };

    #[cfg(target_os = "linux")]
    linux_acl::apply(staged, previous)?;
    staged.set_permissions(Permissions::from_mode(mode))?;
    #[cfg(target_os = "macos")]
    mac_acl::apply(staged_path, previous)?;
    #[cfg(not(target_os = "macos"))]
    let _ = staged_path;
    if durable {
        staged.sync_all()?;
    }
    Ok(())
}

pub fn secure_staging_directory(path: &Path) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    mac_acl::apply(path, None)?;
    std::fs::set_permissions(path, Permissions::from_mode(0o700))
}

#[cfg(target_os = "linux")]
mod linux_acl {
    use std::{ffi::CString, fs::File, io, os::fd::AsRawFd, os::unix::ffi::OsStrExt, path::Path};

    const ACCESS: &std::ffi::CStr = c"system.posix_acl_access";

    fn absent(error: &io::Error) -> bool {
        matches!(error.raw_os_error(), Some(libc::ENODATA | libc::ENOTSUP))
    }

    pub(super) fn apply(staged: &File, previous: Option<&Path>) -> io::Result<()> {
        if let Some(previous) = previous {
            let path = CString::new(previous.as_os_str().as_bytes())?;
            // Linux caps xattr values at XATTR_SIZE_MAX. Read once to get a consistent ACL.
            let mut acl = vec![0_u8; 65_536];
            // SAFETY: path and attribute are NUL-terminated and acl has the advertised capacity.
            let size = unsafe {
                libc::lgetxattr(
                    path.as_ptr(),
                    ACCESS.as_ptr(),
                    acl.as_mut_ptr().cast(),
                    acl.len(),
                )
            };
            if size >= 0 {
                // SAFETY: the live descriptor and ACL bytes remain valid throughout the call.
                let result = unsafe {
                    libc::fsetxattr(
                        staged.as_raw_fd(),
                        ACCESS.as_ptr(),
                        acl.as_ptr().cast(),
                        size as usize,
                        0,
                    )
                };
                return if result == 0 {
                    Ok(())
                } else {
                    Err(io::Error::last_os_error())
                };
            }
            let error = io::Error::last_os_error();
            if !absent(&error) {
                return Err(error);
            }
        }
        // SAFETY: the file descriptor is live and the attribute name is NUL-terminated.
        if unsafe { libc::fremovexattr(staged.as_raw_fd(), ACCESS.as_ptr()) } != 0 {
            let error = io::Error::last_os_error();
            if !absent(&error) {
                return Err(error);
            }
        }
        Ok(())
    }
}

#[cfg(target_os = "macos")]
mod mac_acl {
    use std::{ffi::CString, io, os::unix::ffi::OsStrExt, path::Path, ptr::NonNull};

    const EXTENDED: libc::c_int = 0x100;

    unsafe extern "C" {
        fn acl_get_link_np(path: *const libc::c_char, kind: libc::c_int) -> *mut libc::c_void;
        fn acl_set_link_np(
            path: *const libc::c_char,
            kind: libc::c_int,
            acl: *mut libc::c_void,
        ) -> libc::c_int;
        fn acl_init(count: libc::c_int) -> *mut libc::c_void;
        fn acl_free(acl: *mut libc::c_void) -> libc::c_int;
    }

    struct Acl(NonNull<libc::c_void>);

    impl Drop for Acl {
        fn drop(&mut self) {
            // SAFETY: this wrapper uniquely owns the ACL returned by the platform.
            unsafe { acl_free(self.0.as_ptr()) };
        }
    }

    pub(super) fn apply(staged: &Path, previous: Option<&Path>) -> io::Result<()> {
        let mut old = None;
        if let Some(previous) = previous {
            let name = CString::new(previous.as_os_str().as_bytes())?;
            // SAFETY: the name is NUL-terminated and EXTENDED is the Darwin ACL type.
            old = NonNull::new(unsafe { acl_get_link_np(name.as_ptr(), EXTENDED) }).map(Acl);
            if old.is_none() {
                let error = io::Error::last_os_error();
                match error.raw_os_error() {
                    Some(libc::ENOTSUP | libc::EOPNOTSUPP) => return Ok(()),
                    // APFS also uses ENOENT when the existing file has no extended ACL.
                    Some(libc::ENOENT) => {
                        previous.symlink_metadata()?;
                    }
                    _ => return Err(error),
                }
            }
        }
        let copied = old.is_some();
        let acl = match old {
            Some(acl) => acl,
            // SAFETY: zero requests a valid empty ACL owned by the caller.
            None => NonNull::new(unsafe { acl_init(0) })
                .map(Acl)
                .ok_or_else(io::Error::last_os_error)?,
        };
        let name = CString::new(staged.as_os_str().as_bytes())?;
        // SAFETY: the path is NUL-terminated and the ACL stays live throughout the call.
        if unsafe { acl_set_link_np(name.as_ptr(), EXTENDED, acl.0.as_ptr()) } != 0 {
            let error = io::Error::last_os_error();
            if copied || !matches!(error.raw_os_error(), Some(libc::ENOTSUP | libc::EOPNOTSUPP)) {
                return Err(error);
            }
        }
        Ok(())
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::{fs, os::fd::AsRawFd};

    use super::*;

    #[test]
    fn linux_publication_copies_explicit_acl_and_removes_it_for_new_files() {
        let directory = tempfile::tempdir().unwrap();
        let old_path = directory.path().join("old");
        let staged_path = directory.path().join("staged");
        let old = File::create(&old_path).unwrap();
        let staged = File::create(&staged_path).unwrap();
        let attribute = c"system.posix_acl_access";
        // Linux POSIX ACL xattr version 2. Add read access for one synthetic UID
        // in addition to the required owner, group, mask and other entries.
        let mut acl = 2_u32.to_le_bytes().to_vec();
        for (tag, mode, id) in [
            (1_u16, 6_u16, u32::MAX),
            (2, 4, 12_345),
            (4, 0, u32::MAX),
            (16, 4, u32::MAX),
            (32, 0, u32::MAX),
        ] {
            acl.extend(tag.to_le_bytes());
            acl.extend(mode.to_le_bytes());
            acl.extend(id.to_le_bytes());
        }
        // SAFETY: the live fd and the specified ACL's allocated bytes are valid.
        assert_eq!(
            unsafe {
                libc::fsetxattr(
                    old.as_raw_fd(),
                    attribute.as_ptr(),
                    acl.as_ptr().cast(),
                    acl.len(),
                    0,
                )
            },
            0,
            "{}",
            io::Error::last_os_error()
        );
        fs::set_permissions(&old_path, Permissions::from_mode(0o4640)).unwrap();

        prepare_permissions(&staged, &staged_path, Some(&old_path), true).unwrap();
        assert_eq!(staged.metadata().unwrap().mode() & 0o7777, 0o640);
        let mut actual = vec![0_u8; acl.len()];
        // SAFETY: the attribute is constant and the output buffer covers its advertised length.
        assert_eq!(
            unsafe {
                libc::fgetxattr(
                    staged.as_raw_fd(),
                    attribute.as_ptr(),
                    actual.as_mut_ptr().cast(),
                    actual.len(),
                )
            },
            acl.len() as isize
        );
        assert_eq!(actual, acl);

        prepare_permissions(&staged, &staged_path, None, false).unwrap();
        assert_eq!(staged.metadata().unwrap().mode() & 0o7777, 0o600);
        // SAFETY: a null buffer with length zero requests only the attribute size.
        assert_eq!(
            unsafe {
                libc::fgetxattr(
                    staged.as_raw_fd(),
                    attribute.as_ptr(),
                    std::ptr::null_mut(),
                    0,
                )
            },
            -1
        );
        assert_eq!(
            io::Error::last_os_error().raw_os_error(),
            Some(libc::ENODATA)
        );
    }
}
