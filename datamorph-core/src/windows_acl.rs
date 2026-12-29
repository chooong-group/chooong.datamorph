//! Windows access-control handling for private staging and replacement.

use std::{
    ffi::OsStr,
    io,
    mem::size_of,
    os::windows::ffi::OsStrExt,
    path::Path,
    ptr::{self, NonNull},
    slice,
};
use windows_sys::Win32::{
    Foundation::{ERROR_ACCESS_DENIED, ERROR_NOT_SUPPORTED, LocalFree},
    Security::{
        ACE_HEADER, ACL, ACL_SIZE_INFORMATION, AclSizeInformation,
        Authorization::{
            ConvertStringSecurityDescriptorToSecurityDescriptorW, GetNamedSecurityInfoW,
            SDDL_REVISION_1, SE_FILE_OBJECT, SetNamedSecurityInfoW,
        },
        DACL_SECURITY_INFORMATION, EqualSid, GetAce, GetAclInformation, GetSecurityDescriptorDacl,
        INHERITED_ACE, OWNER_SECURITY_INFORMATION, PROTECTED_DACL_SECURITY_INFORMATION, PSID,
    },
};

struct Descriptor(NonNull<std::ffi::c_void>);

impl Drop for Descriptor {
    fn drop(&mut self) {
        // SAFETY: this descriptor was allocated by an API documented to use LocalFree.
        unsafe { LocalFree(self.0.as_ptr()) };
    }
}

struct Access {
    _descriptor: Descriptor,
    dacl: NonNull<ACL>,
    owner: PSID,
}

fn wide(path: &OsStr) -> io::Result<Vec<u16>> {
    let mut name: Vec<_> = path.encode_wide().collect();
    if name.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "embedded NUL in Windows path",
        ));
    }
    name.push(0);
    Ok(name)
}

fn status(code: u32) -> io::Result<()> {
    if code == 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(code as i32))
    }
}

fn unsupported() -> io::Error {
    io::Error::from_raw_os_error(ERROR_NOT_SUPPORTED as i32)
}

impl Access {
    fn read(path: &[u16]) -> io::Result<Self> {
        let (mut owner, mut dacl, mut descriptor) =
            (ptr::null_mut(), ptr::null_mut(), ptr::null_mut());
        // SAFETY: path is UTF-16 with a terminal NUL and all requested result pointers are writable.
        status(unsafe {
            GetNamedSecurityInfoW(
                path.as_ptr(),
                SE_FILE_OBJECT,
                OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
                &mut owner,
                ptr::null_mut(),
                &mut dacl,
                ptr::null_mut(),
                &mut descriptor,
            )
        })?;
        let descriptor = Descriptor(NonNull::new(descriptor).ok_or_else(unsupported)?);
        if owner.is_null() {
            return Err(unsupported());
        }
        let dacl = NonNull::new(dacl).ok_or_else(unsupported)?;
        Ok(Self {
            _descriptor: descriptor,
            dacl,
            owner,
        })
    }

    fn same_owner(&self, other: &Self) -> bool {
        // SAFETY: both SIDs are non-null and live inside their owned security descriptors.
        unsafe { EqualSid(self.owner, other.owner) != 0 }
    }

    fn entries(&mut self, freeze: bool) -> io::Result<Vec<Vec<u8>>> {
        let mut info = ACL_SIZE_INFORMATION::default();
        // SAFETY: dacl lives in the descriptor and info has the required size and alignment.
        if unsafe {
            GetAclInformation(
                self.dacl.as_ptr(),
                (&mut info as *mut ACL_SIZE_INFORMATION).cast(),
                size_of::<ACL_SIZE_INFORMATION>() as u32,
                AclSizeInformation,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        let start = self.dacl.as_ptr().cast::<u8>().addr();
        let end = start
            .checked_add(info.AclBytesInUse as usize)
            .ok_or_else(unsupported)?;
        let mut entries = Vec::new();
        for index in 0..info.AceCount {
            let mut address = ptr::null_mut();
            // SAFETY: GetAce returns the address of an entry owned by this live ACL.
            if unsafe { GetAce(self.dacl.as_ptr(), index, &mut address) } == 0 {
                return Err(io::Error::last_os_error());
            }
            let header = address.cast::<ACE_HEADER>();
            let offset = header.addr();
            if offset < start || end.saturating_sub(offset) < size_of::<ACE_HEADER>() {
                return Err(unsupported());
            }
            // SAFETY: the ACL bounds above include the entire entry header.
            let size = usize::from(unsafe { (*header).AceSize });
            if size < size_of::<ACE_HEADER>() || size > end - offset {
                return Err(unsupported());
            }
            if freeze {
                // SAFETY: the descriptor is exclusively borrowed and the header is in bounds.
                unsafe { (*header).AceFlags &= !(INHERITED_ACE as u8) };
            }
            // SAFETY: the entry is wholly inside the live ACL. Copy it before releasing the descriptor.
            entries.push(unsafe { slice::from_raw_parts(address.cast::<u8>(), size) }.to_vec());
        }
        Ok(entries)
    }
}

fn apply(path: &[u16], dacl: NonNull<ACL>, owner: PSID) -> io::Result<()> {
    let flags = DACL_SECURITY_INFORMATION
        | PROTECTED_DACL_SECURITY_INFORMATION
        | if owner.is_null() {
            0
        } else {
            OWNER_SECURITY_INFORMATION
        };
    // SAFETY: path is NUL-terminated, dacl is live and a supplied owner is a live SID.
    status(unsafe {
        SetNamedSecurityInfoW(
            path.as_ptr(),
            SE_FILE_OBJECT,
            flags,
            owner,
            ptr::null_mut(),
            dacl.as_ptr(),
            ptr::null(),
        )
    })
}

pub fn private_directory(path: &Path) -> io::Result<()> {
    let path = wide(path.as_os_str())?;
    // Give the owner and SYSTEM full access and stop inheriting from the parent.
    let sddl = wide(OsStr::new("D:P(A;OICI;FA;;;OW)(A;OICI;FA;;;SY)"))?;
    let mut descriptor = ptr::null_mut();
    // SAFETY: the input is NUL-terminated and the output pointer is writable.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            ptr::null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let descriptor = Descriptor(NonNull::new(descriptor).ok_or_else(unsupported)?);
    let (mut present, mut dacl, mut defaulted) = (0, ptr::null_mut(), 0);
    // SAFETY: the descriptor is live and the output pointers are writable.
    if unsafe {
        GetSecurityDescriptorDacl(
            descriptor.0.as_ptr(),
            &mut present,
            &mut dacl,
            &mut defaulted,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    if present == 0 {
        return Err(unsupported());
    }
    apply(
        &path,
        NonNull::new(dacl).ok_or_else(unsupported)?,
        ptr::null_mut(),
    )
}

pub fn copy(staged: &Path, destination: &Path) -> io::Result<()> {
    let staged = wide(staged.as_os_str())?;
    let destination = wide(destination.as_os_str())?;
    let mut previous = Access::read(&destination)?;
    let current = Access::read(&staged)?;
    // Freeze inherited ACE provenance so Windows cannot reorder the copied entries.
    let expected = previous.entries(true)?;
    let owner = if previous.same_owner(&current) {
        ptr::null_mut()
    } else {
        previous.owner
    };
    apply(&staged, previous.dacl, owner)?;
    let mut verified = Access::read(&staged)?;
    if verified.entries(false)? != expected || !previous.same_owner(&verified) {
        return Err(io::Error::from_raw_os_error(ERROR_ACCESS_DENIED as i32));
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Identity {
    pub(crate) volume: u64,
    pub(crate) file: u128,
}

pub(crate) fn identity(path: &Path) -> io::Result<Identity> {
    use std::{
        fs::OpenOptions,
        os::windows::{fs::OpenOptionsExt, io::AsRawHandle},
    };
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_ID_INFO, FileIdInfo, GetFileInformationByHandleEx,
    };

    let file = OpenOptions::new()
        .access_mode(0)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)?;
    let mut info = FILE_ID_INFO::default();
    // SAFETY: the live directory or file handle and writable typed buffer belong to this call.
    if unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FileIdInfo,
            (&mut info as *mut FILE_ID_INFO).cast(),
            size_of::<FILE_ID_INFO>() as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(Identity {
        volume: info.VolumeSerialNumber,
        file: u128::from_le_bytes(info.FileId.Identifier),
    })
}

/// Ownership of a Windows mutex is thread-affine.
pub(crate) struct PublicationLock(NonNull<std::ffi::c_void>);

impl PublicationLock {
    pub(crate) fn acquire(path: &Path) -> io::Result<Self> {
        use windows_sys::Win32::{
            Foundation::{CloseHandle, WAIT_ABANDONED, WAIT_OBJECT_0},
            System::Threading::{CreateMutexW, INFINITE, WaitForSingleObject},
        };
        let id = identity(path)?;
        let name = wide(OsStr::new(&format!(
            "Global\\DataMorph.Publish.{:x}.{:x}",
            id.volume, id.file
        )))?;
        // SAFETY: the name is terminated and a null attributes pointer requests default security.
        let mutex = NonNull::new(unsafe { CreateMutexW(ptr::null(), 0, name.as_ptr()) })
            .ok_or_else(io::Error::last_os_error)?;
        // SAFETY: local ownership of the handle is guaranteed until wait returns.
        let status = unsafe { WaitForSingleObject(mutex.as_ptr(), INFINITE) };
        if !matches!(status, WAIT_OBJECT_0 | WAIT_ABANDONED) {
            let error = io::Error::last_os_error();
            // SAFETY: ownership of the handle was not transferred and it has not been closed.
            unsafe { CloseHandle(mutex.as_ptr()) };
            return Err(error);
        }
        Ok(Self(mutex))
    }
}

impl Drop for PublicationLock {
    fn drop(&mut self) {
        use windows_sys::Win32::{Foundation::CloseHandle, System::Threading::ReleaseMutex};
        // SAFETY: the lock is !Send, held on this thread, and owns its live handle.
        unsafe {
            ReleaseMutex(self.0.as_ptr());
            CloseHandle(self.0.as_ptr());
        }
    }
}
