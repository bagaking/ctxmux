//! The OS owns these volatile pages after the publishing process exits. This
//! leaf owns only the mapping. Naming, resource funding, and record authority
//! belong to the caller holding the original state-directory lock.

#![cfg(unix)]

#[cfg(not(target_has_atomic = "64"))]
compile_error!("published output requires process-shared 64-bit atomic memory");

use std::{
    ffi::CStr,
    fs::File,
    io,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::fs::MetadataExt,
    },
    ptr::NonNull,
    sync::atomic::{AtomicU64, Ordering},
};

pub struct SharedMemory {
    pointer: NonNull<u8>,
    len: usize,
    #[cfg(target_os = "linux")]
    file: File,
}

// All accesses use atomic cells, including raw byte copies. No reference to
// the mapped region escapes, and the owning values keep it mapped.
unsafe impl Send for SharedMemory {}
unsafe impl Sync for SharedMemory {}

impl SharedMemory {
    pub fn create(name: &CStr, len: usize) -> io::Result<Self> {
        let length = libc::off_t::try_from(len).map_err(|_| io::ErrorKind::InvalidInput)?;
        if length <= 0 || !len.is_multiple_of(size_of::<u64>()) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let file = open(name, libc::O_CREAT | libc::O_EXCL | libc::O_RDWR)?;
        // SAFETY: the descriptor belongs to this new object, which has no
        // mapping or published name in the caller's state until initialization.
        if unsafe { libc::ftruncate(file.as_raw_fd(), length) } != 0 {
            let failure = io::Error::last_os_error();
            unlink(name)?;
            return Err(failure);
        }
        Self::map(file).inspect_err(|_| {
            let _ = unlink(name);
        })
    }

    pub fn open(name: &CStr) -> io::Result<Option<Self>> {
        let file = match open(name, libc::O_RDWR) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        // The caller owns the namespace lock. An earlier owner could die
        // between shm_open and sizing the object, before any bytes can exist.
        if Self::validate_file(&file)? == 0 {
            unlink(name)?;
            return Ok(None);
        }
        Self::map(file).map(Some)
    }

    fn validate_file(file: &File) -> io::Result<usize> {
        let metadata = file.metadata()?;
        // SAFETY: geteuid has no arguments or memory effects.
        let owner = unsafe { libc::geteuid() };
        if metadata.uid() != owner || metadata.mode() & 0o777 != 0o600 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "unowned shared memory object",
            ));
        }
        usize::try_from(metadata.len()).map_err(|_| io::ErrorKind::InvalidData.into())
    }

    fn map(file: File) -> io::Result<Self> {
        let len = Self::validate_file(&file)?;
        if len == 0 || !len.is_multiple_of(size_of::<u64>()) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        // SAFETY: the verified descriptor is kept until mmap returns. mmap
        // retains a reference to the object after closing the descriptor.
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if address == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let Some(pointer) = NonNull::new(address.cast::<u8>()) else {
            // SAFETY: mmap returned this mapping even though Rust cannot own
            // it as NonNull, so release it before returning an error.
            unsafe { libc::munmap(address, len) };
            return Err(io::ErrorKind::InvalidData.into());
        };
        Ok(Self {
            pointer,
            len,
            #[cfg(target_os = "linux")]
            file,
        })
    }

    /// Fund the complete range before a Linux tmpfs mapping can fault on it.
    /// Darwin's POSIX shared objects are backed by the VM object itself.
    pub fn reserve(&self, start: usize, len: usize) -> io::Result<()> {
        assert!(start <= self.len && len <= self.len - start);
        #[cfg(target_os = "linux")]
        {
            // SAFETY: arguments address a checked range of this live object.
            // posix_fallocate returns errno directly, without altering size.
            let errno = unsafe {
                libc::posix_fallocate(
                    self.file.as_raw_fd(),
                    libc::off_t::try_from(start).expect("validated mapping length"),
                    libc::off_t::try_from(len).expect("validated mapping length"),
                )
            };
            if errno != 0 {
                return Err(io::Error::from_raw_os_error(errno));
            }
        }
        Ok(())
    }

    /// Length in bytes of the live mapping.
    pub fn byte_len(&self) -> usize {
        self.len
    }

    pub fn read_bytes(&self, start: usize, bytes: &mut [u8]) {
        assert!(start <= self.len && bytes.len() <= self.len - start);
        let mut offset = start;
        let mut remaining = bytes;
        while !remaining.is_empty() {
            let relative = offset % size_of::<u64>();
            let bytes_in_word = remaining.len().min(size_of::<u64>() - relative);
            let value = self
                .cursor(offset - relative)
                .load(Ordering::Relaxed)
                .to_ne_bytes();
            remaining[..bytes_in_word].copy_from_slice(&value[relative..relative + bytes_in_word]);
            remaining = &mut remaining[bytes_in_word..];
            offset += bytes_in_word;
        }
    }

    pub fn write_bytes(&mut self, start: usize, bytes: &[u8]) {
        assert!(start <= self.len && bytes.len() <= self.len - start);
        let mut offset = start;
        let mut remaining = bytes;
        while !remaining.is_empty() {
            let relative = offset % size_of::<u64>();
            let bytes_in_word = remaining.len().min(size_of::<u64>() - relative);
            let cell = self.cursor(offset - relative);
            if bytes_in_word == size_of::<u64>() {
                cell.store(
                    u64::from_ne_bytes(remaining[..bytes_in_word].try_into().unwrap()),
                    Ordering::Relaxed,
                );
            } else {
                let _ = cell.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                    let mut bytes = value.to_ne_bytes();
                    bytes[relative..relative + bytes_in_word]
                        .copy_from_slice(&remaining[..bytes_in_word]);
                    Some(u64::from_ne_bytes(bytes))
                });
            }
            remaining = &remaining[bytes_in_word..];
            offset += bytes_in_word;
        }
    }

    pub fn load_cursor(&self, offset: usize) -> u64 {
        self.cursor(offset).load(Ordering::Acquire)
    }

    pub fn store_cursor(&mut self, offset: usize, cursor: u64) {
        self.cursor(offset).store(cursor, Ordering::Release);
    }

    fn cursor(&self, offset: usize) -> &AtomicU64 {
        assert!(offset.is_multiple_of(std::mem::align_of::<AtomicU64>()));
        assert!(offset <= self.len && std::mem::size_of::<AtomicU64>() <= self.len - offset);
        // SAFETY: mmap is at least page-aligned. The verified offset is
        // aligned and inside the mapped bytes. Cursor fields are reserved by
        // the record layout and accessed as atomic u64s.
        unsafe { AtomicU64::from_ptr(self.pointer.as_ptr().add(offset).cast()) }
    }
}

impl Drop for SharedMemory {
    fn drop(&mut self) {
        // SAFETY: this value owns the live mapping returned by mmap.
        unsafe { libc::munmap(self.pointer.as_ptr().cast(), self.len) };
    }
}

pub fn unlink(name: &CStr) -> io::Result<()> {
    // SAFETY: name is a NUL-terminated string and remains live for the call.
    if unsafe { libc::shm_unlink(name.as_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn open(name: &CStr, flags: libc::c_int) -> io::Result<File> {
    // SAFETY: name and mode match shm_open's C argument contract.
    let raw = unsafe { libc::shm_open(name.as_ptr(), flags, 0o600 as libc::c_uint) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: shm_open returned one fresh descriptor owned by this call.
    Ok(File::from(unsafe { OwnedFd::from_raw_fd(raw) }))
}

#[cfg(test)]
mod tests {
    use std::{
        ffi::CString,
        time::{SystemTime, UNIX_EPOCH},
    };

    use super::{SharedMemory, unlink};

    struct Cleanup(CString);

    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = unlink(&self.0);
        }
    }

    #[test]
    fn finished_cursor_and_unaligned_bytes_survive_last_mapping_close() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = Cleanup(CString::new(format!("/cxt{:x}", nonce)).unwrap());
        {
            let mut writer = SharedMemory::create(&name.0, 4096).unwrap();
            writer.reserve(0, 4096).unwrap();
            writer.write_bytes(67, b"first!");
            writer.store_cursor(8, 6);
            writer.write_bytes(73, b"unfinished");
        }
        let reader = SharedMemory::open(&name.0).unwrap().unwrap();
        let mut read = vec![0; usize::try_from(reader.load_cursor(8)).unwrap()];
        reader.read_bytes(67, &mut read);
        assert_eq!(read, b"first!");
        drop(reader);
        unlink(&name.0).unwrap();
        assert!(SharedMemory::open(&name.0).unwrap().is_none());
    }
}
