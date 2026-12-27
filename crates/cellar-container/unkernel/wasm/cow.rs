// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Immutable, page-aligned checkpoint backing. Only the exact linear-memory
//! extent is replaced, during the primary CPU's pre-resume barrier. The
//! Wasmtime reservation, base address and both guards remain unchanged.
use super::{super::governor::Pages, memory::Run};
use anyhow::{ensure, Result};
use bytes::Bytes;
use std::sync::Arc;
use wasmtime::SharedMemory;

#[derive(Debug)]
pub(super) struct Image {
    pub data: Bytes,
    pub ranges: Vec<std::ops::Range<usize>>,
    #[cfg(target_os = "linux")]
    fd: std::os::fd::OwnedFd,
}

// A private, unpublished destination. Capture writes one window at a time
// and publishes immutable Bytes only after all ranges have been validated.
pub(super) struct Builder {
    size: usize,
    ranges: Vec<std::ops::Range<usize>>,
    #[cfg(target_os = "linux")]
    file: std::fs::File,
    #[cfg(target_os = "macos")]
    region: Region,
}

impl Builder {
    pub fn new(size: usize) -> Option<Self> {
        if size == 0 || !size.is_multiple_of(page_size()?) {
            return None;
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        return None;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some(Self {
            size,
            ranges: Vec::new(),
            #[cfg(target_os = "linux")]
            file: backing(size).ok()?,
            #[cfg(target_os = "macos")]
            region: Region::map(size, -1, Pages::new(None))?,
        })
    }

    pub fn write(&mut self, at: usize, bytes: &[u8]) -> Result<()> {
        ensure!(
            at <= self.size
                && bytes.len() <= self.size - at
                && self.ranges.last().is_none_or(|r| r.end <= at),
            "invalid checkpoint range"
        );
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::FileExt;
            self.file.write_all_at(bytes, at as u64)?;
        }
        #[cfg(target_os = "macos")]
        {
            // SAFETY: the checked destination is private to this builder
            // and no reference to its mapping has been published.
            unsafe {
                std::ptr::copy_nonoverlapping(bytes.as_ptr(), self.region.ptr.add(at), bytes.len())
            };
        }
        self.ranges.push(at..at + bytes.len());
        Ok(())
    }

    pub fn finish(self, charge: Pages) -> Option<Arc<Image>> {
        #[cfg(target_os = "linux")]
        let (fd, region) = {
            use std::os::fd::AsRawFd;
            let fd = sealed(self.file).ok()?;
            let region = Region::map(self.size, fd.as_raw_fd(), charge)?;
            (fd, region)
        };
        #[cfg(target_os = "macos")]
        let region = {
            let mut region = self.region;
            region._charge = charge;
            region
        };
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            Some(Arc::new(Image {
                data: Bytes::from_owner(region),
                ranges: self.ranges,
                #[cfg(target_os = "linux")]
                fd,
            }))
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = charge;
            None
        }
    }
}

impl Image {
    pub fn build(size: usize, runs: &[Run], charge: Pages) -> Option<Arc<Self>> {
        let mut builder = Builder::new(size)?;
        for (at, bytes) in runs {
            builder.write(*at, bytes).ok()?;
        }
        builder.finish(charge)
    }

    // SAFETY: caller must own the fixed Wasmtime mmap before any guest CPU
    // resumes. No other access or live slice may overlap the remapping.
    pub unsafe fn install(&self, memory: &SharedMemory) -> Result<()> {
        let len = self.data.len();
        let dst = memory.data().as_ptr().cast_mut().cast::<libc::c_void>();
        ensure!(
            memory.data_size() == len
                && (dst as usize).is_multiple_of(page_size().unwrap_or(usize::MAX)),
            "invalid copy-on-write memory extent"
        );
        #[cfg(target_os = "macos")]
        {
            unsafe extern "C" {
                // mach_init.h defines mach_task_self() as this process port.
                static mut mach_task_self_: libc::mach_port_t;

                fn mach_vm_copy(task: u32, source: u64, size: u64, dest: u64) -> i32;
            }
            // SAFETY: both mappings cover len bytes. Mach copies into this
            // task's existing region, using virtual copy for aligned pages.
            let status = unsafe {
                mach_vm_copy(
                    mach_task_self_,
                    self.data.as_ptr() as u64,
                    len as u64,
                    dst as u64,
                )
            };
            ensure!(status == 0, "Mach guest memory copy failed ({status})");
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            // SAFETY: the caller owns this entire page-aligned subrange.
            // MAP_PRIVATE isolates guest writes. The sealed file cannot
            // shrink. Wasmtime unmaps the reservation normally on drop.
            let mapped = unsafe {
                libc::mmap(
                    dst,
                    len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_PRIVATE | libc::MAP_FIXED,
                    self.fd.as_raw_fd(),
                    0,
                )
            };
            if mapped != dst {
                return Err(std::io::Error::last_os_error().into());
            }
        }
        Ok(())
    }
}

fn page_size() -> Option<usize> {
    // SAFETY: sysconf reads a process constant with no pointer arguments.
    usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) })
        .ok()
        .filter(|&n| n > 0)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
struct Region {
    _charge: Pages,
    ptr: *mut u8,
    size: usize,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Region {
    fn map(size: usize, fd: libc::c_int, charge: Pages) -> Option<Self> {
        #[cfg(target_os = "linux")]
        let (prot, flags) = (libc::PROT_READ, libc::MAP_PRIVATE);
        #[cfg(target_os = "macos")]
        let (prot, flags) = (
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_ANON | libc::MAP_PRIVATE,
        );
        // SAFETY: on Linux the sealed file has exactly this size. Darwin
        // supplies a private demand-zero mapping with no file descriptor.
        let ptr = unsafe { libc::mmap(std::ptr::null_mut(), size, prot, flags, fd, 0) };
        if ptr == libc::MAP_FAILED || ptr.is_null() {
            return None;
        }
        Some(Self {
            _charge: charge,
            ptr: ptr.cast(),
            size,
        })
    }
}

// SAFETY: only the owned immutable mapping crosses threads after creation.
// Bytes keeps the mapping alive until the last slice is released.
#[cfg(any(target_os = "linux", target_os = "macos"))]
unsafe impl Send for Region {}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl AsRef<[u8]> for Region {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: the region was initialized before publication and remains
        // mapped and immutable for the lifetime of this borrow.
        unsafe { std::slice::from_raw_parts(self.ptr, self.size) }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Drop for Region {
    fn drop(&mut self) {
        // SAFETY: this is the original mmap extent and no slices remain.
        unsafe {
            libc::munmap(self.ptr.cast(), self.size);
        }
    }
}

#[cfg(target_os = "linux")]
fn backing(size: usize) -> std::io::Result<std::fs::File> {
    use std::{fs::File, os::fd::FromRawFd};
    // SAFETY: a static terminated label and supported flags create an
    // anonymous RAM file. Ownership transfers to File exactly once.
    let fd = unsafe {
        libc::memfd_create(
            c"cellar-ram".as_ptr(),
            libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: fd is fresh and was checked above.
    let file = unsafe { File::from_raw_fd(fd) };
    file.set_len(size as u64)?;
    Ok(file)
}

#[cfg(target_os = "linux")]
fn sealed(file: std::fs::File) -> std::io::Result<std::os::fd::OwnedFd> {
    use std::os::fd::AsRawFd;
    let seals = libc::F_SEAL_WRITE | libc::F_SEAL_GROW | libc::F_SEAL_SHRINK | libc::F_SEAL_SEAL;
    // SAFETY: the descriptor is live and the third argument is a seal mask.
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_ADD_SEALS, seals) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(file.into())
}
