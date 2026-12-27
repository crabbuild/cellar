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

impl Image {
    pub fn build(size: usize, runs: &[Run], charge: Pages) -> Option<Arc<Self>> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            if size == 0 || !size.is_multiple_of(page_size()?) {
                return None;
            }
            let ranges = runs.iter().map(|(at, b)| *at..*at + b.len()).collect();
            #[cfg(target_os = "linux")]
            let fd = sealed(size, runs).ok()?;
            #[cfg(target_os = "linux")]
            let (prot, flags, descriptor) = (
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                std::os::fd::AsRawFd::as_raw_fd(&fd),
            );
            #[cfg(target_os = "macos")]
            let (prot, flags, descriptor) = (
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_ANON | libc::MAP_PRIVATE,
                -1,
            );
            // SAFETY: request a new, page-sized region. Linux maps an immutable
            // file of exactly this length and Darwin supplies demand-zero RAM.
            let ptr = unsafe { libc::mmap(std::ptr::null_mut(), size, prot, flags, descriptor, 0) };
            if ptr == libc::MAP_FAILED || ptr.is_null() {
                return None;
            }
            let region = Region {
                _charge: charge,
                ptr: ptr.cast(),
                size,
            };
            #[cfg(target_os = "macos")]
            for (at, bytes) in runs {
                if *at > size || bytes.len() > size - *at {
                    return None;
                }
                // SAFETY: the region is private and unpublished. Each bounded
                // run comes from a separate allocation.
                unsafe {
                    std::ptr::copy_nonoverlapping(bytes.as_ptr(), region.ptr.add(*at), bytes.len())
                };
            }
            Some(Arc::new(Self {
                data: Bytes::from_owner(region),
                ranges,
                #[cfg(target_os = "linux")]
                fd,
            }))
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = (size, runs, charge);
            None
        }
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
fn sealed(size: usize, runs: &[Run]) -> std::io::Result<std::os::fd::OwnedFd> {
    use std::{
        fs::File,
        os::{
            fd::{AsRawFd, FromRawFd},
            unix::fs::FileExt,
        },
    };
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
    for (offset, bytes) in runs {
        file.write_all_at(bytes, *offset as u64)?;
    }
    let seals = libc::F_SEAL_WRITE | libc::F_SEAL_GROW | libc::F_SEAL_SHRINK | libc::F_SEAL_SEAL;
    // SAFETY: the descriptor is live and the third argument is a seal mask.
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_ADD_SEALS, seals) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(file.into())
}
