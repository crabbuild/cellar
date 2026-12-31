// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Linux anonymous files shared by memory snapshots and guest code.

pub(super) fn create(name: &std::ffi::CStr, size: usize) -> std::io::Result<std::fs::File> {
    use std::{fs::File, os::fd::FromRawFd};
    // SAFETY: a terminated label and supported flags create an
    // anonymous RAM file. Ownership transfers to File exactly once.
    let fd =
        unsafe { libc::memfd_create(name.as_ptr(), libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: fd is fresh and was checked above.
    let file = unsafe { File::from_raw_fd(fd) };
    file.set_len(size as u64)?;
    Ok(file)
}

pub(super) fn seal(file: &std::fs::File) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let seals = libc::F_SEAL_WRITE | libc::F_SEAL_GROW | libc::F_SEAL_SHRINK | libc::F_SEAL_SEAL;
    // SAFETY: the descriptor is live and the third argument is a seal mask.
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_ADD_SEALS, seals) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

// Wasmtime aligns AArch64 Linux code to 64 KiB even on 4 and 16 KiB
// hosts. Keep the exact serialized image, but leave zero pages as holes.
#[cfg(any(target_arch = "aarch64", test))]
pub(super) fn sparse_code(image: &[u8]) -> Option<std::fs::File> {
    use std::os::{fd::AsRawFd, unix::fs::FileExt};
    // SAFETY: sysconf reads a process constant without pointer arguments.
    let page = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).ok()?;
    if !(1..65536).contains(&page) || image.len() < 65536 {
        return None;
    }
    let file = create(c"cellule-jit", image.len()).ok()?;
    // Wasmtime can retain this descriptor for the module's lifetime.
    // Linux assigns the lowest available descriptor. Fall back early
    // under descriptor pressure to leave room for ordinary host I/O.
    // SAFETY: sysconf takes no pointer arguments.
    let limit = unsafe { libc::sysconf(libc::_SC_OPEN_MAX) };
    if libc::c_long::from(file.as_raw_fd()) >= limit / 2 {
        return None;
    }
    let mut start = 0;
    for (i, chunk) in image.chunks_exact(page).enumerate() {
        if chunk.iter().all(|&b| b == 0) {
            let end = i * page;
            if start < end {
                file.write_all_at(&image[start..end], start as u64).ok()?;
            }
            start = end + page;
        }
    }
    if start == 0 {
        return None;
    }
    file.write_all_at(&image[start..], start as u64).ok()?;
    seal(&file).ok()?;
    // Verify the sealed contents, including holes, before passing the
    // descriptor to Wasmtime's unsafe deserializer.
    if file.metadata().ok()?.len() != image.len() as u64 {
        return None;
    }
    let mut buf = [0; 4096];
    for (i, bytes) in image.chunks(buf.len()).enumerate() {
        let offset = (i * buf.len()) as u64;
        let part = &mut buf[..bytes.len()];
        file.read_exact_at(part, offset).ok()?;
        if part != bytes {
            return None;
        }
    }
    Some(file)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{FileExt, MetadataExt};

    #[test]
    fn sparse_image_preserves_partial_pages_and_cannot_change() -> std::io::Result<()> {
        let mut image = vec![0; 3 * 65536 + 19];
        image[0] = 1;
        image[65535] = 2;
        image[65536] = 3;
        *image.last_mut().unwrap() = 4;
        // SAFETY: sysconf takes no pointer arguments.
        if unsafe { libc::sysconf(libc::_SC_PAGESIZE) } >= 65536 {
            assert!(sparse_code(&image).is_none());
            return Ok(());
        }
        let file = sparse_code(&image).expect("expected sparse backing");
        let metadata = file.metadata()?;
        assert_eq!(metadata.len(), image.len() as u64);
        assert!(metadata.blocks() * 512 < metadata.len());
        assert!(file.write_at(&[7], 0).is_err());
        assert!(file.set_len(0).is_err());
        assert!(file.set_len(metadata.len() + 1).is_err());
        let mut actual = vec![0; image.len()];
        file.read_exact_at(&mut actual, 0)?;
        assert_eq!(actual, image);
        Ok(())
    }

    #[test]
    fn dense_and_short_images_use_the_regular_loader() {
        assert!(sparse_code(&[0; 4096]).is_none());
        assert!(sparse_code(&[1; 65536]).is_none());
    }
}
