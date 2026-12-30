// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded 9P files. Host grants pin descriptors at setup. No guest
//! operation resolves a host pathname or opens an additional host file.
use crate::Validation;
use anyhow::{ensure, Result};
use bytes::Bytes;
use std::io;

pub(super) enum File {
    Directory(u32),
    // One-based slot of the private inode. Count the name against the
    // entry limit. Only its original slot owns bytes, even after unlink.
    HardLink(usize),
    // Opaque Linux link text. Never resolve it on the host.
    Symlink(String),
    Frozen(Bytes),
    Private(Vec<u8>, u32),
    #[cfg(unix)]
    Live(std::fs::File),
}

pub(super) const MAX_ENTRIES: usize = 128;
pub(super) const MAX: usize = crate::unkernel::shares::MAX_FILE;

pub(super) use super::share_index::Files;

pub(super) fn valid(name: &str) -> bool {
    (1..=255).contains(&name.len()) && !matches!(name, "." | "..") && !name.contains(['/', '\0'])
}

impl File {
    // Guest mode bits belong to the private inode. Frozen inputs and
    // pinned host descriptors have fixed permissions derived from the grant.
    pub(super) fn mode(&self, writable: bool) -> u32 {
        match self {
            Self::Directory(mode) => 0o040000 | mode,
            Self::Private(_, mode) => 0o100000 | mode,
            Self::Symlink(_) => 0o120777,
            _ if writable => 0o100600,
            _ => 0o100444,
        }
    }

    pub fn len(&self) -> io::Result<usize> {
        Ok(match self {
            Self::Directory(_) | Self::HardLink(_) => 0,
            Self::Symlink(target) => target.len(),
            Self::Frozen(b) => b.len(),
            Self::Private(b, _) => b.len(),
            #[cfg(unix)]
            Self::Live(f) => {
                use std::os::unix::fs::MetadataExt;
                let meta = f.metadata()?;
                if meta.nlink() != 1 || meta.len() > MAX as u64 {
                    return Err(io::ErrorKind::PermissionDenied.into());
                }
                meta.len() as usize
            }
        })
    }

    pub fn read_into(&self, offset: usize, count: usize, out: &mut Vec<u8>) -> io::Result<()> {
        let n = self.len()?.saturating_sub(offset).min(count);
        if n == 0 {
            return Ok(());
        }
        match self {
            Self::Directory(_) | Self::HardLink(_) | Self::Symlink(_) => {
                return Err(io::ErrorKind::InvalidInput.into())
            }
            Self::Frozen(b) => out.extend_from_slice(&b[offset..offset + n]),
            Self::Private(b, _) => out.extend_from_slice(&b[offset..offset + n]),
            #[cfg(unix)]
            Self::Live(file) => {
                use std::os::unix::fs::FileExt;
                let start = out.len();
                out.resize(start + n, 0);
                if let Err(error) = file.read_exact_at(&mut out[start..], offset as u64) {
                    out.truncate(start);
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    // The explicit host grant owns this descriptor outside cell storage.
    #[allow(clippy::disallowed_methods)]
    pub fn sync(&self) -> io::Result<()> {
        match self {
            #[cfg(unix)]
            Self::Live(f) => f.sync_data(),
            _ => Ok(()),
        }
    }
}

pub(super) fn change(
    files: &mut Files,
    index: usize,
    offset: usize,
    write: Option<&[u8]>,
) -> Result<()> {
    let old = files[index].1.len()?;
    let new = match write {
        Some([]) => return Ok(()),
        Some(bytes) => old.max(offset.checked_add(bytes.len()).ok_or(Validation)?),
        None => offset,
    };
    ensure!(new <= MAX, Validation);
    let mut charged = files.used;
    if matches!(files[index].1, File::Private(..)) {
        charged = charged
            .checked_sub(old)
            .and_then(|n| n.checked_add(new))
            .ok_or(Validation)?;
        ensure!(charged <= files.limits.bytes, Validation);
    } else {
        // A live host descriptor can change outside this mount.
        let mut budget = MAX;
        for (i, (_, file)) in files.iter().enumerate() {
            budget = budget
                .checked_sub(if i == index { new } else { file.len()? })
                .ok_or(Validation)?;
        }
    }
    match files.file_mut(index) {
        File::Private(data, _) => {
            if new > old {
                data.try_reserve(new - old)?;
            }
            match write {
                Some(bytes) if new > old => {
                    // The write replaces the entire suffix. Only a sparse
                    // gap needs zeroing before we append the supplied bytes.
                    data.resize(offset, 0);
                    data.extend_from_slice(bytes);
                }
                Some(bytes) => data[offset..offset + bytes.len()].copy_from_slice(bytes),
                None => {
                    data.resize(new, 0);
                    // Quotas track logical lengths. Release a previous high
                    // water mark when truncating, retaining at most a page
                    // for repeated small edits or twice the live length.
                    if new < old && data.capacity() > (2 * new).max(4096) {
                        data.shrink_to_fit();
                    }
                }
            }
        }
        #[cfg(unix)]
        File::Live(f) => {
            use std::os::unix::fs::FileExt;
            if let Some(bytes) = write {
                f.write_all_at(bytes, offset as u64)?;
            } else {
                f.set_len(new as u64)?;
            }
        }
        File::Directory(_) | File::HardLink(_) | File::Symlink(_) | File::Frozen(_) => {
            anyhow::bail!(Validation)
        }
    }
    files.used = charged;
    Ok(())
}

#[cfg(unix)]
pub(super) fn grant(root: &std::fs::File, names: &[String], writable: bool) -> Result<Files> {
    use nix::{
        fcntl::{openat, OFlag},
        sys::stat::Mode,
    };
    use std::os::unix::fs::MetadataExt;
    let directory = root.metadata()?;
    ensure!(
        directory.is_dir() && (1..=MAX_ENTRIES).contains(&names.len()),
        Validation
    );
    // Pin each ancestor once for this grant. Every open is relative to a
    // checked directory and consumes exactly one validated path component.
    // Only the leaf descriptors survive setup, under synthetic 9P directories.
    let mut parents = std::collections::BTreeMap::new();
    let mut files = Vec::new();
    let mut remaining = MAX;
    for name in names {
        ensure!(
            super::tree::valid(name) && !files.iter().any(|(n, _)| n == name),
            Validation
        );
        let mut prefix = "";
        let mut rest = name.as_str();
        let parent = loop {
            let current = if prefix.is_empty() {
                root
            } else {
                parents.get(prefix).ok_or(Validation)?
            };
            let Some((component, tail)) = rest.split_once('/') else {
                break current;
            };
            prefix = &name[..name.len() - tail.len() - 1];
            if !parents.contains_key(prefix) {
                ensure!(parents.len() + names.len() < MAX_ENTRIES, Validation);
                let dir = std::fs::File::from(openat(
                    current,
                    component,
                    OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
                    Mode::empty(),
                )?);
                ensure!(dir.metadata()?.dev() == directory.dev(), Validation);
                parents.insert(prefix, dir);
            }
            rest = tail;
        };
        let file = pin(parent, rest, directory.dev(), writable)?;
        remaining = remaining.checked_sub(file.len()?).ok_or(Validation)?;
        files.push((name.clone(), file));
    }
    super::tree::build(files, true)
}

#[cfg(unix)]
fn pin(parent: &std::fs::File, rest: &str, device: u64, writable: bool) -> Result<File> {
    use nix::{
        fcntl::{openat, AtFlags, OFlag},
        sys::stat::{fstatat, Mode, SFlag},
    };
    use std::os::unix::fs::MetadataExt;
    let before = fstatat(parent, rest, AtFlags::AT_SYMLINK_NOFOLLOW)?;
    ensure!(
        (SFlag::from_bits_truncate(before.st_mode) & SFlag::S_IFMT) == SFlag::S_IFREG
            && before.st_nlink == 1
            && i128::from(before.st_dev) == i128::from(device),
        Validation
    );
    let mode = if writable {
        OFlag::O_RDWR
    } else {
        OFlag::O_RDONLY
    };
    let file = std::fs::File::from(openat(
        parent,
        rest,
        mode | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
        Mode::empty(),
    )?);
    let after = file.metadata()?;
    ensure!(
        after.is_file()
            && i128::from(after.ino()) == i128::from(before.st_ino)
            && after.dev() == device,
        Validation
    );
    Ok(File::Live(file))
}

// A directory grant is a fixed set of names. Pin each descriptor while
// walking its parent, so neither later renames nor guest paths reopen it.
#[cfg(unix)]
pub(super) fn directory(root: &std::fs::File, writable: bool) -> Result<Files> {
    use nix::{
        dir::Dir,
        fcntl::{openat, AtFlags, OFlag},
        sys::stat::{fstatat, Mode, SFlag},
    };
    use std::os::unix::fs::MetadataExt;
    let device = root.metadata()?.dev();
    let mut remaining = MAX;
    let mut files = Vec::new();
    let mut pending = vec![(String::new(), root.try_clone()?)];
    let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC | OFlag::O_NOFOLLOW;
    while let Some((prefix, parent)) = pending.pop() {
        // A fresh open file description leaves the caller's cursor alone.
        let mut entries = Dir::openat(&parent, ".", flags, Mode::empty())?;
        for item in entries.iter() {
            let item = item?;
            let name = item.file_name().to_str()?;
            if matches!(name, "." | "..") {
                continue;
            }
            ensure!(files.len() < MAX_ENTRIES && valid(name), Validation);
            let path = format!("{prefix}{name}");
            ensure!(super::tree::valid(&path), Validation);
            let stat = fstatat(&parent, name, AtFlags::AT_SYMLINK_NOFOLLOW)?;
            if SFlag::from_bits_truncate(stat.st_mode) & SFlag::S_IFMT == SFlag::S_IFDIR {
                let dir = std::fs::File::from(openat(&parent, name, flags, Mode::empty())?);
                let actual = dir.metadata()?;
                ensure!(
                    actual.dev() == device
                        && i128::from(stat.st_dev) == i128::from(device)
                        && i128::from(actual.ino()) == i128::from(stat.st_ino),
                    Validation
                );
                pending.push((format!("{path}/"), dir));
                files.push((path, File::Directory(0o555)));
            } else {
                let file = pin(&parent, name, device, writable)?;
                remaining = remaining.checked_sub(file.len()?).ok_or(Validation)?;
                files.push((path, file));
            }
        }
    }
    files.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    super::tree::build(files, false)
}
