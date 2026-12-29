// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded 9P names. QIDs are stable slot numbers during a mount. Detached
//! files keep their storage charge and existing handles until the job ends.
//! A guest path is never passed to the host filesystem.
use super::share::{self, File, Files};
use crate::Validation;
use anyhow::{ensure, Result};

const ENOENT: u32 = 2;
const EINVAL: u32 = 22;
const ENOTDIR: u32 = 20;
const EISDIR: u32 = 21;
const ENOTEMPTY: u32 = 39;

type Reply<T> = Result<T, u32>;

pub(super) fn valid(path: &str) -> bool {
    path.len() <= 4095 && path.split('/').all(share::valid) && path.split('/').count() <= 32
}

fn parent(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |p| p.0)
}

fn resolve(files: &Files, path: &str) -> Reply<usize> {
    if path.is_empty() {
        return Ok(0);
    }
    files
        .iter()
        .position(|(name, _)| name == path)
        .map(|n| n + 1)
        .ok_or(ENOENT)
}

// Fids name directory entries. Reads, writes and QIDs name inodes.
// A hard link always points directly to a data slot and cannot form a chain.
pub(super) fn inode(files: &Files, id: usize) -> usize {
    if id != 0 {
        if let File::HardLink(target) = files[id - 1].1 {
            return target;
        }
    }
    id
}

pub(super) fn links(files: &Files, node: usize) -> u64 {
    if is_dir(files, node) {
        let Ok(path) = directory(files, node) else {
            return 0;
        };
        // "." plus the parent entry, and ".." in each direct subdirectory.
        return 2 + files
            .iter()
            .filter(|(name, entry)| {
                !name.is_empty() && matches!(entry, File::Directory(_)) && parent(name) == path
            })
            .count() as u64;
    }
    files
        .iter()
        .enumerate()
        .filter(|(i, (name, _))| !name.is_empty() && inode(files, i + 1) == node)
        .count() as u64
}

fn linkable(files: &Files, node: usize) -> bool {
    node != 0 && matches!(files[node - 1].1, File::Private(_, _) | File::Symlink(_))
}

pub(super) fn link(files: &mut Files, dir: usize, source: usize, name: &str) -> Reply<()> {
    let node = inode(files, source);
    if !linkable(files, node) {
        return Err(1); // EPERM
    }
    if links(files, node) == 0 {
        return Err(ENOENT);
    }
    create(files, dir, name, File::HardLink(node))?;
    Ok(())
}

pub(super) fn is_dir(files: &Files, id: usize) -> bool {
    id == 0 || matches!(files[id - 1].1, File::Directory(_))
}

fn directory(files: &Files, id: usize) -> Reply<&str> {
    if id == 0 {
        return Ok("");
    }
    if !is_dir(files, id) {
        return Err(ENOTDIR);
    }
    let name = &files[id - 1].0;
    if name.is_empty() {
        return Err(ENOENT);
    }
    Ok(name)
}

pub(super) fn child(files: &Files, dir: usize, name: &str) -> Reply<String> {
    let base = directory(files, dir)?;
    if !share::valid(name) {
        return Err(EINVAL);
    }
    let path = if base.is_empty() {
        name.to_owned()
    } else {
        format!("{base}/{name}")
    };
    if !valid(&path) {
        return Err(36);
    }
    Ok(path)
}

pub(super) fn walk(files: &Files, dir: usize, name: &str) -> Reply<usize> {
    match name {
        "." => {
            directory(files, dir)?;
            Ok(dir)
        }
        ".." => resolve(files, parent(directory(files, dir)?)),
        _ => resolve(files, &child(files, dir, name)?),
    }
}

// Frozen and live exports infer parents. SQLite stores directories explicitly,
// including empty directories, with a trailing slash on its record key.
pub(super) fn build(mut files: Files, infer: bool) -> Result<Files> {
    ensure!(files.len() <= share::MAX_ENTRIES, Validation);
    for i in 0..files.len() {
        let path = files[i].0.clone();
        ensure!(
            valid(&path) && !files[..i].iter().any(|(p, _)| p == &path),
            Validation
        );
        let mut dir = parent(&path);
        while !dir.is_empty() {
            match resolve(&files, dir) {
                Ok(id) => ensure!(is_dir(&files, id), Validation),
                Err(_) if infer && files.len() < share::MAX_ENTRIES => {
                    files.push((dir.into(), File::Directory(0o555)))
                }
                _ => anyhow::bail!(Validation),
            }
            dir = parent(dir);
        }
    }
    Ok(files)
}

// SQLite keys for aliases are //name//target. Empty components cannot
// occur in guest paths. Metadata occupies a bounded key and no file bytes.
pub(super) fn reload(mut files: Files, aliases: Vec<(String, String)>) -> Result<Files> {
    for (name, target) in aliases {
        let node = resolve(&files, &target).map_err(|_| Validation)?;
        ensure!(linkable(&files, node), Validation);
        files.push((name, File::HardLink(node)));
    }
    build(files, false)
}

// Empty path components are reserved for record metadata. The compact
// form implies private defaults. A non-default mode uses exactly three
// octal digits, outside the guest path and its byte budget.
pub(super) const MODE_PREFIX: &str = "///";

fn record_name(name: String, mode: u32, default: u32) -> String {
    if mode == default {
        name
    } else {
        format!("{MODE_PREFIX}{mode:03o}/{name}")
    }
}

pub(super) fn stored_file(name: &str, bytes: Vec<u8>) -> Result<(String, File)> {
    let (path, mode) = if let Some(record) = name.strip_prefix(MODE_PREFIX) {
        let (digits, path) = record.split_once('/').ok_or(Validation)?;
        ensure!(
            digits.len() == 3 && digits.bytes().all(|b| matches!(b, b'0'..=b'7')),
            Validation
        );
        let mode = u32::from_str_radix(digits, 8)?;
        ensure!(
            mode != if path.ends_with('/') { 0o700 } else { 0o600 },
            Validation
        );
        (path, Some(mode))
    } else {
        (name, None)
    };
    if let Some(dir) = path.strip_suffix('/') {
        ensure!(valid(dir) && bytes.is_empty(), Validation);
        Ok((dir.into(), File::Directory(mode.unwrap_or(0o700))))
    } else {
        ensure!(valid(path), Validation);
        Ok((path.into(), File::Private(bytes, mode.unwrap_or(0o600))))
    }
}

pub(super) fn records(files: Files) -> Result<Vec<(String, Vec<u8>)>> {
    // Promote a surviving name when the original was removed or replaced.
    // Keep detached slots for open fids until this final unmount.
    let mut primary = vec![None; files.len()];
    let mut entries = Vec::new();
    for (i, (name, _)) in files.iter().enumerate() {
        if name.is_empty() {
            continue;
        }
        let node = inode(&files, i + 1);
        let key = &mut primary[node - 1];
        if let Some(target) = key {
            entries.push((format!("//{name}//{target}"), Vec::new()));
        } else {
            *key = Some(name.clone());
        }
    }
    for ((_, file), name) in files.into_iter().zip(primary) {
        let Some(name) = name else { continue };
        entries.push(match file {
            File::Directory(mode) => (record_name(format!("{name}/"), mode, 0o700), Vec::new()),
            File::Symlink(target) => (format!("/{name}"), target.into_bytes()),
            File::Private(data, mode) => (record_name(name, mode, 0o600), data),
            _ => anyhow::bail!(Validation),
        });
    }
    Ok(entries)
}

pub(super) fn symlink(target: String) -> Reply<File> {
    if target.len() > 4095 {
        return Err(36);
    }
    if target.is_empty() || target.contains('\0') {
        return Err(EINVAL);
    }
    Ok(File::Symlink(target))
}

pub(super) fn create(files: &mut Files, dir: usize, name: &str, entry: File) -> Reply<usize> {
    let path = child(files, dir, name)?;
    if resolve(files, &path).is_ok() {
        return Err(17);
    }
    if files.len() >= share::MAX_ENTRIES {
        return Err(28);
    }
    if let File::Symlink(target) = &entry {
        let mut remaining = share::MAX.checked_sub(target.len()).ok_or(28u32)?;
        for (_, file) in files.iter() {
            remaining = remaining
                .checked_sub(file.len().map_err(|_| 5u32)?)
                .ok_or(28u32)?;
        }
    }
    files.push((path, entry));
    Ok(files.len())
}

fn removable(files: &Files, id: usize, dir: bool) -> Reply<()> {
    if id == 0 || files[id - 1].0.is_empty() {
        return Err(ENOENT);
    }
    if dir != is_dir(files, id) {
        return Err(if dir { ENOTDIR } else { EISDIR });
    }
    if dir
        && files
            .iter()
            .any(|(name, _)| parent(name) == files[id - 1].0)
    {
        return Err(ENOTEMPTY);
    }
    Ok(())
}

pub(super) fn unlink(files: &mut Files, id: usize, dir: bool) -> Reply<()> {
    removable(files, id, dir)?;
    files[id - 1].0.clear();
    Ok(())
}

pub(super) fn rename(files: &mut Files, source: usize, dir: usize, name: &str) -> Reply<()> {
    if source == 0 || files[source - 1].0.is_empty() {
        return Err(ENOENT);
    }
    let dest = child(files, dir, name)?;
    let old = &files[source - 1].0;
    if old == &dest {
        return Ok(());
    }
    let prefix = format!("{old}/");
    if dest.starts_with(&prefix) {
        return Err(EINVAL);
    }
    let replaced = resolve(files, &dest).ok();
    if let Some(id) = replaced {
        if inode(files, source) == inode(files, id) {
            return Ok(());
        }
        removable(files, id, is_dir(files, source))?;
    }
    // Check every descendant before publishing any part of the rename.
    let mut updates = vec![(source - 1, dest.clone())];
    for (i, (path, _)) in files.iter().enumerate() {
        if let Some(tail) = path.strip_prefix(&prefix) {
            let next = format!("{dest}/{tail}");
            if !valid(&next) {
                return Err(36);
            }
            updates.push((i, next));
        }
    }
    if let Some(id) = replaced {
        files[id - 1].0.clear();
    }
    for (i, next) in updates {
        files[i].0 = next;
    }
    Ok(())
}

pub(super) fn entry(files: &Files, dir: usize, slot: usize) -> Reply<Option<&str>> {
    let path = &files[slot].0;
    let base = directory(files, dir)?;
    if path.is_empty() || parent(path) != base {
        return Ok(None);
    }
    Ok(path.rsplit('/').next())
}
