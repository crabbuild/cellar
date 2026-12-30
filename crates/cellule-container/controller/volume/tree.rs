// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Descriptor-relative capture and installation of a volume tree. Each name is
//! opened relative to a verified parent without following links, and every
//! opened object must match the metadata observed before it was opened.
use super::manifest::{ChunkRef, EntryKind, ManifestEntry, VolumeManifest};
use super::profile::{self, VolumeProfile, PERMISSION_BITS};
use anyhow::{bail, ensure, Context as _, Result};
use nix::{
    dir::Dir,
    errno::Errno,
    fcntl::{openat, renameat, AtFlags, OFlag},
    sys::{
        stat::{fchmod, fstat, fstatat, futimens, mkdirat, FileStat, Mode},
        time::TimeSpec,
    },
    unistd::{dup, fchown, fsync, unlinkat, Gid, Uid, UnlinkatFlags},
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Read as _, Write as _},
    os::fd::{AsFd, OwnedFd},
    path::Path,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Directory,
    File,
    Other,
}

/// Normalized metadata. Platform stat layouts differ in field widths.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Stat {
    kind: Kind,
    /// Set-user-ID, set-group-ID or sticky bits are present.
    special: bool,
    mode: u32,
    dev: u64,
    ino: u64,
    nlink: u64,
    size: u64,
    mtime: (i64, u32),
    ctime: (i64, u32),
}

impl Stat {
    fn identity(&self) -> (u64, u64) {
        (self.dev, self.ino)
    }
}

#[allow(clippy::unnecessary_cast, clippy::useless_conversion)]
fn observe(value: FileStat) -> Result<Stat> {
    let mode = value.st_mode as u32;
    let format = mode & (libc::S_IFMT as u32);
    let kind = if format == libc::S_IFDIR as u32 {
        Kind::Directory
    } else if format == libc::S_IFREG as u32 {
        Kind::File
    } else {
        Kind::Other
    };
    let nanos = |value: i64| {
        u32::try_from(value)
            .ok()
            .filter(|value| *value < 1_000_000_000)
    };
    Ok(Stat {
        kind,
        special: mode & 0o7000 != 0,
        mode: mode & PERMISSION_BITS,
        dev: value.st_dev as u64,
        ino: value.st_ino as u64,
        nlink: value.st_nlink as u64,
        size: u64::try_from(value.st_size).context("negative file size")?,
        mtime: (
            value.st_mtime as i64,
            nanos(value.st_mtime_nsec as i64).context("invalid modification time")?,
        ),
        ctime: (
            value.st_ctime as i64,
            nanos(value.st_ctime_nsec as i64).context("invalid change time")?,
        ),
    })
}

/// Permission bits as the platform's `mode_t`.
#[allow(clippy::unnecessary_cast)]
fn mode(bits: u32) -> Mode {
    Mode::from_bits_truncate((bits & 0o7777) as libc::mode_t)
}

const DIRECTORY: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);
const READ: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC)
    .union(OFlag::O_NONBLOCK);
const CREATE: OFlag = OFlag::O_WRONLY
    .union(OFlag::O_CREAT)
    .union(OFlag::O_EXCL)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

/// Open a configured absolute directory. The final component is never a link.
pub(super) fn open_directory(path: &Path) -> Result<OwnedFd> {
    let fd = nix::fcntl::open(path, DIRECTORY, Mode::empty())
        .with_context(|| format!("open provider-volume directory {}", path.display()))?;
    ensure!(
        observe(fstat(&fd)?)?.kind == Kind::Directory,
        "provider-volume root is not a directory"
    );
    Ok(fd)
}

/// Create or open a direct child directory and durably publish its entry.
pub(super) fn ensure_directory(parent: &OwnedFd, name: &str, bits: u32) -> Result<OwnedFd> {
    match mkdirat(parent, name, mode(bits)) {
        Ok(()) | Err(Errno::EEXIST) => {}
        Err(error) => return Err(error).context("create provider-volume directory"),
    }
    let child = openat(parent, name, DIRECTORY, Mode::empty())?;
    let named = observe(fstatat(parent, name, AtFlags::AT_SYMLINK_NOFOLLOW)?)?;
    let opened = observe(fstat(&child)?)?;
    ensure!(
        named.kind == Kind::Directory && named.identity() == opened.identity(),
        "provider-volume directory changed while opening"
    );
    fsync(&child)?;
    fsync(parent)?;
    Ok(child)
}

/// Names in a directory, validated as profile components and sorted by bytes.
/// A fresh directory stream. A duplicated descriptor would share its offset
/// with every other stream over the same open directory.
fn reader(directory: &OwnedFd) -> Result<Dir> {
    Ok(Dir::from_fd(openat(
        directory,
        ".",
        DIRECTORY,
        Mode::empty(),
    )?)?)
}

fn list(directory: &OwnedFd, profile: &VolumeProfile, limit: usize) -> Result<Vec<String>> {
    let mut reader = reader(directory)?;
    let mut names = Vec::new();
    for entry in reader.iter() {
        let entry = entry?;
        let bytes = entry.file_name().to_bytes();
        if bytes == b"." || bytes == b".." {
            continue;
        }
        ensure!(
            names.len() < limit,
            "provider volume exceeds its entry bound"
        );
        let name = std::str::from_utf8(bytes)
            .ok()
            .filter(|name| !name.is_empty() && name.len() <= profile.max_name_bytes as usize)
            .context("provider-volume name is not a bounded UTF-8 component")?;
        names.push(name.to_owned());
    }
    names.sort_unstable_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
    Ok(names)
}

fn same_object(opened: &Stat, named: &Stat, path: &str) -> Result<()> {
    ensure!(
        opened.identity() == named.identity() && opened.kind == named.kind,
        "provider-volume entry {path} changed while opening"
    );
    Ok(())
}

fn join(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.to_owned()
    } else {
        format!("{prefix}/{name}")
    }
}

/// Reopen a captured directory from the root, verifying every component.
fn reopen(
    root: &OwnedFd,
    path: &str,
    identities: &BTreeMap<String, (u64, u64)>,
) -> Result<OwnedFd> {
    let mut current = dup(root)?;
    let mut prefix = String::new();
    for component in path.split('/').filter(|component| !component.is_empty()) {
        prefix = join(&prefix, component);
        let next = openat(&current, component, DIRECTORY, Mode::empty())?;
        let expected = identities
            .get(&prefix)
            .context("provider-volume directory identity missing")?;
        ensure!(
            observe(fstat(&next)?)?.identity() == *expected,
            "provider-volume directory {prefix} changed during the cut"
        );
        current = next;
    }
    Ok(current)
}

/// A captured tree. Every chunk was delivered to the sink before return.
/// Receives each chunk's digest and bytes as the walk reads them.
pub(super) type ChunkSink<'a> = dyn FnMut([u8; 32], &[u8]) -> Result<()> + 'a;

pub(super) struct Captured {
    pub entries: Vec<ManifestEntry>,
    pub total_bytes: u64,
}

/// Capture a sealed tree. The sink receives each chunk's digest and bytes;
/// identical chunks may be delivered more than once.
pub(super) fn capture(
    root: &OwnedFd,
    profile: &VolumeProfile,
    sink: &mut ChunkSink<'_>,
) -> Result<Captured> {
    let root_stat = observe(fstat(root)?)?;
    ensure!(
        root_stat.kind == Kind::Directory,
        "provider-volume root is not a directory"
    );
    let limit = profile.max_entries as usize;
    let mut identities = BTreeMap::new();
    let mut entries = Vec::new();
    let mut total = 0u64;
    let mut pending = vec![String::new()];
    let mut buffer = vec![0u8; profile.chunk_bytes as usize];
    while let Some(prefix) = pending.pop() {
        let directory = if prefix.is_empty() {
            dup(root)?
        } else {
            reopen(root, &prefix, &identities)?
        };
        for name in list(
            &directory,
            profile,
            limit + profile::RESERVED_ROOT_NAMES.len(),
        )? {
            let path = join(&prefix, &name);
            let observed = observe(fstatat(
                &directory,
                name.as_str(),
                AtFlags::AT_SYMLINK_NOFOLLOW,
            )?)?;
            if prefix.is_empty() && profile::reserved(&path) {
                ensure!(
                    observed.kind == Kind::File,
                    "provider-owned path {path} has an unexpected type"
                );
                continue;
            }
            profile.check_path(&path)?;
            ensure!(
                entries.len() < limit,
                "provider volume exceeds its entry bound"
            );
            ensure!(
                observed.dev == root_stat.dev,
                "provider volume contains a nested mount at {path}"
            );
            ensure!(
                !observed.special,
                "provider-volume entry {path} has set-ID or sticky bits"
            );
            let mut entry = ManifestEntry {
                path: path.clone(),
                kind: EntryKind::Directory,
                mode: observed.mode,
                modified_sec: observed.mtime.0,
                modified_nsec: observed.mtime.1,
                size: 0,
                sha256: None,
                chunks: Vec::new(),
            };
            match observed.kind {
                Kind::Directory => {
                    let child = openat(&directory, name.as_str(), DIRECTORY, Mode::empty())?;
                    same_object(&observe(fstat(&child)?)?, &observed, &path)?;
                    identities.insert(path.clone(), observed.identity());
                    pending.push(path);
                }
                Kind::File => {
                    ensure!(
                        observed.nlink == 1,
                        "provider-volume file {path} has another link"
                    );
                    ensure!(
                        observed.size <= profile.max_file_bytes,
                        "provider-volume file {path} exceeds its bound"
                    );
                    total = total
                        .checked_add(observed.size)
                        .filter(|total| *total <= profile.max_total_bytes)
                        .context("provider volume exceeds its byte bound")?;
                    let file = openat(&directory, name.as_str(), READ, Mode::empty())?;
                    same_object(&observe(fstat(&file)?)?, &observed, &path)?;
                    let (digest, chunks) =
                        read_file(File::from(file), &observed, &path, &mut buffer, sink)?;
                    entry.kind = EntryKind::File;
                    entry.size = observed.size;
                    entry.sha256 = Some(digest);
                    entry.chunks = chunks;
                }
                Kind::Other => {
                    bail!("provider-volume entry {path} is not a directory or regular file")
                }
            }
            entries.push(entry);
        }
    }
    entries.sort_unstable_by(|left, right| left.path.as_bytes().cmp(right.path.as_bytes()));
    Ok(Captured {
        entries,
        total_bytes: total,
    })
}

fn read_file(
    mut file: File,
    observed: &Stat,
    path: &str,
    buffer: &mut [u8],
    sink: &mut ChunkSink<'_>,
) -> Result<([u8; 32], Vec<ChunkRef>)> {
    let mut whole = Sha256::new();
    let mut chunks = Vec::new();
    let mut remaining = observed.size;
    while remaining > 0 {
        let length = usize::try_from(remaining.min(u64::try_from(buffer.len())?))?;
        let bytes = &mut buffer[..length];
        file.read_exact(bytes)
            .with_context(|| format!("provider-volume file {path} changed during capture"))?;
        whole.update(&*bytes);
        let digest: [u8; 32] = Sha256::digest(&*bytes).into();
        sink(digest, bytes)?;
        chunks.push(ChunkRef {
            sha256: digest,
            length: u32::try_from(length)?,
        });
        remaining -= u64::try_from(length)?;
    }
    let mut probe = [0u8; 1];
    let after = observe(fstat(&file)?)?;
    ensure!(
        file.read(&mut probe)? == 0
            && after.size == observed.size
            && after.mtime == observed.mtime
            && after.ctime == observed.ctime,
        "provider-volume file {path} changed during capture"
    );
    Ok((whole.finalize().into(), chunks))
}

/// Directory depth that cleanup descends before refusing.
const MAX_REMOVE_DEPTH: u32 = 256;

/// Remove everything beneath an isolated directory that this authority
/// created. Names are removed as raw bytes: application files need not fit the
/// capture profile to be deleted.
pub(super) fn clear(directory: &OwnedFd, depth: u32) -> Result<()> {
    ensure!(
        depth <= MAX_REMOVE_DEPTH,
        "provider-volume cleanup exceeds depth"
    );
    loop {
        let mut batch = Vec::new();
        for entry in reader(directory)?.iter() {
            let entry = entry?;
            let name = entry.file_name();
            if name.to_bytes() == b"." || name.to_bytes() == b".." {
                continue;
            }
            batch.push(name.to_owned());
            if batch.len() == 256 {
                break;
            }
        }
        if batch.is_empty() {
            break;
        }
        for name in &batch {
            let name = name.as_c_str();
            let observed = observe(fstatat(directory, name, AtFlags::AT_SYMLINK_NOFOLLOW)?)?;
            if observed.kind == Kind::Directory {
                let child = openat(directory, name, DIRECTORY, Mode::empty())?;
                same_object(&observe(fstat(&child)?)?, &observed, "cleanup entry")?;
                clear(&child, depth + 1)?;
                unlinkat(directory, name, UnlinkatFlags::RemoveDir)?;
            } else {
                unlinkat(directory, name, UnlinkatFlags::NoRemoveDir)?;
            }
        }
    }
    fsync(directory)?;
    Ok(())
}

/// The UTF-8 names in a directory. Other names are skipped; more than
/// `limit` entries refuse.
pub(super) fn child_names(directory: &OwnedFd, limit: usize) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in reader(directory)?.iter() {
        let entry = entry?;
        let name = entry.file_name().to_bytes();
        if name == b"." || name == b".." {
            continue;
        }
        ensure!(
            names.len() < limit,
            "provider-volume root has too many entries"
        );
        if let Ok(name) = std::str::from_utf8(name) {
            names.push(name.to_owned());
        }
    }
    Ok(names)
}

/// Remove a direct child directory and everything beneath it.
pub(super) fn remove_child(parent: &OwnedFd, name: &str) -> Result<()> {
    let Some(child) = open_child(parent, name)? else {
        return Ok(());
    };
    clear(&child, 0)?;
    unlinkat(parent, name, UnlinkatFlags::RemoveDir)?;
    fsync(parent)?;
    Ok(())
}

/// Installs one manifest into an empty, isolated directory in manifest order.
pub(super) struct Installer {
    root: OwnedFd,
    owner: Option<(u32, u32)>,
    identities: BTreeMap<String, (u64, u64)>,
    parent: Option<(String, OwnedFd)>,
}

impl Installer {
    /// `owner` is the admitted provider's ownership for every new entry.
    pub fn new(root: OwnedFd, owner: Option<(u32, u32)>) -> Result<Self> {
        ensure!(
            is_empty(&root)?,
            "provider-volume restore destination is not empty"
        );
        Ok(Self {
            root,
            owner,
            identities: BTreeMap::new(),
            parent: None,
        })
    }

    fn parent_of(&mut self, path: &str) -> Result<OwnedFd> {
        let parent = profile::parent(path).unwrap_or_default();
        if let Some((cached, fd)) = &self.parent {
            if cached == parent {
                return Ok(dup(fd)?);
            }
        }
        let fd = reopen(&self.root, parent, &self.identities)?;
        let copy = dup(&fd)?;
        self.parent = Some((parent.to_owned(), fd));
        Ok(copy)
    }

    pub fn directory(&mut self, entry: &ManifestEntry) -> Result<()> {
        ensure!(entry.kind == EntryKind::Directory);
        let parent = self.parent_of(&entry.path)?;
        let name = profile::name(&entry.path);
        mkdirat(&parent, name, mode(0o700))
            .with_context(|| format!("create restored directory {}", entry.path))?;
        let child = openat(&parent, name, DIRECTORY, Mode::empty())?;
        let named = observe(fstatat(&parent, name, AtFlags::AT_SYMLINK_NOFOLLOW)?)?;
        let opened = observe(fstat(&child)?)?;
        same_object(&opened, &named, &entry.path)?;
        set_owner(&child, self.owner)?;
        self.identities
            .insert(entry.path.clone(), opened.identity());
        Ok(())
    }

    /// Create a new regular file; refuses if any entry already holds its name.
    pub fn create_file(&mut self, entry: &ManifestEntry) -> Result<File> {
        ensure!(entry.kind == EntryKind::File);
        let parent = self.parent_of(&entry.path)?;
        let name = profile::name(&entry.path);
        let file = openat(&parent, name, CREATE, mode(0o600))
            .with_context(|| format!("create restored file {}", entry.path))?;
        let opened = observe(fstat(&file)?)?;
        let named = observe(fstatat(&parent, name, AtFlags::AT_SYMLINK_NOFOLLOW)?)?;
        same_object(&opened, &named, &entry.path)?;
        set_owner(&file, self.owner)?;
        Ok(File::from(file))
    }

    pub fn write_chunk(file: &mut File, bytes: &[u8]) -> Result<()> {
        file.write_all(bytes)?;
        Ok(())
    }

    /// Apply metadata and sync one completed file.
    pub fn finish_file(file: File, entry: &ManifestEntry) -> Result<()> {
        fchmod(&file, mode(entry.mode))?;
        let time = TimeSpec::new(entry.modified_sec, i64::from(entry.modified_nsec));
        futimens(&file, &time, &time)?;
        fsync(&file)?;
        Ok(())
    }

    /// Apply directory metadata after their children exist, deepest first.
    pub fn finish(mut self, manifest: &VolumeManifest) -> Result<OwnedFd> {
        self.parent = None;
        for entry in manifest.entries.iter().rev() {
            if entry.kind != EntryKind::Directory {
                continue;
            }
            let directory = reopen(&self.root, &entry.path, &self.identities)?;
            fchmod(&directory, mode(entry.mode))?;
            let time = TimeSpec::new(entry.modified_sec, i64::from(entry.modified_nsec));
            futimens(&directory, &time, &time)?;
            fsync(&directory)?;
        }
        fsync(&self.root)?;
        Ok(self.root)
    }
}

/// Re-walk an installed tree and require exactly the manifest's entries.
pub(super) fn verify(root: &OwnedFd, manifest: &VolumeManifest) -> Result<()> {
    let captured = capture(root, &manifest.profile, &mut |_, _| Ok(()))?;
    ensure!(
        captured.total_bytes == manifest.total_bytes && captured.entries == manifest.entries,
        "installed provider volume differs from its manifest"
    );
    Ok(())
}

/// Apply the admitted provider's ownership to a new entry.
pub(super) fn set_owner(fd: &impl AsFd, owner: Option<(u32, u32)>) -> Result<()> {
    if let Some((uid, gid)) = owner {
        fchown(fd, Some(Uid::from_raw(uid)), Some(Gid::from_raw(gid)))
            .context("set provider-volume ownership")?;
    }
    Ok(())
}

/// Refuse a directory that other users can modify.
pub(super) fn check_private(directory: &OwnedFd) -> Result<()> {
    let stat = observe(fstat(directory)?)?;
    ensure!(
        stat.kind == Kind::Directory && stat.mode & 0o022 == 0 && !stat.special,
        "provider-volume custody directories must not be writable by other users"
    );
    Ok(())
}

/// Whether a directory has no entries.
pub(super) fn is_empty(directory: &OwnedFd) -> Result<bool> {
    for entry in reader(directory)?.iter() {
        let entry = entry?;
        let bytes = entry.file_name().to_bytes();
        if bytes != b"." && bytes != b".." {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Open an existing direct child directory without following a link.
pub(super) fn open_child(parent: &OwnedFd, name: &str) -> Result<Option<OwnedFd>> {
    let named = match fstatat(parent, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) => observe(stat)?,
        Err(Errno::ENOENT) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    ensure!(
        named.kind == Kind::Directory,
        "provider-volume entry {name} is not a directory"
    );
    let child = openat(parent, name, DIRECTORY, Mode::empty())?;
    same_object(&observe(fstat(&child)?)?, &named, name)?;
    Ok(Some(child))
}

/// Whether two open objects share a device: a mount directory on another
/// device is a nested mount that the authority did not create.
pub(super) fn same_device(left: &OwnedFd, right: &OwnedFd) -> Result<bool> {
    Ok(observe(fstat(left)?)?.dev == observe(fstat(right)?)?.dev)
}

/// Read a small marker file without following a link. `None` if absent.
pub(super) fn read_marker(
    directory: &OwnedFd,
    name: &str,
    maximum: usize,
) -> Result<Option<Vec<u8>>> {
    let named = match fstatat(directory, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) => observe(stat)?,
        Err(Errno::ENOENT) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    ensure!(
        named.kind == Kind::File && named.size <= u64::try_from(maximum)?,
        "provider-volume marker {name} is invalid"
    );
    let fd = openat(directory, name, READ, Mode::empty())?;
    same_object(&observe(fstat(&fd)?)?, &named, name)?;
    let mut bytes = Vec::new();
    File::from(fd)
        .take(u64::try_from(maximum)? + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() <= maximum,
        "provider-volume marker {name} is invalid"
    );
    Ok(Some(bytes))
}

/// Publish a read-only marker atomically, or verify the one already present.
pub(super) fn write_marker(directory: &OwnedFd, name: &str, bytes: &[u8]) -> Result<()> {
    if let Some(existing) = read_marker(directory, name, bytes.len())? {
        ensure!(existing == bytes, "provider-volume marker {name} differs");
        return Ok(());
    }
    let temporary = format!("{name}.next");
    match unlinkat(directory, temporary.as_str(), UnlinkatFlags::NoRemoveDir) {
        Ok(()) | Err(Errno::ENOENT) => {}
        Err(error) => return Err(error.into()),
    }
    let fd = openat(directory, temporary.as_str(), CREATE, mode(0o400))?;
    let mut file = File::from(fd);
    file.write_all(bytes)?;
    fsync(&file)?;
    drop(file);
    renameat(directory, temporary.as_str(), directory, name)?;
    fsync(directory)?;
    Ok(())
}

/// Whether a direct child is a socket; any other file type refuses.
pub(super) fn socket_exists(directory: &OwnedFd, name: &str) -> Result<bool> {
    match fstatat(directory, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        #[allow(clippy::unnecessary_cast)]
        Ok(stat) => {
            let format = (stat.st_mode as u32) & (libc::S_IFMT as u32);
            ensure!(
                format == libc::S_IFSOCK as u32,
                "custody socket path {name} holds another file type"
            );
            Ok(true)
        }
        Err(Errno::ENOENT) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Remove a stale socket that no process answers.
pub(super) fn remove_socket(directory: &OwnedFd, name: &str) -> Result<()> {
    unlinkat(directory, name, UnlinkatFlags::NoRemoveDir).context("remove stale custody socket")?;
    Ok(())
}
