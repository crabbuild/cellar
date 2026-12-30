// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A single kwwasi invocation owns this namespace. Linux holds the contents.
//! Stable identifiers survive renames and keep removed, open files charged.
//! One suspended program issues one operation at a time. We validate and
//! reserve before dispatch. A failed Linux exchange aborts the entire guest.
use super::super::tree;
use std::collections::BTreeMap;

#[cfg(test)]
#[path = "scratch_tests.rs"]
mod tests;

const MAX_ENTRIES: usize = 128;
const MAX_PATH: usize = 1024;
pub(super) const EXIST: i32 = 20;
const INVAL: i32 = 28;
pub(super) const ISDIR: i32 = 31;
const NAMETOOLONG: i32 = 37;
const NOENT: i32 = 44;
const NOSPC: i32 = 51;
const NOTDIR: i32 = 54;
const NOTEMPTY: i32 = 55;
const NOTCAPABLE: i32 = 76;
pub(super) const ROOT: u64 = 1;

struct Entry {
    path: Option<String>,
    length: Option<u64>,
    handles: usize,
}

impl Entry {
    fn kind(&self) -> u8 {
        if self.length.is_some() {
            4
        } else {
            3
        }
    }
}

pub(super) struct Scratch {
    entries: BTreeMap<u64, Entry>,
    next: u64,
    remaining: u64,
}

impl Scratch {
    pub fn new(limit: u64) -> Self {
        let root = Entry {
            path: Some(String::new()),
            length: None,
            handles: 1,
        };
        Self {
            entries: BTreeMap::from([(ROOT, root)]),
            next: ROOT + 1,
            remaining: limit,
        }
    }

    fn check(name: &str) -> Result<(), i32> {
        if name.len() > MAX_PATH {
            return Err(NAMETOOLONG);
        }
        if !tree::valid(name) {
            return Err(NOTCAPABLE);
        }
        Ok(())
    }

    pub fn path(&self, dir: u64, leaf: &str) -> Result<String, i32> {
        let base = self.entries[&dir].path.as_deref().ok_or(NOENT)?;
        Self::check(leaf)?;
        let path = if base.is_empty() {
            leaf.to_owned()
        } else {
            format!("{base}/{leaf}")
        };
        Self::check(&path)?;
        let parent = tree::parent(&path);
        if parent != base && self.length(self.lookup(parent)?).is_some() {
            return Err(NOTDIR);
        }
        Ok(path)
    }

    pub fn lookup(&self, path: &str) -> Result<u64, i32> {
        self.entries
            .iter()
            .find_map(|(&id, entry)| (entry.path.as_deref() == Some(path)).then_some(id))
            .ok_or(NOENT)
    }

    pub fn length(&self, id: u64) -> Option<u64> {
        self.entries[&id].length
    }

    pub fn create(&mut self, path: String, directory: bool) -> Result<u64, i32> {
        if self.lookup(&path).is_ok() {
            return Err(EXIST);
        }
        if self.entries.len() > MAX_ENTRIES {
            return Err(NOSPC);
        }
        let id = self.next;
        self.next = self.next.checked_add(1).ok_or(NOSPC)?;
        self.entries.insert(
            id,
            Entry {
                path: Some(path),
                length: (!directory).then_some(0),
                handles: 0,
            },
        );
        Ok(id)
    }

    pub fn retain(&mut self, id: u64) {
        if let Some(entry) = self.entries.get_mut(&id) {
            entry.handles += 1;
        }
    }

    pub fn release(&mut self, id: u64) {
        if let Some(entry) = self.entries.get_mut(&id) {
            entry.handles -= 1;
            self.reclaim(id);
        }
    }

    fn reclaim(&mut self, id: u64) {
        let entry = &self.entries[&id];
        if entry.handles == 0 && entry.path.is_none() {
            self.remaining += entry.length.unwrap_or(0);
            self.entries.remove(&id);
        }
    }

    pub fn check_size(&self, id: u64, size: u64) -> Result<(), i32> {
        if size.saturating_sub(self.length(id).ok_or(ISDIR)?) > self.remaining {
            return Err(NOSPC);
        }
        Ok(())
    }

    pub fn resize(&mut self, id: u64, size: u64) -> Result<(), i32> {
        self.check_size(id, size)?;
        let file = self.entries.get_mut(&id).ok_or(NOENT)?;
        self.remaining = self.remaining + file.length.ok_or(ISDIR)? - size;
        file.length = Some(size);
        Ok(())
    }

    pub fn remove(&mut self, path: &str, dir: bool) -> Result<(), i32> {
        let id = self.lookup(path)?;
        if dir != self.length(id).is_none() {
            return Err(if dir { NOTDIR } else { ISDIR });
        }
        if dir
            && self
                .entries
                .values()
                .any(|e| e.path.as_deref().is_some_and(|p| tree::parent(p) == path))
        {
            return Err(NOTEMPTY);
        }
        self.entries.get_mut(&id).ok_or(NOENT)?.path = None;
        self.reclaim(id);
        Ok(())
    }

    pub fn rename(&mut self, from: &str, to: &str) -> Result<(), i32> {
        let src = self.lookup(from)?;
        if from == to {
            return Ok(());
        }
        let prefix = format!("{from}/");
        if to.starts_with(&prefix) {
            return Err(INVAL);
        }
        let mut moved = vec![(src, to.to_owned())];
        for (&id, entry) in &self.entries {
            if let Some(rest) = entry.path.as_deref().and_then(|p| p.strip_prefix(&prefix)) {
                let path = format!("{to}/{rest}");
                Self::check(&path)?;
                moved.push((id, path));
            }
        }
        if self.lookup(to).is_ok() {
            self.remove(to, self.length(src).is_none())?;
        }
        for (id, name) in moved {
            self.entries.get_mut(&id).ok_or(NOENT)?.path = Some(name);
        }
        Ok(())
    }

    pub fn stat(&self, id: u64) -> [u8; 64] {
        let entry = &self.entries[&id];
        let mut bytes = [0; 64];
        bytes[..8].copy_from_slice(&1u64.to_le_bytes()); // Distinct from the input device.
        bytes[8..16].copy_from_slice(&id.to_le_bytes());
        bytes[16] = entry.kind();
        bytes[24..32].copy_from_slice(&u64::from(entry.path.is_some()).to_le_bytes());
        bytes[32..40].copy_from_slice(&entry.length.unwrap_or(0).to_le_bytes());
        bytes
    }

    pub fn listing(&self, dir: u64, cookie: u64, buffer: &mut [u8]) -> Result<usize, i32> {
        if cookie >= self.next {
            return Err(INVAL);
        }
        let Some(base) = &self.entries[&dir].path else {
            return Ok(0);
        };
        let mut n = 0;
        // Monotone node IDs keep cookies stable after unrelated unlinks.
        for (&id, entry) in self.entries.range(cookie + 1..) {
            let Some(name) = &entry.path else { continue };
            if id == ROOT || tree::parent(name) != base {
                continue;
            }
            let component = name.rsplit('/').next().unwrap_or_default().as_bytes();
            let mut header = [0; 24];
            header[..8].copy_from_slice(&id.to_le_bytes());
            header[8..16].copy_from_slice(&id.to_le_bytes());
            header[16..20].copy_from_slice(&(component.len() as u32).to_le_bytes());
            header[20] = entry.kind();
            for field in [header.as_slice(), component] {
                let take = field.len().min(buffer.len() - n);
                buffer[n..n + take].copy_from_slice(&field[..take]);
                n += take;
                if n == buffer.len() {
                    return Ok(n);
                }
            }
        }
        Ok(n)
    }
}
