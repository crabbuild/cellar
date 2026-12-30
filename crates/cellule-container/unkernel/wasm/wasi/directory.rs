// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Immutable Preview 1 namespace. Derive names, file lengths and directory
//! cookies once from the staged 9P tree. Linux opens and reads regular files,
//! but its cwd, preopens and directory descriptors are never exposed.
use super::super::{share::File, Input};
use anyhow::{ensure, Result};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Default)]
pub(super) struct Tree {
    paths: BTreeMap<Arc<str>, usize>,
    nodes: Vec<Node>,
}

pub(super) struct Node {
    pub name: Arc<str>,
    pub length: Option<u64>,
    listing: Vec<u8>,
    offsets: Vec<usize>,
}

impl Node {
    fn new(name: &str, length: Option<u64>) -> Self {
        Self {
            name: name.into(),
            length,
            listing: Vec::new(),
            offsets: Vec::new(),
        }
    }

    fn kind(&self) -> u8 {
        if self.length.is_some() {
            4
        } else {
            3
        }
    }
}

impl Tree {
    pub fn new(input: &Input) -> Result<Self> {
        input.inspect_frozen(|files| {
            let mut nodes = vec![Node::new("", None)];
            for (path, file) in files.iter() {
                let len = match file {
                    File::Directory(_) => None,
                    File::Frozen(data) => Some(data.len() as u64),
                    _ => anyhow::bail!("unexpected WASI input type"),
                };
                nodes.push(Node::new(path, len));
            }
            let mut paths = BTreeMap::new();
            for id in 0..nodes.len() {
                ensure!(
                    paths.insert(nodes[id].name.clone(), id).is_none(),
                    "duplicate WASI input"
                );
                if nodes[id].length.is_some() {
                    continue;
                }
                let mut listing = Vec::new();
                let mut offsets = vec![0];
                for child in files.children(id, 0) {
                    let entry = &nodes[child];
                    let name = entry.name.rsplit('/').next().unwrap_or_default().as_bytes();
                    // A cookie identifies the next entry, not a byte offset.
                    // The last 3 bytes of a wasm32 dirent are padding.
                    listing.extend((offsets.len() as u64).to_le_bytes());
                    listing.extend((child as u64 + 1).to_le_bytes());
                    listing.extend((name.len() as u32).to_le_bytes());
                    listing.extend([entry.kind(), 0, 0, 0]);
                    listing.extend_from_slice(name);
                    offsets.push(listing.len());
                }
                nodes[id].listing = listing;
                nodes[id].offsets = offsets;
            }
            Ok(Self { paths, nodes })
        })
    }

    pub fn node(&self, id: usize) -> &Node {
        &self.nodes[id]
    }

    pub fn resolve(&self, dir: usize, path: &str) -> Option<usize> {
        // Only exact grant names and the current directory are meaningful.
        // No normalization, symlinks, parent traversal or absolute lookups.
        if path == "." {
            return Some(dir);
        }
        if path.is_empty() {
            return None;
        }
        let base = &self.nodes[dir].name;
        if base.is_empty() {
            self.paths.get(path).copied()
        } else {
            self.paths.get(format!("{base}/{path}").as_str()).copied()
        }
    }

    pub fn listing(&self, dir: usize, cookie: u64) -> Option<&[u8]> {
        let node = &self.nodes[dir];
        let at = *node.offsets.get(usize::try_from(cookie).ok()?)?;
        node.listing.get(at..)
    }

    pub fn stat(&self, id: usize) -> [u8; 64] {
        let node = &self.nodes[id];
        let mut bytes = [0u8; 64];
        bytes[8..16].copy_from_slice(&(id as u64 + 1).to_le_bytes());
        bytes[16] = node.kind();
        bytes[24..32].copy_from_slice(&1u64.to_le_bytes());
        bytes[32..40].copy_from_slice(&node.length.unwrap_or(0).to_le_bytes());
        bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn cookies_resume_whole_names_across_large_directories() -> Result<()> {
        let names: Vec<_> = (0..127)
            .map(|i| format!("{i:03}-{}", "π".repeat(125)))
            .collect();
        let input = Input::new(
            names
                .iter()
                .rev()
                .map(|name| (format!("files/{name}"), Bytes::new())),
        )?;
        let tree = Tree::new(&input)?;
        let dir = tree.resolve(0, "files").unwrap();
        assert_eq!(tree.resolve(dir, "."), Some(dir));
        for path in [
            "..", "/", "./files", "../files", "files/", "files//a", "files\0",
        ] {
            assert!(tree.resolve(0, path).is_none());
            assert!(tree.resolve(dir, path).is_none());
        }
        let mut cookie = 0;
        for name in &names {
            let tail = tree.listing(dir, cookie).unwrap();
            let id = tree.resolve(dir, name).unwrap();
            let stat = tree.stat(id);
            assert_eq!(&tail[8..16], &stat[8..16]);
            assert_eq!(tail[20], 4);
            let len = u32::from_le_bytes(tail[16..20].try_into()?) as usize;
            assert_eq!(&tail[24..][..len], name.as_bytes());
            cookie = u64::from_le_bytes(tail[..8].try_into()?);
        }
        assert!(tree.listing(dir, cookie).unwrap().is_empty());
        assert!(tree.listing(dir, cookie + 1).is_none());
        assert!(tree.listing(dir, u64::MAX).is_none());
        Ok(())
    }
}
