// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Stable 9P directory slots. A rename changes names, never the slot held
//! by a fid or a readdir cookie. Removed slots stay valid for open files.
use super::{share::File, tree};
use crate::{unkernel::ShareLimits, Validation};
use anyhow::{ensure, Result};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::{Bound, Deref},
};

pub(super) struct Files {
    entries: Vec<(String, File)>,
    paths: BTreeMap<String, usize>,
    children: BTreeMap<usize, BTreeSet<usize>>,
    // One count per stable slot, including the synthetic root at zero.
    // Directory counts include "." and each direct child's "..".
    links: Vec<u64>,
    pub(super) limits: ShareLimits,
    pub(super) used: usize,
}

impl Default for Files {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            paths: BTreeMap::new(),
            children: BTreeMap::new(),
            links: vec![2],
            limits: ShareLimits::default(),
            used: 0,
        }
    }
}

impl Deref for Files {
    type Target = [(String, File)];

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

impl Files {
    // Build the path index first. Parents may be sorted after their
    // children because SQLite keys also encode mode and link metadata.
    pub(super) fn build(
        entries: Vec<(String, File)>,
        limits: ShareLimits,
        infer: bool,
    ) -> Result<Self> {
        ensure!(entries.len() <= limits.entries, Validation);
        let mut files = Self {
            entries,
            limits,
            ..Self::default()
        };
        for (i, (name, file)) in files.entries.iter().enumerate() {
            ensure!(
                tree::valid(name) && files.paths.insert(name.clone(), i + 1).is_none(),
                Validation
            );
            if matches!(file, File::Private(..) | File::Symlink(_)) {
                let len = file.len()?;
                ensure!(len <= super::share::MAX, Validation);
                files.used = files.used.checked_add(len).ok_or(Validation)?;
                ensure!(files.used <= limits.bytes, Validation);
            }
        }
        files.links.extend(files.entries.iter().map(|(_, file)| {
            if matches!(file, File::Directory(_)) {
                2
            } else {
                1
            }
        }));
        let mut i = 0;
        while i < files.entries.len() {
            let parent = tree::parent(&files.entries[i].0);
            let dir = match files.resolve(parent) {
                Some(id) => {
                    ensure!(tree::is_dir(&files, id), Validation);
                    id
                }
                None => {
                    ensure!(infer && files.len() < limits.entries, Validation);
                    let id = files.len() + 1;
                    files.paths.insert(parent.to_owned(), id);
                    files.links.push(2);
                    files
                        .entries
                        .push((parent.to_owned(), File::Directory(0o555)));
                    id
                }
            };
            files.children.entry(dir).or_default().insert(i + 1);
            if tree::is_dir(&files, i + 1) {
                files.links[dir] += 1;
            }
            i += 1;
        }
        Ok(files)
    }

    pub(super) fn resolve(&self, path: &str) -> Option<usize> {
        if path.is_empty() {
            Some(0)
        } else {
            self.paths.get(path).copied()
        }
    }

    pub(super) fn children(&self, dir: usize, after: usize) -> impl Iterator<Item = usize> + '_ {
        self.children.get(&dir).into_iter().flat_map(move |set| {
            set.range((Bound::Excluded(after), Bound::Unbounded))
                .copied()
        })
    }

    pub(super) fn links(&self, node: usize) -> u64 {
        self.links[node]
    }

    pub(super) fn append(&mut self, dir: usize, name: String, file: File) -> usize {
        let id = self.len() + 1;
        self.paths.insert(name.clone(), id);
        self.children.entry(dir).or_default().insert(id);
        if let File::HardLink(node) = &file {
            self.links[*node] += 1;
            self.links.push(0);
        } else if matches!(file, File::Directory(_)) {
            self.links[dir] += 1;
            self.links.push(2);
        } else {
            self.links.push(1);
        }
        self.entries.push((name, file));
        id
    }

    pub(super) fn file_mut(&mut self, index: usize) -> &mut File {
        &mut self.entries[index].1
    }

    pub(super) fn detach(&mut self, id: usize, dir: usize) {
        let node = tree::inode(self, id);
        if tree::is_dir(self, id) {
            self.links[dir] -= 1;
            self.links[id] = 0;
        } else {
            self.links[node] -= 1;
        }
        let name = &mut self.entries[id - 1].0;
        self.paths.remove(name);
        name.clear();
        if let Some(children) = self.children.get_mut(&dir) {
            children.remove(&id);
        }
    }

    pub(super) fn descendants<'a>(
        &'a self,
        prefix: &'a str,
    ) -> impl Iterator<Item = (usize, &'a str)> {
        self.paths
            .range(prefix.to_owned()..)
            .take_while(move |(path, _)| path.starts_with(prefix))
            .map(move |(path, &id)| (id, &path[prefix.len()..]))
    }

    pub(super) fn move_paths(
        &mut self,
        source: usize,
        from: usize,
        to: usize,
        updates: Vec<(usize, String)>,
    ) {
        if from != to {
            if tree::is_dir(self, source) {
                self.links[from] -= 1;
                self.links[to] += 1;
            }
            if let Some(children) = self.children.get_mut(&from) {
                children.remove(&source);
            }
            self.children.entry(to).or_default().insert(source);
        }
        // Descendants keep their parent IDs, even across a directory move.
        for (id, name) in updates {
            self.paths.remove(&self.entries[id - 1].0);
            self.paths.insert(name.clone(), id);
            self.entries[id - 1].0 = name;
        }
    }

    pub(super) fn into_entries(self) -> Vec<(String, File)> {
        self.entries
    }
}
