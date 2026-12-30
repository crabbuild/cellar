// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Preview 1 guest. Read the files passed by the parent, using only Rust std.
use std::{
    fs,
    io::{self, Write},
    path::Path,
};

fn main() -> io::Result<()> {
    let root = Path::new("/mnt/input");
    let mut dirs = fs::read_dir(root)?;
    let dir = dirs.next().expect("missing directory")?;
    assert!(dirs.next().is_none());
    assert!(dir.file_type()?.is_dir());
    assert_eq!(dir.file_name(), "a");
    let mut files = fs::read_dir(dir.path())?
        .map(|entry| entry.map(|file| file.path()))
        .collect::<io::Result<Vec<_>>>()?;
    files.sort();
    assert_eq!(files, [root.join("a/b"), root.join("a/cd")]);
    let mut stdout = io::stdout().lock();
    for path in files {
        let meta = fs::metadata(&path)?;
        assert!(meta.is_file());
        let data = fs::read(path)?;
        assert_eq!(meta.len(), data.len() as u64);
        stdout.write_all(&data)?;
    }
    assert!(fs::read("/etc/passwd").is_err());
    assert!(fs::read(root.join("../hidden")).is_err());
    assert!(fs::write(root.join("a/b"), b"new").is_err());
    Ok(())
}
