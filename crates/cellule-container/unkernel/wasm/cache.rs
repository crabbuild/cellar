// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Optional, disposable rewrite cache in the application's trusted compiler
//! directory. Never deserialize native code here. Wasmtime still validates
//! the module and manages its own target-specific compiled-code cache.
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
};

const MAX_MODULE: u64 = 64 << 20;

pub(super) fn path(root: &Path, smp: bool, paired: bool) -> PathBuf {
    let mut key = Sha256::new();
    key.update(if smp {
        super::kernel::SMP_HASH
    } else {
        super::kernel::HASH
    });
    key.update([u8::from(smp), u8::from(paired)]);
    for source in [
        include_bytes!("kernel.rs").as_slice(),
        include_bytes!("rewrite.rs"),
        include_bytes!("dirty.rs"),
        include_bytes!("cpu.rs"),
    ] {
        key.update(Sha256::digest(source));
    }
    root.join(format!("cellule-{}.wasm", hex::encode(key.finalize())))
}

// Synchronous host setup, before creating the node. These files are never
// part of cell storage. Treat truncation, eviction or corruption as a miss.
#[allow(clippy::disallowed_methods)]
pub(super) fn load(path: &Path) -> Option<Vec<u8>> {
    let mut file = std::fs::File::open(path).ok()?;
    let length = file.metadata().ok()?.len().checked_sub(32)?;
    if !(8..=MAX_MODULE).contains(&length) {
        return None;
    }
    let mut digest = [0u8; 32];
    file.read_exact(&mut digest).ok()?;
    let mut bytes = vec![0; length as usize];
    file.read_exact(&mut bytes).ok()?;
    (Sha256::digest(&bytes).as_slice() == digest).then_some(bytes)
}

pub(super) fn save(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut tmp = tempfile::NamedTempFile::new_in(path.parent().unwrap_or(Path::new(".")))?;
    tmp.write_all(&Sha256::digest(bytes))?;
    tmp.write_all(bytes)?;
    tmp.persist(path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn misses_on_corruption_and_separates_profiles() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let entry = path(dir.path(), false, false);
        let smp = path(dir.path(), true, false);
        save(&entry, b"12345678")?;
        assert!(load(&path(dir.path(), false, true)).is_none());
        assert_eq!(load(&entry).as_deref(), Some(b"12345678".as_slice()));
        assert!(load(&smp).is_none());
        let mut tmp = tempfile::NamedTempFile::new_in(dir.path())?;
        tmp.write_all(&[0; 40])?;
        tmp.persist(&entry)?;
        assert!(load(&entry).is_none());
        save(&entry, b"87654321")?;
        assert_eq!(load(&entry).unwrap(), b"87654321");
        Ok(())
    }
}
