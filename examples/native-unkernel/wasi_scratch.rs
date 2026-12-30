// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Combine two immutable inputs in the 16 bytes of scratch granted by wasi.rs.
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
};

fn main() -> io::Result<()> {
    assert!(fs::read_dir("/tmp")?.next().is_none());
    fs::create_dir("/tmp/job")?;
    let partial = "/tmp/job/data";
    let result = "/tmp/result";

    let mut staged = File::create_new(partial)?;
    staged.write_all(&fs::read("/mnt/input/a/b")?)?;
    staged.sync_data()?;
    drop(staged);
    let mut writer = OpenOptions::new().append(true).open(partial)?;
    writer.seek(SeekFrom::Start(0))?;
    writer.write_all(&fs::read("/mnt/input/a/cd")?)?;
    writer.sync_all()?;
    assert_eq!(writer.metadata()?.len(), 8);
    drop(writer);
    fs::rename(partial, result)?;
    fs::remove_dir("/tmp/job")?;

    // Keep a reader alive while replacing the name. Both files count
    // toward the grant until the last reader closes.
    let mut reader = File::open(result)?;
    fs::write("/tmp/replacement", b"old")?;
    fs::rename("/tmp/replacement", result)?;
    let other = File::options().write(true).open(result)?;
    assert!(other.set_len(9).is_err());
    assert!(fs::write("/mnt/input/a/b", b"wrong").is_err());
    assert!(fs::read("/tmp/../etc/passwd").is_err());
    let mut output = Vec::new();
    reader.read_to_end(&mut output)?;
    drop(reader);
    other.set_len(16)?;
    assert_eq!(fs::metadata(result)?.len(), 16);
    other.set_len(3)?;
    assert_eq!(fs::read(result)?, b"old");
    fs::remove_file(result)?;
    assert!(fs::read_dir("/tmp")?.next().is_none());
    io::stdout().write_all(&output)
}
