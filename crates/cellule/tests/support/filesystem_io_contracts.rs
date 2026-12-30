// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Filesystem I/O, resource and sync assertions shared by both backends.

use anyhow::{anyhow, Result};
use cellule::sdk::{
    filesystem::{Errno, Filesystem, OpenOptions, Outcome, Seek},
    Context,
};
use serde_json::json;

pub(crate) async fn permissions_and_sync_affinity(
    context: &Context,
    fs: &Filesystem,
) -> Result<()> {
    for (error, operation) in [
        (fs.stat("/missing").unwrap_err(), "filesystem.stat"),
        (fs.lstat("/missing").unwrap_err(), "filesystem.lstat"),
        (
            fs.read_file("/missing").unwrap_err(),
            "filesystem.read_file",
        ),
        (fs.opendir("/missing").err().unwrap(), "filesystem.opendir"),
        (
            fs.open(vec![b'x'; 4097], OpenOptions::read_only())
                .err()
                .unwrap(),
            "filesystem.open",
        ),
    ] {
        assert_eq!(error.operation, operation);
        assert_eq!(error.outcome, Outcome::NotApplied);
    }
    fs.mkdir("/permissions", 0o700)?;
    let file = fs.open(
        "/permissions/file",
        OpenOptions::read_write().create_new(true),
    )?;
    file.write(b"rights")?;
    file.fchmod(0)?;
    assert_eq!(
        fs.open("/permissions/file", OpenOptions::read_only())
            .err()
            .unwrap()
            .errno,
        Errno::EACCES
    );
    // Open-description rights survive later mode changes.
    file.pwrite(b"R", 0)?;
    let mut bytes = [0; 1];
    file.pread(&mut bytes, 0)?;
    assert_eq!(&bytes, b"R");
    file.fchmod(0o600)?;
    let before = file.fstat()?;
    file.write(&[])?;
    file.pwrite(&[], 0)?;
    file.read(&mut [])?;
    file.pread(&mut [], 0)?;
    let after = file.fstat()?;
    assert_eq!(
        (
            before.version,
            before.mtime_ns,
            before.ctime_ns,
            before.size
        ),
        (after.version, after.mtime_ns, after.ctime_ns, after.size)
    );
    assert_eq!(file.lseek(Seek::Current(0))?, 6);
    file.lseek(Seek::Start(0))?;
    for (seek, errno) in [
        (Seek::Current(-1), Errno::EINVAL),
        (Seek::Start(u64::MAX), Errno::EOVERFLOW),
    ] {
        let error = file.lseek(seek).unwrap_err();
        assert_eq!((error.operation, error.errno), ("filesystem.lseek", errno));
        assert_eq!(file.lseek(Seek::Current(0))?, 0);
    }
    let error = file.fchmod(0o4600).unwrap_err();
    assert_eq!(
        (error.operation, error.errno),
        ("filesystem.fchmod", Errno::EOPNOTSUPP)
    );
    assert_eq!(file.fstat()?.mode, 0o600);
    fs.chmod("/permissions", 0o600)?;
    assert_eq!(
        fs.stat("/permissions/file").unwrap_err().errno,
        Errno::EACCES
    );
    fs.chmod("/permissions", 0o500)?;
    let before = fs.statvfs()?;
    assert_eq!(
        fs.creat("/permissions/refused", 0o600).err().unwrap().errno,
        Errno::EACCES
    );
    assert_eq!(fs.statvfs()?.inodes, before.inodes);
    fs.chmod("/permissions", 0o700)?;
    file.close()?;
    let a = fs.opendir("/permissions")?;
    let b = fs.opendir("/permissions")?;
    let error = b.seekdir(a.telldir()?).unwrap_err();
    assert_eq!(
        (error.operation, error.errno),
        ("filesystem.seekdir", Errno::EINVAL)
    );
    a.closedir()?;
    b.closedir()?;
    let mut handles = Vec::new();
    let before = fs.stat("/permissions/file")?;
    for _ in 0..fs.capabilities()?.limits.max_handles {
        handles.push(fs.open("/permissions/file", OpenOptions::read_only())?);
    }
    let error = fs.creat("/permissions/file", 0o600).err().unwrap();
    assert_eq!(
        (error.operation, error.errno),
        ("filesystem.creat", Errno::EMFILE)
    );
    assert_eq!(fs.stat("/permissions/file")?.version, before.version);
    assert_eq!(
        fs.creat("/permissions/not-created", 0o600)
            .err()
            .unwrap()
            .errno,
        Errno::EMFILE
    );
    assert_eq!(
        fs.stat("/permissions/not-created").unwrap_err().errno,
        Errno::ENOENT
    );
    assert_eq!(fs.opendir("/").err().unwrap().errno, Errno::EMFILE);
    handles.pop().unwrap().close()?;
    fs.creat("/permissions/admitted", 0o600)?.close()?;
    drop(handles);
    let storage = context.storage()?;
    storage
        .transaction(context, |tx| async move {
            let fs = tx.fs()?;
            let file = fs.open("/permissions/file", OpenOptions::read_write())?;
            let dir = fs.opendir("/permissions")?;
            for (error, operation) in [
                (fs.sync().await.unwrap_err(), "filesystem.sync"),
                (file.fsync().await.unwrap_err(), "filesystem.fsync"),
                (file.fdatasync().await.unwrap_err(), "filesystem.fdatasync"),
                (dir.fsync().await.unwrap_err(), "filesystem.fsync"),
            ] {
                assert_eq!(
                    (error.operation, error.code, error.outcome),
                    (operation, "TransactionAffinity", Outcome::NotApplied)
                );
            }
            file.write(b"TX")?;
            Ok(())
        })
        .await?;
    assert_eq!(fs.read_file("/permissions/file")?, b"TXghts");
    Ok(())
}

pub(crate) async fn io_and_partial_outcomes(context: &Context, fs: &Filesystem) -> Result<()> {
    assert!(!fs.capabilities()?.symlinks);
    fs.mkdir("/data", 0o777)?;
    assert_eq!(fs.stat("/data")?.mode, 0o755);
    let file = fs.open(
        "/data/work",
        OpenOptions::read_write().create_new(true).mode(0o600),
    )?;
    assert_eq!(file.write(b"abcdef")?, 6);
    assert_eq!(file.lseek(Seek::Start(1))?, 1);
    let duplicate = file.dup()?;
    let mut bytes = [0; 2];
    assert_eq!(duplicate.read(&mut bytes)?, 2);
    assert_eq!(&bytes, b"bc");
    assert_eq!(file.lseek(Seek::Current(0))?, 3);
    assert_eq!(file.pread(&mut bytes, 0)?, 2);
    assert_eq!(&bytes, b"ab");
    assert_eq!(file.lseek(Seek::Current(0))?, 3);
    let separate = fs.open("/data/work", OpenOptions::read_only())?;
    assert_eq!(separate.lseek(Seek::Current(0))?, 0);
    duplicate.close()?;
    let append = fs.open("/data/work", OpenOptions::read_write().append(true))?;
    append.pwrite(b"A", 0)?;
    append.write(b"!")?;
    assert_eq!(fs.read_file("/data/work")?, b"Abcdef!");
    file.ftruncate(3)?;
    assert_eq!(file.lseek(Seek::Current(0))?, 3);
    file.ftruncate(10)?;
    assert_eq!(fs.read_file("/data/work")?, b"Abc\0\0\0\0\0\0\0");
    let binary = b"/data/\xff";
    fs.write_file(binary, b"binary")?;
    let directory = fs.opendir("/data")?;
    assert_eq!(directory.readdir()?.unwrap().name, b".");
    assert_eq!(directory.readdir()?.unwrap().name, b"..");
    let cookie = directory.telldir()?;
    assert!(directory.readdir()?.is_some());
    directory.seekdir(cookie)?;
    fs.rename("/data", "/moved")?;
    let relative = fs.openat(&directory, "work", OpenOptions::read_only())?;
    assert_eq!(relative.fstat()?.inode, file.fstat()?.inode);
    fs.unlink("/moved/work")?;
    fs.collect_garbage()?;
    assert_eq!(file.fstat()?.nlink, 0);
    assert_eq!(relative.pread(&mut bytes, 0)?, 2);
    directory.closedir()?;
    relative.close()?;
    separate.close()?;
    append.close()?;
    file.close()?;
    fs.mkdir("/parent", 0o700)?;
    fs.mkdir("/parent/child", 0o700)?;
    let removed = fs.opendir("/parent/child")?;
    let parent = fs.stat("/parent")?.inode;
    fs.rmdir("/parent/child")?;
    fs.rmdir("/parent")?;
    while fs.collect_garbage()? > 0 {}
    assert_eq!(
        fs.fstatat(&removed, "..", cellule::sdk::filesystem::StatFlags::Follow)?
            .inode,
        parent
    );
    removed.closedir()?;
    while fs.collect_garbage()? > 0 {}
    fs.write_file("/published", b"old")?;
    let old = fs.open("/published", OpenOptions::read_only())?;
    fs.replace_file("/published", b"new")?;
    let mut original = [0; 3];
    old.read_exact(&mut original)?;
    assert_eq!(&original, b"old");
    let before = fs.stat("/published")?;
    assert_ne!(old.fstat()?.inode, before.inode);
    let patch = cellule::sdk::filesystem::Edit {
        offset: 1,
        delete_bytes: 1,
        insert: b"OO".to_vec(),
    };
    let version = cellule::sdk::filesystem::FileVersion::from(&before);
    let after = fs.edit_file("/published", version, &patch)?;
    assert_eq!(after.inode, before.inode);
    assert!(after.version > before.version);
    assert_eq!(fs.read_file("/published")?, b"nOOw");
    assert_eq!(
        fs.edit_file("/published", version, &patch)
            .unwrap_err()
            .code,
        "Conflict"
    );
    assert_eq!(
        fs.read_file_bounded("/published", 2).unwrap_err().errno,
        Errno::EFBIG
    );
    assert_eq!(fs.read_file("/").unwrap_err().errno, Errno::EISDIR);
    old.close()?;
    let first = fs.read_dir("/", 1, None)?;
    assert_eq!(first.entries.len(), 1);
    let second = fs.read_dir("/", 1, first.next.as_ref())?;
    assert_ne!(first.entries[0].name, second.entries[0].name);
    let storage = context.storage()?;
    let rolled: Result<()> = storage.tx(|tx| {
        let transactional = tx.fs()?;
        transactional.write_file("/rollback", b"must disappear")?;
        tx.put_json("rollback", &json!(true))?;
        assert_eq!(fs.stat("/").unwrap_err().code, "TransactionAffinity");
        Err(anyhow!("rollback"))
    });
    assert!(rolled.is_err());
    assert_eq!(fs.stat("/rollback").unwrap_err().errno, Errno::ENOENT);
    assert!(storage.get_json("rollback")?.is_none());
    let escaped = storage.tx(|tx| {
        let txfs = tx.fs()?;
        txfs.write_file("/receipt.txt", b"committed together")?;
        tx.put_json("receipt", &json!({"saved":true}))?;
        Ok(txfs.open("/receipt.txt", OpenOptions::read_only())?)
    })?;
    assert_eq!(escaped.fstat().unwrap_err().errno, Errno::EBADF);
    escaped.close()?;
    let budget_result: Result<()> = storage.tx(|tx| {
        tx.put_json("over-budget", &json!(true))?;
        let txfs = tx.fs()?;
        let limit = txfs.capabilities()?.limits.max_transaction_operations;
        for _ in 0..=limit {
            txfs.stat("/")?;
        }
        Ok(())
    });
    assert_eq!(
        budget_result
            .unwrap_err()
            .downcast_ref::<cellule::sdk::filesystem::Error>()
            .unwrap()
            .code,
        "TransactionWorkLimit"
    );
    assert!(storage.get_json("over-budget")?.is_none());
    let partial = fs.open("/partial", OpenOptions::read_write().create_new(true))?;
    let file_limit = fs.capabilities()?.limits.max_file_bytes;
    partial.lseek(Seek::Start(file_limit - 8))?;
    let error = partial.write_all(b"1234567890abcdef").unwrap_err();
    assert_eq!(error.operation, "filesystem.write_all");
    assert_eq!(
        (error.errno, error.outcome, error.completed_bytes),
        (Errno::EFBIG, Outcome::LocallyCommitted, 8)
    );
    assert_eq!(partial.lseek(Seek::Current(0))?, file_limit);
    let mut prefix = [0; 8];
    partial.pread(&mut prefix, file_limit - 8)?;
    assert_eq!(&prefix, b"12345678");
    partial.close()?;
    fs.unlink("/partial")?;
    let partial_tx: Result<()> = storage.tx(|tx| {
        let file = tx
            .fs()?
            .open("/partial-tx", OpenOptions::write_only().create_new(true))?;
        file.lseek(Seek::Start(file_limit - 8))?;
        file.write_all(b"1234567890abcdef")?;
        Ok(())
    });
    let error = partial_tx.unwrap_err();
    let error = error
        .downcast_ref::<cellule::sdk::filesystem::Error>()
        .unwrap();
    assert_eq!(
        (error.outcome, error.completed_bytes),
        (Outcome::Unknown, 8)
    );
    assert_eq!(fs.stat("/partial-tx").unwrap_err().errno, Errno::ENOENT);
    let short = fs.open("/short", OpenOptions::read_write().create_new(true))?;
    short.write_all(b"abc")?;
    short.lseek(Seek::Start(0))?;
    let mut output = [0; 4];
    let error = short.read_exact(&mut output).unwrap_err();
    assert_eq!(error.operation, "filesystem.read_exact");
    assert_eq!(
        (error.code, error.outcome, error.completed_bytes),
        ("UnexpectedEof", Outcome::Unknown, 3)
    );
    assert_eq!(short.lseek(Seek::Current(0))?, 3);
    assert_eq!(&output[..3], b"abc");
    short.close()?;
    let read_only = fs.open("/short", OpenOptions::read_only())?;
    assert_eq!(read_only.write_all(&[]).unwrap_err().errno, Errno::EBADF);
    read_only.close()?;
    fs.unlink("/short")?;
    let gc_budget: Result<()> = storage.tx(|tx| {
        tx.put_json("gc-over-budget", &json!(true))?;
        let txfs = tx.fs()?;
        txfs.collect_garbage()?;
        txfs.collect_garbage()?;
        Ok(())
    });
    assert_eq!(
        gc_budget
            .unwrap_err()
            .downcast_ref::<cellule::sdk::filesystem::Error>()
            .unwrap()
            .code,
        "TransactionWorkLimit"
    );
    assert!(storage.get_json("gc-over-budget")?.is_none());
    let large = fs.open("/large", OpenOptions::read_write().create_new(true))?;
    let original_size = 100 * 1024 * 1024;
    large.ftruncate(original_size)?;
    let old = large.fstat()?;
    fs.edit_file(
        "/large",
        (&old).into(),
        &cellule::sdk::filesystem::Edit {
            offset: 65534,
            delete_bytes: 4,
            insert: b"EDIT".to_vec(),
        },
    )?;
    let mut patch = [0; 4];
    large.pread(&mut patch, 65534)?;
    assert_eq!(&patch, b"EDIT");
    assert_eq!(large.fstat()?.size, original_size);
    let current = large.fstat()?;
    fs.edit_file(
        "/large",
        (&current).into(),
        &cellule::sdk::filesystem::Edit {
            offset: original_size,
            delete_bytes: 0,
            insert: b"tail".to_vec(),
        },
    )?;
    large.pread(&mut patch, original_size)?;
    assert_eq!(&patch, b"tail");
    let current = large.fstat()?;
    assert_eq!(current.size, original_size + 4);
    fs.edit_file(
        "/large",
        (&current).into(),
        &cellule::sdk::filesystem::Edit {
            offset: original_size,
            delete_bytes: 4,
            insert: Vec::new(),
        },
    )?;
    assert_eq!(large.fstat()?.size, original_size);
    let current = large.fstat()?;
    assert_eq!(
        fs.edit_file(
            "/large",
            (&current).into(),
            &cellule::sdk::filesystem::Edit {
                offset: 0,
                delete_bytes: 0,
                insert: b"shift".to_vec()
            }
        )
        .unwrap_err()
        .errno,
        Errno::EFBIG
    );
    large.close()?;
    fs.unlink("/large")?;
    while fs.collect_garbage()? > 0 {}
    assert!(storage.delete_all().is_err());
    fs.sync().await?;
    Ok(())
}
