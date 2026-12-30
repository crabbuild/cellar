// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Mutation imports linked only for commands approved for scratch storage.
use super::*;

fn writable_path(
    c: &mut Call<'_>,
    fd: u32,
    ptr: u32,
    len: u32,
    rights: u64,
) -> Result<String, i32> {
    let dir = c.data().files.directory(fd, rights)?;
    let Node::Scratch(id) = dir.node else {
        return Err(NOTCAPABLE);
    };
    let name = path_name(c, ptr, len)?;
    c.data().files.scratch.path(id, &name)
}

async fn change_entry(mut c: Call<'_>, fd: u32, ptr: u32, len: u32, right: u64) -> Result<i32> {
    let name = match writable_path(&mut c, fd, ptr, len, right) {
        Ok(name) => name,
        Err(e) => return Ok(e),
    };
    let state = c.data_mut();
    if right == MKDIR {
        if let Err(e) = state.files.scratch.create(name.clone(), true) {
            return Ok(e);
        }
        protocol::mkdir(&mut state.socket, &name).await?;
    } else {
        if let Err(e) = state.files.scratch.remove(&name, right == RMDIR) {
            return Ok(e);
        }
        protocol::unlink(&mut state.socket, &name, right == RMDIR).await?;
    }
    Ok(0)
}

type RenameArgs = (u32, u32, u32, u32, u32, u32);

async fn rename(mut c: Call<'_>, (fd, p, n, to, q, m): RenameArgs) -> Result<i32> {
    let from = match writable_path(&mut c, fd, p, n, RENAME_FROM) {
        Ok(name) => name,
        Err(e) => return Ok(e),
    };
    let dest = match writable_path(&mut c, to, q, m, RENAME_TO) {
        Ok(name) => name,
        Err(e) => return Ok(e),
    };
    let state = c.data_mut();
    if let Err(e) = state.files.scratch.rename(&from, &dest) {
        return Ok(e);
    }
    protocol::rename(&mut state.socket, &from, &dest).await?;
    Ok(0)
}

async fn truncate(mut c: Call<'_>, fd: u32, len: u64) -> Result<i32> {
    let state = c.data_mut();
    let file = match state.files.file(fd, TRUNCATE | WRITE) {
        Ok(file) => *file,
        Err(e) => return Ok(e),
    };
    let Node::Scratch(id) = file.node else {
        return Ok(NOTCAPABLE);
    };
    if let Err(e) = state.files.scratch.resize(id, len) {
        return Ok(e);
    }
    protocol::truncate(&mut state.socket, file.linux, len).await?;
    Ok(0)
}

pub(in super::super) fn link_scratch(linker: &mut Linker<State>) -> Result<()> {
    for (name, right) in [
        ("path_create_directory", MKDIR),
        ("path_remove_directory", RMDIR),
        ("path_unlink_file", UNLINK),
    ] {
        linker.func_wrap_async(PREVIEW, name, move |c, (fd, p, n): (u32, u32, u32)| {
            Box::new(async move { change_entry(c, fd, p, n, right).await.map_err(trap) })
        })?;
    }
    linker.func_wrap_async(PREVIEW, "path_rename", |c, args: RenameArgs| {
        Box::new(async move { rename(c, args).await.map_err(trap) })
    })?;
    linker.func_wrap_async(
        PREVIEW,
        "fd_filestat_set_size",
        |c, (fd, size): (u32, u64)| {
            Box::new(async move { truncate(c, fd, size).await.map_err(trap) })
        },
    )?;
    for (name, right) in [("fd_sync", SYNC), ("fd_datasync", DATASYNC)] {
        linker.func_wrap_async(PREVIEW, name, move |mut c: Call<'_>, (fd,): (u32,)| {
            Box::new(async move {
                let state = c.data_mut();
                let linux = match state.files.file(fd, right) {
                    Ok(file) => file.linux,
                    Err(e) => return Ok(e),
                };
                protocol::sync(&mut state.socket, linux, right == DATASYNC)
                    .await
                    .map_err(trap)?;
                Ok(0)
            })
        })?;
    }
    Ok(())
}
