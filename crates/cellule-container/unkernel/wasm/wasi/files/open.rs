// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Resolve a guest path and validate capability inheritance before Linux
//! sees any request, including a create or a destructive truncate.
use super::super::scratch::{EXIST, ISDIR};
use super::*;

pub(super) type OpenArgs = (u32, u32, u32, u32, u32, u64, u64, u32, u32);

struct Open {
    node: Node,
    name: String,
    flags: u32,
}

fn prepare_open(c: &mut Call<'_>, args: OpenArgs) -> Result<Open, i32> {
    let (dir, lookup, path, len, flags, rights, inherit, fdflags, result) = args;
    let parent = c.data().files.directory(dir, OPEN)?;
    let scratch = matches!(parent.node, Node::Scratch(_));
    if lookup > 1
        || flags & !(DIRECTORY | CREAT | EXCL | TRUNC) != 0
        || fdflags & !(APPEND | NONBLOCK) != 0
        || (rights | inherit) & !parent.inherit != 0
        || flags & CREAT != 0 && parent.rights & CREATE == 0
        || flags & TRUNC != 0 && (parent.rights & PATH_TRUNCATE == 0 || rights & WRITE == 0)
        || !scratch && (flags & !DIRECTORY != 0 || fdflags & APPEND != 0)
    {
        return Err(NOTCAPABLE);
    }
    if c.data().files.full() {
        return Err(MFILE);
    }
    if !fits(c, result, 4) {
        return Err(FAULT);
    }
    let raw = path_name(c, path, len)?;
    let (node, name, created) = match parent.node {
        Node::Input(_) => {
            let node = resolve(c, parent, &raw)?;
            let Node::Input(id) = node else {
                return Err(INVAL);
            };
            (node, c.data().files.tree.node(id).name.to_string(), false)
        }
        Node::Scratch(id) if raw == "." => (Node::Scratch(id), String::new(), false),
        Node::Scratch(id) => {
            let tree = &mut c.data_mut().files.scratch;
            let name = tree.path(id, &raw)?;
            match tree.lookup(&name) {
                Ok(_) if flags & (CREAT | EXCL) == (CREAT | EXCL) => return Err(EXIST),
                Ok(id) => (Node::Scratch(id), name, false),
                Err(NOENT) if flags & CREAT != 0 && flags & DIRECTORY == 0 => {
                    let id = tree.create(name.clone(), false)?;
                    (Node::Scratch(id), name, true)
                }
                Err(err) => return Err(err),
            }
        }
    };
    let directory = c.data().files.length(node).is_none();
    if directory && (flags & (CREAT | TRUNC) != 0 || fdflags & APPEND != 0) {
        return Err(ISDIR);
    }
    if !directory && flags & DIRECTORY != 0 {
        return Err(NOTDIR);
    }
    if !directory && !scratch && fdflags != 0 {
        return Err(NOTCAPABLE);
    }
    let mut linux = if rights & WRITE == 0 {
        0
    } else if rights & READ == 0 {
        1
    } else {
        2
    };
    if created {
        linux |= 0xc0; // O_CREAT | O_EXCL
    }
    if flags & TRUNC != 0 {
        let Node::Scratch(id) = node else {
            return Err(NOTCAPABLE);
        };
        c.data_mut().files.scratch.resize(id, 0)?;
        linux |= 0x200;
    }
    if fdflags & APPEND != 0 {
        linux |= 0x400; // O_APPEND
    }
    Ok(Open {
        node,
        name,
        flags: linux,
    })
}

pub(super) async fn open(mut c: Call<'_>, args: OpenArgs) -> Result<i32> {
    let (_, _, _, _, _, rights, inherit, fdflags, result) = args;
    let Open { node, name, flags } = match prepare_open(&mut c, args) {
        Ok(open) => open,
        Err(e) => return Ok(e),
    };
    if let Node::Scratch(id) = node {
        c.data_mut().files.scratch.retain(id);
    }
    // wasi-libc requests the parent's inheritable rights before it knows
    // the target type. Drop inapplicable rights only after checking all of
    // them. A regular file can never derive further descriptors.
    if c.data().files.length(node).is_none() {
        let dirs = &mut c.data_mut().files.directories;
        let start = protocol::INPUT_END + 1;
        let fd = (start..start + MAX_OPEN)
            .find(|id| !dirs.contains_key(id))
            .context("WASI directory limit mismatch")?;
        dirs.insert(
            fd,
            Directory {
                node,
                flags: fdflags as u16,
                rights: rights & SCRATCH_DIRS,
                inherit,
            },
        );
        return Ok(output(&mut c, result, &fd.to_le_bytes()));
    }
    let socket = &mut c.data_mut().socket;
    let linux = match node {
        Node::Input(_) => protocol::open_input(socket, &name).await?,
        Node::Scratch(_) => protocol::open_scratch(socket, &name, flags).await?,
    };
    // Linux fd 4 may coexist with WASI preopen 4. Never expose the raw fd.
    let fd = linux + 1;
    ensure!(
        !c.data().files.descriptors.contains_key(&fd),
        "duplicate Linux descriptor"
    );
    c.data_mut().files.descriptors.insert(
        fd,
        Descriptor {
            rights: rights & SCRATCH_FILES,
            node,
            linux,
            flags: fdflags as u16,
            position: 0,
        },
    );
    Ok(output(&mut c, result, &fd.to_le_bytes()))
}
