// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded read-only operator browsing of one committed image. The caller
//! authenticates the operator; nothing here initializes or changes state.
use super::*;
use crate::application::filesystem::{types::Path, Stat};
use crate::filesystem_state::{
    FilesystemEntry, FilesystemEntryKind, FilesystemReply, FilesystemRequest, MAX_LIST_ENTRIES,
};
use base64::Engine as _;

pub(crate) fn browse(
    connection: &Connection,
    limits: FilesystemLimits,
    request: &FilesystemRequest,
) -> Result<FilesystemReply> {
    request.validate()?;
    inspection::bounded(connection, |connection| {
        if let FilesystemRequest::Usage = request {
            return Ok(FilesystemReply::Usage {
                quotas: limits.into(),
                usage: inspection::usage(connection)?,
            });
        }
        if !initialized(connection)? {
            return Ok(refused(
                Errno::ENOENT,
                "this cell has never initialized its filesystem",
            ));
        }
        let db = Database { connection, limits };
        match answer(&db, request) {
            Ok(reply) => Ok(reply),
            Err(error) => match error.downcast_ref::<Error>() {
                Some(refusal) => Ok(refused(refusal.errno, refusal.message())),
                None => Err(error),
            },
        }
    })
}

/// Browse the active owner's connection outside any open transaction.
pub(crate) fn browse_owned(
    scope: &str,
    limits: FilesystemLimits,
    request: &FilesystemRequest,
) -> Result<FilesystemReply> {
    with(scope, |connection| {
        anyhow::ensure!(
            connection.is_autocommit(),
            "filesystem browsing cannot read an open transaction"
        );
        browse(connection, limits, request)
    })
    .unwrap_or_else(|| {
        Err(Error::new(Errno::ESTALE, "filesystem browsing has no active owner").into())
    })
}

fn answer(db: &Database<'_>, request: &FilesystemRequest) -> Result<FilesystemReply> {
    let revision: u64 = db.connection.query_row(
        "SELECT revision FROM __sys_fs_meta WHERE singleton=1",
        [],
        |row| row.get(0),
    )?;
    match request {
        FilesystemRequest::Usage => unreachable!("usage is answered before path resolution"),
        FilesystemRequest::List { path, after } => {
            let inode = db.resolve(1, &Path::parse(path, db.limits)?)?;
            let stat = db.stat(inode)?;
            let mut entries = Vec::new();
            let mut next = None;
            if stat.kind == Kind::Directory {
                let after = after.as_deref().map_or(Ok(0), str::parse::<u64>)?;
                let mut page = db
                    .connection
                    .prepare(
                        "SELECT e.cookie,e.name,i.id,i.kind,i.mode,i.size,i.mtime_ns,i.version,i.allocated_bytes \
                         FROM __sys_fs_entries e JOIN __sys_fs_inodes i ON i.id=e.inode \
                         WHERE e.parent=?1 AND e.cookie>?2 ORDER BY e.cookie LIMIT ?3",
                    )?
                    .query_map(params![inode, after, MAX_LIST_ENTRIES + 1], |row| {
                        Ok((
                            row.get::<_, u64>(0)?,
                            row.get::<_, Vec<u8>>(1)?,
                            Stat {
                                inode: row.get(2)?,
                                kind: if row.get::<_, i64>(3)? == 1 {
                                    Kind::Directory
                                } else {
                                    Kind::File
                                },
                                mode: row.get(4)?,
                                uid: 0,
                                gid: 0,
                                size: row.get(5)?,
                                nlink: 1,
                                atime_ns: 0,
                                mtime_ns: row.get(6)?,
                                ctime_ns: 0,
                                version: row.get(7)?,
                                allocated_bytes: row.get(8)?,
                            },
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                if page.len() > MAX_LIST_ENTRIES {
                    page.truncate(MAX_LIST_ENTRIES);
                    next = page.last().map(|(cookie, _, _)| cookie.to_string());
                }
                entries = page
                    .into_iter()
                    .map(|(_, name, stat)| entry(&name, &stat))
                    .collect();
            }
            Ok(FilesystemReply::List {
                path: path.clone(),
                revision,
                entry: entry(final_name(path), &stat),
                entries,
                next,
            })
        }
        FilesystemRequest::Read {
            path,
            offset,
            length,
        } => {
            let inode = db.resolve(1, &Path::parse(path, db.limits)?)?;
            let stat = db.stat(inode)?;
            db.require_permission(inode, 0o400)?;
            let mut bytes = vec![0; *length as usize];
            let count = db.pread(inode, *offset, &mut bytes)?;
            bytes.truncate(count);
            Ok(FilesystemReply::Read {
                path: path.clone(),
                revision,
                entry: entry(final_name(path), &stat),
                offset: *offset,
                data_base64: base64::engine::general_purpose::STANDARD.encode(&bytes),
                eof: offset.saturating_add(count as u64) >= stat.size,
            })
        }
    }
}

fn final_name(path: &str) -> &[u8] {
    path.trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or_default()
        .as_bytes()
}

fn entry(name: &[u8], stat: &Stat) -> FilesystemEntry {
    let exact = std::str::from_utf8(name).ok();
    FilesystemEntry {
        name: String::from_utf8_lossy(name).into_owned(),
        name_base64: exact
            .is_none()
            .then(|| base64::engine::general_purpose::STANDARD.encode(name)),
        kind: match stat.kind {
            Kind::Directory => FilesystemEntryKind::Directory,
            Kind::File => FilesystemEntryKind::File,
        },
        inode: stat.inode,
        size: stat.size,
        allocated_bytes: stat.allocated_bytes,
        version: stat.version,
        mode: stat.mode,
        mtime_ms: stat.mtime_ns.div_euclid(1_000_000),
    }
}

fn refused(errno: Errno, message: &str) -> FilesystemReply {
    FilesystemReply::Refused {
        errno: format!("{errno:?}"),
        message: message.into(),
    }
}
