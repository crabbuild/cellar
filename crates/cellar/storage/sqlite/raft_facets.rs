// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Separate facet databases stored inside the parent cell's authenticated image.

#[cfg(test)]
#[path = "raft_facets_tests.rs"]
mod tests;

use super::{as_framework_sql, as_user_sql, check_sql_rename};
use crate::application::consensus::CommandFailure;
use anyhow::{ensure, Result};
use rusqlite::{Connection, Params, Row, MAIN_DB};
use sha2::{Digest, Sha256};
use std::cell::Cell;
use std::collections::BTreeSet;

const TABLE: &str = "__sys_raft_facet_databases";
const SCHEMA: &str = "CREATE TABLE __sys_raft_facet_databases(
    generation INTEGER PRIMARY KEY CHECK(generation>0),
    path BLOB NOT NULL UNIQUE CHECK(typeof(path)='blob' AND length(path) BETWEEN 2 AND 774),
    image BLOB NOT NULL CHECK(typeof(image)='blob' AND length(image) BETWEEN 512 AND 1048576),
    digest BLOB NOT NULL CHECK(typeof(digest)='blob' AND length(digest)=32))";
const ALLOCATOR: &str = "__sys_raft_facet_allocator";
const ALLOCATOR_SCHEMA: &str = "CREATE TABLE __sys_raft_facet_allocator(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    generation INTEGER NOT NULL CHECK(typeof(generation)='integer' AND generation>0))";
const FACTORY_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS __sys_raft_facet_factory(
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), digest BLOB NOT NULL
            )";
const DEPTH: usize = 3;
const NAME_BYTES: usize = 256;
const IMAGE_BYTES: u64 = 1024 * 1024;
const TOTAL_BYTES: u64 = 8 * IMAGE_BYTES;
pub(crate) const CHILDREN: usize = 64;
const APPLICATION_ID: u32 = 0x43464143;

thread_local! {
    static EDITING: Cell<bool> = const { Cell::new(false) };
}

struct Edit;

impl Edit {
    fn enter() -> Result<Self> {
        ensure!(
            !EDITING.with(|editing| editing.replace(true)),
            "nested facet directory edit"
        );
        Ok(Self)
    }
}

impl Drop for Edit {
    fn drop(&mut self) {
        EDITING.with(|editing| editing.set(false));
    }
}

// The parent transaction is already open and borrowed by the command. Keep
// rollback on drop for this fixed framework batch, including on unwind.
struct Savepoint<'a> {
    connection: &'a Connection,
    released: bool,
}

impl Drop for Savepoint<'_> {
    fn drop(&mut self) {
        if !self.released {
            if let Err(error) = self
                .connection
                .execute_batch("ROLLBACK TO cellar_facet_edit; RELEASE cellar_facet_edit")
            {
                super::command::poison(format!("facet edit rollback failed: {error}"));
            }
        }
    }
}

/// A separate, bounded SQLite database at one facet generation. The database
/// view is borrowed for a command or query callback and cannot commit itself.
pub struct FacetDatabase {
    generation: u64,
    database: Connection,
}

impl FacetDatabase {
    /// The durable generation allocated when this facet was created.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn execute(&self, sql: &str, params: impl Params) -> Result<usize> {
        check_sql_rename(sql).map_err(anyhow::Error::msg)?;
        Ok(as_user_sql(|| self.database.execute(sql, params))?)
    }

    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        check_sql_rename(sql).map_err(anyhow::Error::msg)?;
        Ok(as_user_sql(|| self.database.execute_batch(sql))?)
    }

    pub fn query_row<T>(
        &self,
        sql: &str,
        params: impl Params,
        read: impl FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<T> {
        check_sql_rename(sql).map_err(anyhow::Error::msg)?;
        Ok(as_user_sql(|| self.database.query_row(sql, params, read))?)
    }
}

fn path_bytes(path: &[&str]) -> Result<Vec<u8>> {
    ensure!((1..=DEPTH).contains(&path.len()), "facet path depth");
    let mut encoded = Vec::new();
    for segment in path {
        ensure!(
            segment.len() <= NAME_BYTES,
            "facet name is longer than 256 bytes"
        );
        encoded.extend_from_slice(&(segment.len() as u16).to_be_bytes());
        encoded.extend_from_slice(segment.as_bytes());
    }
    Ok(encoded)
}

fn parent_length(path: &[u8]) -> Result<usize> {
    let mut rest = path;
    for depth in 0..DEPTH {
        let (size, tail) = rest
            .split_at_checked(2)
            .ok_or(CommandFailure::CorruptState)?;
        let size = usize::from(u16::from_be_bytes(size.try_into()?));
        ensure!(size <= NAME_BYTES, CommandFailure::CorruptState);
        let (segment, tail) = tail
            .split_at_checked(size)
            .ok_or(CommandFailure::CorruptState)?;
        std::str::from_utf8(segment)?;
        let parent = path.len() - rest.len();
        rest = tail;
        if rest.is_empty() {
            return Ok(parent);
        }
        ensure!(depth + 1 < DEPTH, CommandFailure::CorruptState);
    }
    Err(CommandFailure::CorruptState.into())
}

fn directory_exists(parent: &Connection) -> Result<bool> {
    let mut statement = parent.prepare(
        "SELECT name,type,sql FROM main.sqlite_schema WHERE name COLLATE NOCASE IN (?1,?2) LIMIT 3",
    )?;
    let mut rows = statement.query([TABLE, ALLOCATOR])?;
    let mut directory = false;
    let mut allocator = false;
    while let Some(row) = rows.next()? {
        let (seen, ddl) = match row.get_ref(0)?.as_str()? {
            TABLE => (&mut directory, SCHEMA),
            ALLOCATOR => (&mut allocator, ALLOCATOR_SCHEMA),
            _ => return Err(CommandFailure::CorruptState.into()),
        };
        ensure!(
            !*seen && row.get_ref(1)?.as_str()? == "table" && row.get_ref(2)?.as_str()? == ddl,
            CommandFailure::CorruptState
        );
        *seen = true;
    }
    ensure!(directory == allocator, CommandFailure::CorruptState);
    Ok(directory)
}

fn allocation(parent: &Connection) -> Result<u64> {
    let sequence = parent.query_row(
        "SELECT generation FROM __sys_raft_facet_allocator WHERE singleton=1",
        [],
        |row| row.get::<_, u64>(0),
    )?;
    ensure!(sequence > 0, CommandFailure::CorruptState);
    Ok(sequence)
}

fn digest(path: &[u8], generation: u64, image: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"cellar-facet-database-1\0");
    hash.update(generation.to_be_bytes());
    hash.update((path.len() as u16).to_be_bytes());
    hash.update(path);
    hash.update(image);
    hash.finalize().into()
}

fn image_header(image: &[u8]) -> Result<()> {
    ensure!(
        (512..=IMAGE_BYTES as usize).contains(&image.len())
            && image.starts_with(b"SQLite format 3\0")
            && image[18..20] == [1, 1]
            && image[68..72] == APPLICATION_ID.to_be_bytes(),
        CommandFailure::CorruptState
    );
    let size = u16::from_be_bytes(image[16..18].try_into()?);
    let size = if size == 1 { 65_536 } else { usize::from(size) };
    ensure!(
        (512..=65_536).contains(&size)
            && size.is_power_of_two()
            && image.len().is_multiple_of(size),
        CommandFailure::CorruptState
    );
    Ok(())
}

fn open(image: Option<&[u8]>, read_only: bool) -> Result<Connection> {
    let mut child = Connection::open_in_memory()?;
    if let Some(image) = image {
        image_header(image)?;
        child.deserialize_read_exact(MAIN_DB, image, image.len(), read_only)?;
    } else {
        child.pragma_update(None, "application_id", APPLICATION_ID)?;
    }
    child.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA foreign_keys=ON; PRAGMA temp_store=MEMORY; PRAGMA cache_size=-64;")?;
    if !read_only {
        let page_size: u64 = child.pragma_query_value(None, "page_size", |row| row.get(0))?;
        child.pragma_update(None, "max_page_count", IMAGE_BYTES / page_size)?;
    }
    // The newly opened child owns the handle, with no application statements.
    super::command::limit_command_connection(&child, Some(IMAGE_BYTES as i32))?;
    Ok(child)
}

struct Member {
    generation: u64,
    image: Vec<u8>,
}

fn load(parent: &Connection, path: &[u8]) -> Result<Option<Member>> {
    let mut statement = parent.prepare(
        "SELECT generation,length(image),CASE WHEN length(image)<=?2 THEN image END,
                CASE WHEN length(digest)=32 THEN digest END
         FROM __sys_raft_facet_databases WHERE path=?1",
    )?;
    let mut rows = statement.query(rusqlite::params![path, IMAGE_BYTES])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let (generation, image) = verify_member(path, row, 0)?;
    Ok(Some(Member {
        generation,
        image: image.to_vec(),
    }))
}

fn verify_member<'row>(
    path: &[u8],
    row: &'row Row<'_>,
    column: usize,
) -> Result<(u64, &'row [u8])> {
    let generation: u64 = row.get(column)?;
    let length: u64 = row.get(column + 1)?;
    ensure!(
        generation > 0 && length <= IMAGE_BYTES,
        CommandFailure::CorruptState
    );
    let image = row.get_ref(column + 2)?.as_blob()?;
    image_header(image)?;
    ensure!(
        length == image.len() as u64
            && row.get_ref(column + 3)?.as_blob()? == digest(path, generation, image),
        CommandFailure::CorruptState
    );
    Ok((generation, image))
}

pub(crate) fn verify(parent: &Connection) -> Result<()> {
    as_framework_sql(|| {
        if !directory_exists(parent)? {
            return Ok(());
        }
        let allocation = allocation(parent)?;
        let mut statement = parent.prepare(
            "SELECT CASE WHEN length(path)<=?2 THEN path END,generation,length(image),
                    CASE WHEN length(image)<=?3 THEN image END,
                    CASE WHEN length(digest)=32 THEN digest END
             FROM __sys_raft_facet_databases ORDER BY path LIMIT ?1",
        )?;
        let mut rows = statement.query(rusqlite::params![
            CHILDREN + 1,
            DEPTH * (NAME_BYTES + 2),
            IMAGE_BYTES
        ])?;
        let mut seen = BTreeSet::<Vec<u8>>::new();
        let mut total = 0;
        while let Some(row) = rows.next()? {
            let path = row.get_ref(0)?.as_blob()?;
            let ancestor = parent_length(path)?;
            ensure!(
                seen.len() < CHILDREN && (ancestor == 0 || seen.contains(&path[..ancestor])),
                CommandFailure::CorruptState
            );
            let (generation, image) = verify_member(path, row, 1)?;
            total += image.len() as u64;
            ensure!(
                generation <= allocation && total <= TOTAL_BYTES,
                CommandFailure::CorruptState
            );
            let child = open(Some(image), true)?;
            let status: String = child.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
            ensure!(status == "ok", CommandFailure::CorruptState);
            ensure!(seen.insert(path.to_vec()), CommandFailure::CorruptState);
        }
        Ok(())
    })
}

pub(super) fn edit<T>(
    parent: &Connection,
    path: &[&str],
    callback: impl FnOnce(&FacetDatabase) -> Result<T>,
) -> Result<T> {
    let _editing = Edit::enter()?;
    let (pending, child) = begin(parent, path)?;
    let value = callback(&child)?;
    finish(parent, pending, child)?;
    Ok(value)
}

pub(super) struct PendingEdit {
    path: Vec<u8>,
    member: Option<Member>,
    generation: u64,
}

impl FacetDatabase {
    pub(super) fn into_connection(self) -> Connection {
        self.database
    }
}

pub(super) fn begin(parent: &Connection, path: &[&str]) -> Result<(PendingEdit, FacetDatabase)> {
    let path = path_bytes(path)?;
    let ancestor = parent_length(&path)?;
    let (generation, member) = as_framework_sql(|| -> Result<_> {
        let existing = directory_exists(parent)?;
        let (member, count, allocator) = if existing {
            if ancestor != 0 {
                let found: bool = parent.query_row(
                    "SELECT EXISTS(SELECT 1 FROM __sys_raft_facet_databases WHERE path=?1)",
                    [&path[..ancestor]],
                    |row| row.get(0),
                )?;
                ensure!(found, "facet parent does not exist");
            }
            let count: usize = parent.query_row(
                "SELECT count(*) FROM __sys_raft_facet_databases",
                [],
                |row| row.get(0),
            )?;
            (load(parent, &path)?, count, allocation(parent)?)
        } else {
            ensure!(ancestor == 0, "facet parent does not exist");
            (None, 0, 0)
        };
        let generation = match &member {
            Some(member) => member.generation,
            None => {
                ensure!(count < CHILDREN, CommandFailure::Overloaded);
                allocator
                    .checked_add(1)
                    .filter(|n| *n <= i64::MAX as u64)
                    .ok_or(CommandFailure::Overloaded)?
            }
        };
        Ok((generation, member))
    })?;
    let child = FacetDatabase {
        generation,
        database: open(member.as_ref().map(|member| member.image.as_slice()), false)?,
    };
    child
        .database
        .authorizer(Some(super::command::authorize_command))?;
    as_framework_sql(|| super::as_storage_transaction(|| child.database.execute_batch("BEGIN")))?;
    Ok((
        PendingEdit {
            path,
            member,
            generation,
        },
        child,
    ))
}

pub(super) fn generation(parent: &Connection, path: &[&str]) -> Result<Option<u64>> {
    use rusqlite::OptionalExtension;

    let path = path_bytes(path)?;
    as_framework_sql(|| {
        if !directory_exists(parent)? {
            return Ok(None);
        }
        Ok(parent
            .query_row(
                "SELECT generation FROM __sys_raft_facet_databases WHERE path=?1",
                [&path],
                |row| row.get(0),
            )
            .optional()?)
    })
}

pub(super) fn bind_factory(parent: &Connection, path: &[&str], binding: &[u8; 32]) -> Result<u64> {
    edit(parent, path, |child| {
        as_framework_sql(|| {
            child.database.execute_batch(FACTORY_SCHEMA)?;
            child.database.execute(
            "INSERT INTO __sys_raft_facet_factory VALUES(1,?1) ON CONFLICT(singleton) DO NOTHING",
            [binding.as_slice()],
        )?;
            let installed: Vec<u8> = child.database.query_row(
                "SELECT digest FROM __sys_raft_facet_factory WHERE singleton=1",
                [],
                |row| row.get(0),
            )?;
            ensure!(installed == binding, CommandFailure::UnsupportedCapability);
            Ok(child.generation())
        })
    })
}

pub(super) fn finish(
    parent: &Connection,
    pending: PendingEdit,
    child: FacetDatabase,
) -> Result<()> {
    pending.finish(parent, child.into_connection()).map(drop)
}

impl PendingEdit {
    pub(super) fn finish(self, parent: &Connection, child: Connection) -> Result<bool> {
        let Self {
            path,
            member,
            generation,
        } = self;
        as_framework_sql(|| super::as_storage_transaction(|| child.execute_batch("COMMIT")))?;
        let image = child.serialize(MAIN_DB)?;
        ensure!(
            image.len() as u64 <= IMAGE_BYTES,
            CommandFailure::Overloaded
        );
        image_header(&image)?;
        let (existing, count, total): (bool, usize, u64) = as_framework_sql(|| {
            let existing = directory_exists(parent)?;
            if !existing {
                ensure!(
                    member.is_none() && generation == 1,
                    CommandFailure::CorruptState
                );
                return Ok((false, 0, 0));
            }
            if let Some(member) = &member {
                let current: u64 = parent.query_row(
                    "SELECT generation FROM __sys_raft_facet_databases WHERE path=?1",
                    [&path],
                    |row| row.get(0),
                )?;
                ensure!(current == member.generation, CommandFailure::Unavailable);
            } else {
                ensure!(
                    allocation(parent)?.checked_add(1) == Some(generation),
                    CommandFailure::Unavailable
                );
            }
            let (count, total) = parent.query_row(
                "SELECT count(*),coalesce(sum(length(image)),0) FROM __sys_raft_facet_databases",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            Ok((true, count, total))
        })?;
        let old_size = member.as_ref().map_or(0, |member| member.image.len()) as u64;
        ensure!(
            count <= CHILDREN
                && (member.is_some() || count < CHILDREN)
                && total
                    .checked_sub(old_size)
                    .and_then(|n| n.checked_add(image.len() as u64))
                    .is_some_and(|n| n <= TOTAL_BYTES),
            CommandFailure::Overloaded
        );
        if member
            .as_ref()
            .is_some_and(|member| member.image.as_slice() == &*image)
        {
            return Ok(false);
        }
        let digest = digest(&path, generation, &image);
        // The callback never runs inside the savepoint. A caller may catch a
        // failed edit and commit its other work without committing half a directory.
        as_framework_sql(|| {
            super::as_storage_transaction(|| -> Result<()> {
                ensure!(!parent.is_autocommit(), CommandFailure::CorruptState);
                parent.execute_batch("SAVEPOINT cellar_facet_edit")?;
                let mut savepoint = Savepoint {
                    connection: parent,
                    released: false,
                };
                if !existing {
                    parent.execute_batch(SCHEMA)?;
                    parent.execute_batch(ALLOCATOR_SCHEMA)?;
                }
                if member.is_some() {
                    parent.execute(
                        "UPDATE __sys_raft_facet_databases SET image=?2,digest=?3 WHERE path=?1",
                        rusqlite::params![path, &*image, digest],
                    )?;
                } else {
                    parent.execute(
                "INSERT INTO __sys_raft_facet_databases(generation,path,image,digest) VALUES(?1,?2,?3,?4)",
                rusqlite::params![generation, path, &*image, digest],
            )?;
                    parent.execute(
                        "INSERT INTO __sys_raft_facet_allocator(singleton,generation) VALUES(1,?1)
                 ON CONFLICT(singleton) DO UPDATE SET generation=excluded.generation",
                        [generation],
                    )?;
                }
                parent.execute_batch("RELEASE cellar_facet_edit")?;
                savepoint.released = true;
                Ok(())
            })
        })?;
        Ok(true)
    }
}

pub(super) fn delete(parent: &Connection, path: &[&str]) -> Result<usize> {
    let _editing = Edit::enter()?;
    ensure!(!parent.is_autocommit(), CommandFailure::CorruptState);
    let path = path_bytes(path)?;
    as_framework_sql(|| {
        if !directory_exists(parent)? {
            return Ok(0);
        }
        Ok(parent.execute(
            "DELETE FROM __sys_raft_facet_databases WHERE substr(path,1,length(?1))=?1",
            [&path],
        )?)
    })
}

pub(crate) fn read<T>(
    parent: &Connection,
    path: &[&str],
    callback: impl FnOnce(&FacetDatabase) -> Result<T>,
) -> Result<Option<T>> {
    let path = path_bytes(path)?;
    let member = as_framework_sql(|| {
        if directory_exists(parent)? {
            load(parent, &path)
        } else {
            Ok(None)
        }
    })?;
    member
        .map(|member| {
            let database = open(Some(&member.image), true)?;
            database.authorizer(Some(|context: rusqlite::hooks::AuthContext<'_>| {
                use rusqlite::hooks::Authorization;
                if super::command::authorize_command(context) != Authorization::Allow {
                    return Authorization::Deny;
                }
                super::immutable::authorize_read_action(context)
            }))?;
            callback(&FacetDatabase {
                generation: member.generation,
                database,
            })
        })
        .transpose()
}
