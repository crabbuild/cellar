// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Separate facet databases stored inside the parent cell's authenticated image.

#[cfg(test)]
#[path = "raft_facets_tests.rs"]
mod tests;

use super::{as_framework_sql, as_user_sql, check_sql_rename};
use crate::application::consensus::{native_work, CommandFailure, Durability};
use anyhow::{ensure, Result};
use rusqlite::{Connection, OptionalExtension, Params, Row, MAIN_DB};
use sha2::{Digest, Sha256};
use std::cell::Cell;
use std::collections::BTreeSet;

const TABLE: &str = "__sys_raft_facet_databases";
const SCHEMA: &str = "CREATE TABLE __sys_raft_facet_databases(
    generation INTEGER PRIMARY KEY CHECK(generation>0),
    path BLOB NOT NULL UNIQUE CHECK(typeof(path)='blob' AND length(path) BETWEEN 2 AND 774),
    image BLOB NOT NULL CHECK(typeof(image)='blob' AND length(image) BETWEEN 512 AND 2097152),
    digest BLOB NOT NULL CHECK(typeof(digest)='blob' AND length(digest)=32))";
const ALLOCATOR: &str = "__sys_raft_facet_allocator";
const ALLOCATOR_SCHEMA: &str = "CREATE TABLE __sys_raft_facet_allocator(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    generation INTEGER NOT NULL CHECK(typeof(generation)='integer' AND generation>0))";
const FACTORY_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS __sys_raft_facet_factory(
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), digest BLOB NOT NULL
            )";
const STARTUP_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS __sys_raft_facet_startup(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    class TEXT NOT NULL CHECK(length(CAST(class AS BLOB)) BETWEEN 1 AND 128),
    identity BLOB NOT NULL, props BLOB NOT NULL
) STRICT";
const ALARM_EDIT_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS __sys_raft_facet_alarm_edit(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), due INTEGER CHECK(due>=0)
) STRICT";
const DEPTH: usize = 3;
const NAME_BYTES: usize = 256;
const IMAGE_BYTES: u64 = 2 * 1024 * 1024;
const TOTAL_BYTES: u64 = 8 * 1024 * 1024;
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
                .execute_batch("ROLLBACK TO cellule_facet_edit; RELEASE cellule_facet_edit")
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
    pub(super) fn factory_digest(&self) -> Result<[u8; 32]> {
        let digest: Vec<u8> = as_framework_sql(|| {
            self.database.query_row(
                "SELECT digest FROM __sys_raft_facet_factory WHERE singleton=1",
                [],
                |r| r.get(0),
            )
        })?;
        digest
            .try_into()
            .map_err(|_| CommandFailure::CorruptState.into())
    }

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

pub(super) fn path_for_generation(parent: &Connection, generation: u64) -> Result<Vec<String>> {
    let encoded: Vec<u8> = as_framework_sql(|| {
        parent.query_row(
            "SELECT path FROM __sys_raft_facet_databases WHERE generation=?1",
            [generation],
            |row| row.get(0),
        )
    })?;
    parent_length(&encoded)?;
    let mut remaining = encoded.as_slice();
    let mut path = Vec::new();
    while !remaining.is_empty() {
        let size = usize::from(u16::from_be_bytes(remaining[..2].try_into()?));
        path.push(std::str::from_utf8(&remaining[2..2 + size])?.to_owned());
        remaining = &remaining[2 + size..];
    }
    Ok(path)
}

#[derive(PartialEq, Eq)]
pub(crate) struct FactoryStartup {
    pub class: String,
    pub identity: Vec<u8>,
    pub props: Vec<u8>,
}

impl FactoryStartup {
    pub(crate) fn digest(&self, schema: &[u8; 32]) -> [u8; 32] {
        // Preserve the original identity binding for existing children.
        let mut hash = Sha256::new();
        hash.update(b"shared-facet-factory-1");
        hash.update((self.class.len() as u16).to_be_bytes());
        hash.update(self.class.as_bytes());
        hash.update(schema);
        hash.update((self.identity.len() as u64).to_be_bytes());
        hash.update(&self.identity);
        hash.update(&self.props);
        hash.finalize().into()
    }
}

fn has_table(db: &Connection, table: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [table],
        |r| r.get(0),
    )?)
}

fn startup(db: &Connection) -> Result<Option<FactoryStartup>> {
    if !has_table(db, "__sys_raft_facet_startup")? {
        return Ok(None);
    }
    Ok(Some(db.query_row(
        "SELECT class,identity,props FROM __sys_raft_facet_startup WHERE singleton=1",
        [],
        |r| {
            Ok(FactoryStartup {
                class: r.get(0)?,
                identity: r.get(1)?,
                props: r.get(2)?,
            })
        },
    )?))
}

pub(super) fn read_startup(
    parent: &Connection,
    path: &[&str],
    generation: u64,
) -> Result<(FactoryStartup, [u8; 32])> {
    read(parent, path, |child| {
        ensure!(
            child.generation() == generation,
            CommandFailure::Unavailable
        );
        as_framework_sql(|| {
            let startup = startup(&child.database)?.ok_or(CommandFailure::CorruptState)?;
            Ok((startup, child.factory_digest()?))
        })
    })?
    .ok_or_else(|| CommandFailure::CorruptState.into())
}

pub(super) fn stage_alarm(db: &Connection, due: Option<i64>) -> Result<()> {
    ensure!(
        due.is_none_or(|at| at >= 0),
        CommandFailure::UnsupportedCapability
    );
    // Keep this edit in the private child transaction. Storage::tx rollback
    // must discard it just as it discards the child's SQL writes.
    db.execute_batch(ALARM_EDIT_SCHEMA)?;
    db.execute(
        "INSERT INTO __sys_raft_facet_alarm_edit VALUES(1,?1)
        ON CONFLICT(singleton) DO UPDATE SET due=excluded.due",
        [due],
    )?;
    Ok(())
}

pub(super) fn alarm_edit(db: &Connection) -> Result<Option<Option<i64>>> {
    if !has_table(db, "__sys_raft_facet_alarm_edit")? {
        return Ok(None);
    }
    Ok(db
        .query_row(
            "SELECT due FROM __sys_raft_facet_alarm_edit WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .optional()?)
}

fn directory_exists(parent: &Connection) -> Result<bool> {
    let mut statement = parent.prepare_cached(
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
    hash.update(b"cellule-facet-database-1\0");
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
        native_work::verify_facet_alarms(parent)?;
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
            ensure!(
                status == "ok" && alarm_edit(&child)?.is_none(),
                CommandFailure::CorruptState
            );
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

pub(super) struct Checkpoint {
    path: Vec<u8>,
    generation: u64,
    before: [u8; 32],
    image: Vec<u8>,
    alarm: Option<Option<i64>>,
    minimum: Durability,
}

impl Checkpoint {
    pub(super) fn apply(&self, parent: &Connection) -> Result<()> {
        as_framework_sql(|| {
            let next = digest(&self.path, self.generation, &self.image);
            let changed = parent.execute(
                "UPDATE __sys_raft_facet_databases SET image=?1,digest=?2 WHERE generation=?3 AND path=?4 AND digest=?5
                 AND (SELECT coalesce(sum(length(image)),0) FROM __sys_raft_facet_databases)-length(image)+length(?1)<=?6",
                rusqlite::params![self.image, next, self.generation, self.path, self.before, TOTAL_BYTES],
            )?;
            ensure!(changed == 1, CommandFailure::Unavailable);
            if let Some(due) = self.alarm {
                native_work::set_facet_alarm(parent, self.generation, due, self.minimum)?;
            }
            Ok(())
        })
    }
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

/// Switch only the constructor binding. The private edit preserves the child
/// generation, descendants, pending alarms, identity and application pages.
pub(super) fn upgrade(
    parent: &Connection,
    path: &[&str],
    expected: (&str, &[u8], &[u8; 32]),
    replacement: (&str, &[u8], &[u8; 32]),
) -> Result<()> {
    ensure!(
        generation(parent, path)?.is_some(),
        CommandFailure::Unavailable
    );
    edit(parent, path, |child| {
        as_framework_sql(|| {
            let mut old = startup(&child.database)?.ok_or(CommandFailure::UnsupportedCapability)?;
            ensure!(
                old.class == expected.0 && old.props == expected.1,
                CommandFailure::UnsupportedCapability
            );
            let before = old.digest(expected.2);
            old.class = replacement.0.to_owned();
            old.props = replacement.1.to_vec();
            let after = old.digest(replacement.2);
            ensure!(
                child.database.execute(
                    "UPDATE __sys_raft_facet_factory SET digest=?1 WHERE singleton=1 AND digest=?2",
                    rusqlite::params![after, before],
                )? == 1,
                CommandFailure::CorruptState
            );
            ensure!(
                child.database.execute(
                    "UPDATE __sys_raft_facet_startup SET class=?1,props=?2 WHERE singleton=1",
                    rusqlite::params![old.class, old.props],
                )? == 1,
                CommandFailure::CorruptState
            );
            Ok(())
        })
    })
}

pub(super) fn bind_factory(
    parent: &Connection,
    path: &[&str],
    values: &FactoryStartup,
    binding: &[u8; 32],
) -> Result<u64> {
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
            child.database.execute_batch(STARTUP_SCHEMA)?;
            child.database.execute(
                "INSERT INTO __sys_raft_facet_startup VALUES(1,?1,?2,?3)
                ON CONFLICT(singleton) DO NOTHING",
                rusqlite::params![values.class, values.identity, values.props],
            )?;
            ensure!(
                startup(&child.database)?.as_ref() == Some(values),
                CommandFailure::CorruptState
            );
            Ok(child.generation())
        })
    })
}

pub(super) fn finish(
    parent: &Connection,
    pending: PendingEdit,
    child: FacetDatabase,
) -> Result<()> {
    pending
        .finish(parent, child.into_connection(), None)
        .map(drop)
}

impl PendingEdit {
    /// Snapshot the currently installed child without changing its open SQL
    /// transaction. The working owner proves this exact image before allowing
    /// the callback to resume. Child writes never enter the parent savepoint.
    pub(super) fn checkpoint(&self, child: &Connection, minimum: Durability) -> Result<Checkpoint> {
        let member = self
            .member
            .as_ref()
            .ok_or(CommandFailure::UnsupportedCapability)?;
        let before = digest(&self.path, self.generation, &member.image);
        let (image, alarm) = as_framework_sql(|| -> Result<_> {
            let alarm = alarm_edit(child)?;
            // Freeze a complete SQLite transaction before serializing. The
            // savepoint admission excludes public child storage transactions.
            super::as_storage_transaction(|| child.execute_batch("COMMIT"))?;
            let snapshot = child.serialize(MAIN_DB).map(|image| image.to_vec());
            super::as_storage_transaction(|| child.execute_batch("BEGIN"))?;
            let snapshot = snapshot?;
            let image = if alarm.is_some() {
                // Keep the running transaction unchanged if the proof is
                // abandoned. Only its detached checkpoint clears this edit.
                let copy = open(Some(&snapshot), false)?;
                copy.execute("DELETE FROM __sys_raft_facet_alarm_edit", [])?;
                let serialized = copy.serialize(MAIN_DB)?;
                serialized.to_vec()
            } else {
                snapshot
            };
            image_header(&image)?;
            Ok((image, alarm))
        })?;
        Ok(Checkpoint {
            path: self.path.clone(),
            generation: self.generation,
            before,
            image,
            alarm,
            minimum,
        })
    }

    pub(super) fn adopt_checkpoint(
        &mut self,
        child: &Connection,
        checkpoint: Checkpoint,
    ) -> Result<()> {
        let member = self.member.as_mut().ok_or(CommandFailure::CorruptState)?;
        ensure!(
            self.generation == checkpoint.generation && self.path == checkpoint.path,
            CommandFailure::CorruptState
        );
        if checkpoint.alarm.is_some() {
            as_framework_sql(|| child.execute("DELETE FROM __sys_raft_facet_alarm_edit", []))?;
        }
        member.image = checkpoint.image;
        Ok(())
    }

    pub(super) fn finish(
        self,
        parent: &Connection,
        child: Connection,
        minimum: Option<Durability>,
    ) -> Result<bool> {
        let Self {
            path,
            member,
            generation,
        } = self;
        let alarm = as_framework_sql(|| -> Result<_> {
            let change = alarm_edit(&child)?;
            if change.is_some() {
                ensure!(minimum.is_some(), CommandFailure::CorruptState);
                child.execute("DELETE FROM __sys_raft_facet_alarm_edit", [])?;
            }
            super::as_storage_transaction(|| child.execute_batch("COMMIT"))?;
            Ok(change)
        })?;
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
        let unchanged = member
            .as_ref()
            .is_some_and(|member| member.image.as_slice() == &*image);
        if unchanged && alarm.is_none() {
            return Ok(false);
        }
        let digest = digest(&path, generation, &image);
        // The callback never runs inside the savepoint. A caller may catch a
        // failed edit and commit its other work without committing half a directory.
        as_framework_sql(|| {
            super::as_storage_transaction(|| -> Result<()> {
                ensure!(!parent.is_autocommit(), CommandFailure::CorruptState);
                parent.execute_batch("SAVEPOINT cellule_facet_edit")?;
                let mut savepoint = Savepoint {
                    connection: parent,
                    released: false,
                };
                if !existing {
                    parent.execute_batch(SCHEMA)?;
                    parent.execute_batch(ALLOCATOR_SCHEMA)?;
                }
                if member.is_some() && !unchanged {
                    parent.execute(
                        "UPDATE __sys_raft_facet_databases SET image=?2,digest=?3 WHERE path=?1",
                        rusqlite::params![path, &*image, digest],
                    )?;
                } else if member.is_none() {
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
                if let Some(due) = alarm {
                    native_work::set_facet_alarm(
                        parent,
                        generation,
                        due,
                        minimum.ok_or(CommandFailure::CorruptState)?,
                    )?;
                }
                parent.execute_batch("RELEASE cellule_facet_edit")?;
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
        super::as_storage_transaction(|| -> Result<_> {
            parent.execute_batch("SAVEPOINT cellule_facet_edit")?;
            let mut savepoint = Savepoint {
                connection: parent,
                released: false,
            };
            native_work::remove_facet_alarms(parent, &path)?;
            let removed = parent.execute(
                "DELETE FROM __sys_raft_facet_databases WHERE substr(path,1,length(?1))=?1",
                [&path],
            )?;
            parent.execute_batch("RELEASE cellule_facet_edit")?;
            savepoint.released = true;
            Ok(removed)
        })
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
