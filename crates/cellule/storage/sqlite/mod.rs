// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellule.

// SQLite runs on the cell's execution thread outside the actor domain.
#![allow(clippy::disallowed_methods)]

//! Synchronous SQLite storage for durable Rust cells. Each cell has its own
//! replicated, epoch-fenced database. Its execution thread owns the connection
//! from activation through eviction; scopes identify activation-bound rows.
use anyhow::Context as _;
use rusqlite::{Connection, OptionalExtension};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::ffi::{CStr, CString};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

mod cached;
mod command;
mod commits;
mod eager_sql;
#[cfg(not(cellule_internal_tests))]
pub(crate) mod local_wal;
#[cfg(test)]
pub(crate) use cached::watch_compilations;
pub(crate) use cached::CachedSql;
pub(crate) use command::bind_storage as bind_raft_command_storage;
pub(crate) use command::binding_ordinal as next_raft_binding_ordinal;
pub(crate) use command::capture_dispatch as capture_raft_dispatch;
pub(crate) use command::commit_work as commit_raft_work;
pub(crate) use command::confirm_checkpoint_work as confirm_raft_checkpoint_work;
pub(crate) use command::confirm_read_work as confirm_raft_read_work;
pub(crate) use command::dispatch_has_writer as raft_dispatch_has_writer;
pub(crate) use command::facets as raft_facet_turn;
pub(crate) use command::own_resource as own_raft_resource;
pub(crate) use command::require_dispatch_storage as require_raft_dispatch_storage;
pub(crate) use command::require_storage as require_raft_command_storage;
pub(crate) use command::schedule_dispatch_work as schedule_raft_dispatch_work;
pub(crate) use command::schedule_unreferenced as schedule_raft_unreferenced;
pub(crate) use command::schedule_work as schedule_raft_work;
pub(crate) use command::{ActiveCommand, CommandDatabase};
pub use command::{CommandInputs, CommandTransaction};
pub(crate) use commits::CommitWatch;
pub(crate) mod raft_facets;
pub use raft_facets::FacetDatabase;
pub(crate) mod cell_queue;
pub(crate) mod cell_workflow;
mod console;
pub(crate) mod container_bindings;
pub(crate) mod container_execution;
pub(crate) mod container_maintenance;
pub(crate) mod container_outbound;
mod erase;
pub(crate) mod event_log;
mod event_schema;
pub(crate) mod facet_incarnations;
pub(crate) mod filesystem;
#[cfg(test)]
mod identity_tests;
mod immutable;
mod kv_cursor;
pub(crate) mod raft_binding_recovery;
pub(crate) mod raft_bindings;
mod raft_cursors;
pub(crate) mod raft_payloads;
pub(crate) use immutable::{require_storage as require_raft_query_storage, QueryFrame};
pub(crate) use kv_cursor::KvCursorRange;
pub(crate) use raft_cursors::raft_sql_cursor_lifetime;
pub(crate) mod inbox;
#[cfg(test)]
mod json_reads_tests;
pub(crate) mod sandbox_catalog;
pub(crate) mod sandbox_children;
pub(crate) mod sandbox_erasure;
pub(crate) mod sandbox_shared;
pub(crate) mod sandbox_work;
pub use immutable::{
    open_immutable_extent_image, open_immutable_generation, ImmutableQuery, ImmutableQueryOptions,
};
pub(crate) mod outbox;
pub(crate) mod outbox_control;
#[cfg(test)]
mod transaction_cache_tests;
pub(crate) mod wake_record;
pub(crate) mod websocket_sessions;
pub(crate) mod work;
pub(crate) use console::{sql_console, sql_console_in_transaction, sql_console_migrations};

// Each Raft image belongs to exactly one cell. Both private writes and
// committed reads use this persisted row scope across placement and recovery.
pub(crate) const RAFT_STORAGE_SCOPE: &str = "\0raft-command";
pub(crate) const RAFT_FACET_STORAGE_SCOPE: &str = "\0raft-facet";

/// The admitted invocation's effective minimum, including explicit requests.
/// Metadata only: this grants no I/O or proof authority.
pub(crate) fn raft_invocation_minimum() -> anyhow::Result<cellule_logic::consensus::Durability> {
    Ok(capture_raft_dispatch()?
        .ok_or(crate::application::consensus::CommandFailure::Unavailable)?
        .binding_source()?
        .durability)
}

/// Read the alarm and its identity before releasing the source's SQLite lock.
pub(crate) fn alarm_snapshot(scope: &str) -> anyhow::Result<cellule_logic::wake::AlarmSnapshot> {
    if !dbs(|dbs| {
        dbs.borrow()
            .get(scope)
            .is_some_and(|cell| cell.replicated_wake)
    }) {
        return Ok(cellule_logic::wake::AlarmSnapshot::without_wake(
            with(scope, |connection| work::effective(connection, scope))
                .context("wake snapshot has no open cell")??,
        ));
    }
    with(scope, |c| {
        wake_record::snapshot(
            c,
            scope,
            total_changes(c) + data_version(c) + schema_version(c),
        )
    })
    .context("wake snapshot has no open cell")?
}

/// The storage of every cell one isolate hosts.
///
/// This state was thread-local, which was correct while a cell isolate *was*
/// a thread. It is not correct once a cell event is driven by a tokio task:
/// its turns run on whatever worker holds the isolate, so state keyed by
/// thread would be invisible to the next turn. The state therefore belongs
/// to the isolate, which is the thing a cell truly lives in.
///
/// Nothing here is synchronised, and it does not need to be: a turn holds
/// the isolate lock, so exactly one thread can reach these maps at a time.
/// That is the same guarantee the thread gave, obtained from the isolate
/// instead.
#[derive(Default)]
pub struct Cells {
    dbs: RefCell<HashMap<String, OpenCell>>,
    active_alarms: RefCell<HashMap<String, ActiveAlarm>>,
    /// Committed alarm mutations no turn has taken yet, `-1` for a delete.
    /// The turn that committed one drains it (`take_alarm_moves`) and the
    /// drive reports it to the host: the alarm move is a turn *output*,
    /// like the ops a turn starts, not a side channel to poll.
    alarm_moves: RefCell<HashMap<String, cellule_logic::wake::AlarmSnapshot>>,
    alarm_dirty: RefCell<HashSet<String>>,
    sync_list_cursors: RefCell<HashMap<u64, SyncListCursor>>,
    sql_cursors: RefCell<HashMap<u64, SqlCursor>>,
    sql_statement_caches: RefCell<HashMap<String, SqlStatementCache>>,
    sql_critical_errors: RefCell<HashMap<String, String>>,
    /// The schema cookie last read for a cell, and what it was read against.
    schema_cookies: RefCell<HashMap<String, SchemaCookie>>,
}

/// The database and the ownership epoch that authorized its activation.
///
/// These values are one residency invariant. Keeping them in one map entry
/// prevents asynchronous object-store work from recovering an epoch through a
/// later ownership lookup after a takeover.
struct OpenCell {
    // Drop before the writer, including on activation replacement.
    #[cfg(not(cellule_internal_tests))]
    local_wal: Option<local_wal::Backfill>,
    connection: Connection,
    epoch: u64,
    replicated_wake: bool,
    replicated: bool,
    backing: StorageBacking,
    /// How many commits began since an operator first watched this connection.
    commits: std::cell::OnceCell<Arc<AtomicU64>>,
    /// The committed-write position the first event of this activation
    /// started at. cellule's own activation writes sit at or below it, so a
    /// read-only answer reports what it observed only above it, and a reader
    /// on a cell no handler has written asks for no proof.
    published_position: Option<u64>,
    /// The stored name of the actor, which never changes. Every named call
    /// checks it.
    actor_name: Option<String>,
    /// A committed schema cookie, and whether that schema has sandbox objects.
    sandbox_schema: std::cell::Cell<Option<(u64, bool)>>,
}

enum StorageBacking {
    File {
        path: String,
        root_scope: String,
        facet_path: Vec<String>,
    },
    /// A facet: a database and a replication stream of its own
    /// (`crate::facet_streams`), opened inside its root's activation.
    Embedded {
        stream: String,
        root_path: String,
        root_scope: String,
        facet_path: Vec<String>,
        facet_depth: usize,
        /// Unique to this opening of the facet within the process. A facet
        /// that its root reopens, even at the same scope and epoch after a
        /// generation swap, is a new actor and takes a new value.
        opening: u64,
        /// The root cell's gate sample, see [`StorageIdentity::root_position`].
        root_position: u64,
        root_observed: Option<u64>,
    },
}

#[derive(Clone)]
pub(crate) struct StorageIdentity {
    pub root_path: String,
    pub root_scope: String,
    /// The elements that lead from the root to this facet's stream.
    pub facet_path: Vec<String>,
    /// The facets on that path. A recreated facet is one facet of two
    /// elements: its name and its incarnation.
    pub facet_depth: usize,
    pub epoch: u64,
    /// A facet has a replication stream of its own whenever its root has one.
    pub replicated: bool,
    /// A committed-write position of `root_scope`, sampled in the isolate that
    /// holds the root database.
    ///
    /// A facet is not a cell: it has no ownership of its own, so an egress it
    /// raises passes the root cell's output gate, which also holds whatever
    /// the root revealed to the facet in the call. The facet's isolate holds
    /// no connection to the root database and therefore cannot name a
    /// position in the root cell's space, so the sample travels with the
    /// facet. The facet's own writes are proved on the facet's own stream.
    pub root_position: u64,
    /// What a read-only answer of `root_scope` reports as observed at the same
    /// moment. A facet's read-only egress carries it, so a commit the facet
    /// can reveal is held exactly as the root cell's own reader holds it.
    pub root_observed: Option<u64>,
}

/// The cell an embedded facet's outbound effects gate against, and the sample
/// that names what they can reveal. See [`StorageIdentity::root_position`].
#[derive(Clone)]
pub(crate) struct RootGate {
    pub cell: String,
    /// The facet's own replication stream, which proves its writes.
    pub stream: String,
    /// The epoch the root cell was resident at when the sample was taken. The
    /// core refuses a ticket that names another epoch, so a facet image that
    /// outlived a reset cannot acknowledge a discarded write.
    pub epoch: u64,
    pub position: u64,
    pub observed: Option<u64>,
}

/// A cached `PRAGMA schema_version`, and the two things that can invalidate
/// it.
///
/// The pragma is a real query: it takes a shared pager lock, which is an
/// `fcntl` on the database file. `write_position` samples it twice per cell
/// event — once before the handler and once to take the write delta — so a
/// handler that touches no storage at all still paid two locked reads. A
/// profile of `/c/hello` found them; they were the single largest term the
/// stateless path does not have.
///
/// The cookie cannot move unless a statement runs on the connection, so a
/// sample that sees neither a new prepare nor a new completed change can
/// reuse the last value. Both counters are cheap: one atomic load and one
/// `sqlite3_total_changes64` call, neither of which touches the file.
struct SchemaCookie {
    cookie: u64,
    changes: u64,
    prepares: u64,
}

/// Statements prepared across every cell in the process.
///
/// Bumped by the SQL authorizer, which SQLite calls while preparing each
/// statement, so it counts exactly the events that can move a schema
/// cookie. Process-wide rather than per cell because the authorizer is a
/// bare function with no scope in hand — which only costs a cell an extra
/// pragma when *another* cell ran SQL, and never returns a stale answer.
static SQL_PREPARES: AtomicU64 = AtomicU64::new(0);

/// The KV statements. One text per operation, shared by every call site, so
/// the connection's statement cache holds one compiled statement for each
/// and a request pays no SQL parse for its gets and puts: at 7,000 writes/s
/// the fleet profile put ~7% of a node's CPU in `sqlite3Prepare` for these
/// three texts alone.
const KV_GET_SQL: &str = "SELECT v FROM __sys_cell_kv WHERE scope=?1 AND k=?2";
const KV_PUT_SQL: &str = "INSERT INTO __sys_cell_kv(scope,k,v) VALUES(?1,?2,?3) \
     ON CONFLICT(scope,k) DO UPDATE SET v=excluded.v";
const KV_DELETE_SQL: &str = "DELETE FROM __sys_cell_kv WHERE scope=?1 AND k=?2";
const KV_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS __sys_cell_kv \
         (scope TEXT, k TEXT, v TEXT, PRIMARY KEY(scope,k))";

/// The number of SQL compilations so far, for a test assertion: a
/// warm cell's gets and puts must not move it.
#[cfg(cellule_internal_tests)]
pub fn sql_prepares_for_test() -> u64 {
    SQL_PREPARES.load(Ordering::Relaxed)
}

/// SAFETY: the cursors and statement caches hold raw SQLite handles, so this
/// is not `Send` by inference. It is `Send` in fact: the handles move
/// between threads only with the isolate that owns them, and a thread
/// reaches them only while it holds that isolate's lock.
unsafe impl Send for Cells {}

thread_local! {
    /// The cells of the isolate this thread currently holds, or null.
    ///
    /// A pointer rather than the state itself: the state belongs to the
    /// isolate and only its address is thread business. `install` sets it
    /// for one turn, so the pointer is live exactly when a turn is running.
    static CURRENT_CELLS: std::cell::Cell<*const Cells> =
        const { std::cell::Cell::new(std::ptr::null()) };
    #[cfg(cellule_internal_tests)]
    static THREAD_OWNS_CELLS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl Cells {
    /// Make these cells reachable by the storage API for one turn.
    ///
    /// Restores whatever was installed before, so a nested entry — which the
    /// blocking cell run loop still does — leaves the outer turn's cells in
    /// place on the way out.
    pub fn install(&self) -> Installed {
        #[cfg(cellule_internal_tests)]
        if THREAD_OWNS_CELLS.get() {
            return Installed(CURRENT_CELLS.get());
        }
        Installed(CURRENT_CELLS.replace(self))
    }
}

impl Drop for Cells {
    fn drop(&mut self) {
        // Raw cursor and cached-statement pointers must be finalized while
        // their connections are still alive. Rust field drop order would
        // otherwise release `dbs` before the cursor/cache maps.
        let _installed = Installed(CURRENT_CELLS.replace(self));
        let scopes: Vec<_> = self.dbs.borrow().keys().cloned().collect();
        for scope in scopes {
            close(&scope);
        }
    }
}

pub struct Installed(*const Cells);

impl Drop for Installed {
    fn drop(&mut self) {
        CURRENT_CELLS.set(self.0);
    }
}

#[cfg(cellule_internal_tests)]
pub fn install_for_test() {
    thread_local! {
        static OWN: Cells = Cells::default();
    }
    OWN.with(|cells| CURRENT_CELLS.set(cells));
    THREAD_OWNS_CELLS.set(true);
}

/// Reach the current isolate's cells.
fn cells<T>(f: impl FnOnce(&Cells) -> T) -> T {
    let cells = CURRENT_CELLS.get();
    assert!(!cells.is_null(), "cell storage reached outside a turn");
    // SAFETY: non-null only between `Cells::install` and dropping its guard,
    // which spans one turn and therefore holds the isolate lock. The isolate
    // owns the state and outlives the turn.
    f(unsafe { &*cells })
}

// One accessor per map, so a call site names the state it wants and nothing
// else. Each takes the closure the thread-local `with` took, unchanged.
fn dbs<T>(f: impl FnOnce(&RefCell<HashMap<String, OpenCell>>) -> T) -> T {
    cells(|c| f(&c.dbs))
}

fn active_alarms<T>(f: impl FnOnce(&RefCell<HashMap<String, ActiveAlarm>>) -> T) -> T {
    cells(|c| f(&c.active_alarms))
}

fn alarm_moves<T>(
    f: impl FnOnce(&RefCell<HashMap<String, cellule_logic::wake::AlarmSnapshot>>) -> T,
) -> T {
    cells(|c| f(&c.alarm_moves))
}

fn alarm_dirty<T>(f: impl FnOnce(&RefCell<HashSet<String>>) -> T) -> T {
    cells(|c| f(&c.alarm_dirty))
}

fn sync_list_cursors<T>(f: impl FnOnce(&RefCell<HashMap<u64, SyncListCursor>>) -> T) -> T {
    cells(|c| f(&c.sync_list_cursors))
}

fn sql_cursors<T>(f: impl FnOnce(&RefCell<HashMap<u64, SqlCursor>>) -> T) -> T {
    cells(|c| f(&c.sql_cursors))
}

fn sql_statement_caches<T>(f: impl FnOnce(&RefCell<HashMap<String, SqlStatementCache>>) -> T) -> T {
    cells(|c| f(&c.sql_statement_caches))
}

fn sql_critical_errors<T>(f: impl FnOnce(&RefCell<HashMap<String, String>>) -> T) -> T {
    cells(|c| f(&c.sql_critical_errors))
}

/// The heap memory one cell can hold in cached SQL statements. The budget
/// counts the bytes SQLite reports for each compiled program, and
/// `finish_open()` disables lookaside on every connection, so a reported byte
/// is a real heap byte and the budget bounds the cache.
const SQL_STATEMENT_CACHE_MAX_SIZE: usize = 128 * 1024;

#[derive(Clone, Copy)]
struct ActiveAlarm {
    fired_at_ms: i64,
    generation: Option<i64>,
}

// Keep a keyset position, not a stepped SQLite statement. LTX checkpoints
// write their control tables through another connection; a retained read
// snapshot then makes application writes fail with SQLITE_BUSY_SNAPSHOT.
// Fetching one row per step also keeps abandoned iterators harmless without
// materializing an unbounded list or depending on JavaScript iterator cleanup.
struct SyncListCursor {
    scope: String,
    range: KvCursorRange,
}

struct SqlCursor {
    scope: String,
    database: *mut rusqlite::ffi::sqlite3,
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    changes_before: u64,
    cache_query: Option<Arc<str>>,
    cancelled: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Default)]
struct SqlStatementCache {
    entries: HashMap<Arc<str>, CachedSqlStatement>,
    total_size: usize,
    clock: u64,
}

struct CachedSqlStatement {
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    use_count: u64,
    size: usize,
    last_used: u64,
}

impl Drop for CachedSqlStatement {
    fn drop(&mut self) {
        if !self.statement.is_null() {
            // SAFETY: an idle cache slot exclusively owns its statement.
            unsafe {
                rusqlite::ffi::sqlite3_finalize(self.statement);
            }
        }
    }
}

impl Drop for SqlCursor {
    fn drop(&mut self) {
        if self.statement.is_null() {
            return;
        }
        let statement = std::mem::replace(&mut self.statement, std::ptr::null_mut());
        if let Some(query) = self.cache_query.take() {
            recycle_sql_statement(&self.scope, &query, statement);
        } else {
            // SAFETY: this cursor exclusively owns its one-off statement.
            unsafe {
                rusqlite::ffi::sqlite3_finalize(statement);
            }
        }
    }
}

#[doc(hidden)]
pub fn schema(c: &Connection) -> anyhow::Result<()> {
    // Refuse unsupported event state before creating tables or changing any
    // wake projection. The epoch's activation cannot reinterpret that state.
    wake_record::check_schema(c)?;
    outbox::check_schema(c)?;
    outbox_control::check_schema(c)?;
    inbox::check_schema(c)?;
    container_bindings::check_schema(c)?;
    container_execution::check_schema(c)?;
    sandbox_catalog::check_schema(c)?;
    sandbox_shared::check_schema(c)?;
    sandbox_children::check_schema(c)?;
    sandbox_erasure::check_schema(c)?;
    sandbox_work::check_schema(c)?;
    container_maintenance::check_schema(c)?;
    container_outbound::check_schema(c)?;
    websocket_sessions::check_schema(c)?;
    event_schema::check_version(c, "__sys_stream_schema")?;
    event_schema::stream_state(c)?;
    event_schema::check_version(c, "__sys_event_catalog_schema")?;
    event_schema::retirement_operator(c, "__sys_stream_schema", 1, "__sys_stream_retirement")?;
    event_schema::retirement_operator(
        c,
        "__sys_event_catalog_schema",
        1,
        "__sys_event_catalog_receipts",
    )?;
    // A replicated cell's connection arrives without disk syncs and keeps none,
    // also when the cell clears its storage and builds the schema again.
    let replicated = c.query_row("PRAGMA synchronous", [], |row| row.get::<_, u8>(0))? == 0;
    let settled = if replicated { "OFF" } else { "NORMAL" };
    // Fresh schemas can skip the WAL-header fsync. Existing Cellule databases
    // use the normal durability setting for schema maintenance.
    let empty = c.query_row("PRAGMA page_count", [], |row| row.get::<_, u64>(0))? == 0;
    c.pragma_update(None, "synchronous", if empty { "OFF" } else { settled })?;
    c.pragma_update(None, "journal_mode", "WAL")?;
    let result = (|| -> anyhow::Result<()> {
        let transaction =
            rusqlite::Transaction::new_unchecked(c, rusqlite::TransactionBehavior::Immediate)?;
        c.execute(KV_SCHEMA, [])?;
        c.execute(
            "CREATE TABLE IF NOT EXISTS __sys_cell_alarm \
         (scope TEXT PRIMARY KEY, at_ms INTEGER, retry INTEGER DEFAULT 0, \
          counted_retry INTEGER NOT NULL DEFAULT 0, \
          generation INTEGER NOT NULL DEFAULT 0)",
            [],
        )?;
        c.execute(
            "CREATE TABLE IF NOT EXISTS __sys_cell_metadata \
         (scope TEXT PRIMARY KEY, actor_name TEXT)",
            [],
        )?;
        c.execute_batch("CREATE TABLE IF NOT EXISTS __sys_cell_facet_names(name TEXT PRIMARY KEY CHECK(length(CAST(name AS BLOB))<=256)) WITHOUT ROWID;")?;
        c.execute_batch(work::SCHEMA)?;
        outbox::restore_schema(c)?;
        outbox_control::restore_schema(c)?;
        inbox::restore_schema(c)?;
        container_bindings::restore_schema(c)?;
        transaction.commit()?;
        Ok(())
    })();
    c.pragma_update(None, "synchronous", settled)?;
    result
}

thread_local! {
    /// True only while application-authored SQL is prepared or executed.
    /// Host statements can use reserved tables. Other authorizer restrictions
    /// remain active, with a separate scope for framework transaction control.
    static USER_SQL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    // Read requests also run on ordinary writer connections. Keep the existing
    // authorizer installed and scope the stronger policy to synchronous prepare.
    static READ_ONLY_SQL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Only framework transaction statements may bypass transaction denial.
    /// Keep the authorizer installed: replacing it expires every prepared
    /// statement on the connection, including a warm application's queries.
    static STORAGE_TRANSACTION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Authorize synchronous framework transaction statements, never a handler.
fn as_storage_transaction<T>(callback: impl FnOnce() -> T) -> T {
    struct Reset(bool);

    impl Drop for Reset {
        fn drop(&mut self) {
            STORAGE_TRANSACTION.with(|flag| flag.set(self.0));
        }
    }
    let _reset = Reset(STORAGE_TRANSACTION.with(|flag| flag.replace(true)));
    callback()
}

fn as_user_sql<T>(callback: impl FnOnce() -> T) -> T {
    with_sql_origin(true, callback)
}

fn as_read_only_sql<T>(callback: impl FnOnce() -> T) -> T {
    struct Reset(bool);

    impl Drop for Reset {
        fn drop(&mut self) {
            READ_ONLY_SQL.with(|flag| flag.set(self.0));
        }
    }
    let _reset = Reset(READ_ONLY_SQL.with(|flag| flag.replace(true)));
    as_user_sql(callback)
}

/// Use only around fixed framework metadata queries, never handler callbacks
/// or application-provided SQL. The public SQL cache remains separate.
fn as_framework_sql<T>(callback: impl FnOnce() -> T) -> T {
    with_sql_origin(false, callback)
}

fn with_sql_origin<T>(user: bool, callback: impl FnOnce() -> T) -> T {
    struct Reset(bool);

    impl Drop for Reset {
        fn drop(&mut self) {
            USER_SQL.with(|flag| flag.set(self.0));
        }
    }
    let _reset = Reset(USER_SQL.with(|flag| flag.replace(user)));
    callback()
}

fn is_reserved_sql_name(name: &str) -> bool {
    USER_SQL.with(std::cell::Cell::get)
        && (cellule_ltx::system_schema::is_system_name(name)
            || cellule_ltx::db::is_control_table(name))
}

/// SQLITE_ALTER_TABLE reports the original table, never the rename target.
/// Check that target before preparing application SQL. Tokenize comments and
/// SQLite's four quoting forms so quoted names cannot evade the reservation.
fn check_sql_rename(input: &str) -> Result<(), String> {
    if !input
        .as_bytes()
        .windows(6)
        .any(|bytes| bytes.eq_ignore_ascii_case(b"__sys_"))
    {
        return Ok(());
    }
    let bytes = input.as_bytes();
    let mut offset = 0;
    let mut prior = 0;
    while offset < bytes.len() {
        let byte = bytes[offset];
        if byte.is_ascii_whitespace() {
            offset += 1;
            continue;
        }
        if bytes[offset..].starts_with(b"--") {
            while offset < bytes.len() && bytes[offset] != b'\n' {
                offset += 1;
            }
            continue;
        }
        if bytes[offset..].starts_with(b"/*") {
            offset += 2;
            while offset + 1 < bytes.len() && !bytes[offset..].starts_with(b"*/") {
                offset += 1;
            }
            offset = (offset + 2).min(bytes.len());
            continue;
        }
        let quoted = matches!(byte, b'\'' | b'"' | b'`' | b'[');
        let token = if quoted {
            let end = if byte == b'[' { b']' } else { byte };
            offset += 1;
            let mut value = Vec::new();
            while offset < bytes.len() {
                let next = bytes[offset];
                offset += 1;
                if next == end {
                    if end != b']' && bytes.get(offset) == Some(&end) {
                        offset += 1;
                    } else {
                        break;
                    }
                }
                value.push(next);
            }
            String::from_utf8_lossy(&value).into_owned()
        } else {
            let start = offset;
            offset += 1;
            if byte.is_ascii_alphanumeric() || byte == b'_' || byte >= 128 {
                while offset < bytes.len()
                    && (bytes[offset].is_ascii_alphanumeric()
                        || bytes[offset] == b'_'
                        || bytes[offset] >= 128)
                {
                    offset += 1;
                }
            }
            String::from_utf8_lossy(&bytes[start..offset]).into_owned()
        };
        if prior == 2 && cellule_ltx::system_schema::is_system_name(&token) {
            return Err("not authorized to rename into the __sys_ namespace".into());
        }
        prior = if !quoted && token.eq_ignore_ascii_case("rename") {
            1
        } else if prior == 1 && !quoted && token.eq_ignore_ascii_case("to") {
            2
        } else {
            0
        };
    }
    Ok(())
}

fn valid_sql_boolean(value: &str) -> bool {
    let value = value.trim();
    let value = value
        .strip_prefix('\'')
        .and_then(|value| value.strip_suffix('\''))
        .or_else(|| {
            value
                .strip_prefix('"')
                .and_then(|value| value.strip_suffix('"'))
        })
        .unwrap_or(value);
    matches!(
        value.to_ascii_lowercase().as_str(),
        "true" | "false" | "yes" | "no" | "on" | "off" | "1" | "0"
    )
}

#[cfg(all(test, cellule_internal_tests))]
mod internal_tests {
    include!(env!("CELLULE_INTERNAL_STORAGE_TESTS"));
}

fn valid_sql_i32(value: &str) -> bool {
    value.parse::<i32>().is_ok()
        || value
            .strip_prefix("0x")
            .or_else(|| value.strip_prefix("0X"))
            .and_then(|digits| u32::from_str_radix(digits, 16).ok())
            .is_some_and(|number| number <= i32::MAX as u32)
}

fn allowed_sql_pragma(name: &str, value: Option<&str>) -> bool {
    let name = name.to_ascii_lowercase();
    match name.as_str() {
        // `schema_version` (read-only) is a deliberate one-pragma divergence
        // from workerd's list: `write_position` reads the schema cookie on
        // this connection under the normal authorizer, because toggling the
        // authorizer off and on around the read expires prepared statements
        // and must not run concurrently with an active one — and
        // `write_position` is called from egress paths that can overlap a
        // cursor.
        "data_version" | "table_list" | "schema_version" => value.is_none(),
        "case_sensitive_like"
        | "foreign_keys"
        | "defer_foreign_keys"
        | "ignore_check_constraints"
        | "legacy_alter_table"
        | "recursive_triggers"
        | "reverse_unordered_selects" => value.is_none_or(valid_sql_boolean),
        "table_info" | "table_xinfo" | "foreign_key_list" | "index_info" | "index_list"
        | "index_xinfo" => value.is_some_and(|name| !is_reserved_sql_name(name)),
        "foreign_key_check" => value.is_none_or(|name| !is_reserved_sql_name(name)),
        "quick_check" => {
            value.is_none_or(|value| value.parse::<u32>().is_ok() || !is_reserved_sql_name(value))
        }
        "optimize" => value.is_none_or(valid_sql_i32),
        _ => false,
    }
}

fn authorize_sql(context: rusqlite::hooks::AuthContext<'_>) -> rusqlite::hooks::Authorization {
    use rusqlite::hooks::{AuthAction, Authorization};

    // SQLite calls this while preparing a statement, which makes it the one
    // place that sees everything able to move a schema cookie. See
    // `SchemaCookie`.
    SQL_PREPARES.fetch_add(1, Ordering::Relaxed);

    if READ_ONLY_SQL.with(std::cell::Cell::get)
        && immutable::authorize_read_action(context) != Authorization::Allow
    {
        return Authorization::Deny;
    }

    let prohibited = match context.action {
        AuthAction::Transaction { .. } | AuthAction::Savepoint { .. } => {
            !STORAGE_TRANSACTION.with(std::cell::Cell::get) || USER_SQL.with(std::cell::Cell::get)
        }
        // The Attach deny is also the only thing blocking VACUUM and VACUUM
        // INTO: SQLite emits no distinct authorizer action for VACUUM and
        // implements it via an internal ATTACH, which lands here. Relaxing
        // Attach (or raising SQLITE_LIMIT_ATTACHED from 0) silently unblocks
        // whole-file rewrites against a replicating database and, via VACUUM
        // INTO, arbitrary file writes from cell SQL.
        AuthAction::Attach { .. }
        | AuthAction::Detach { .. }
        | AuthAction::CreateTempIndex { .. }
        | AuthAction::CreateTempTable { .. }
        | AuthAction::CreateTempTrigger { .. }
        | AuthAction::CreateTempView { .. }
        | AuthAction::DropTempIndex { .. }
        | AuthAction::DropTempTable { .. }
        | AuthAction::DropTempTrigger { .. }
        | AuthAction::DropTempView { .. } => true,
        AuthAction::Pragma {
            pragma_name,
            pragma_value,
        } => {
            let observation = !USER_SQL.with(std::cell::Cell::get)
                && pragma_value.is_none()
                && matches!(
                    pragma_name.to_ascii_lowercase().as_str(),
                    "page_count" | "freelist_count" | "page_size" | "auto_vacuum"
                );
            !observation && !allowed_sql_pragma(pragma_name, pragma_value)
        }
        // A virtual-table module runs native code, so each module needs an
        // explicit entry in this allowlist. vec0 uses ordinary shadow tables,
        // and the reserved-name checks below apply to their table actions.
        AuthAction::CreateVtable { module_name, .. } => {
            !module_name.eq_ignore_ascii_case("fts5")
                && !module_name.eq_ignore_ascii_case("fts5vocab")
                && !module_name.eq_ignore_ascii_case("vec0")
        }
        AuthAction::Function { function_name } => matches!(
            function_name.to_ascii_lowercase().as_str(),
            "load_extension" | "sqlite_version" | "sqlite_source_id"
        ),
        _ => false,
    };
    if prohibited {
        return Authorization::Deny;
    }

    let reserved = match context.action {
        AuthAction::Unknown { arg1, arg2, .. } => {
            arg1.is_some_and(is_reserved_sql_name) || arg2.is_some_and(is_reserved_sql_name)
        }
        AuthAction::CreateIndex {
            index_name,
            table_name,
        }
        | AuthAction::CreateTempIndex {
            index_name,
            table_name,
        }
        | AuthAction::DropIndex {
            index_name,
            table_name,
        }
        | AuthAction::DropTempIndex {
            index_name,
            table_name,
        } => is_reserved_sql_name(index_name) || is_reserved_sql_name(table_name),
        AuthAction::CreateTrigger {
            trigger_name,
            table_name,
        }
        | AuthAction::CreateTempTrigger {
            trigger_name,
            table_name,
        }
        | AuthAction::DropTrigger {
            trigger_name,
            table_name,
        }
        | AuthAction::DropTempTrigger {
            trigger_name,
            table_name,
        } => is_reserved_sql_name(trigger_name) || is_reserved_sql_name(table_name),
        AuthAction::CreateTable { table_name }
        | AuthAction::CreateTempTable { table_name }
        | AuthAction::Delete { table_name }
        | AuthAction::DropTable { table_name }
        | AuthAction::DropTempTable { table_name }
        | AuthAction::Insert { table_name } => is_reserved_sql_name(table_name),
        // ANALYZE is allowed on every table, reserved ones included, which is
        // what workerd does (`sqlite.c++:1104`) and for its reason: a bare
        // `ANALYZE` analyzes all tables, and `PRAGMA optimize` issues one, so
        // name-checking it denies both outright. What ANALYZE writes is
        // `sqlite_stat1` — index names and row counts, not rows — so a
        // reserved table leaks metadata here and no data.
        AuthAction::Analyze { .. } => false,
        AuthAction::CreateView { view_name }
        | AuthAction::CreateTempView { view_name }
        | AuthAction::DropView { view_name }
        | AuthAction::DropTempView { view_name } => is_reserved_sql_name(view_name),
        AuthAction::Read {
            table_name,
            column_name,
        }
        | AuthAction::Update {
            table_name,
            column_name,
        } => is_reserved_sql_name(table_name) || is_reserved_sql_name(column_name),
        AuthAction::AlterTable {
            database_name,
            table_name,
        } => is_reserved_sql_name(database_name) || is_reserved_sql_name(table_name),
        AuthAction::CreateVtable {
            table_name,
            module_name: _,
        }
        | AuthAction::DropVtable {
            table_name,
            module_name: _,
        } => is_reserved_sql_name(table_name),
        AuthAction::Reindex { index_name } => is_reserved_sql_name(index_name),
        _ => false,
    } || context.database_name.is_some_and(is_reserved_sql_name)
        || context.accessor.is_some_and(is_reserved_sql_name);

    if reserved {
        Authorization::Deny
    } else {
        Authorization::Allow
    }
}

// These private callers use connections opened by this module. Hook changes
// can fail only on a borrowed, unowned handle; ownership cannot change while
// this connection is borrowed. Initial installation remains fallible in open.
fn without_sql_authorizer<T>(connection: &Connection, callback: impl FnOnce() -> T) -> T {
    use rusqlite::hooks::{AuthContext, Authorization};

    connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .expect("framework connection owns its SQLite handle");
    let result = callback();
    connection
        .authorizer(Some(authorize_sql))
        .expect("framework connection owns its SQLite handle");
    result
}

#[cfg(cellule_internal_tests)]
fn without_sql_authorizer_mut<T>(
    connection: &mut Connection,
    callback: impl FnOnce(&mut Connection) -> T,
) -> T {
    use rusqlite::hooks::{AuthContext, Authorization};

    connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .expect("framework connection owns its SQLite handle");
    let result = callback(connection);
    connection
        .authorizer(Some(authorize_sql))
        .expect("framework connection owns its SQLite handle");
    result
}

/// Install sqlite-vec on one cell connection. Other SQLite users in the
/// process do not need the module and must not inherit it through a global
/// `sqlite3_auto_extension` hook.
fn register_vec0_extension(connection: &Connection) -> anyhow::Result<()> {
    type ExtensionInit = unsafe extern "C" fn(
        *mut rusqlite::ffi::sqlite3,
        *mut *mut std::os::raw::c_char,
        *const rusqlite::ffi::sqlite3_api_routines,
    ) -> std::os::raw::c_int;

    // sqlite-vec exposes the symbol as a zero-argument function, although the
    // linked C entry point has SQLite's extension-init signature.
    let initialize = unsafe {
        std::mem::transmute::<*const (), ExtensionInit>(sqlite_vec::sqlite3_vec_init as *const ())
    };
    let mut error = std::ptr::null_mut();
    // SAFETY: `connection` owns a live SQLite handle. sqlite-vec builds with
    // `SQLITE_CORE`, so the entry point uses the linked SQLite API directly
    // and does not read the null extension API table.
    let result = unsafe {
        initialize(
            connection.handle(),
            &mut error,
            std::ptr::null::<rusqlite::ffi::sqlite3_api_routines>(),
        )
    };
    if result == rusqlite::ffi::SQLITE_OK {
        return Ok(());
    }

    let message = if error.is_null() {
        format!("SQLite error {result}")
    } else {
        // SAFETY: an extension error is a NUL-terminated SQLite allocation.
        let message = unsafe { std::ffi::CStr::from_ptr(error) }
            .to_string_lossy()
            .into_owned();
        // SAFETY: sqlite-vec allocated the message with sqlite3_mprintf.
        unsafe { rusqlite::ffi::sqlite3_free(error.cast()) };
        message
    };
    anyhow::bail!("sqlite-vec initialization failed: {message}")
}

/// Open (or replace) the connection for `scope`'s db file.
pub fn open(scope: &str, path: &str) -> anyhow::Result<()> {
    open_with_compat(scope, path, false)
}

pub fn open_with_compat(scope: &str, path: &str, sqlite_vec: bool) -> anyhow::Result<()> {
    open_at_epoch(scope, path, 1, false, false, None, sqlite_vec)
}

/// Open a production cell database with the epoch that authorized the
/// activation. A paged restore leaves the file sparse behind a fault-in VFS,
/// so the activation's `vfs` must reach every connection: a plain open reads
/// the holes as zeros and SQLite reports a malformed database.
///
/// A `replicated` cell's file is never the last copy of an acknowledged write,
/// so its connection omits disk syncs.
pub(crate) fn open_at_epoch(
    scope: &str,
    path: &str,
    epoch: u64,
    replicated_wake: bool,
    replicated: bool,
    vfs: Option<&str>,
    sqlite_vec: bool,
) -> anyhow::Result<()> {
    anyhow::ensure!(epoch > 0, "a cell activation epoch must be positive");
    let connection = match vfs {
        Some(vfs) => {
            cellule_ltx::paged_vfs::open_connection(path, rusqlite::OpenFlags::default(), vfs)?
        }
        None => Connection::open(path)?,
    };
    finish_open(
        scope,
        connection,
        epoch,
        replicated_wake,
        replicated,
        sqlite_vec,
        StorageBacking::File {
            path: path.to_string(),
            root_scope: scope.to_string(),
            facet_path: Vec::new(),
        },
    )?;
    #[cfg(not(cellule_internal_tests))]
    if !replicated && !replicated_wake && vfs.is_none() && std::path::Path::new(path).is_absolute()
    {
        dbs(|cells| {
            if let Some(cell) = cells.borrow_mut().get_mut(scope) {
                cell.local_wal = Some(local_wal::Backfill::default());
            }
        });
    }
    Ok(())
}

#[cfg(cellule_internal_tests)]
pub fn open_with_fault_vfs_for_test(scope: &str, path: &str) -> anyhow::Result<()> {
    finish_open(
        scope,
        crate::fault::open_database(path)?,
        1,
        true,
        false,
        false,
        StorageBacking::File {
            path: path.to_string(),
            root_scope: scope.to_string(),
            facet_path: Vec::new(),
        },
    )
}

fn finish_open(
    scope: &str,
    c: Connection,
    epoch: u64,
    replicated_wake: bool,
    replicated: bool,
    sqlite_vec: bool,
    backing: StorageBacking,
) -> anyhow::Result<()> {
    // SQLite's default lookaside arena reserves 48 KiB for every connection.
    // A worker keeps one connection for every resident cell, so the arenas
    // consume 48 MiB per 1,024 cells even when the application does no SQL.
    // General allocations preserve the same behavior and measured hot-read
    // throughput stays within 2%, so density is more valuable than the arena.
    //
    // SAFETY: `c` owns a live connection, and no SQLite operation has run on
    // it yet. SQLite can replace lookaside only while no slot is in use.
    let result = unsafe {
        rusqlite::ffi::sqlite3_db_config(
            c.handle(),
            rusqlite::ffi::SQLITE_DBCONFIG_LOOKASIDE,
            std::ptr::null_mut::<std::ffi::c_void>(),
            0,
            0,
        )
    };
    anyhow::ensure!(
        result == rusqlite::ffi::SQLITE_OK,
        "failed to disable SQLite lookaside"
    );
    if sqlite_vec {
        register_vec0_extension(&c)?;
    }
    if replicated {
        // SQLite would otherwise sync the WAL and the database while a
        // checkpoint holds the writer lock, and every commit would wait. The
        // replication syncs a file before a later process may reuse it.
        c.pragma_update(None, "synchronous", "OFF")?;
    }
    schema(&c)?;
    filesystem::validate_existing(&c)?;
    event_log::validate_existing(&c)?;
    cell_queue::validate_existing(&c)?;
    cell_workflow::validate_existing(&c)?;
    if replicated_wake {
        wake_record::initialize(&c, scope, epoch)?;
    }
    let limits = crate::application::limits::current().sql;
    // Keep the storage isolation restrictions under every API policy.
    // SAFETY: the connection owns this live SQLite handle.
    unsafe {
        let database = c.handle();
        if let Some(connection) = limits.connection {
            for (category, limit) in sqlite_limit_categories(connection) {
                rusqlite::ffi::sqlite3_limit(database, category, limit);
            }
        }
        rusqlite::ffi::sqlite3_limit(database, rusqlite::ffi::SQLITE_LIMIT_ATTACHED, 0);
        rusqlite::ffi::sqlite3_limit(database, rusqlite::ffi::SQLITE_LIMIT_WORKER_THREADS, 0);
    }
    c.authorizer(Some(authorize_sql))?;
    // rusqlite's default holds 16 statements; the KV texts plus a cell's
    // few hot user statements fit in 64 without evicting each other.
    c.set_prepared_statement_cache_capacity(64);
    close_sync_list_cursors(scope);
    close_sql_cursors(scope);
    close_sql_statement_cache(scope);
    sql_critical_errors(|errors| errors.borrow_mut().remove(scope));
    dbs(|d| {
        d.borrow_mut().insert(
            scope.to_string(),
            OpenCell {
                #[cfg(not(cellule_internal_tests))]
                local_wal: None,
                connection: c,
                epoch,
                replicated_wake,
                replicated,
                backing,
                commits: std::cell::OnceCell::new(),
                published_position: None,
                actor_name: None,
                sandbox_schema: Default::default(),
            },
        )
    });
    Ok(())
}

/// The facets of `root` this isolate holds: a facet of the root's own
/// class runs beside it, and leaves with it.
#[allow(dead_code)]
pub(crate) fn embedded_facets(root: &str) -> Vec<String> {
    dbs(|d| {
        d.borrow()
            .iter()
            .filter(|(_, cell)| {
                matches!(&cell.backing, StorageBacking::Embedded { root_scope, .. }
                    if root_scope == root)
            })
            .map(|(scope, _)| scope.clone())
            .collect()
    })
}

/// Drop `scope`'s connection (evict) so the replicator can release the
/// file.
pub fn close(scope: &str) {
    close_sync_list_cursors(scope);
    close_sql_cursors(scope);
    close_sql_statement_cache(scope);
    sql_critical_errors(|errors| errors.borrow_mut().remove(scope));
    cells(|c| c.schema_cookies.borrow_mut().remove(scope));
    dbs(|d| d.borrow_mut().remove(scope));
    active_alarms(|alarms| alarms.borrow_mut().remove(scope));
    alarm_moves(|moves| {
        moves.borrow_mut().remove(scope);
    });
    alarm_dirty(|dirty| {
        dirty.borrow_mut().remove(scope);
    });
}

/// Discard resources owned by a failed native instance before constructing
/// its replacement on the same resident database and ownership epoch.
///
/// The replacement starts from the committed state. A transaction that the old
/// instance left open ends here, because a retired instance no longer reaches
/// the database. An earlier critical error ends with it: it guards the old
/// instance's view, and SQLite has undone that transaction. If SQLite cannot
/// roll back, the cell keeps refusing.
pub(crate) fn reset_native_resources(scope: &str) {
    close_sync_list_cursors(scope);
    close_sql_cursors(scope);
    close_sql_statement_cache(scope);
    let rolled_back = with(scope, |connection| {
        if connection.is_autocommit() {
            return Ok(());
        }
        as_storage_transaction(|| connection.execute_batch("ROLLBACK"))
    });
    match rolled_back {
        Some(Ok(())) => {
            sql_critical_errors(|errors| errors.borrow_mut().remove(scope));
            publish_alarm_if_transaction_dirty(scope);
        }
        Some(Err(error)) => {
            poison_transaction(scope, format!("a cell reset could not roll back: {error}"));
        }
        None => {}
    }
}

/// Keep the database of `scope` at its present size, or let it grow again. A
/// write that needs a new page then fails as it does on a full disk.
#[cfg(test)]
pub(crate) fn fill_disk_for_test(scope: &str, full: bool) -> rusqlite::Result<()> {
    let pages = if full { 1 } else { 1 << 30 };
    with(scope, |connection| {
        without_sql_authorizer(connection, || {
            connection.pragma_update(None, "max_page_count", pages)
        })
    })
    .expect("the test cell is resident")
}

fn with<T>(scope: &str, f: impl FnOnce(&Connection) -> T) -> Option<T> {
    if scope == RAFT_FACET_STORAGE_SCOPE {
        return raft_facet_turn::with(f);
    }
    if scope == RAFT_STORAGE_SCOPE {
        if immutable::active() {
            return immutable::with(f);
        }
        return command::with(f);
    }
    dbs(|d| d.borrow().get(scope).map(|cell| f(&cell.connection)))
}

pub(crate) fn raft_filesystem_lifetime() -> Option<std::sync::Weak<()>> {
    if immutable::active() {
        immutable::filesystem_lifetime()
    } else {
        command::filesystem_lifetime()
    }
}

fn with_mut<T>(scope: &str, f: impl FnOnce(&mut Connection) -> T) -> Option<T> {
    if scope == RAFT_FACET_STORAGE_SCOPE {
        return raft_facet_turn::with_mut(f);
    }
    if scope == RAFT_STORAGE_SCOPE {
        return command::with_mut(f);
    }
    dbs(|d| {
        d.borrow_mut()
            .get_mut(scope)
            .map(|cell| f(&mut cell.connection))
    })
}

/// Return the epoch installed with the active cell database.
pub(crate) fn activation_epoch(scope: &str) -> Option<u64> {
    dbs(|d| d.borrow().get(scope).map(|cell| cell.epoch))
}

/// The identity a facet of `scope` inherits, including the root cell's gate
/// sample. A file-backed cell samples its own connection here, which is the
/// only place a position in the root cell's space can be read; an embedded
/// scope passes on the sample it was given, because its isolate cannot take
/// one.
pub(crate) fn storage_identity(scope: &str) -> anyhow::Result<Option<StorageIdentity>> {
    let sample = write_position(scope)?;
    let observed = observed_position(scope, sample);
    Ok(storage_identity_with_sample(scope, sample, observed))
}

/// Residency metadata for abort/delete. This does not publish or prove a
/// durability position, and still works with unfinished write cursors.
pub(crate) fn storage_lifecycle_identity(scope: &str) -> Option<StorageIdentity> {
    storage_identity_with_sample(scope, None, None)
}

fn storage_identity_with_sample(
    scope: &str,
    sample: Option<u64>,
    observed: Option<u64>,
) -> Option<StorageIdentity> {
    dbs(|databases| {
        databases.borrow().get(scope).map(|cell| {
            let (root_path, root_scope, facet_path, facet_depth, root_position, root_observed) =
                match &cell.backing {
                    StorageBacking::File {
                        path,
                        root_scope,
                        facet_path,
                    } => (
                        path.clone(),
                        root_scope.clone(),
                        facet_path.clone(),
                        0,
                        sample.unwrap_or(0),
                        observed,
                    ),
                    StorageBacking::Embedded {
                        root_path,
                        root_scope,
                        facet_path,
                        facet_depth,
                        root_position,
                        root_observed,
                        ..
                    } => (
                        root_path.clone(),
                        root_scope.clone(),
                        facet_path.clone(),
                        *facet_depth,
                        *root_position,
                        *root_observed,
                    ),
                };
            StorageIdentity {
                root_path,
                root_scope,
                facet_path,
                facet_depth,
                epoch: cell.epoch,
                replicated: cell.replicated,
                root_position,
                root_observed,
            }
        })
    })
}

/// The gate an event of `scope` must pass, when `scope` is an embedded facet.
/// `None` for a cell, which gates against itself.
pub(crate) fn embedded_root_gate(scope: &str) -> Option<RootGate> {
    dbs(|databases| {
        let databases = databases.borrow();
        let cell = databases.get(scope)?;
        let StorageBacking::Embedded {
            stream,
            root_scope,
            root_position,
            root_observed,
            ..
        } = &cell.backing
        else {
            return None;
        };
        Some(RootGate {
            cell: root_scope.clone(),
            stream: stream.clone(),
            epoch: cell.epoch,
            position: *root_position,
            observed: *root_observed,
        })
    })
}

/// The opening of the facet `scope` in this isolate, while it is open.
pub(crate) fn facet_opening(scope: &str) -> Option<u64> {
    dbs(|databases| match &databases.borrow().get(scope)?.backing {
        StorageBacking::Embedded { opening, .. } => Some(*opening),
        StorageBacking::File { .. } => None,
    })
}

/// The facets open in this isolate below the facet at `facet_path` of `root`,
/// deepest first, so each closes before its parent.
pub(crate) fn embedded_facets_below(root: &str, facet_path: &[String]) -> Vec<String> {
    dbs(|databases| {
        let databases = databases.borrow();
        let mut below: Vec<(usize, String)> = databases
            .iter()
            .filter_map(|(scope, cell)| match &cell.backing {
                StorageBacking::Embedded {
                    root_scope,
                    facet_path: path,
                    ..
                } if root_scope == root
                    && path.len() > facet_path.len()
                    && path.starts_with(facet_path) =>
                {
                    Some((path.len(), scope.clone()))
                }
                _ => None,
            })
            .collect();
        below.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        below.into_iter().map(|(_, scope)| scope).collect()
    })
}

/// Resolve the subtree from residency metadata without sampling SQLite.
/// Retirement must work while a cursor or failed write prevents publication
/// of a durability position.
pub(crate) fn embedded_descendants(scope: &str) -> Vec<String> {
    let (root, path) = dbs(|databases| {
        databases
            .borrow()
            .get(scope)
            .map(|cell| match &cell.backing {
                StorageBacking::File {
                    root_scope,
                    facet_path,
                    ..
                }
                | StorageBacking::Embedded {
                    root_scope,
                    facet_path,
                    ..
                } => (root_scope.clone(), facet_path.clone()),
            })
    })
    .unwrap_or_else(|| (scope.to_string(), Vec::new()));
    embedded_facets_below(&root, &path)
}

/// Take the root cell's gate sample of a facet that is already open, so the
/// egress of this call is held against what the root cell had committed when
/// the call left it, not against what it had committed when the facet first
/// opened. A parent at another epoch is not refreshed: the facet belongs to
/// the activation it opened in, and a ticket that named the new epoch could
/// acknowledge a write the reset that ended the old one discarded.
pub(crate) fn refresh_embedded_root(scope: &str, parent: &StorageIdentity) {
    dbs(|databases| {
        let mut databases = databases.borrow_mut();
        let Some(cell) = databases.get_mut(scope) else {
            return;
        };
        if cell.epoch != parent.epoch {
            return;
        }
        if let StorageBacking::Embedded {
            root_position,
            root_observed,
            ..
        } = &mut cell.backing
        {
            *root_position = parent.root_position;
            *root_observed = parent.root_observed;
        }
    });
}

/// Open the facet's own database file restored by its replication stream.
pub(crate) fn open_embedded(
    scope: &str,
    parent: &StorageIdentity,
    name: &str,
    path: &std::path::Path,
    sqlite_vec: bool,
) -> anyhow::Result<()> {
    anyhow::ensure!(parent.facet_depth < 3, "Facet nesting depth limit exceeded. The maximum depth including the root Durable Object is 4.");
    let mut facet_path = parent.facet_path.clone();
    facet_path.push(name.to_string());
    let stream = crate::engine_api::facet_cell(&parent.root_scope, &facet_path);
    let connection = Connection::open(path)?;
    schema(&connection)?;
    // Each run of a facet has its own scope, so a continuation from an
    // aborted instance cannot enter its replacement. The database is one
    // logical facet, so its rows move to this run's scope before
    // application code can read them.
    let transaction = connection.unchecked_transaction()?;
    for table in ["__sys_cell_kv", "__sys_cell_alarm", "__sys_cell_metadata"] {
        transaction.execute(&format!("UPDATE {table} SET scope=?1"), [scope])?;
    }
    transaction.commit()?;
    finish_open(
        scope,
        connection,
        parent.epoch,
        false,
        parent.replicated,
        sqlite_vec,
        StorageBacking::Embedded {
            stream,
            opening: NEXT_FACET_OPENING.fetch_add(1, Ordering::Relaxed),
            root_path: parent.root_path.clone(),
            root_scope: parent.root_scope.clone(),
            facet_path,
            facet_depth: parent.facet_depth + 1,
            root_position: parent.root_position,
            root_observed: parent.root_observed,
        },
    )
}

static NEXT_BATCH_SAVEPOINT: AtomicU64 = AtomicU64::new(1);
static NEXT_FACET_OPENING: AtomicU64 = AtomicU64::new(1);
static NEXT_SYNC_LIST_CURSOR: AtomicU64 = AtomicU64::new(1);
static NEXT_SQL_CURSOR: AtomicU64 = AtomicU64::new(1);

/// Only framework-owned synchronous statements belong in this callback.
/// Keep the authorizer installed and retain rollback-on-drop through errors
/// and unwinding. Never call an application handler inside this scope.
fn with_storage_batch<T>(
    connection: &mut Connection,
    callback: impl FnOnce(&Connection) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    as_storage_transaction(|| {
        if connection.is_autocommit() {
            let transaction =
                connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let value = callback(&transaction)?;
            transaction.commit()?;
            Ok(value)
        } else {
            let sequence = NEXT_BATCH_SAVEPOINT.fetch_add(1, Ordering::Relaxed);
            let savepoint = connection.savepoint_with_name(format!("cells_batch_{sequence}"))?;
            let value = callback(&savepoint)?;
            savepoint.commit()?;
            Ok(value)
        }
    })
}

pub(crate) fn json_to_sql(v: &serde_json::Value) -> rusqlite::types::Value {
    use rusqlite::types::Value;
    match v {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Integer(*b as i64),
        serde_json::Value::Number(n) if n.is_i64() => Value::Integer(n.as_i64().unwrap()),
        serde_json::Value::Number(n) => Value::Real(n.as_f64().unwrap_or(0.0)),
        serde_json::Value::String(s) => Value::Text(s.clone()),
        serde_json::Value::Object(o) if o.contains_key("__cellule_bytes") => {
            let bytes = o
                .get("__cellule_bytes")
                .and_then(|v| v.as_array())
                .map(|values| {
                    values
                        .iter()
                        .filter_map(|v| v.as_u64().map(|n| n as u8))
                        .collect()
                })
                .unwrap_or_default();
            Value::Blob(bytes)
        }
        _ => Value::Null,
    }
}

/// A TEXT value that is not UTF-8 decodes with replacement, as workerd
/// decodes it; the stored bytes do not change.
fn sql_text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn vref_to_json(v: rusqlite::types::ValueRef) -> serde_json::Value {
    use rusqlite::types::ValueRef;
    match v {
        ValueRef::Null => serde_json::Value::Null,
        ValueRef::Integer(i) => serde_json::json!(i),
        ValueRef::Real(f) => serde_json::json!(f),
        ValueRef::Text(bytes) => serde_json::Value::String(sql_text(bytes)),
        ValueRef::Blob(b) => serde_json::json!({ "__cellule_bytes": b }),
    }
}

fn total_changes(connection: &Connection) -> u64 {
    // SAFETY: `handle()` belongs to this live connection and SQLite only reads
    // its monotonically increasing completed-write counter.
    unsafe { total_changes_for_handle(connection.handle()) }
}

fn has_uncommitted_write(connection: &Connection) -> bool {
    // SAFETY: the handle belongs to the live connection, and "main" names
    // the database whose pages the facet image covers.
    unsafe {
        rusqlite::ffi::sqlite3_txn_state(connection.handle(), c"main".as_ptr())
            == rusqlite::ffi::SQLITE_TXN_WRITE
    }
}

/// The schema cookie, which every DDL statement increments. `total_changes`
/// counts only row changes, so a handler whose sole mutation is `deleteAll()`
/// (a `DROP TABLE` sweep) or user DDL would otherwise look read-only to the
/// output gate and be acknowledged with no durability proof — workerd
/// explicitly forces confirmation on deleteAll (actor-sqlite.c++:863).
///
/// Read under the normal authorizer (`schema_version` is allowlisted
/// read-only for exactly this) and with a fresh statement, never a cached
/// one: this runs from egress paths that can overlap an active cursor, where
/// toggling the authorizer or borrowing the statement cache is not safe.
fn schema_version(connection: &Connection) -> u64 {
    // Through the statement cache: the output gate reads the cookie after
    // every write, and a fresh `PRAGMA` per read was one SQL compilation
    // per write request.
    connection
        .prepare_cached("PRAGMA schema_version")
        .and_then(|mut statement| statement.query_row([], |row| row.get::<_, i64>(0)))
        .unwrap_or(0) as u64
}

/// The cell's committed-write position: SQLite's total completed row changes,
/// data version, and schema cookie, monotonic for the life of the activation.
/// The output gate samples it around a handler to tell a write from a read.
/// The data version detects database writes made through a second
/// connection, and the cookie makes DDL-only mutations count as writes.
/// Widened only after the gated-frame flush learned to outlive its dispatch —
/// before that, counting DDL turned every lazily-CREATE-ing connect handler
/// into a "writer" whose held frames were silently lost. `None` when the scope
/// has no open connection (a Worker with no Durable Object storage).
pub fn write_position(scope: &str) -> anyhow::Result<Option<u64>> {
    with(scope, |c| {
        ensure_no_unfinished_write_cursor(c)?;
        Ok(fingerprint(scope, c))
    })
    .transpose()
}

fn fingerprint(scope: &str, connection: &Connection) -> u64 {
    total_changes(connection) + data_version(connection) + schema_cookie(scope, connection)
}

/// A `RETURNING` cursor runs its write during the first step but holds the
/// implicit transaction open until the cursor finishes, so the rows it
/// returns and the change counter both precede the commit. An output that
/// samples here would be acknowledged by a capture that cannot contain the
/// write, and a crash then restores the value the client was told was gone.
/// Explicit transactions deliberately permit I/O before commit; an
/// unfinished implicit cursor must finish before output instead. Read
/// cursors hold no write transaction and stay lazy.
fn ensure_no_unfinished_write_cursor(connection: &Connection) -> anyhow::Result<()> {
    anyhow::ensure!(
        !connection.is_autocommit() || !has_uncommitted_write(connection),
        "cannot publish storage with an unfinished SQL write cursor; \
         consume its rows before output or storage.sync()"
    );
    Ok(())
}

/// The committed-write position an event starts at. The first sample of an
/// activation is also the cell's published baseline: `observed_position`
/// reports nothing at or below it. Entry records a baseline, not an output
/// promise, so a write cursor an earlier event retained does not stop the
/// event that finishes it.
pub fn event_start_position(scope: &str) -> Option<u64> {
    let position = with(scope, |c| fingerprint(scope, c))?;
    dbs(|d| {
        if let Some(cell) = d.borrow_mut().get_mut(scope) {
            cell.published_position.get_or_insert(position);
        }
    });
    Some(position)
}

/// The position a read-only answer observed, given `sample` from
/// `write_position`: the sample when a handler advanced it past the cell's
/// published baseline, and `None` otherwise. The caller samples once and
/// derives the write position from the same value, so the two cannot
/// disagree.
pub fn observed_position(scope: &str, sample: Option<u64>) -> Option<u64> {
    let position = sample?;
    let published = dbs(|d| {
        d.borrow()
            .get(scope)
            .and_then(|cell| cell.published_position)
    });
    match published {
        Some(published) if position <= published => None,
        _ => Some(position),
    }
}

fn data_version(connection: &Connection) -> u64 {
    connection
        .prepare_cached("PRAGMA data_version")
        .and_then(|mut statement| statement.query_row([], |row| row.get::<_, i64>(0)))
        .unwrap_or(0) as u64
}

/// What `storage.sync()` samples in its turn, read together from one open
/// connection. A ticket built from the position alone would name a position
/// without its epoch, which a reset can satisfy at the wrong epoch, or a
/// position inside an open transaction, which no proof can cover.
pub struct SyncSample {
    /// Whether the connection is inside an explicit `transaction()` or
    /// `transactionSync()`. Application SQL cannot open one: the authorizer
    /// refuses `BEGIN` and `SAVEPOINT`, and the batch savepoints this module
    /// takes never outlive the op that took them. So a connection outside
    /// autocommit is exactly a storage transaction a handler has not
    /// finished.
    pub in_transaction: bool,
    /// The cell's committed-write position, as `write_position` reports it.
    pub position: u64,
    /// The activation epoch the connection was installed with.
    pub epoch: u64,
}

/// The `storage.sync()` sample, or `None` when the scope has no open
/// connection.
pub fn sync_sample(scope: &str) -> anyhow::Result<Option<SyncSample>> {
    dbs(|d| {
        d.borrow()
            .get(scope)
            .map(|cell| {
                ensure_no_unfinished_write_cursor(&cell.connection)?;
                Ok(SyncSample {
                    in_transaction: !cell.connection.is_autocommit(),
                    position: total_changes(&cell.connection)
                        + schema_cookie(scope, &cell.connection),
                    epoch: cell.epoch,
                })
            })
            .transpose()
    })
}

/// The cell's schema cookie, re-read only when something could have moved it.
fn schema_cookie(scope: &str, connection: &Connection) -> u64 {
    let changes = total_changes(connection);
    let prepares = SQL_PREPARES.load(Ordering::Relaxed);
    let cached = cells(|c| {
        c.schema_cookies
            .borrow()
            .get(scope)
            .filter(|seen| seen.changes == changes && seen.prepares == prepares)
            .map(|seen| seen.cookie)
    });
    if let Some(cookie) = cached {
        return cookie;
    }
    let cookie = schema_version(connection);
    // Read the counter *after* the pragma, not before: preparing it calls
    // the authorizer too, so a count taken beforehand is already stale by
    // the time it is stored and every later sample misses.
    let prepares = SQL_PREPARES.load(Ordering::Relaxed);
    cells(|c| {
        c.schema_cookies.borrow_mut().insert(
            scope.to_string(),
            SchemaCookie {
                cookie,
                changes,
                prepares,
            },
        )
    });
    cookie
}

unsafe fn total_changes_for_handle(database: *mut rusqlite::ffi::sqlite3) -> u64 {
    rusqlite::ffi::sqlite3_total_changes64(database) as u64
}

#[derive(Debug, Clone)]
pub enum StoredValue {
    Json(String),
    Structured(Vec<u8>),
}

fn stored_value(value: rusqlite::types::ValueRef<'_>) -> StoredValue {
    match value {
        rusqlite::types::ValueRef::Blob(bytes) => StoredValue::Structured(bytes.to_vec()),
        rusqlite::types::ValueRef::Text(bytes) => {
            StoredValue::Json(String::from_utf8_lossy(bytes).into_owned())
        }
        value => StoredValue::Json(vref_to_json(value).to_string()),
    }
}

// Decode while the row is borrowed. Valid UTF-8 stays borrowed rather than
// copying the complete persisted JSON text before allocating the parsed value.
fn stored_json(value: rusqlite::types::ValueRef<'_>) -> anyhow::Result<serde_json::Value> {
    match value {
        rusqlite::types::ValueRef::Text(bytes) => {
            Ok(serde_json::from_str(&String::from_utf8_lossy(bytes))?)
        }
        rusqlite::types::ValueRef::Blob(_) => {
            anyhow::bail!("stored value is a structured clone; use get_clone")
        }
        // Keep the existing JSON conversion for non-text SQLite scalars,
        // including floating-point canonicalization and non-finite values.
        value => Ok(serde_json::from_str(&vref_to_json(value).to_string())?),
    }
}

/// (column names, result rows, rows written) from a cell SQL exec.
type SqlExec = (Vec<String>, Vec<Vec<serde_json::Value>>, u64);

/// Run SQL on the cell's own SQLite (the DO `ctx.storage.sql` API). Cloudflare
/// accepts schema batches in one `exec()` call, so execute multi-statement,
/// parameter-free input as a batch. Queries and parameterized statements still
/// use a prepared statement so their cursor rows are returned.
pub fn sql_exec(scope: &str, query: &str, binds: &[serde_json::Value]) -> Result<SqlExec, String> {
    if scope == RAFT_FACET_STORAGE_SCOPE {
        raft_facet_turn::writable().map_err(|error| error.to_string())?;
    }
    check_sql_rename(query)?;
    require_sql_healthy(scope)?;
    let run = with(scope, |c| {
        as_user_sql(|| {
            if eager_sql::eligible(scope, query) {
                return eager_sql::execute(scope, c, query, binds);
            }
            let changes_before = total_changes(c);
            if binds.is_empty() && query.contains(';') && sql_exec_batch(scope, c, query)? {
                c.execute_batch(query).map_err(|e| e.to_string())?;
                return Ok((
                    Vec::new(),
                    Vec::new(),
                    total_changes(c).saturating_sub(changes_before),
                ));
            }
            let mut stmt = c.prepare(query).map_err(|e| e.to_string())?;
            let cols: Vec<String> = stmt.column_names().iter().map(|s| s.to_string()).collect();
            let n = cols.len();
            let params = rusqlite::params_from_iter(binds.iter().map(json_to_sql));
            let mut rows = stmt.query(params).map_err(|e| e.to_string())?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                let mut r = Vec::with_capacity(n);
                for i in 0..n {
                    r.push(vref_to_json(row.get_ref(i).map_err(|e| e.to_string())?));
                }
                out.push(r);
            }
            drop(rows);
            drop(stmt);
            Ok((cols, out, total_changes(c).saturating_sub(changes_before)))
        })
    });
    run.unwrap_or_else(|| Err(format!("no db for {scope}")))
}

/// Probe statement boundaries without executing a schema-changing prefix.
/// Preparing a dependent tail may report ERROR until that prefix executes;
/// this still establishes a batch. Critical prepare failures must propagate,
/// rather than implicitly retrying them through execute_batch.
fn sql_exec_batch(scope: &str, connection: &Connection, query: &str) -> Result<bool, String> {
    struct Probe(*mut rusqlite::ffi::sqlite3_stmt);

    impl Drop for Probe {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: this probe exclusively owns the statement and its
                // connection outlives both boundary probes.
                unsafe { rusqlite::ffi::sqlite3_finalize(self.0) };
            }
        }
    }

    let source = CString::new(query).map_err(|error| error.to_string())?;
    // SAFETY: the live connection and owned NUL-terminated source outlive all
    // prepares; SQLite's tail points within that source. Probe finalizes each
    // statement on every return path, including a preparation failure.
    unsafe {
        let database = connection.handle();
        let started = !connection.is_autocommit();
        let mut statement = std::ptr::null_mut();
        let mut tail = std::ptr::null();
        let prepared = rusqlite::ffi::sqlite3_prepare_v2(
            database,
            source.as_ptr(),
            -1,
            &mut statement,
            &mut tail,
        );
        let _first = Probe(statement);
        if prepared != rusqlite::ffi::SQLITE_OK {
            return Err(sql_sqlite_failure(scope, database, started, prepared));
        }
        if tail.is_null() {
            return Ok(false);
        }
        let mut statement = std::ptr::null_mut();
        let prepared = rusqlite::ffi::sqlite3_prepare_v2(
            database,
            tail,
            -1,
            &mut statement,
            std::ptr::null_mut(),
        );
        let second = Probe(statement);
        if !matches!(
            prepared,
            rusqlite::ffi::SQLITE_OK | rusqlite::ffi::SQLITE_ERROR | rusqlite::ffi::SQLITE_AUTH
        ) {
            return Err(sql_sqlite_failure(scope, database, started, prepared));
        }
        Ok(!second.0.is_null() || prepared != rusqlite::ffi::SQLITE_OK)
    }
}

/// Execute every complete statement at the front of `input`, returning the
/// untouched suffix beginning with the first incomplete statement. SQLite's
/// own parser determines statement boundaries, including trigger bodies and
/// semicolons inside strings. Rows are stepped and discarded without materializing result arrays.
pub fn sql_ingest(scope: &str, input: &str) -> Result<(String, u64, u64), String> {
    check_sql_rename(input)?;
    require_sql_healthy(scope)?;
    let sql = CString::new(input).map_err(|error| error.to_string())?;
    let result = with(scope, |connection| -> anyhow::Result<_> {
        // Application SQL, exactly like `sql_exec`: the `__sys_` reservation
        // must hold here too, or the ingest path is a way around it.
        as_user_sql(|| {
            // SAFETY: `sql` remains alive for the entire loop. Every prepared
            // statement is finalized on all paths, and SQLite's tail points within
            // the same NUL-terminated allocation.
            unsafe {
                let database = connection.handle();
                let started_in_transaction = rusqlite::ffi::sqlite3_get_autocommit(database) == 0;
                let start = sql.as_ptr();
                let mut source = start;
                let changes_before = total_changes_for_handle(database);
                let mut statement_count = 0_u64;

                loop {
                    let offset = source.offset_from(start) as usize;
                    let remainder = input
                        .get(offset..)
                        .ok_or_else(|| anyhow::anyhow!("SQLite returned an invalid SQL tail"))?;
                    let mut statement = std::ptr::null_mut();
                    let mut tail = std::ptr::null();
                    let prepare = rusqlite::ffi::sqlite3_prepare_v2(
                        database,
                        source,
                        -1,
                        &mut statement,
                        &mut tail,
                    );
                    if prepare != rusqlite::ffi::SQLITE_OK {
                        if !statement.is_null() {
                            rusqlite::ffi::sqlite3_finalize(statement);
                        }
                        if rusqlite::ffi::sqlite3_complete(source) == 0 {
                            return Ok((
                                remainder.to_string(),
                                total_changes_for_handle(database).saturating_sub(changes_before),
                                statement_count,
                            ));
                        }
                        return Err(sqlite_operation_failure(
                            scope,
                            database,
                            started_in_transaction,
                            prepare,
                            "prepare ingested SQL",
                        ));
                    }
                    if statement.is_null() {
                        return Ok((
                            remainder.to_string(),
                            total_changes_for_handle(database).saturating_sub(changes_before),
                            statement_count,
                        ));
                    }
                    if tail.is_null() || tail < source {
                        rusqlite::ffi::sqlite3_finalize(statement);
                        return Err(anyhow::anyhow!("SQLite returned an invalid SQL tail"));
                    }

                    let consumed_length = tail.offset_from(source) as usize;
                    let consumed = CString::new(std::slice::from_raw_parts(
                        source.cast::<u8>(),
                        consumed_length,
                    ))?;
                    if rusqlite::ffi::sqlite3_complete(consumed.as_ptr()) == 0 {
                        rusqlite::ffi::sqlite3_finalize(statement);
                        return Ok((
                            remainder.to_string(),
                            total_changes_for_handle(database).saturating_sub(changes_before),
                            statement_count,
                        ));
                    }

                    loop {
                        let step = rusqlite::ffi::sqlite3_step(statement);
                        match step {
                            rusqlite::ffi::SQLITE_ROW => {}
                            rusqlite::ffi::SQLITE_DONE => break,
                            _ => {
                                let error = sqlite_operation_failure(
                                    scope,
                                    database,
                                    started_in_transaction,
                                    step,
                                    "step ingested SQL",
                                );
                                rusqlite::ffi::sqlite3_finalize(statement);
                                return Err(error);
                            }
                        }
                    }
                    rusqlite::ffi::sqlite3_finalize(statement);
                    statement_count += 1;
                    source = tail;
                }
            }
        })
    });
    result
        .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
        .map_err(|error| error.to_string())
}

unsafe fn sql_cursor_columns(statement: *mut rusqlite::ffi::sqlite3_stmt) -> Vec<String> {
    let count = rusqlite::ffi::sqlite3_column_count(statement);
    (0..count)
        .map(|index| {
            let name = rusqlite::ffi::sqlite3_column_name(statement, index);
            if name.is_null() {
                String::new()
            } else {
                CStr::from_ptr(name).to_string_lossy().into_owned()
            }
        })
        .collect()
}

/// One column of one SQL result row, in SQLite's own five types.
///
/// Typed cursor ops return these values directly, so a result row never
/// becomes a JSON string. `serde_json::Value` cannot carry the type faithfully
/// anyway: it holds no byte string, so a BLOB had to travel as a
/// `__cellule_bytes` array of decimal numbers, and it holds no infinity, so
/// SQLite's `9e999` collapsed to null.
pub use cellule_native::sql::Value as SqlValue;

unsafe fn sql_cursor_row(statement: *mut rusqlite::ffi::sqlite3_stmt) -> Vec<SqlValue> {
    // SAFETY: the caller holds the statement at SQLITE_ROW while values are copied.
    unsafe { map_sql_row(statement, std::convert::identity) }
}

unsafe fn map_sql_row<T>(
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    convert: impl FnMut(SqlValue) -> T,
) -> Vec<T> {
    let count = rusqlite::ffi::sqlite3_column_count(statement);
    (0..count)
        .map(
            |index| match rusqlite::ffi::sqlite3_column_type(statement, index) {
                rusqlite::ffi::SQLITE_INTEGER => {
                    SqlValue::Integer(rusqlite::ffi::sqlite3_column_int64(statement, index))
                }
                rusqlite::ffi::SQLITE_FLOAT => {
                    SqlValue::Real(rusqlite::ffi::sqlite3_column_double(statement, index))
                }
                rusqlite::ffi::SQLITE_TEXT => {
                    let length = rusqlite::ffi::sqlite3_column_bytes(statement, index) as usize;
                    let pointer = rusqlite::ffi::sqlite3_column_text(statement, index);
                    let bytes = if length == 0 {
                        &[][..]
                    } else {
                        std::slice::from_raw_parts(pointer, length)
                    };
                    SqlValue::Text(sql_text(bytes))
                }
                rusqlite::ffi::SQLITE_BLOB => {
                    let length = rusqlite::ffi::sqlite3_column_bytes(statement, index) as usize;
                    let pointer: *const u8 =
                        rusqlite::ffi::sqlite3_column_blob(statement, index).cast();
                    let bytes = if length == 0 {
                        Vec::new()
                    } else {
                        std::slice::from_raw_parts(pointer, length).to_vec()
                    };
                    SqlValue::Blob(bytes)
                }
                _ => SqlValue::Null,
            },
        )
        .map(convert)
        .collect()
}

enum SqlStatementCacheLookup {
    Miss,
    Busy,
    Hit {
        statement: *mut rusqlite::ffi::sqlite3_stmt,
        reused: bool,
        query: Arc<str>,
    },
}

fn take_cached_sql_statement(scope: &str, query: &str) -> SqlStatementCacheLookup {
    sql_statement_caches(|caches| {
        let mut caches = caches.borrow_mut();
        let Some(cache) = caches.get_mut(scope) else {
            return SqlStatementCacheLookup::Miss;
        };
        cache.clock = cache.clock.wrapping_add(1);
        let clock = cache.clock;
        let Some(cache_query) = cache
            .entries
            .get_key_value(query)
            .map(|(query, _)| Arc::clone(query))
        else {
            return SqlStatementCacheLookup::Miss;
        };
        let entry = cache
            .entries
            .get_mut(query)
            .expect("cache key disappeared during lookup");
        entry.last_used = clock;
        if entry.statement.is_null() {
            return SqlStatementCacheLookup::Busy;
        }
        let statement = std::mem::replace(&mut entry.statement, std::ptr::null_mut());
        let reused = entry.use_count > 0;
        entry.use_count = entry.use_count.saturating_add(1);
        SqlStatementCacheLookup::Hit {
            statement,
            reused,
            query: cache_query,
        }
    })
}

/// The memory one cache slot holds: the retained SQL text plus the compiled
/// program that SQLite keeps alive with the statement. The text alone is a bad
/// proxy, because a short query over a wide table compiles to tens of KiB, so
/// a text-length budget admits thousands of statements and bounds nothing.
fn cached_sql_statement_size(query: &str, statement: *mut rusqlite::ffi::sqlite3_stmt) -> usize {
    // SAFETY: the caller holds a live statement, and a status read does not
    // take ownership of it.
    let used = unsafe {
        rusqlite::ffi::sqlite3_stmt_status(statement, rusqlite::ffi::SQLITE_STMTSTATUS_MEMUSED, 0)
    };
    query.len().saturating_add(used.max(0) as usize)
}

/// Drop least-recently-used slots until the cell's cache fits its budget, then
/// remove the cache when it holds nothing. A dropped slot finalizes the
/// statement it holds, and a later use of that query compiles it again.
/// `discard_cached_sql_statement()` removes an empty cache too, so the two
/// paths that can empty a cache leave the same state behind.
fn evict_cached_sql_statements(caches: &mut HashMap<String, SqlStatementCache>, scope: &str) {
    let Some(cache) = caches.get_mut(scope) else {
        return;
    };
    while cache.total_size > SQL_STATEMENT_CACHE_MAX_SIZE {
        let Some(lru) = cache
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(query, _)| Arc::clone(query))
        else {
            break;
        };
        if let Some(removed) = cache.entries.remove(&lru) {
            cache.total_size = cache.total_size.saturating_sub(removed.size);
        }
    }
    if cache.entries.is_empty() {
        caches.remove(scope);
    }
}

fn register_cached_sql_statement(
    scope: &str,
    query: &str,
    statement: *mut rusqlite::ffi::sqlite3_stmt,
) -> Option<Arc<str>> {
    let size = cached_sql_statement_size(query, statement);
    if size > SQL_STATEMENT_CACHE_MAX_SIZE {
        // A slot above the whole budget can never share the cache. It is the
        // most recently used slot, so eviction would drop every other slot
        // before it drops itself, and the next execution would repeat that.
        // One such query therefore empties the cache of a cell on every call.
        // The statement stays a one-off instead.
        return None;
    }
    sql_statement_caches(|caches| {
        let mut caches = caches.borrow_mut();
        let cache = caches.entry(scope.to_string()).or_default();
        cache.clock = cache.clock.wrapping_add(1);
        let clock = cache.clock;
        let cache_query: Arc<str> = Arc::from(query);
        cache.total_size = cache.total_size.saturating_add(size);
        // Install the slot and settle its charge together. A replaced slot that
        // keeps its charge raises `total_size` above what the cache holds, and
        // the cache then evicts live slots to pay a debt that does not exist.
        if let Some(replaced) = cache.entries.insert(
            Arc::clone(&cache_query),
            CachedSqlStatement {
                statement: std::ptr::null_mut(),
                use_count: 1,
                size,
                last_used: clock,
            },
        ) {
            cache.total_size = cache.total_size.saturating_sub(replaced.size);
        }

        evict_cached_sql_statements(&mut caches, scope);
        caches
            .get(scope)
            .is_some_and(|cache| cache.entries.contains_key(query))
            .then_some(cache_query)
    })
}

fn discard_cached_sql_statement(scope: &str, query: &str) {
    sql_statement_caches(|caches| {
        let mut caches = caches.borrow_mut();
        let Some(cache) = caches.get_mut(scope) else {
            return;
        };
        if let Some(removed) = cache.entries.remove(query) {
            cache.total_size = cache.total_size.saturating_sub(removed.size);
        }
        if cache.entries.is_empty() {
            caches.remove(scope);
        }
    });
}

fn recycle_sql_statement(scope: &str, query: &str, statement: *mut rusqlite::ffi::sqlite3_stmt) {
    // SAFETY: the caller transfers exclusive ownership of a live statement.
    let reusable = unsafe {
        rusqlite::ffi::sqlite3_reset(statement) == rusqlite::ffi::SQLITE_OK
            && rusqlite::ffi::sqlite3_clear_bindings(statement) == rusqlite::ffi::SQLITE_OK
    };
    let mut retained = false;
    if reusable {
        sql_statement_caches(|caches| {
            let mut caches = caches.borrow_mut();
            let Some(cache) = caches.get_mut(scope) else {
                return;
            };
            let Some(entry) = cache.entries.get_mut(query) else {
                return;
            };
            if !entry.statement.is_null() {
                return;
            }
            // Registration charged the program as SQLite compiled it. A step
            // can grow the program, so measure the slot here, where the reset
            // above has released the memory of the run and the size is final.
            let size = cached_sql_statement_size(query, statement);
            if size > SQL_STATEMENT_CACHE_MAX_SIZE {
                // The slot alone exceeds the budget, so keeping it would empty
                // the cache on every call, as register_cached_sql_statement()
                // explains. Drop the slot and let the caller finalize. The
                // stale charge of the slot goes with it, and a left-behind slot
                // would also report every later use of this query as busy.
                if let Some(removed) = cache.entries.remove(query) {
                    cache.total_size = cache.total_size.saturating_sub(removed.size);
                }
                if cache.entries.is_empty() {
                    caches.remove(scope);
                }
                return;
            }
            entry.statement = statement;
            let previous = std::mem::replace(&mut entry.size, size);
            // The slot owns the statement now, and CachedSqlStatement::drop
            // finalizes it. `retained` therefore means the cache took the
            // statement, and not that this slot survives the eviction below.
            retained = true;
            cache.total_size = cache
                .total_size
                .saturating_sub(previous)
                .saturating_add(size);
            evict_cached_sql_statements(&mut caches, scope);
        });
    }
    if !retained {
        if !reusable {
            discard_cached_sql_statement(scope, query);
        }
        // SAFETY: no cache slot retained the transferred statement.
        unsafe {
            rusqlite::ffi::sqlite3_finalize(statement);
        }
    }
}

fn close_sql_statement_cache(scope: &str) {
    sql_statement_caches(|caches| {
        caches.borrow_mut().remove(scope);
    });
}

fn discard_in_use_sql_statement(
    scope: &str,
    cache_query: Option<&str>,
    statement: *mut rusqlite::ffi::sqlite3_stmt,
) {
    if let Some(query) = cache_query {
        discard_cached_sql_statement(scope, query);
    }
    if !statement.is_null() {
        // SAFETY: the caller transfers exclusive ownership of the statement.
        unsafe {
            rusqlite::ffi::sqlite3_finalize(statement);
        }
    }
}

/// (cursor id, column names, first row, rows written, reused-cached-query)
/// from starting a SQL cursor.
type SqlCursorStart = (u64, Vec<String>, Option<Vec<SqlValue>>, u64, bool);

/// Prepare and step a SQL statement once. The returned cursor owns the native
/// statement and yields at most one copied row per subsequent call.
pub fn sql_cursor_start(
    scope: &str,
    query: &str,
    binds: &[serde_json::Value],
) -> Result<SqlCursorStart, String> {
    let binds: Vec<rusqlite::types::Value> = binds.iter().map(json_to_sql).collect();
    sql_cursor_start_values(
        scope,
        query,
        binds.iter().map(rusqlite::types::ValueRef::from),
    )
    .map_err(|error| error.to_string())
}

/// Typed cursor entry point retaining BLOB values without a JSON round trip.
pub(crate) fn sql_cursor_start_values<'a>(
    scope: &str,
    query: &str,
    binds: impl ExactSizeIterator<Item = rusqlite::types::ValueRef<'a>>,
) -> anyhow::Result<SqlCursorStart> {
    check_sql_rename(query).map_err(anyhow::Error::msg)?;
    require_sql_healthy(scope).map_err(anyhow::Error::msg)?;
    let limits = crate::application::limits::current().sql;
    if query.len() > limits.max_cursor_bytes {
        return Err(crate::application::storage::SqlCursorRefusal::StatementByteLimit.into());
    }
    if sql_cursors(|cursors| {
        cursors
            .borrow()
            .values()
            .filter(|cursor| cursor.scope == scope)
            .count()
    }) >= limits.max_open_cursors
    {
        return Err(crate::application::storage::SqlCursorRefusal::CountLimit.into());
    }
    let (cached_statement, cached_query, cache_busy, reused_cached_query) =
        match take_cached_sql_statement(scope, query) {
            SqlStatementCacheLookup::Miss => (std::ptr::null_mut(), None, false, false),
            SqlStatementCacheLookup::Busy => (std::ptr::null_mut(), None, true, false),
            SqlStatementCacheLookup::Hit {
                statement,
                reused,
                query,
            } => (statement, Some(query), false, reused),
        };
    let sql = CString::new(query)?;
    let result = with(scope, |connection| -> anyhow::Result<_> {
        // `storage.sql.exec` reaches SQLite here, so this is where the `__sys_`
        // reservation has to hold -- the statement is prepared inside, and
        // preparation is when SQLite consults the authorizer.
        as_user_sql(|| {
            // SAFETY: the connection remains in DBS until close(), which drops all
            // SQL cursors first. SQLite receives transient copies of every bind.
            unsafe {
                let database = connection.handle();
                let started_in_transaction = rusqlite::ffi::sqlite3_get_autocommit(database) == 0;
                let changes_before = total_changes_for_handle(database);
                let start = sql.as_ptr();
                let mut source = start;
                let mut saw_prefix = false;
                loop {
                    let using_cached = source == start && !cached_statement.is_null();
                    let mut cache_query = using_cached
                        .then(|| cached_query.as_ref().expect("cached query key").clone());
                    let mut statement = if using_cached {
                        cached_statement
                    } else {
                        std::ptr::null_mut()
                    };
                    let mut tail = std::ptr::null();
                    if !using_cached {
                        let prepare = rusqlite::ffi::sqlite3_prepare_v2(
                            database,
                            source,
                            -1,
                            &mut statement,
                            &mut tail,
                        );
                        if prepare != rusqlite::ffi::SQLITE_OK {
                            discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                            return Err(sqlite_operation_failure(
                                scope,
                                database,
                                started_in_transaction,
                                prepare,
                                "prepare SQL cursor",
                            ));
                        }
                    }
                    if statement.is_null() {
                        return Err(anyhow::anyhow!("SQL code did not contain a statement"));
                    }

                    let retained = sql_cursors(|cursors| {
                        cursors
                            .borrow()
                            .values()
                            .filter(|cursor| cursor.scope == scope)
                            .fold(0usize, |bytes, cursor| {
                                bytes
                                    .saturating_add(cached_sql_statement_size("", cursor.statement))
                            })
                    });
                    if retained.saturating_add(cached_sql_statement_size(query, statement))
                        > limits.max_cursor_bytes
                    {
                        discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                        return Err(anyhow::anyhow!("SQL cursor statement byte limit exceeded"));
                    }

                    let has_more = !using_cached
                        && !tail.is_null()
                        && CStr::from_ptr(tail)
                            .to_bytes()
                            .iter()
                            .any(|byte| !byte.is_ascii_whitespace());
                    if has_more {
                        if rusqlite::ffi::sqlite3_bind_parameter_count(statement) != 0 {
                            discard_in_use_sql_statement(scope, None, statement);
                            return Err(anyhow::anyhow!(
                                "Wrong number of parameter bindings for SQL query."
                            ));
                        }
                        loop {
                            let step = rusqlite::ffi::sqlite3_step(statement);
                            match step {
                                rusqlite::ffi::SQLITE_ROW => {}
                                rusqlite::ffi::SQLITE_DONE => break,
                                _ => {
                                    let error = sqlite_operation_failure(
                                        scope,
                                        database,
                                        started_in_transaction,
                                        step,
                                        "step SQL prefix",
                                    );
                                    discard_in_use_sql_statement(scope, None, statement);
                                    return Err(error);
                                }
                            }
                        }
                        rusqlite::ffi::sqlite3_finalize(statement);
                        source = tail;
                        saw_prefix = true;
                        continue;
                    }

                    let expected = rusqlite::ffi::sqlite3_bind_parameter_count(statement) as usize;
                    if expected != binds.len() {
                        discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                        return Err(anyhow::anyhow!(
                            "Wrong number of parameter bindings for SQL query."
                        ));
                    }
                    for (offset, value) in binds.enumerate() {
                        if bind_cursor_value(statement, offset as i32 + 1, value).is_err() {
                            let error = sqlite_failure(database, "bind sync KV cursor");
                            discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                            return Err(error);
                        }
                    }
                    // SQLite owns transient copies of bindings by this point.
                    // Include them before stepping a potentially mutating VM.
                    let retained = sql_cursors(|cursors| {
                        cursors
                            .borrow()
                            .values()
                            .filter(|cursor| cursor.scope == scope)
                            .fold(0usize, |bytes, cursor| {
                                bytes
                                    .saturating_add(cached_sql_statement_size("", cursor.statement))
                            })
                    });
                    if retained.saturating_add(cached_sql_statement_size(query, statement))
                        > limits.max_cursor_bytes
                    {
                        discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                        return Err(anyhow::anyhow!("SQL cursor statement byte limit exceeded"));
                    }
                    if cache_query.is_none() && !cache_busy && !saw_prefix {
                        cache_query = register_cached_sql_statement(scope, query, statement);
                    }
                    let step = rusqlite::ffi::sqlite3_step(statement);
                    return match step {
                        rusqlite::ffi::SQLITE_ROW => {
                            // Read metadata after the first step so SQLite has
                            // automatically recompiled an expired cached statement.
                            let columns = sql_cursor_columns(statement);
                            let row = sql_cursor_row(statement);
                            Ok((
                                database,
                                statement,
                                changes_before,
                                columns,
                                Some(row),
                                0,
                                cache_query,
                            ))
                        }
                        rusqlite::ffi::SQLITE_DONE => {
                            let columns = sql_cursor_columns(statement);
                            let rows_written =
                                total_changes_for_handle(database).saturating_sub(changes_before);
                            Ok((
                                database,
                                statement,
                                changes_before,
                                columns,
                                None,
                                rows_written,
                                cache_query,
                            ))
                        }
                        _ => {
                            let error = sqlite_operation_failure(
                                scope,
                                database,
                                started_in_transaction,
                                step,
                                "step SQL cursor",
                            );
                            discard_in_use_sql_statement(scope, cache_query.as_deref(), statement);
                            Err(error)
                        }
                    };
                }
            }
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))?;

    let (database, statement, changes_before, columns, row, rows_written, cache_query) = result;
    if row.is_none() {
        if let Some(query) = cache_query.as_deref() {
            recycle_sql_statement(scope, query, statement);
        } else {
            discard_in_use_sql_statement(scope, None, statement);
        }
        return Ok((0, columns, row, rows_written, reused_cached_query));
    }
    let id = NEXT_SQL_CURSOR.fetch_add(1, Ordering::Relaxed);
    sql_cursors(|cursors| {
        cursors.borrow_mut().insert(
            id,
            SqlCursor {
                scope: scope.to_string(),
                database,
                statement,
                changes_before,
                cache_query,
                cancelled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            },
        );
    });
    Ok((id, columns, row, rows_written, reused_cached_query))
}

/// Step one row. `Some(row)` is a row and carries no write count, because a
/// cursor's `rowsWritten` is only final once SQLite reports DONE; `None`
/// carries that final count. The two are returned together so a caller cannot
/// read a mid-cursor write count that SQLite has not finished producing.
pub fn sql_cursor_next(cursor_id: u64) -> Result<(Option<Vec<SqlValue>>, u64), String> {
    as_user_sql(|| {
        sql_cursors(|cursors| {
            let mut cursors = cursors.borrow_mut();
            let cursor = cursors
                .get_mut(&cursor_id)
                .ok_or_else(|| "SQL cursor is no longer active".to_string())?;
            if let Some(error) = sql_critical_error(&cursor.scope) {
                cursors.remove(&cursor_id);
                return Err(error);
            }
            // SAFETY: the cursor owns its statement on a connection that remains
            // live until the cursor is removed.
            let started_in_transaction =
                unsafe { rusqlite::ffi::sqlite3_get_autocommit(cursor.database) == 0 };
            let step = unsafe { rusqlite::ffi::sqlite3_step(cursor.statement) };
            match step {
                rusqlite::ffi::SQLITE_ROW => {
                    Ok((Some(unsafe { sql_cursor_row(cursor.statement) }), 0))
                }
                rusqlite::ffi::SQLITE_DONE => {
                    let rows_written = unsafe {
                        total_changes_for_handle(cursor.database)
                            .saturating_sub(cursor.changes_before)
                    };
                    cursors.remove(&cursor_id);
                    Ok((None, rows_written))
                }
                _ => {
                    let error = sqlite_operation_failure(
                        &cursor.scope,
                        cursor.database,
                        started_in_transaction,
                        step,
                        "step SQL cursor",
                    )
                    .to_string();
                    if let Some(query) = cursor.cache_query.take() {
                        discard_cached_sql_statement(&cursor.scope, &query);
                    }
                    cursors.remove(&cursor_id);
                    Err(error)
                }
            }
        })
    })
}

pub fn sql_cursor_close(cursor_id: u64) {
    sql_cursors(|cursors| {
        cursors.borrow_mut().remove(&cursor_id);
    });
}

/// `(last_insert_rowid, changes)` for the cell's connection. SQL reports both in
/// a statement's `meta`; the DO `SqlStorage` surface exposes neither, so this
/// is a separate read rather than a new field on the cursor result.
pub fn sql_write_meta(scope: &str) -> Result<(i64, u64), String> {
    require_sql_healthy(scope)?;
    with(scope, |connection| {
        Ok((connection.last_insert_rowid(), connection.changes()))
    })
    .unwrap_or_else(|| Err(format!("no db for {scope}")))
}

pub fn sql_database_size(scope: &str) -> Result<u64, String> {
    sql_page_usage(scope).map(|(_, used)| used)
}

/// Framework-only allocation observation. Public SQL pragma permissions stay
/// unchanged; the SDK adapter must first check its captured activation scope.
pub(crate) fn sql_page_usage(scope: &str) -> Result<(u64, u64), String> {
    require_sql_healthy(scope)?;
    with(scope, |connection| {
        connection_page_usage(connection).map_err(|error| error.to_string())
    })
    .unwrap_or_else(|| Err(format!("no db for {scope}")))
}

pub(crate) fn connection_page_usage(connection: &Connection) -> rusqlite::Result<(u64, u64)> {
    as_framework_sql(|| {
        connection
            .prepare_cached(
                "SELECT page_count*page_size,(page_count-freelist_count)*page_size
             FROM pragma_page_count(),pragma_freelist_count(),pragma_page_size()",
            )?
            .query_row([], |row| Ok((row.get(0)?, row.get(1)?)))
    })
}

// ---- SQL -------------------------------------------------------------------
// The SQL binding's one execution primitive. The first version of the binding
// was assembled out of the DO `SqlStorage` ops -- cursor start, cursor next, a
// separate `sql_write_meta` read, a JS remainder parser -- and each seam
// between them carried a contract nothing enforced: the meta read was only
// correct if no other statement ran on the connection in between, blob binds
// rode a sentinel object that anything else silently turned into NULL, and JS
// re-derived "is this SQL complete" beside SQLite's own answer. `sql_run` is
// the replacement: one typed request in, one typed result out, rows and the
// metadata snapshot taken from the same execution on the same connection, and
// SQLite alone deciding what is and is not a statement.

pub use crate::application::sql::{SQL_MAX_RESULT_BYTES, SQL_MAX_ROWS};

pub use cellule_native::sql::{
    Error as SqlFailure, SqlMeta, SqlPreparedRequest, SqlPreparedResult, SqlRequest, SqlResponse,
    SqlRows,
};

fn sql_error(message: impl Into<String>) -> SqlFailure {
    SqlFailure::new("SQL_ERROR", message)
}

fn sql_exec_error(message: impl Into<String>) -> SqlFailure {
    SqlFailure::new("SQL_EXEC_ERROR", message)
}

/// The refusal for SQL that stops inside a quote, a comment or a trigger.
/// It is loud on purpose: the statements before the tail have already run,
/// so silence here is how a truncated migration once recorded itself as
/// applied.
const SQL_INCOMPLETE: &str =
    "the SQL ends in an incomplete statement, which did not run: close an \
     open quote or comment, or finish the trigger with END and a semicolon";

/// Encode one bind value, refusing what it cannot represent. The JS client
/// validates at the public boundary (`bind()` throws `SQL_TYPE_ERROR` as
/// upstream does); this is the second lock on the same door, because the CLI
/// route reaches this function without that client. The previous adapter
/// mapped anything unrecognized to SQL NULL, so a `Uint8Array` bind stored
/// NULL and nothing said so.
fn sql_bind_value(value: &serde_json::Value) -> Result<rusqlite::types::Value, SqlFailure> {
    use rusqlite::types::Value;
    match value {
        serde_json::Value::Null => Ok(Value::Null),
        serde_json::Value::Bool(flag) => Ok(Value::Integer(*flag as i64)),
        serde_json::Value::Number(number) if number.is_i64() => {
            Ok(Value::Integer(number.as_i64().expect("checked i64")))
        }
        serde_json::Value::Number(number) => Ok(Value::Real(number.as_f64().unwrap_or(0.0))),
        serde_json::Value::String(text) => Ok(Value::Text(text.clone())),
        serde_json::Value::Array(items) => {
            // Upstream's wire format for a BLOB bind: an array of bytes.
            let mut bytes = Vec::with_capacity(items.len());
            for item in items {
                match item.as_u64().filter(|byte| *byte < 256) {
                    Some(byte) => bytes.push(byte as u8),
                    None => {
                        return Err(SqlFailure::new(
                            "SQL_TYPE_ERROR",
                            format!(
                                "Type 'object' not supported for value '{item}': an array bind \
                                 must hold bytes 0-255"
                            ),
                        ))
                    }
                }
            }
            Ok(Value::Blob(bytes))
        }
        other => Err(SqlFailure::new(
            "SQL_TYPE_ERROR",
            format!("Type 'object' not supported for value '{other}'"),
        )),
    }
}

fn sql_json_string_len(value: &str) -> usize {
    value.chars().fold(2usize, |length, character| {
        let escaped = match character {
            '"' | '\\' | '\u{0008}' | '\t' | '\n' | '\u{000c}' | '\r' => 2,
            '\u{0000}'..='\u{001f}' => 6,
            other => other.len_utf8(),
        };
        length.saturating_add(escaped)
    })
}

/// One result cell as JSON, plus the approximate bytes it will occupy in the
/// caller's heap, for the result-bytes cap. BLOBs cross as arrays of bytes --
/// the shape upstream SQL returns them in -- which is what retired the
/// `__cellule_bytes` sentinel on this path.
unsafe fn sql_row_value(
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    index: i32,
    available: usize,
) -> Result<(serde_json::Value, usize), SqlRowValueError> {
    let scalar_bytes = std::mem::size_of::<serde_json::Value>();
    match rusqlite::ffi::sqlite3_column_type(statement, index) {
        rusqlite::ffi::SQLITE_INTEGER => {
            if scalar_bytes > available {
                return Err(SqlRowValueError::ResultLimit);
            }
            Ok((
                serde_json::json!(rusqlite::ffi::sqlite3_column_int64(statement, index)),
                scalar_bytes,
            ))
        }
        rusqlite::ffi::SQLITE_FLOAT => {
            if scalar_bytes > available {
                return Err(SqlRowValueError::ResultLimit);
            }
            Ok((
                serde_json::json!(rusqlite::ffi::sqlite3_column_double(statement, index)),
                scalar_bytes,
            ))
        }
        rusqlite::ffi::SQLITE_TEXT => {
            let length = rusqlite::ffi::sqlite3_column_bytes(statement, index) as usize;
            let pointer = rusqlite::ffi::sqlite3_column_text(statement, index);
            let bytes = if length == 0 {
                &[][..]
            } else {
                std::slice::from_raw_parts(pointer, length)
            };
            let value = sql_text(bytes);
            // serde_json escapes quotes, backslashes, and controls when the
            // response crosses into an application. Charge that wire shape now: decoded
            // bytes let NUL-heavy TEXT expand sixfold after the cap passed.
            let expanded = scalar_bytes.saturating_add(sql_json_string_len(&value));
            if expanded > available {
                return Err(SqlRowValueError::ResultLimit);
            }
            Ok((serde_json::Value::String(value), expanded))
        }
        rusqlite::ffi::SQLITE_BLOB => {
            let length = rusqlite::ffi::sqlite3_column_bytes(statement, index) as usize;
            // A BLOB becomes one serde_json::Value per byte before it reaches
            // JSON or a structured value. Charge that expansion before allocating it. Raw
            // byte length let a sub-limit BLOB allocate hundreds of MiB and
            // defeat the result cap itself.
            let expanded = length
                .saturating_mul(std::mem::size_of::<serde_json::Value>())
                .saturating_add(scalar_bytes)
                .saturating_add(2);
            if expanded > available {
                return Err(SqlRowValueError::ResultLimit);
            }
            let pointer: *const u8 = rusqlite::ffi::sqlite3_column_blob(statement, index).cast();
            let bytes = if length == 0 {
                &[][..]
            } else {
                std::slice::from_raw_parts(pointer, length)
            };
            Ok((
                serde_json::Value::Array(
                    bytes.iter().map(|byte| serde_json::json!(byte)).collect(),
                ),
                expanded,
            ))
        }
        _ => {
            if scalar_bytes > available {
                return Err(SqlRowValueError::ResultLimit);
            }
            Ok((serde_json::Value::Null, scalar_bytes))
        }
    }
}

enum SqlRowValueError {
    ResultLimit,
}

fn sql_result_limit_error() -> String {
    format!(
        "query result exceeds {} bytes, which is more than one SQL result set can carry across a \
         binding; narrow the query, or iterate inside a Durable Object where the cursor streams",
        crate::application::limits::current().sql.max_result_bytes
    )
}

/// What stepping one statement to completion left behind.
struct SqlStepped {
    rows: Vec<Vec<serde_json::Value>>,
    rows_read: u64,
    /// The result refusal, when one fired. Writable statements still drain:
    /// stopping `INSERT ... RETURNING` could lose effects in later steps.
    /// Explicitly read-only queries may stop once the refusal is known.
    over: Option<String>,
}

/// Step a prepared statement to completion, keeping at most `keep` rows and
/// charging kept bytes against `budget`. The caller releases the statement
/// on every path. `Some(keep)` explicitly truncates (`first()` keeps one);
/// `None` materializes the full result and refuses overflow of the host budget.
/// Only the separately authorized read path can stop after its first retained
/// row or a result refusal; writable prepared statements still drain completely.
unsafe fn sql_step_to_done(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    started_in_transaction: bool,
    keep: Option<usize>,
    budget: &mut usize,
) -> Result<SqlStepped, String> {
    let reject_overflow = keep.is_none();
    let row_limit = console::row_limit();
    let keep = keep.unwrap_or(row_limit);
    let mut stepped = SqlStepped {
        rows: Vec::new(),
        rows_read: 0,
        over: None,
    };
    loop {
        if READ_ONLY_SQL.with(std::cell::Cell::get)
            && (stepped.over.is_some() || !reject_overflow && stepped.rows.len() >= keep)
        {
            return Ok(stepped);
        }
        match rusqlite::ffi::sqlite3_step(statement) {
            rusqlite::ffi::SQLITE_ROW => {
                stepped.rows_read += 1;
                if stepped.over.is_some() || keep == 0 {
                    continue;
                }
                if stepped.rows.len() >= keep {
                    if reject_overflow {
                        stepped.over = Some(format!(
                            "query returned more than {} rows, which is more than \
                             one SQL result set can carry across a binding; narrow the query, \
                             or iterate inside a Durable Object where the cursor streams",
                            row_limit
                        ));
                    }
                    continue;
                }
                // The first step can compile a cached program again.
                let column_count = rusqlite::ffi::sqlite3_column_count(statement);
                let mut row = Vec::with_capacity(column_count as usize);
                let mut row_bytes = 0usize;
                let mut row_over = false;
                for index in 0..column_count {
                    let available = budget.saturating_sub(row_bytes);
                    let (value, size) = match sql_row_value(statement, index, available) {
                        Ok(value) => value,
                        Err(SqlRowValueError::ResultLimit) => {
                            row_over = true;
                            break;
                        }
                    };
                    row_bytes += size;
                    row.push(value);
                }
                if row_over {
                    if stepped.over.is_none() {
                        stepped.over = Some(sql_result_limit_error());
                    }
                    continue;
                }
                let Some(remaining) = budget.checked_sub(row_bytes) else {
                    stepped.over = Some(sql_result_limit_error());
                    continue;
                };
                *budget = remaining;
                stepped.rows.push(row);
            }
            rusqlite::ffi::SQLITE_DONE => return Ok(stepped),
            code => {
                return Err(sql_sqlite_failure(
                    scope,
                    database,
                    started_in_transaction,
                    code,
                ))
            }
        }
    }
}

/// The rows this run read. Clears the program's scan counter for its next run.
unsafe fn sql_rows_read(statement: *mut rusqlite::ffi::sqlite3_stmt, emitted: u64) -> u64 {
    let full_scan_steps = rusqlite::ffi::sqlite3_stmt_status(
        statement,
        rusqlite::ffi::SQLITE_STMTSTATUS_FULLSCAN_STEP,
        1,
    ) as u64;
    let scanned = full_scan_steps.saturating_add(u64::from(full_scan_steps > 0));
    emitted.max(scanned)
}

/// The schema cookie, which moves on every DDL statement. `total_changes`
/// cannot see DDL — a CREATE TABLE writes no counted row — so `changed_db`
/// compares this across the statement instead of trusting
/// `sqlite3_stmt_readonly` alone, which reported `changed_db: true` for
/// `UPDATE ... WHERE 0` where upstream reports the false its name promises.
fn sql_schema_version(connection: &Connection) -> i64 {
    as_framework_sql(|| {
        connection
            .prepare_cached("PRAGMA schema_version")
            .and_then(|mut statement| statement.query_row([], |row| row.get(0)))
            .unwrap_or(0)
    })
}

/// SQLite's own message for a failed SQL operation, with the poison
/// classification the other storage ops apply. The message carries no
/// operation prefix, because applications match on it -- upstream reports
/// `SQL_ERROR: no such table: x`, not the name of the internal step that
/// noticed.
fn sql_sqlite_failure(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    started_in_transaction: bool,
    result_code: i32,
) -> String {
    let _ = sqlite_operation_failure(scope, database, started_in_transaction, result_code, "sql");
    // SAFETY: database is the live handle owned by the scope's Connection.
    unsafe {
        CStr::from_ptr(rusqlite::ffi::sqlite3_errmsg(database))
            .to_string_lossy()
            .into_owned()
    }
}

/// Whether `tail` holds another statement. Trivia -- whitespace and comments,
/// terminated or not -- prepares to a null statement, so SQLite's tokenizer
/// answers this rather than a re-implementation of it in JS.
unsafe fn sql_tail_has_statement(
    database: *mut rusqlite::ffi::sqlite3,
    tail: *const std::ffi::c_char,
) -> bool {
    if tail.is_null() {
        return false;
    }
    let mut statement = std::ptr::null_mut();
    let prepare =
        rusqlite::ffi::sqlite3_prepare_v2(database, tail, -1, &mut statement, std::ptr::null_mut());
    if !statement.is_null() {
        rusqlite::ffi::sqlite3_finalize(statement);
        return true;
    }
    // A tail that fails to prepare is not trivia either: it is a statement
    // SQLite refused, and the refusal belongs to the caller's error, not to
    // a silent drop.
    prepare != rusqlite::ffi::SQLITE_OK
}

/// Whether the text stops inside a quote, a comment or a trigger. A statement
/// that only lacks its last semicolon is whole.
unsafe fn sql_is_cut(source: *const std::ffi::c_char) -> bool {
    let mut ended = CStr::from_ptr(source).to_bytes().to_vec();
    // The line break ends a comment that starts with two dashes.
    ended.extend_from_slice(b"\n;\0");
    rusqlite::ffi::sqlite3_complete(ended.as_ptr().cast()) == 0
}

/// The count and rows of an exec-style run over `source`. On success the
/// whole source ran; the caller owns any surrounding transaction.
unsafe fn sql_run_statements(
    scope: &str,
    connection: &Connection,
    source: &CString,
    input: &str,
    keep_rows: bool,
    failure: fn(String) -> SqlFailure,
) -> Result<(u64, Vec<SqlRows>), SqlFailure> {
    check_sql_rename(input).map_err(failure)?;
    let database = connection.handle();
    let started_in_transaction = rusqlite::ffi::sqlite3_get_autocommit(database) == 0;
    let mut budget = console::byte_limit();
    let mut source_ptr = source.as_ptr();
    let mut count = 0_u64;
    let mut results = Vec::new();
    loop {
        let mut statement = std::ptr::null_mut();
        let mut tail = std::ptr::null();
        let prepare =
            rusqlite::ffi::sqlite3_prepare_v2(database, source_ptr, -1, &mut statement, &mut tail);
        if prepare != rusqlite::ffi::SQLITE_OK {
            if !statement.is_null() {
                rusqlite::ffi::sqlite3_finalize(statement);
            }
            // Text that stops inside a quote, a comment or a trigger is refused
            // as incomplete rather than reported as whatever error the cut
            // happened to produce, because the statements before it have
            // already run and the operator needs to know work was dropped, not
            // to parse SQLite's guess. Any other mistake keeps SQLite's words.
            if sql_is_cut(source_ptr) {
                return Err(failure(SQL_INCOMPLETE.to_string()));
            }
            return Err(failure(sql_sqlite_failure(
                scope,
                database,
                started_in_transaction,
                prepare,
            )));
        }
        if statement.is_null() {
            // Nothing but trivia remains. Unlike `sql_ingest`, nothing here
            // re-checks `sqlite3_complete` on what was consumed: exec input
            // is whole, not a stream, so a final statement without its
            // semicolon is a statement, not a fragment (upstream runs
            // `exec("select 1")`).
            return Ok((count, results));
        }
        let offset = tail.offset_from(source.as_ptr()) as usize;
        if input.get(offset..).is_none() {
            rusqlite::ffi::sqlite3_finalize(statement);
            return Err(failure("SQLite returned an invalid SQL tail".to_string()));
        }
        let columns = sql_cursor_columns(statement);
        let keep = if keep_rows && !columns.is_empty() {
            crate::application::limits::current().sql.max_rows
        } else {
            0
        };
        let stepped = sql_step_to_done(
            scope,
            database,
            statement,
            started_in_transaction,
            if keep_rows { None } else { Some(0) },
            &mut budget,
        );
        rusqlite::ffi::sqlite3_finalize(statement);
        let stepped = stepped.map_err(&failure)?;
        if let Some(over) = stepped.over {
            return Err(failure(over));
        }
        count += 1;
        if keep > 0 {
            results.push(SqlRows {
                columns,
                rows: stepped.rows,
            });
        }
        source_ptr = tail;
    }
}

unsafe fn sql_run_prepared(
    scope: &str,
    connection: &Connection,
    sql: &str,
    params: &[serde_json::Value],
    keep: Option<usize>,
    budget: &mut usize,
    started: std::time::Instant,
) -> Result<SqlPreparedResult, SqlFailure> {
    check_sql_rename(sql).map_err(sql_error)?;
    let mut binds = Vec::with_capacity(params.len());
    for value in params {
        binds.push(sql_bind_value(value)?);
    }
    let database = connection.handle();
    let started_in_transaction = rusqlite::ffi::sqlite3_get_autocommit(database) == 0;
    let changes_before = total_changes_for_handle(database);
    // Only a statement outside the cache can change the schema.
    let schema_before = (!eager_sql::eligible(scope, sql)).then(|| sql_schema_version(connection));
    let checkout = eager_sql::Checkout::take(scope, database, sql).map_err(|refusal| {
        sql_error(match refusal {
            eager_sql::Refusal::Text(error) => format!("invalid SQL text: {error}"),
            eager_sql::Refusal::Sqlite(code) => {
                sql_sqlite_failure(scope, database, started_in_transaction, code)
            }
            eager_sql::Refusal::Empty => "No SQL statements detected.".into(),
            eager_sql::Refusal::Batch => {
                "A prepared SQL statement must contain only one statement.".into()
            }
        })
    })?;
    let statement = checkout.statement();
    let expected = rusqlite::ffi::sqlite3_bind_parameter_count(statement) as usize;
    if expected != binds.len() {
        return Err(sql_error(
            "Wrong number of parameter bindings for SQL query.",
        ));
    }
    for (offset, value) in binds.iter().enumerate() {
        if let Err(code) = bind_cursor_value(statement, offset as i32 + 1, value) {
            return Err(sql_error(sql_sqlite_failure(
                scope,
                database,
                started_in_transaction,
                code,
            )));
        }
    }
    let readonly = rusqlite::ffi::sqlite3_stmt_readonly(statement) != 0;
    if READ_ONLY_SQL.with(std::cell::Cell::get)
        && (!readonly || rusqlite::ffi::sqlite3_column_count(statement) == 0)
    {
        return Err(sql_error("read-only SQL requires a query"));
    }
    // A cached program still counts the scans of its earlier runs.
    sql_rows_read(statement, 0);
    let stepped = sql_step_to_done(
        scope,
        database,
        statement,
        started_in_transaction,
        keep,
        budget,
    )
    .map_err(sql_error)?;
    let rows_read = sql_rows_read(statement, stepped.rows_read);
    // Not before the first step: SQLite compiles a cached `SELECT *` again
    // after a schema change.
    let columns = sql_cursor_columns(statement);
    checkout.recycle();
    if let Some(over) = stepped.over {
        return Err(sql_error(over));
    }
    let rows_written = total_changes_for_handle(database).saturating_sub(changes_before);
    let (last_row_id, changes) = if readonly {
        (0, 0)
    } else {
        (connection.last_insert_rowid(), connection.changes())
    };
    let changed_db = !readonly
        && (rows_written > 0
            || schema_before.is_some_and(|before| sql_schema_version(connection) != before));
    Ok(SqlPreparedResult {
        columns,
        rows: stepped.rows,
        meta: SqlMeta {
            duration: started.elapsed().as_secs_f64() * 1000.0,
            rows_read,
            rows_written,
            last_row_id,
            changes,
            changed_db,
            size_after: connection_database_size(connection),
            served_by: "cellule".into(),
            served_by_region: "local".into(),
            served_by_primary: true,
        },
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SqlTransactionOperation {
    Begin,
    Commit,
    Rollback,
}

impl SqlTransactionOperation {
    fn sql(self) -> &'static str {
        match self {
            Self::Begin => "BEGIN IMMEDIATE",
            Self::Commit => "COMMIT",
            Self::Rollback => "ROLLBACK",
        }
    }
}

fn sql_rollback_after_commit_failure(scope: &str, connection: &Connection) -> Result<(), String> {
    #[cfg(cellule_internal_tests)]
    if let Some(result_code) = SQL_ROLLBACK_FAULT.with(std::cell::Cell::take) {
        // SAFETY: the handle belongs to this live connection.
        let database = unsafe { connection.handle() };
        return Err(sql_critical_transaction_failure(
            scope,
            database,
            result_code,
        ));
    }
    as_storage_transaction(|| connection.execute_batch("ROLLBACK")).map_err(|error| {
        if let rusqlite::Error::SqliteFailure(sqlite, _) = &error {
            // SAFETY: the handle belongs to this live connection.
            let database = unsafe { connection.handle() };
            sql_critical_transaction_failure(scope, database, sqlite.extended_code)
        } else {
            error.to_string()
        }
    })
}

fn sql_transaction_control(
    scope: &str,
    connection: &Connection,
    operation: SqlTransactionOperation,
    failure: fn(String) -> SqlFailure,
) -> Result<(), SqlFailure> {
    #[cfg(cellule_internal_tests)]
    let injected = if operation == SqlTransactionOperation::Commit {
        SQL_COMMIT_FAULT.with(std::cell::Cell::take)
    } else {
        None
    };
    #[cfg(not(cellule_internal_tests))]
    let injected: Option<i32> = None;

    let result = if let Some(result_code) = injected {
        Err((result_code, None))
    } else {
        as_storage_transaction(|| {
            connection
                .prepare_cached(operation.sql())?
                .execute([])
                .map(|_| ())
        })
        .map_err(|error| {
            let code = match &error {
                rusqlite::Error::SqliteFailure(sqlite, _) => Some(sqlite.extended_code),
                _ => None,
            };
            (code.unwrap_or(rusqlite::ffi::SQLITE_ERROR), Some(error))
        })
    };

    result.map_err(|(result_code, error)| {
        if operation == SqlTransactionOperation::Commit {
            commits::failed(scope);
        }
        let message = match error {
            Some(error) if operation == SqlTransactionOperation::Begin => error.to_string(),
            Some(error) if !matches!(error, rusqlite::Error::SqliteFailure(_, _)) => {
                error.to_string()
            }
            _ => {
                // SAFETY: the handle belongs to this live connection. A failed
                // COMMIT or ROLLBACK can leave transaction state uncertain.
                let database = unsafe { connection.handle() };
                sql_critical_transaction_failure(scope, database, result_code)
            }
        };

        if operation == SqlTransactionOperation::Commit && !connection.is_autocommit() {
            if let Err(rollback) = sql_rollback_after_commit_failure(scope, connection) {
                poison_transaction(
                    scope,
                    format!("failed to roll back after COMMIT failure: {rollback}"),
                );
            }
        }

        failure(message)
    })
}

fn sql_critical_transaction_failure(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    result_code: i32,
) -> String {
    let error = sqlite_operation_failure(
        scope,
        database,
        true,
        result_code,
        "control SQL transaction",
    )
    .to_string();
    let primary = result_code & 0xff;
    if matches!(
        primary,
        rusqlite::ffi::SQLITE_FULL
            | rusqlite::ffi::SQLITE_IOERR
            | rusqlite::ffi::SQLITE_NOMEM
            | rusqlite::ffi::SQLITE_INTERRUPT
    ) {
        // A SQL call owns its transaction bracket and cannot hand an open or
        // ambiguous one back to application code. Fail closed even when
        // SQLite did not re-enable autocommit after the control failure.
        sql_critical_errors(|errors| {
            errors
                .borrow_mut()
                .entry(scope.to_string())
                .or_insert_with(|| error.clone());
        });
    }
    error
}

#[cfg(cellule_internal_tests)]
thread_local! {
    static SQL_COMMIT_FAULT: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
    static SQL_ROLLBACK_FAULT: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
}

#[cfg(cellule_internal_tests)]
pub fn set_sql_commit_fault_for_test(result_code: i32) {
    SQL_COMMIT_FAULT.with(|fault| fault.set(Some(result_code)));
}

#[cfg(cellule_internal_tests)]
pub fn set_sql_rollback_fault_for_test(result_code: i32) {
    SQL_ROLLBACK_FAULT.with(|fault| fault.set(Some(result_code)));
}

/// Run one SQL request against a cell's SQLite: the binding's single seam
/// into the engine. Everything a statement's `meta` needs is read here,
/// inside the same execution, on the same connection.
pub fn sql_run(scope: &str, request: &SqlRequest) -> Result<SqlResponse, SqlFailure> {
    sql_run_request(scope, request, false)
}

/// The caller owns a savepoint inside a Raft command. Never commit or roll
/// back that command's outer transaction from the database service adapter.
pub(crate) fn sql_run_in_transaction(
    scope: &str,
    request: &SqlRequest,
) -> Result<SqlResponse, SqlFailure> {
    sql_run_request(scope, request, true)
}

fn sql_run_request(
    scope: &str,
    request: &SqlRequest,
    existing_transaction: bool,
) -> Result<SqlResponse, SqlFailure> {
    require_sql_healthy(scope).map_err(sql_error)?;
    if existing_transaction
        && !with(scope, |connection| !connection.is_autocommit()).unwrap_or(false)
    {
        return Err(sql_error("SQL request requires its owned transaction"));
    }
    let started = std::time::Instant::now();
    match request {
        SqlRequest::ReadOnly { sql, params, first } => with(scope, |connection| {
            as_read_only_sql(|| {
                let mut budget = crate::application::limits::current()
                    .sql
                    .max_result_bytes
                    .min(immutable::result_limit().unwrap_or(usize::MAX));
                // SAFETY: this live connection outlives the helper, which
                // releases its statement on every path. The read authorizer
                // remains installed for preparation, tail checks and stepping.
                let result = unsafe {
                    sql_run_prepared(
                        scope,
                        connection,
                        sql,
                        params,
                        first.then_some(1),
                        &mut budget,
                        started,
                    )
                }?;
                Ok(SqlResponse::ReadOnly(cellule_native::sql::SqlReadResult {
                    columns: result.columns,
                    rows: result.rows,
                    meta: cellule_native::sql::ReadMeta {
                        duration: result.meta.duration,
                        rows_read: result.meta.rows_read,
                        size_after: result.meta.size_after,
                    },
                }))
            })
        })
        .unwrap_or_else(|| Err(sql_error(format!("no db for {scope}")))),
        SqlRequest::Prepared { sql, params, first } => {
            let keep = first.then_some(1);
            with(scope, |connection| {
                as_user_sql(|| {
                    let mut budget = crate::application::limits::current().sql.max_result_bytes;
                    // SAFETY: the connection lives in DBS until close(), and
                    // the helper releases its statement on every path.
                    unsafe {
                        sql_run_prepared(scope, connection, sql, params, keep, &mut budget, started)
                    }
                    .map(SqlResponse::Prepared)
                })
            })
            .unwrap_or_else(|| Err(sql_error(format!("no db for {scope}"))))
        }
        SqlRequest::Batch { statements } => with(scope, |connection| {
            sql_request_transaction(scope, connection, existing_transaction, sql_error, || {
                as_user_sql(|| {
                    let mut results = Vec::with_capacity(statements.len());
                    let mut budget = crate::application::limits::current().sql.max_result_bytes;
                    for statement in statements {
                        let statement_started = std::time::Instant::now();
                        // SAFETY: as for the prepared mode above. Every statement
                        // uses this connection inside the same transaction.
                        results.push(unsafe {
                            sql_run_prepared(
                                scope,
                                connection,
                                &statement.sql,
                                &statement.params,
                                None,
                                &mut budget,
                                statement_started,
                            )
                        }?);
                    }
                    Ok(SqlResponse::Batch(results))
                })
            })
        })
        .unwrap_or_else(|| Err(sql_error(format!("no db for {scope}")))),
        SqlRequest::Exec { sql, rows } => {
            let source = CString::new(sql.as_str())
                .map_err(|error| sql_exec_error(format!("invalid SQL text: {error}")))?;
            with(scope, |connection| {
                // One transaction per exec, as upstream SQL runs it (verified
                // against workerd's SQL under miniflare: a failing line rolls
                // the whole call back). Without the bracket the statements
                // before a failure land, so "the exec failed" and "half the
                // exec happened" were both true at once — the worst reading
                // for an operator importing a dump.
                sql_request_transaction(
                    scope,
                    connection,
                    existing_transaction,
                    sql_exec_error,
                    || {
                        let (count, results) = as_user_sql(|| {
                            // SAFETY: the connection is live and every prepared
                            // statement is finalized on success and failure.
                            unsafe {
                                sql_run_statements(
                                    scope,
                                    connection,
                                    &source,
                                    sql,
                                    *rows,
                                    sql_exec_error,
                                )
                            }
                        })?;
                        Ok(SqlResponse::Exec {
                            count,
                            duration: started.elapsed().as_secs_f64() * 1000.0,
                            results,
                        })
                    },
                )
            })
            .unwrap_or_else(|| Err(sql_exec_error(format!("no db for {scope}"))))
        }
        SqlRequest::Migrations { table } => {
            if !cellule_native::sql::valid_migrations_table(table) {
                return Err(sql_error("migrations_table must be __sys_sql_migrations or start with __sys_sql_migrations_"));
            }
            with_application_storage_write(scope, |connection| {
                as_storage_transaction(|| {
                    as_framework_sql(|| {
                        let transaction = if existing_transaction {
                            None
                        } else {
                            anyhow::ensure!(
                                connection.is_autocommit(),
                                "migration history cannot start inside an open transaction"
                            );
                            Some(rusqlite::Transaction::new_unchecked(
                                connection,
                                rusqlite::TransactionBehavior::Immediate,
                            )?)
                        };
                        init_sql_migrations(connection, table)?;
                        let names = {
                            let mut statement = connection
                                .prepare(&format!("SELECT name FROM \"{table}\" ORDER BY id"))?;
                            let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
                            let mut names = Vec::new();
                            let mut bytes = 2usize;
                            for row in rows {
                                let name = row?;
                                bytes = bytes.saturating_add(serde_json::to_vec(&name)?.len() + 1);
                                anyhow::ensure!(
                                    names.len()
                                        < crate::application::limits::current().sql.max_rows
                                        && bytes
                                            <= crate::application::limits::current()
                                                .sql
                                                .max_result_bytes,
                                    "migration history exceeds SQL result limits"
                                );
                                names.push(name);
                            }
                            names
                        };
                        if let Some(transaction) = transaction {
                            transaction.commit()?;
                        }
                        Ok(SqlResponse::Migrations { names })
                    })
                })
            })
            .map_err(|error| sql_error(error.to_string()))
        }
        SqlRequest::Migrate { name, sql, table } => {
            if !cellule_native::sql::valid_migrations_table(table) {
                return Err(sql_error("migrations_table must be __sys_sql_migrations or start with __sys_sql_migrations_"));
            }
            let source = CString::new(sql.as_str())
                .map_err(|error| sql_error(format!("invalid SQL text: {error}")))?;
            with(scope, |connection| {
                // The transaction is what makes the durability claim true:
                // a migration that fails part-way rolls back whole, and the
                // operator fixes the file and re-runs. Without it the
                // statements that DID land are exactly the ones a re-run
                // trips over. BEGIN/COMMIT run outside `as_user_sql` -- they
                // are the engine's own bracket, not application SQL.
                sql_request_transaction(scope, connection, existing_transaction, sql_error, || {
                    as_framework_sql(|| init_sql_migrations(connection, table))
                        .map_err(|error| sql_error(error.to_string()))?;
                    // Only the file's SQL runs with application restrictions.
                    // SAFETY: this live connection owns every finalized statement.
                    let (count, _) = as_user_sql(|| unsafe {
                        sql_run_statements(scope, connection, &source, sql, false, sql_error)
                    })?;
                    as_framework_sql(|| {
                        connection.execute(
                            &format!("INSERT INTO \"{table}\" (name) VALUES (?)"),
                            [name],
                        )
                    })
                    .map_err(|error| sql_error(error.to_string()))?;
                    Ok(SqlResponse::Migrate {
                        count,
                        duration: started.elapsed().as_secs_f64() * 1000.0,
                    })
                })
            })
            .unwrap_or_else(|| Err(sql_error(format!("no db for {scope}"))))
        }
    }
}

fn sql_request_transaction<T>(
    scope: &str,
    connection: &Connection,
    existing_transaction: bool,
    failure: fn(String) -> SqlFailure,
    request: impl FnOnce() -> Result<T, SqlFailure>,
) -> Result<T, SqlFailure> {
    if existing_transaction {
        return request();
    }
    if !connection.is_autocommit() {
        return Err(failure(
            "SQL request cannot start inside an open transaction".into(),
        ));
    }
    sql_transaction_control(scope, connection, SqlTransactionOperation::Begin, failure)?;
    match request() {
        Ok(result) => {
            sql_transaction_control(scope, connection, SqlTransactionOperation::Commit, failure)?;
            Ok(result)
        }
        Err(error) => {
            if !connection.is_autocommit() {
                let _ = sql_transaction_control(
                    scope,
                    connection,
                    SqlTransactionOperation::Rollback,
                    failure,
                );
            }
            Err(error)
        }
    }
}

fn init_sql_migrations(connection: &Connection, table: &str) -> rusqlite::Result<()> {
    connection.execute(
        &format!("CREATE TABLE IF NOT EXISTS \"{table}\" (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE, applied_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP)"),
        [],
    )?;
    Ok(())
}

fn connection_database_size(connection: &Connection) -> u64 {
    connection_page_usage(connection)
        .map(|(_, used)| used)
        .unwrap_or(0)
}

/// The JSON request adapter: `{ok: ...}` or
/// `{error: {family, message}}`.
pub fn sql_run_json(scope: &str, request: &str) -> String {
    let response = match serde_json::from_str::<SqlRequest>(request) {
        Ok(request) => sql_run(scope, &request),
        Err(error) => Err(sql_error(format!("invalid SQL request: {error}"))),
    };
    match response {
        Ok(response) => serde_json::json!({ "ok": response }).to_string(),
        Err(failure) => serde_json::json!({
            "error": { "family": failure.family, "message": failure.message },
        })
        .to_string(),
    }
}

/// `Ok(Some(at_ms))` when an outermost commit published a dirty committed
/// alarm: the caller performs the arm-time wake-entry gate before acking the
/// transaction. Rollbacks restore previously committed (already covered)
/// state and never gate.
pub fn transaction_control(
    scope: &str,
    action: &str,
    nested: bool,
    savepoint: &str,
) -> Result<Option<i64>, String> {
    if let Some(error) = sql_critical_error(scope) {
        let result = match action {
            "rollback" => Ok(None),
            "rollback_explicit" => Err(error),
            "commit" => {
                Err("Cannot commit transaction due to an earlier SQL critical error".to_string())
            }
            _ => Err(error),
        };
        if result.is_ok() && !nested && action == "rollback" {
            publish_alarm_if_transaction_dirty(scope);
        }
        return result;
    }
    if nested
        && savepoint
            .strip_prefix("cells_tx_")
            .is_none_or(|suffix| suffix.parse::<u64>().is_err())
    {
        return Err("invalid storage transaction savepoint".to_string());
    }
    let result = with(scope, |connection| {
        as_storage_transaction(|| {
            let query = match (action, nested) {
                ("start", false) => "BEGIN IMMEDIATE".to_string(),
                ("start", true) => format!("SAVEPOINT {savepoint}"),
                ("commit", false) => "COMMIT".to_string(),
                ("commit", true) => format!("RELEASE {savepoint}"),
                ("rollback", false) => "ROLLBACK".to_string(),
                ("rollback_explicit", false) => "ROLLBACK".to_string(),
                ("rollback", true) => {
                    format!("ROLLBACK TO {savepoint}; RELEASE {savepoint}")
                }
                ("rollback_explicit", true) => {
                    format!("ROLLBACK TO {savepoint}; RELEASE {savepoint}")
                }
                _ => return Err("invalid storage transaction action".to_string()),
            };
            // Nested rollback contains ROLLBACK TO and RELEASE. Root control
            // statements have fixed text and share the connection's cache.
            let executed = if nested {
                connection.execute_batch(&query)
            } else {
                connection
                    .prepare_cached(&query)
                    .and_then(|mut statement| statement.execute([]))
                    .map(|_| ())
            };
            executed.map_err(|error| {
                // A critical failure while committing or rolling back can make
                // SQLite destroy the whole transaction; classify it so the
                // actor poisons exactly like a mid-statement critical error.
                if action != "start" {
                    if let rusqlite::Error::SqliteFailure(failure, _) = &error {
                        // SAFETY: the handle belongs to this live connection.
                        let database = unsafe { connection.handle() };
                        return sqlite_operation_failure(
                            scope,
                            database,
                            true,
                            failure.extended_code,
                            "control storage transaction",
                        )
                        .to_string();
                    }
                }
                error.to_string()
            })
        })
    })
    .unwrap_or_else(|| Err(format!("no db for {scope}")));
    if result.is_err() && action == "commit" {
        commits::failed(scope);
    }
    let result = result.map(|()| None);
    if result.is_ok() && !nested && matches!(action, "commit" | "rollback" | "rollback_explicit") {
        let published = publish_alarm_if_transaction_dirty(scope);
        if action == "commit" {
            return Ok(published);
        }
    }
    result
}

#[cfg(cellule_internal_tests)]
pub fn set_query_only_for_test(scope: &str, enabled: bool) -> anyhow::Result<()> {
    with(scope, |connection| {
        without_sql_authorizer(connection, || {
            connection
                .pragma_update(None, "query_only", enabled)
                .map_err(Into::into)
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

#[cfg(cellule_internal_tests)]
pub fn set_max_page_count_for_test(scope: &str, pages: u32) -> anyhow::Result<()> {
    with(scope, |connection| {
        without_sql_authorizer(connection, || {
            connection
                .pragma_update(None, "max_page_count", pages)
                .map_err(Into::into)
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

#[cfg(cellule_internal_tests)]
pub fn set_write_fault_for_test(enabled: bool) {
    crate::fault::set_write_fault(enabled);
}

/// Shrink the page cache so a large write spills to disk mid-statement.
#[cfg(cellule_internal_tests)]
pub fn set_cache_size_for_test(scope: &str, pages: i32) -> anyhow::Result<()> {
    with(scope, |connection| {
        without_sql_authorizer(connection, || {
            connection
                .pragma_update(None, "cache_size", pages)
                .map_err(Into::into)
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

/// Interrupt the next statement on `scope` through SQLite's real interrupt
/// machinery: a progress handler that aborts on its first callback.
#[cfg(cellule_internal_tests)]
pub fn set_interrupt_fault_for_test(scope: &str, enabled: bool) -> anyhow::Result<()> {
    unsafe extern "C" fn interrupt(_: *mut std::ffi::c_void) -> std::ffi::c_int {
        1
    }
    with(scope, |connection| {
        // SAFETY: the handle belongs to this live connection.
        unsafe {
            let database = connection.handle();
            if enabled {
                rusqlite::ffi::sqlite3_progress_handler(
                    database,
                    1,
                    Some(interrupt),
                    std::ptr::null_mut(),
                );
            } else {
                rusqlite::ffi::sqlite3_progress_handler(database, 0, None, std::ptr::null_mut());
            }
        }
        Ok(())
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

/// Register `cells_nomem_for_test()`, a scalar that reports allocation failure
/// through SQLite's own OOM path (`sqlite3_result_error_nomem`).
#[cfg(cellule_internal_tests)]
pub fn register_nomem_function_for_test(scope: &str) -> anyhow::Result<()> {
    unsafe extern "C" fn nomem(
        context: *mut rusqlite::ffi::sqlite3_context,
        _argc: std::ffi::c_int,
        _argv: *mut *mut rusqlite::ffi::sqlite3_value,
    ) {
        rusqlite::ffi::sqlite3_result_error_nomem(context);
    }
    with(scope, |connection| {
        // SAFETY: the handle belongs to this live connection; the function is
        // stateless.
        let rc = unsafe {
            rusqlite::ffi::sqlite3_create_function_v2(
                connection.handle(),
                c"cells_nomem_for_test".as_ptr(),
                0,
                rusqlite::ffi::SQLITE_UTF8,
                std::ptr::null_mut(),
                Some(nomem),
                None,
                None,
                None,
            )
        };
        anyhow::ensure!(
            rc == rusqlite::ffi::SQLITE_OK,
            "create nomem function: {rc}",
        );
        Ok(())
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

#[cfg(cellule_internal_tests)]
pub fn get(scope: &str, key: &str) -> Option<String> {
    with(scope, |c| {
        c.prepare_cached(KV_GET_SQL)
            .ok()?
            .query_row([scope, key], |r| r.get::<_, String>(0))
            .ok()
    })?
}

fn read_cell_kv<T: Default>(
    scope: &str,
    read: impl FnOnce(&Connection) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    if scope == RAFT_STORAGE_SCOPE && !immutable::has_kv()? {
        return Ok(T::default());
    }
    with(scope, |connection| as_framework_sql(|| read(connection)))
        .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

pub fn get_stored(scope: &str, key: &str) -> anyhow::Result<Option<StoredValue>> {
    read_cell_kv(scope, |c| {
        c.prepare_cached(KV_GET_SQL)?
            .query_row([scope, key], |row| Ok(stored_value(row.get_ref(0)?)))
            .optional()
            .map_err(Into::into)
    })
}

/// Read JSON without retaining an owned copy of the persisted text.
/// Parsing is synchronous under the original cell turn; no row borrow escapes.
pub(crate) fn get_json_value(scope: &str, key: &str) -> anyhow::Result<Option<serde_json::Value>> {
    read_cell_kv(scope, |connection| {
        connection
            .prepare_cached(KV_GET_SQL)?
            .query_row([scope, key], |row| Ok(stored_json(row.get_ref(0)?)))
            .optional()?
            .transpose()
    })
}

#[cfg(cellule_internal_tests)]
pub fn key_names_for_test(scope: &str) -> anyhow::Result<Vec<String>> {
    with(scope, |connection| {
        let mut statement =
            connection.prepare("SELECT k FROM __sys_cell_kv WHERE scope=?1 ORDER BY k")?;
        let rows = statement.query_map([scope], |row| row.get(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

/// Fetch multiple keys in storage order, omitting absent keys. Duplicate input
/// keys are coalesced, matching Durable Object storage's map-like result.
#[cfg(cellule_internal_tests)]
pub fn get_many(scope: &str, keys: &[String]) -> anyhow::Result<Vec<(String, String)>> {
    get_many_stored(scope, keys)?
        .into_iter()
        .map(|(key, value)| match value {
            StoredValue::Json(value) => Ok((key, value)),
            StoredValue::Structured(_) => Err(anyhow::anyhow!(
                "structured-clone value cannot be read as JSON",
            )),
        })
        .collect()
}

pub fn get_many_stored(scope: &str, keys: &[String]) -> anyhow::Result<Vec<(String, StoredValue)>> {
    let mut keys = keys.to_vec();
    keys.sort();
    keys.dedup();
    read_cell_kv(scope, |c| {
        let mut statement = c.prepare_cached(KV_GET_SQL)?;
        let mut values = Vec::new();
        for key in keys {
            if let Some(value) = statement
                .query_row(rusqlite::params![scope, key], |row| {
                    Ok(stored_value(row.get_ref(0)?))
                })
                .optional()?
            {
                values.push((key, value));
            }
        }
        Ok(values)
    })
}

#[cfg(cellule_internal_tests)]
pub fn put(scope: &str, key: &str, val: &str) {
    with(scope, |c| {
        c.prepare_cached(KV_PUT_SQL)
            .and_then(|mut statement| statement.execute([scope, key, val]))
    });
}

/// Run an application-visible storage write and preserve a critical SQLite
/// failure before another API can reuse the connection. SQLite can end an
/// explicit transaction when a write returns FULL, IOERR, NOMEM, or
/// INTERRUPT. The caller can catch that statement error, so every write entry
/// point must reject a later mutation after the transaction has disappeared.
fn with_application_storage_write<T>(
    scope: &str,
    write: impl FnOnce(&mut Connection) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    if scope == RAFT_FACET_STORAGE_SCOPE {
        raft_facet_turn::writable()?;
    }
    require_sql_healthy(scope).map_err(anyhow::Error::msg)?;
    with_mut(scope, |connection| {
        let started_in_transaction = !connection.is_autocommit();
        write(connection).inspect_err(|error| {
            let result_code = error.chain().find_map(|cause| {
                let rusqlite::Error::SqliteFailure(failure, _) =
                    cause.downcast_ref::<rusqlite::Error>()?
                else {
                    return None;
                };
                Some(failure.extended_code)
            });
            if let Some(result_code) = result_code {
                // SAFETY: the handle belongs to this live connection.
                let database = unsafe { connection.handle() };
                record_sqlite_operation_failure(
                    scope,
                    database,
                    started_in_transaction,
                    result_code,
                    &error.to_string(),
                );
            }
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

/// Built-in cells use a separate statement path. Its prepared statements never
/// enter the application cursor cache, so a later application query cannot
/// reuse an authorized system statement.
pub(crate) fn system_sql(
    scope: &str,
    query: &str,
    bindings: &[cellule_native::sql::Value],
) -> anyhow::Result<Vec<crate::application::storage::SqlRow>> {
    with_application_storage_write(scope, |connection| {
        system_sql_rows(connection, query, bindings, false)
    })
}

/// Read trusted framework state without acquiring command write authority.
/// Immutable queries retain their authorizer; command reads additionally check
/// the prepared statement before stepping it. Neither path admits mutations.
pub(crate) fn system_sql_read(
    scope: &str,
    query: &str,
    bindings: &[cellule_native::sql::Value],
) -> anyhow::Result<Vec<crate::application::storage::SqlRow>> {
    require_sql_healthy(scope).map_err(anyhow::Error::msg)?;
    with(scope, |connection| {
        system_sql_rows(connection, query, bindings, true)
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

fn system_sql_rows(
    connection: &Connection,
    query: &str,
    bindings: &[cellule_native::sql::Value],
    read_only: bool,
) -> anyhow::Result<Vec<crate::application::storage::SqlRow>> {
    use cellule_native::sql::Value;
    use rusqlite::types::{Value as SqliteValue, ValueRef};
    as_framework_sql(|| {
        let bindings = bindings.iter().map(|value| match value {
            Value::Null => SqliteValue::Null,
            Value::Integer(value) => SqliteValue::Integer(*value),
            Value::Real(value) => SqliteValue::Real(*value),
            Value::Text(value) => SqliteValue::Text(value.clone()),
            Value::Blob(value) => SqliteValue::Blob(value.clone()),
        });
        let mut statement = connection.prepare_cached(query)?;
        anyhow::ensure!(
            !read_only || statement.readonly() && statement.column_count() > 0,
            "framework read requires a read-only query"
        );
        let columns: Vec<String> = statement
            .column_names()
            .iter()
            .map(|name| name.to_string())
            .collect();
        let mut rows = statement.query(rusqlite::params_from_iter(bindings))?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            let mut values = crate::application::storage::SqlRow::new();
            for (index, column) in columns.iter().enumerate() {
                let value = match row.get_ref(index)? {
                    ValueRef::Null => Value::Null,
                    ValueRef::Integer(value) => Value::Integer(value),
                    ValueRef::Real(value) => Value::Real(value),
                    ValueRef::Text(value) => {
                        Value::Text(String::from_utf8_lossy(value).into_owned())
                    }
                    ValueRef::Blob(value) => Value::Blob(value.to_vec()),
                };
                values.insert(column.clone(), value);
            }
            result.push(values);
        }
        Ok(result)
    })
}

pub(crate) fn system_sql_schema(scope: &str, ddl: &str) -> anyhow::Result<()> {
    if scope == RAFT_STORAGE_SCOPE {
        return with_application_storage_write(scope, |connection| {
            as_framework_sql(|| connection.execute_batch(ddl).map_err(Into::into))
        });
    }
    with_application_storage_write(scope, |connection| {
        without_sql_authorizer(connection, || {
            let transaction = rusqlite::Transaction::new_unchecked(
                connection,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            transaction.execute_batch(ddl)?;
            transaction.commit()?;
            Ok(())
        })
    })
}

/// Fixed framework work metadata under the currently installed private command.
pub(crate) fn raft_native_work<T>(
    callback: impl FnOnce(&Connection) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    with_application_storage_write(RAFT_STORAGE_SCOPE, |connection| {
        as_framework_sql(|| callback(connection))
    })
}

pub fn put_serialized(scope: &str, key: &str, value: &[u8]) -> anyhow::Result<()> {
    with_application_storage_write(scope, |c| {
        c.prepare_cached(KV_PUT_SQL)?
            .execute(rusqlite::params![scope, key, value])
            .map(|_| ())
            .map_err(Into::into)
    })
}

/// Store JSON using the existing TEXT representation. Keep BLOB values intact
/// for structured-clone decoding and apply the same write-failure tracking.
pub fn put_json(scope: &str, key: &str, value: &serde_json::Value) -> anyhow::Result<()> {
    with_application_storage_write(scope, |connection| {
        connection
            .prepare_cached(KV_PUT_SQL)?
            .execute(rusqlite::params![scope, key, value.to_string()])
            .map(|_| ())
            .map_err(Into::into)
    })
}

/// Atomically apply a multi-key put.
pub fn put_many_json(scope: &str, entries: &[(String, serde_json::Value)]) -> anyhow::Result<()> {
    if entries.is_empty() {
        return with(scope, |_| ()).context("no open cell for JSON put");
    }
    with_application_storage_write(scope, |connection| {
        with_storage_batch(connection, |connection| {
            let mut statement = connection.prepare_cached(KV_PUT_SQL)?;
            for (key, value) in entries {
                statement.execute(rusqlite::params![scope, key, value.to_string()])?;
            }
            Ok(())
        })
    })
}

/// Atomically apply a multi-key JSON TEXT put.
#[cfg(cellule_internal_tests)]
pub fn put_many(scope: &str, entries: &[(String, String)]) -> anyhow::Result<()> {
    if entries.is_empty() {
        return with(scope, |_| ()).ok_or_else(|| anyhow::anyhow!("no db for {scope}"));
    }
    with_mut(scope, |connection| {
        with_storage_batch(connection, |connection| {
            let mut statement = connection.prepare_cached(KV_PUT_SQL)?;
            for (key, value) in entries {
                statement.execute(rusqlite::params![scope, key, value])?;
            }
            Ok(())
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

pub fn put_many_serialized(scope: &str, entries: &[(String, Vec<u8>)]) -> anyhow::Result<()> {
    if entries.is_empty() {
        return with(scope, |_| ()).ok_or_else(|| anyhow::anyhow!("no db for {scope}"));
    }
    with_application_storage_write(scope, |connection| {
        with_storage_batch(connection, |connection| {
            let mut statement = connection.prepare_cached(KV_PUT_SQL)?;
            for (key, value) in entries {
                statement.execute(rusqlite::params![scope, key, value])?;
            }
            Ok(())
        })
    })
}

pub fn delete(scope: &str, key: &str) -> anyhow::Result<bool> {
    with_application_storage_write(scope, |c| {
        c.prepare_cached(KV_DELETE_SQL)?
            .execute([scope, key])
            .map(|n| n > 0)
            .map_err(Into::into)
    })
}

/// Atomically delete multiple keys and return the number that existed.
pub fn delete_many(scope: &str, keys: &[String]) -> anyhow::Result<usize> {
    if keys.is_empty() {
        return with(scope, |_| 0).ok_or_else(|| anyhow::anyhow!("no db for {scope}"));
    }
    with_application_storage_write(scope, |connection| {
        with_storage_batch(connection, |connection| {
            let mut statement = connection.prepare_cached(KV_DELETE_SQL)?;
            let mut deleted = 0;
            for key in keys {
                deleted += statement.execute(rusqlite::params![scope, key])?;
            }
            Ok(deleted)
        })
    })
}

/// List a half-open key range in bytewise SQLite text order.
#[cfg(cellule_internal_tests)]
pub fn list(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> anyhow::Result<Vec<(String, String)>> {
    list_with_options(scope, begin, end, None, None, limit, reverse)
}

/// List storage using the full Durable Object key-filter surface. Predicates
/// stay in SQLite so large objects are not materialized and filtered in the application.
#[cfg(cellule_internal_tests)]
pub fn list_with_options(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    start_after: Option<&str>,
    prefix: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> anyhow::Result<Vec<(String, String)>> {
    list_stored_with_options(scope, begin, end, start_after, prefix, limit, reverse)?
        .into_iter()
        .map(|(key, value)| match value {
            StoredValue::Json(value) => Ok((key, value)),
            StoredValue::Structured(_) => Err(anyhow::anyhow!(
                "structured-clone value cannot be read as JSON",
            )),
        })
        .collect()
}

pub fn list_stored_with_options(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    start_after: Option<&str>,
    prefix: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> anyhow::Result<Vec<(String, StoredValue)>> {
    read_cell_kv(scope, |c| {
        let (query, parameters) =
            list_query(scope, begin, end, start_after, prefix, limit, reverse);
        let mut statement = c.prepare_cached(&query)?;
        let rows = statement.query_map(rusqlite::params_from_iter(parameters), |row| {
            Ok((row.get(0)?, stored_value(row.get_ref(1)?)))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    })
}

fn list_query(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    start_after: Option<&str>,
    prefix: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> (String, Vec<rusqlite::types::Value>) {
    use rusqlite::types::Value;

    let order = if reverse { "DESC" } else { "ASC" };
    let mut query = String::from("SELECT k,v FROM __sys_cell_kv WHERE scope=?");
    let mut parameters = vec![Value::Text(scope.to_string())];
    if let Some(begin) = begin {
        query.push_str(" AND k>=?");
        parameters.push(Value::Text(begin.to_string()));
    }
    if let Some(start_after) = start_after {
        query.push_str(" AND k>?");
        parameters.push(Value::Text(start_after.to_string()));
    }
    if let Some(end) = end {
        query.push_str(" AND k<?");
        parameters.push(Value::Text(end.to_string()));
    }
    if let Some(prefix) = prefix {
        query.push_str(" AND k>=?");
        parameters.push(Value::Text(prefix.to_string()));
        if let Some(upper_bound) = prefix_upper_bound(prefix) {
            query.push_str(" AND k<?");
            parameters.push(Value::Text(upper_bound));
        }
    }
    query.push_str(&format!(" ORDER BY k {order} LIMIT +?"));
    parameters.push(Value::Integer(
        limit.unwrap_or(usize::MAX).min(i64::MAX as usize) as i64,
    ));
    (query, parameters)
}

fn sqlite_failure(database: *mut rusqlite::ffi::sqlite3, operation: &str) -> anyhow::Error {
    // SAFETY: database is the live handle owned by the scope's Connection.
    let detail = unsafe {
        CStr::from_ptr(rusqlite::ffi::sqlite3_errmsg(database))
            .to_string_lossy()
            .into_owned()
    };
    anyhow::anyhow!("{operation}: {detail}")
}

pub fn sql_critical_error(scope: &str) -> Option<String> {
    if matches!(scope, RAFT_STORAGE_SCOPE | RAFT_FACET_STORAGE_SCOPE) {
        return command::failure();
    }
    sql_critical_errors(|errors| errors.borrow().get(scope).cloned())
}

fn require_sql_healthy(scope: &str) -> Result<(), String> {
    match sql_critical_error(scope) {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn record_sqlite_operation_failure(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    started_in_transaction: bool,
    result_code: i32,
    error: &str,
) {
    // The classification is sans-IO (`cellule_logic::sqlite`); only the autocommit
    // read is FFI. Pin the reified codes against rusqlite's at COMPILE time, so
    // a drift is a build error, not a debug-only surprise.
    const _: () = assert!(
        cellule_logic::sqlite::SQLITE_FULL == rusqlite::ffi::SQLITE_FULL
            && cellule_logic::sqlite::SQLITE_IOERR == rusqlite::ffi::SQLITE_IOERR
            && cellule_logic::sqlite::SQLITE_NOMEM == rusqlite::ffi::SQLITE_NOMEM
            && cellule_logic::sqlite::SQLITE_INTERRUPT == rusqlite::ffi::SQLITE_INTERRUPT,
    );
    let now_autocommit = unsafe { rusqlite::ffi::sqlite3_get_autocommit(database) != 0 };
    if cellule_logic::sqlite::poisons_actor(result_code, started_in_transaction, now_autocommit) {
        poison_transaction(scope, error.to_string());
    }
}

fn sqlite_operation_failure(
    scope: &str,
    database: *mut rusqlite::ffi::sqlite3,
    started_in_transaction: bool,
    result_code: i32,
    operation: &str,
) -> anyhow::Error {
    let error = sqlite_failure(database, operation);
    record_sqlite_operation_failure(
        scope,
        database,
        started_in_transaction,
        result_code,
        &error.to_string(),
    );
    error
}

/// On failure this returns the raw result code and formats nothing, because
/// its callers disagree on message shape: the KV cursor paths prefix the
/// internal step, and SQL must not — applications match on SQLite's text, and
/// a SQL bind that surfaced "bind sync KV cursor: ..." pointed the reader at
/// a KV cursor no SQL request ever touches.
unsafe fn bind_cursor_value<'a>(
    statement: *mut rusqlite::ffi::sqlite3_stmt,
    index: i32,
    value: impl Into<rusqlite::types::ValueRef<'a>>,
) -> Result<(), i32> {
    use rusqlite::types::ValueRef as Value;
    let result = match value.into() {
        Value::Null => rusqlite::ffi::sqlite3_bind_null(statement, index),
        Value::Integer(value) => rusqlite::ffi::sqlite3_bind_int64(statement, index, value),
        Value::Real(value) => rusqlite::ffi::sqlite3_bind_double(statement, index, value),
        Value::Text(value) => rusqlite::ffi::sqlite3_bind_text(
            statement,
            index,
            value.as_ptr().cast(),
            value.len().min(i32::MAX as usize) as i32,
            rusqlite::ffi::SQLITE_TRANSIENT(),
        ),
        Value::Blob(value) => rusqlite::ffi::sqlite3_bind_blob(
            statement,
            index,
            value.as_ptr().cast(),
            value.len().min(i32::MAX as usize) as i32,
            rusqlite::ffi::SQLITE_TRANSIENT(),
        ),
    };
    if result == rusqlite::ffi::SQLITE_OK {
        Ok(())
    } else {
        Err(result)
    }
}

fn close_sync_list_cursors(scope: &str) {
    sync_list_cursors(|cursors| {
        cursors
            .borrow_mut()
            .retain(|_, cursor| cursor.scope != scope);
    });
}

fn close_sql_cursors(scope: &str) {
    sql_cursors(|cursors| {
        cursors
            .borrow_mut()
            .retain(|_, cursor| cursor.scope != scope);
    });
}

pub fn sync_list_start(
    scope: &str,
    begin: Option<&str>,
    end: Option<&str>,
    start_after: Option<&str>,
    prefix: Option<&str>,
    limit: Option<usize>,
    reverse: bool,
) -> anyhow::Result<u64> {
    close_sync_list_cursors(scope);
    with(scope, |_| ()).ok_or_else(|| anyhow::anyhow!("no db for {scope}"))?;
    let cursor = SyncListCursor {
        scope: scope.into(),
        range: KvCursorRange::new(begin, end, start_after, prefix, limit, reverse),
    };
    let id = NEXT_SYNC_LIST_CURSOR.fetch_add(1, Ordering::Relaxed);
    sync_list_cursors(|cursors| cursors.borrow_mut().insert(id, cursor));
    Ok(id)
}

pub fn sync_list_next(cursor_id: u64) -> anyhow::Result<Option<(String, StoredValue)>> {
    sync_list_cursors(|cursors| {
        let mut cursors = cursors.borrow_mut();
        let cursor = cursors
            .get_mut(&cursor_id)
            .ok_or_else(|| anyhow::anyhow!("sync KV cursor was invalidated"))?;
        let result = cursor.range.next(&cursor.scope);
        if !matches!(result, Ok(Some(_))) {
            cursors.remove(&cursor_id);
        }
        result
    })
}

pub(crate) fn sync_list_close(cursor_id: u64) {
    sync_list_cursors(|cursors| {
        cursors.borrow_mut().remove(&cursor_id);
    });
}

/// A transaction whose rollback failed must not serve or publish another
/// operation through a connection whose state is unknown.
pub(crate) fn poison_transaction(scope: &str, error: String) {
    if matches!(scope, RAFT_STORAGE_SCOPE | RAFT_FACET_STORAGE_SCOPE) {
        command::poison(error);
        return;
    }
    sql_critical_errors(|errors| {
        errors
            .borrow_mut()
            .entry(scope.to_string())
            .or_insert(error);
    });
}

/// Smallest string strictly above every string beginning with `prefix` under
/// SQLite's default binary UTF-8 collation.
fn prefix_upper_bound(prefix: &str) -> Option<String> {
    let mut characters = prefix.chars().collect::<Vec<_>>();
    for index in (0..characters.len()).rev() {
        let mut next = characters[index] as u32 + 1;
        while next <= char::MAX as u32 {
            if let Some(character) = char::from_u32(next) {
                characters.truncate(index);
                characters.push(character);
                return Some(characters.into_iter().collect());
            }
            next += 1;
        }
    }
    None
}

/// A local SQLite transaction implementing the portable portion of Workerd's
/// ActorCache transaction contract.
#[cfg(cellule_internal_tests)]
pub struct KvTransaction<'connection> {
    scope: String,
    transaction: rusqlite::Transaction<'connection>,
}

#[cfg(cellule_internal_tests)]
impl KvTransaction<'_> {
    pub fn get(&self, key: &str) -> anyhow::Result<Option<String>> {
        match self
            .transaction
            .prepare_cached(KV_GET_SQL)?
            .query_row(rusqlite::params![self.scope, key], |row| row.get(0))
        {
            Ok(value) => Ok(Some(value)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub fn get_many(&self, keys: &[String]) -> anyhow::Result<Vec<(String, String)>> {
        let mut keys = keys.to_vec();
        keys.sort();
        keys.dedup();
        let mut statement = self.transaction.prepare_cached(KV_GET_SQL)?;
        let mut values = Vec::new();
        for key in keys {
            if let Some(value) = statement
                .query_row(rusqlite::params![self.scope, key], |row| {
                    row.get::<_, String>(0)
                })
                .optional()?
            {
                values.push((key, value));
            }
        }
        Ok(values)
    }

    pub fn put(&self, key: &str, value: &str) -> anyhow::Result<()> {
        self.transaction
            .prepare_cached(KV_PUT_SQL)?
            .execute(rusqlite::params![self.scope, key, value])?;
        Ok(())
    }

    pub fn put_many(&self, entries: &[(String, String)]) -> anyhow::Result<()> {
        let mut statement = self.transaction.prepare_cached(KV_PUT_SQL)?;
        for (key, value) in entries {
            statement.execute(rusqlite::params![self.scope, key, value])?;
        }
        Ok(())
    }

    pub fn delete_many(&self, keys: &[String]) -> anyhow::Result<usize> {
        let mut statement = self.transaction.prepare_cached(KV_DELETE_SQL)?;
        let mut deleted = 0;
        for key in keys {
            deleted += statement.execute(rusqlite::params![self.scope, key])?;
        }
        Ok(deleted)
    }

    pub fn get_alarm(&self) -> anyhow::Result<Option<i64>> {
        Ok(self
            .transaction
            .query_row(
                "SELECT at_ms FROM __sys_cell_alarm WHERE scope=?1",
                [self.scope.as_str()],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn set_alarm(&self, at_ms: i64) -> anyhow::Result<()> {
        self.transaction.execute(
            "INSERT INTO __sys_cell_alarm(scope,at_ms,retry,counted_retry,generation) \
             VALUES(?1,?2,0,0,random()) \
             ON CONFLICT(scope) DO UPDATE SET \
               at_ms=excluded.at_ms, retry=0, counted_retry=0, generation=random()",
            rusqlite::params![self.scope, at_ms],
        )?;
        Ok(())
    }

    pub fn delete_alarm(&self) -> anyhow::Result<()> {
        self.transaction.execute(
            "DELETE FROM __sys_cell_alarm WHERE scope=?1",
            [self.scope.as_str()],
        )?;
        Ok(())
    }

    pub fn list(
        &self,
        begin: Option<&str>,
        end: Option<&str>,
        limit: Option<usize>,
        reverse: bool,
    ) -> anyhow::Result<Vec<(String, String)>> {
        let order = if reverse { "DESC" } else { "ASC" };
        let query = format!(
            "SELECT k,v FROM __sys_cell_kv \
             WHERE scope=?1 AND (?2 IS NULL OR k>=?2) AND (?3 IS NULL OR k<?3) \
             ORDER BY k {order} LIMIT ?4",
        );
        let mut statement = self.transaction.prepare(&query)?;
        let rows = statement.query_map(
            rusqlite::params![
                self.scope,
                begin,
                end,
                limit.unwrap_or(usize::MAX).min(i64::MAX as usize) as i64,
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }
}

/// Run a KV transaction and commit only if the callback succeeds.
#[cfg(cellule_internal_tests)]
pub fn transaction<T>(
    scope: &str,
    callback: impl FnOnce(&KvTransaction<'_>) -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    with_mut(scope, |connection| {
        without_sql_authorizer_mut(connection, |connection| {
            let transaction =
                connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let transaction = KvTransaction {
                scope: scope.to_string(),
                transaction,
            };
            let value = callback(&transaction)?;
            transaction.transaction.commit()?;
            Ok(value)
        })
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

/// Persist the optional human-readable name associated with an idFromName()
/// actor. This is runtime identity metadata, not user storage, so deleteAll()
/// must not remove it.
pub fn set_actor_name(scope: &str, name: &str) -> anyhow::Result<()> {
    if dbs(|d| {
        let dbs = d.borrow();
        let known = dbs.get(scope).and_then(|cell| cell.actor_name.as_deref());
        known == Some(name)
    }) {
        return Ok(());
    }
    with(scope, |connection| -> anyhow::Result<()> {
        // Named fetch/RPC supplies this on every call. Once persisted, checking
        // identity must not compete with WAL capture for SQLite's writer lock.
        let mut stored = actor_name(connection, scope)?;
        if stored.is_none() {
            connection
                .prepare_cached(
                    "INSERT INTO __sys_cell_metadata(scope, actor_name) VALUES(?1, ?2) \
                     ON CONFLICT(scope) DO NOTHING",
                )?
                .execute(rusqlite::params![scope, name])?;
            // Recheck the persisted value even if another connection inserted
            // a different identity between the initial read and the insert.
            stored = actor_name(connection, scope)?;
        }
        if stored.as_deref() != Some(name) {
            anyhow::bail!("actor name conflicts with persisted identity for {scope}");
        }
        Ok(())
    })
    .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))?;
    dbs(|d| {
        if let Some(cell) = d.borrow_mut().get_mut(scope) {
            // An open transaction can still undo the insert.
            if cell.connection.is_autocommit() {
                cell.actor_name = Some(name.to_owned());
            }
        }
    });
    Ok(())
}

pub fn get_actor_name(scope: &str) -> anyhow::Result<Option<String>> {
    with(scope, |connection| actor_name(connection, scope))
        .unwrap_or_else(|| Err(anyhow::anyhow!("no db for {scope}")))
}

fn actor_name(connection: &Connection, scope: &str) -> anyhow::Result<Option<String>> {
    connection
        .prepare_cached("SELECT actor_name FROM __sys_cell_metadata WHERE scope=?1")?
        .query_row([scope], |row| row.get(0))
        .optional()
        .map_err(Into::into)
}

/// Delete all user storage, optionally deleting the alarm. Workerd's
/// ActorCache exposes this distinction internally; compatibility flags decide
/// which form the public JS deleteAll() operation selects.
pub fn delete_all_with_alarm(scope: &str, delete_alarm: bool) -> anyhow::Result<()> {
    if matches!(scope, RAFT_STORAGE_SCOPE | RAFT_FACET_STORAGE_SCOPE) {
        return erase::raft_delete_all(scope, delete_alarm);
    }
    let result = with_application_storage_write(scope, |c| -> anyhow::Result<()> {
        filesystem::check_clear(c)?;
        cell_queue::check_clear(c)?;
        let has_outbox: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='__sys_outbox')",
            [],
            |row| row.get(0),
        )?;
        if has_outbox {
            let pending: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM __sys_outbox LIMIT 1)",
                [],
                |row| row.get(0),
            )?;
            anyhow::ensure!(
                !pending,
                "PendingDelivery: cannot clear business state with pending outbox events"
            );
        }
        let mut statement = c.prepare(
            "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'",
        )?;
        let tables = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(statement);
        without_sql_authorizer(c, || {
            c.execute_batch("PRAGMA foreign_keys=OFF; BEGIN IMMEDIATE;")?;
            let result = (|| -> anyhow::Result<()> {
                for table in tables {
                    if matches!(
                        table.as_str(),
                        "__sys_cell_metadata"
                            | "__sys_cell_facet_names"
                            | facet_incarnations::TABLE
                            | "__sys_cell_wake"
                            | "__sys_cell_alarm"
                            | "__sys_work"
                    ) {
                        continue;
                    }
                    if table == "__sys_event_source"
                        || table.starts_with("__sys_fs_")
                        || table.starts_with("__sys_outbox")
                        || table.starts_with("__sys_inbox")
                        || table.starts_with("__sys_container_bind")
                        || table.starts_with("__sys_sandbox_")
                        || table.starts_with("__sys_stream")
                        || table.starts_with("__sys_event_catalog")
                    {
                        continue;
                    }
                    // The ltx replicator owns its control tables. Dropping
                    // them here fails every subsequent WAL capture for the
                    // cell ("no such table: __sys_ltx_seq") until the
                    // database is reopened, which also wedges the output
                    // gate: writes after deleteAll() can never prove durable.
                    if cellule_ltx::db::is_control_table(&table) {
                        continue;
                    }
                    let quoted = table.replace('"', "\"\"");
                    c.execute_batch(&format!("DROP TABLE IF EXISTS \"{quoted}\";"))?;
                }
                if delete_alarm {
                    c.execute("DELETE FROM __sys_cell_alarm WHERE scope=?1", [scope])?;
                }
                c.execute_batch("COMMIT;")?;
                schema(c)?;
                Ok(())
            })();
            if result.is_err() {
                let _ = c.execute_batch("ROLLBACK;");
            }
            let _ = c.execute_batch("PRAGMA foreign_keys=ON;");
            result
        })
    });
    if result.is_ok() && delete_alarm {
        publish_alarm(scope);
    }
    result
}

// An alarm write that fails must reach the caller: setAlarm is a durability
// promise, and a swallowed SQLITE_FULL here resolved the JS promise while
// persisting nothing, then republished the stale committed state.
//
// Returns the committed alarm value when the write committed immediately
// (autocommit): the caller performs the arm-time wake-entry gate before
// acking. `None` means the write is deferred inside an explicit transaction;
// the gate runs at that transaction's commit instead.
pub fn set_alarm(scope: &str, at_ms: i64) -> anyhow::Result<Option<i64>> {
    with_application_storage_write(scope, |c| {
        c.prepare_cached(
            "INSERT INTO __sys_cell_alarm(scope,at_ms,retry,counted_retry,generation) \
             VALUES(?1,?2,0,0,random()) \
             ON CONFLICT(scope) DO UPDATE SET \
               at_ms=excluded.at_ms, retry=0, counted_retry=0, generation=random()",
        )?
        .execute(rusqlite::params![scope, at_ms])
        .map(|_| ())
        .map_err(Into::into)
    })?;
    Ok(publish_alarm(scope))
}

pub fn get_alarm(scope: &str) -> Option<i64> {
    let alarm = alarm_state(scope);
    let hidden_during_handler = active_alarms(|alarms| {
        alarms
            .borrow()
            .get(scope)
            .is_some_and(|active| active.generation == alarm.map(|(_, generation)| generation))
    });
    if hidden_during_handler {
        None
    } else {
        alarm.map(|(at_ms, _)| at_ms)
    }
}

/// Whether the installed alarm fires in time for `deadline`, which is not
/// before `now`. An alarm that is firing or has failed serves no other deadline.
pub(crate) fn alarm_serves(scope: &str, deadline: i64, now: i64) -> anyhow::Result<bool> {
    Ok(get_alarm(scope).is_some()
        && alarm_counters(scope)?
            .is_some_and(|alarm| alarm.retry == 0 && alarm.due_ms.max(now) == deadline))
}

pub fn delete_alarm(scope: &str) -> anyhow::Result<()> {
    with_application_storage_write(scope, |c| {
        c.prepare_cached("DELETE FROM __sys_cell_alarm WHERE scope=?1")?
            .execute([scope])
            .map(|_| ())
            .map_err(Into::into)
    })?;
    let _ = publish_alarm(scope); // a delete loosens: never gated
    Ok(())
}

/// Drain the alarm moves committed since the last take, in this isolate.
///
/// Called at the end of every cell turn, under the isolate lock like all
/// storage. Only an alarm mutation fills the map, so the ordinary request
/// path pays one empty-map read and no SQLite.
pub fn take_alarm_moves() -> Vec<(String, cellule_logic::wake::AlarmSnapshot)> {
    alarm_moves(|moves| moves.borrow_mut().drain().collect())
}

/// Publish committed alarm state to the watcher. Returns the committed value
/// (`-1` for none) when publication happened, `None` when the mutation is
/// still inside an explicit transaction (published at its boundary) or the
/// db is gone. The returned value drives the arm-time wake-entry gate.
fn publish_alarm(scope: &str) -> Option<i64> {
    // A storage transaction may call setAlarm()/deleteAlarm() several times
    // before committing or may roll them back. Publish only committed state;
    // the outer transaction boundary reconciles the watcher after either
    // commit or rollback.
    let state = with(scope, |connection| {
        if connection.is_autocommit() {
            Some(work::effective(connection, scope).map(|deadline| deadline.unwrap_or(-1)))
        } else {
            None
        }
    });
    let at_ms = match state {
        Some(Some(Ok(at_ms))) => at_ms,
        Some(None) => {
            alarm_dirty(|dirty| {
                dirty.borrow_mut().insert(scope.to_string());
            });
            return None;
        }
        Some(Some(Err(error))) => {
            tracing::warn!(%scope, %error, "committed wake deadline could not be read");
            return None;
        }
        None => return None,
    };
    alarm_dirty(|dirty| {
        dirty.borrow_mut().remove(scope);
    });
    match alarm_snapshot(scope) {
        Ok(snapshot) => alarm_moves(|moves| {
            moves.borrow_mut().insert(scope.to_string(), snapshot);
        }),
        Err(error) => {
            tracing::warn!(%scope, %error, "committed alarm snapshot could not be published")
        }
    }
    Some(at_ms)
}

fn publish_alarm_if_transaction_dirty(scope: &str) -> Option<i64> {
    let dirty = alarm_dirty(|scopes| scopes.borrow().contains(scope));
    if dirty {
        publish_alarm(scope)
    } else {
        None
    }
}

/// Scheduled time and retry count for an alarm due at/before `now_ms`.
pub fn due_alarm_entry(scope: &str, now_ms: i64) -> Option<(i64, i64)> {
    with(scope, |c| {
        c.prepare_cached("SELECT at_ms,retry FROM __sys_cell_alarm WHERE scope=?1 AND at_ms<=?2")
            .and_then(|mut statement| {
                statement.query_row(rusqlite::params![scope, now_ms], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
            })
            .ok()
    })
    .flatten()
}

/// Diagnostic counters of the installed runtime alarm, including one whose
/// handler is running. The runtime counts neither claims nor claim state.
pub(crate) fn alarm_counters(
    scope: &str,
) -> anyhow::Result<Option<crate::application::storage::AlarmDiagnostics>> {
    with(scope, |connection| {
        connection
            .prepare_cached(
                "SELECT at_ms,retry,counted_retry FROM __sys_cell_alarm WHERE scope=?1",
            )?
            .query_row([scope], |row| {
                Ok(crate::application::storage::AlarmDiagnostics {
                    due_ms: row.get(0)?,
                    attempts: None,
                    retry: row.get(1)?,
                    counted_retry: row.get(2)?,
                    claimed: None,
                })
            })
            .optional()
            .map_err(anyhow::Error::from)
    })
    .ok_or_else(|| anyhow::anyhow!("no alarm storage"))?
}

fn alarm_state(scope: &str) -> Option<(i64, i64)> {
    with(scope, |connection| {
        connection
            .prepare_cached("SELECT at_ms,generation FROM __sys_cell_alarm WHERE scope=?1")
            .and_then(|mut statement| {
                statement.query_row([scope], |row| Ok((row.get(0)?, row.get(1)?)))
            })
            .ok()
    })?
}

/// The persisted alarm in a restored cell DB, read directly by path — the
/// activation executor seeds the lifecycle Cell's alarm mirror from this at
/// restore time, before the isolate opens the scope's `with` connection. Read
/// only; the connection is dropped before `spawn_cell` opens the same file.
/// Returns (due_wall_ms, generation, retry, counted_retry); `None` if unarmed.
/// A paged restore's file is sparse behind `vfs`; a plain open of it reads
/// holes and silently drops the alarm. That open must also be read-write:
/// faulting hydrates the local file, which a read-only descriptor cannot.
pub fn persisted_alarm(
    db_path: &str,
    scope: &str,
    vfs: Option<&str>,
) -> Option<(i64, i64, u32, u32)> {
    let connection = match vfs {
        Some(vfs) => {
            cellule_ltx::paged_vfs::open_connection(db_path, rusqlite::OpenFlags::default(), vfs)
                .ok()?
        }
        None => rusqlite::Connection::open_with_flags(
            db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .ok()?,
    };
    let application = connection
        .query_row(
            "SELECT at_ms,generation,retry,counted_retry FROM __sys_cell_alarm WHERE scope=?1",
            [scope],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get::<_, i64>(2)? as u32,
                    row.get::<_, i64>(3)? as u32,
                ))
            },
        )
        .ok();
    // Existing databases may predate internal work. An absent table means
    // only the application alarm can contribute to this restore hint.
    let internal = connection
        .query_row(
            "SELECT at_ms,generation FROM __sys_work
             WHERE scope=?1 AND at_ms IS NOT NULL ORDER BY at_ms,reason LIMIT 1",
            [scope],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, 0, 0)),
        )
        .ok();
    match (application, internal) {
        (Some(alarm), Some(work)) => Some(if alarm.0 <= work.0 { alarm } else { work }),
        (Some(alarm), None) => Some(alarm),
        (None, work) => work,
    }
}

/// Enter an alarm handler. Until the handler changes the alarm, `getAlarm()`
/// observes null as required by the Durable Object contract.
pub fn begin_alarm_handler(scope: &str, fired_at_ms: i64) {
    let generation = alarm_state(scope).map(|(_, generation)| generation);
    active_alarms(|alarms| {
        alarms.borrow_mut().insert(
            scope.to_string(),
            ActiveAlarm {
                fired_at_ms,
                generation,
            },
        );
    });
}

pub fn active_alarm_scheduled_time(scope: &str) -> Option<i64> {
    active_alarms(|alarms| alarms.borrow().get(scope).map(|active| active.fired_at_ms))
}

/// Finish an alarm handler. A successful handler consumes its original alarm;
/// a failed handler reschedules it. Any alarm explicitly changed by the
/// handler wins over automatic cleanup or retry.
pub fn finish_alarm_handler(scope: &str, succeeded: bool, now_ms: i64) {
    finish_alarm_handler_with_retry_policy(scope, succeeded, now_ms, true);
}

pub fn finish_alarm_handler_with_retry_policy(
    scope: &str,
    succeeded: bool,
    now_ms: i64,
    retry_counts_against_limit: bool,
) {
    let active = active_alarms(|alarms| alarms.borrow_mut().remove(scope));
    let Some(active) = active else {
        return;
    };
    let current_generation = alarm_state(scope).map(|(_, generation)| generation);
    if active.generation != current_generation {
        return;
    }
    if succeeded {
        with(scope, |connection| {
            connection.execute(
                "DELETE FROM __sys_cell_alarm WHERE scope=?1 AND at_ms=?2",
                rusqlite::params![scope, active.fired_at_ms],
            )
        });
        publish_alarm(scope);
    } else {
        bump_alarm_with_policy(scope, now_ms, retry_counts_against_limit);
    }
}

/// Delete the fired alarm unless the handler re-armed it to the future.
#[cfg(cellule_internal_tests)]
pub fn clear_alarm_if_due(scope: &str, fired_at_ms: i64) {
    with(scope, |c| {
        c.execute(
            "DELETE FROM __sys_cell_alarm WHERE scope=?1 AND at_ms<=?2",
            rusqlite::params![scope, fired_at_ms],
        )
    });
    publish_alarm(scope);
}

pub fn bump_alarm_with_policy(scope: &str, now_ms: i64, counts_against_limit: bool) {
    with(scope, |c| {
        let (retry, counted_retry): (i64, i64) = c
            .query_row(
                "SELECT retry,counted_retry FROM __sys_cell_alarm WHERE scope=?1",
                [scope],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap_or((0, 0));
        // The schedule is sans-IO (`cellule_logic::alarm::alarm_retry`); this fn
        // is its executor, reading the counters and writing the new row.
        match cellule_logic::alarm::alarm_retry(now_ms, retry, counted_retry, counts_against_limit)
        {
            None => {
                let _ = c.execute("DELETE FROM __sys_cell_alarm WHERE scope=?1", [scope]);
            }
            Some(at_ms) => {
                let _ = c.execute(
                    "UPDATE __sys_cell_alarm SET at_ms=?2, retry=retry+1, \
                       counted_retry=counted_retry+?3 WHERE scope=?1",
                    rusqlite::params![scope, at_ms, i64::from(counts_against_limit)],
                );
            }
        }
    });
    publish_alarm(scope);
}

#[cfg(cellule_internal_tests)]
include!(env!("CELLULE_INTERNAL_STORAGE_OBSERVERS"));

fn sqlite_limit_categories(limits: crate::application::limits::SqliteLimits) -> [(i32, i32); 10] {
    use rusqlite::ffi::*;
    [
        (SQLITE_LIMIT_LENGTH, limits.max_value_bytes),
        (SQLITE_LIMIT_SQL_LENGTH, limits.max_statement_bytes),
        (SQLITE_LIMIT_COLUMN, limits.max_columns),
        (SQLITE_LIMIT_EXPR_DEPTH, limits.max_expression_depth),
        (SQLITE_LIMIT_COMPOUND_SELECT, limits.max_compound_selects),
        (SQLITE_LIMIT_VDBE_OP, limits.max_vm_operations),
        (SQLITE_LIMIT_FUNCTION_ARG, limits.max_function_arguments),
        (
            SQLITE_LIMIT_LIKE_PATTERN_LENGTH,
            limits.max_like_pattern_bytes,
        ),
        (SQLITE_LIMIT_VARIABLE_NUMBER, limits.max_bind_parameters),
        (SQLITE_LIMIT_TRIGGER_DEPTH, limits.max_trigger_depth),
    ]
}

/// Read fixed framework metadata in the admitted command or immutable query.
pub(crate) fn raft_visible_alarm() -> anyhow::Result<Option<i64>> {
    let active = if immutable::active() {
        None
    } else {
        command::native_alarm_generation()
    };
    with(RAFT_STORAGE_SCOPE, |connection| {
        as_framework_sql(|| {
            crate::application::consensus::native_work::visible_alarm(connection, active)
        })
    })
    .ok_or_else(|| anyhow::anyhow!("no Raft alarm storage"))?
}

/// Read the cron schedule from the same immutable image as its history.
pub(crate) fn raft_cron_alarm_time() -> anyhow::Result<Option<i64>> {
    with(RAFT_STORAGE_SCOPE, |connection| {
        as_framework_sql(|| crate::application::consensus::native_work::cron_alarm_time(connection))
    })
    .ok_or_else(|| anyhow::anyhow!("no Raft alarm storage"))?
}

/// Diagnostic alarm counters in the admitted command or immutable query,
/// including a claim held by the running handler.
pub(crate) fn raft_alarm_counters(
) -> anyhow::Result<Option<crate::application::storage::AlarmDiagnostics>> {
    with(RAFT_STORAGE_SCOPE, |connection| {
        as_framework_sql(|| crate::application::consensus::native_work::alarm_counters(connection))
    })
    .ok_or_else(|| anyhow::anyhow!("no Raft alarm storage"))?
}

/// Fixed framework work metadata under the currently installed private command.
pub(crate) fn raft_alarm_installed() -> anyhow::Result<bool> {
    with(RAFT_STORAGE_SCOPE, |connection| {
        as_framework_sql(|| {
            crate::application::consensus::native_work::get(connection, "alarm")
                .map(|alarm| alarm.is_some())
        })
    })
    .ok_or_else(|| anyhow::anyhow!("no Raft alarm storage"))?
}

#[cfg(test)]
mod system_schema_tests {
    use super::*;

    #[test]
    fn framework_reads_refuse_mutations_and_keep_user_authorization() -> anyhow::Result<()> {
        let cells = Cells::default();
        let _installed = cells.install();
        let directory = tempfile::tempdir()?;
        let scope = "Schema:framework-read";
        open(
            scope,
            directory.path().join("cell.sqlite").to_str().unwrap(),
        )?;
        put_json(scope, "retained", &serde_json::json!(42))?;
        let query = "SELECT v FROM __sys_cell_kv WHERE scope=? AND k=?";
        let bindings = [scope.into(), "retained".into()];
        assert_eq!(
            system_sql_read(scope, query, &bindings)?[0]["v"],
            cellule_native::sql::Value::Text("42".into())
        );
        for mutation in [
            "DELETE FROM __sys_cell_kv RETURNING v",
            "UPDATE __sys_cell_kv SET v='0' RETURNING v",
            "DROP TABLE __sys_cell_kv",
            "CREATE TABLE __sys_read_side_effect(n)",
            "BEGIN",
            "PRAGMA user_version=99",
        ] {
            assert!(
                system_sql_read(scope, mutation, &[]).is_err(),
                "read ran {mutation}"
            );
        }
        assert!(
            matches!(get_stored(scope, "retained")?, Some(StoredValue::Json(value)) if value == "42")
        );
        assert!(with(scope, Connection::is_autocommit).unwrap());
        assert!(system_sql_read(scope, "SELECT * FROM __sys_read_side_effect", &[]).is_err());
        let user_bindings = [serde_json::json!(scope), serde_json::json!("retained")];
        assert!(sql_exec(scope, query, &user_bindings).is_err());
        assert!(sql_cursor_start(scope, query, &user_bindings).is_err());
        assert!(!USER_SQL.with(std::cell::Cell::get));
        close(scope);
        Ok(())
    }

    #[test]
    fn only_a_cell_without_replication_syncs_its_file() -> anyhow::Result<()> {
        let cells = Cells::default();
        let _installed = cells.install();
        let directory = tempfile::tempdir()?;
        let mode = |scope: &str| {
            with(scope, |c| {
                without_sql_authorizer(c, || {
                    c.query_row("PRAGMA synchronous", [], |row| row.get::<_, u8>(0))
                })
            })
            .transpose()
        };
        for (replicated, expected) in [(false, 1), (true, 0)] {
            let path = |name: &str| directory.path().join(format!("{name}-{replicated}.sqlite"));
            let root = format!("Syncs:{replicated}");
            open_at_epoch(
                &root,
                path("root").to_str().unwrap(),
                1,
                true,
                replicated,
                None,
                false,
            )?;
            assert_eq!(mode(&root)?, Some(expected));
            let facet = format!("Part:{replicated}");
            let parent = storage_identity(&root)?.context("the root is open")?;
            open_embedded(&facet, &parent, "part", &path("facet"), false)?;
            assert_eq!(mode(&facet)?, Some(expected));
            // Clearing a cell builds its schema again on the same connection.
            for scope in [&root, &facet] {
                delete_all_with_alarm(scope, true)?;
                assert_eq!(mode(scope)?, Some(expected));
                close(scope);
            }
        }
        Ok(())
    }

    #[test]
    fn reserved_schema_and_replication_survive_storage_reset_and_reopen() -> anyhow::Result<()> {
        let cells = Cells::default();
        let _installed = cells.install();
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("cell.sqlite");
        let scope = "Schema:example";
        open_at_epoch(scope, path.to_str().unwrap(), 1, true, false, None, false)?;
        let mut replication = cellule_ltx::db::Db::open(&path)?;
        set_alarm(scope, 100)?;
        put_json(scope, "record", &serde_json::json!({"n": 1}))?;
        sql_exec(
            scope,
            "CREATE TABLE user_data (n INTEGER); INSERT INTO user_data VALUES (1);",
            &[],
        )
        .unwrap();
        for query in [
            "SELECT * FROM __sys_cell_kv",
            "SELECT * FROM __SYS_CELL_ALARM",
            "CREATE TABLE __sys_intruder (n INTEGER)",
            "CREATE INDEX __sys_intruder ON user_data(n)",
            "CREATE VIEW __sys_intruder AS SELECT n FROM user_data",
            "CREATE TRIGGER __sys_intruder AFTER INSERT ON user_data BEGIN SELECT 1; END",
            "ALTER TABLE user_data RENAME TO __sys_intruder",
            "ALTER TABLE user_data RENAME /* comment */ TO \"__SYS_intruder\"",
            "ALTER TABLE user_data RENAME TO [__sys_intruder]",
            "ALTER TABLE user_data RENAME TO '__sys_intruder'",
            "ALTER TABLE user_data RENAME TO `__sys_intruder`",
            "PRAGMA table_info(__sys_cell_kv)",
            "SELECT * FROM __sys_ltx_seq",
        ] {
            assert!(
                sql_exec(scope, query, &[]).is_err(),
                "application SQL accepted {query}"
            );
            assert!(sql_cursor_start(scope, query, &[]).is_err());
            assert!(
                sql_ingest(scope, &format!("{query};")).is_err(),
                "ingest accepted {query}"
            );
            for request in [
                SqlRequest::Prepared {
                    sql: query.into(),
                    params: vec![],
                    first: false,
                },
                SqlRequest::Batch {
                    statements: vec![SqlPreparedRequest {
                        sql: query.into(),
                        params: vec![],
                    }],
                },
                SqlRequest::Exec {
                    sql: query.into(),
                    rows: false,
                },
                SqlRequest::Migrate {
                    name: "forbidden.sql".into(),
                    sql: query.into(),
                    table: cellule_native::sql::MIGRATIONS_TABLE.into(),
                },
            ] {
                assert!(sql_run(scope, &request).is_err(), "accepted {request:?}");
            }
        }
        sql_exec(scope, "ALTER TABLE user_data RENAME TO business_data", &[]).unwrap();
        sql_exec(
            scope,
            "SELECT 'RENAME TO __sys_literal' /* RENAME TO __sys_comment */",
            &[],
        )
        .unwrap();
        replication.sync()?;
        let before = alarm_snapshot(scope)?;
        system_sql_schema(
            scope,
            include_str!("../../application/event_stream/schema.sql"),
        )?;
        system_sql_schema(
            scope,
            include_str!("../../application/event_stream/catalog.sql"),
        )?;
        system_sql_schema(scope,"CREATE TABLE __sys_stream_schema(singleton INTEGER PRIMARY KEY CHECK(singleton=1),version INTEGER NOT NULL CHECK(version=1)); INSERT INTO __sys_stream_schema VALUES(1,1);
            CREATE TABLE __sys_event_catalog_schema(singleton INTEGER PRIMARY KEY CHECK(singleton=1),version INTEGER NOT NULL CHECK(version=1)); INSERT INTO __sys_event_catalog_schema VALUES(1,1);")?;
        system_sql(scope,"INSERT INTO __sys_stream_producers(lane,source,incarnation,principal,grant_id,accepted_through,sealed) VALUES('preserved-lane','Producer:source','incarnation','principal','grant',7,1)",&[])?;
        system_sql(scope,"INSERT INTO __sys_event_catalog(id,name,lifecycle,tenant,application,family,accepted_revision,operation,digest,operation_authority,retry_at_ms) VALUES('retired-id','retired','deleted','tenant','test','events',1,'delete-operation','digest','{}',0)",&[])?;
        delete_all_with_alarm(scope, false)?;
        assert_eq!(
            alarm_snapshot(scope)?.source().map(|source| source.id),
            before.source().map(|source| source.id)
        );
        replication.sync()?;
        close(scope);
        replication.close()?;
        open_at_epoch(scope, path.to_str().unwrap(), 1, true, false, None, false)?;
        assert_eq!(get_alarm(scope), Some(100));
        let producer=system_sql(scope,"SELECT accepted_through,sealed FROM __sys_stream_producers WHERE lane='preserved-lane'",&[])?.remove(0);
        assert_eq!(
            producer.get("accepted_through"),
            Some(&cellule_native::sql::Value::Integer(7))
        );
        assert_eq!(
            producer.get("sealed"),
            Some(&cellule_native::sql::Value::Integer(1))
        );
        assert_eq!(
            system_sql(
                scope,
                "SELECT id FROM __sys_event_catalog WHERE lifecycle='deleted'",
                &[]
            )?
            .len(),
            1
        );
        let connection = Connection::open(&path)?;
        let mut statement = connection.prepare("SELECT name FROM sqlite_schema WHERE type IN ('table','index','trigger') AND name NOT LIKE 'sqlite_%'")?;
        let names = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(
            names
                .iter()
                .all(|name| cellule_ltx::system_schema::is_system_name(name)),
            "unexpected schema: {names:?}"
        );
        for table in [
            "__sys_cell_kv",
            "__sys_cell_alarm",
            "__sys_cell_metadata",
            "__sys_cell_wake",
            "__sys_ltx_seq",
            "__sys_ltx_lock",
        ] {
            assert!(names.iter().any(|name| name == table), "missing {table}");
        }
        close(scope);
        Ok(())
    }
}
