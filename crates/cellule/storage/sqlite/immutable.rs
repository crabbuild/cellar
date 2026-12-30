// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A distinct opener for a verified immutable image; no framework schema writes.

use crate::application::{storage::Resources, Storage};
use cellule_ltx::generation::{GenerationPin, ImmutableDatabase, ReadServices};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::{ffi, Connection};
use std::cell::{OnceCell, RefCell};
use std::rc::Rc;
use std::sync::Arc;

pub struct ImmutableQueryOptions {
    pub services: ReadServices,
    pub sqlite_vec: bool,
}

/// Where a query's bytes come from: a verified image it opened, or a quiescent
/// writer lent to it while that writer's captured image is the selected one.
enum Source {
    Image(ImmutableDatabase),
    Writer(Connection),
}

impl Source {
    fn connection(&self) -> &Connection {
        match self {
            Self::Image(database) => database.connection(),
            Self::Writer(connection) => connection,
        }
    }
}

pub struct ImmutableQuery {
    database: Source,
    result_limit: usize,
}

impl ImmutableQuery {
    /// Borrow a quiescent command connection for one query. It already has this
    /// opener's limits and defensive mode; the read-only authorizer replaces
    /// the command's until [`Self::into_writer`]. A refusal returns it unused.
    pub(super) fn lent(connection: Connection) -> Result<Self, Box<Connection>> {
        if connection.authorizer(Some(authorize_query)).is_err() {
            return Err(Box::new(connection));
        }
        Ok(Self {
            database: Source::Writer(connection),
            result_limit: usize::MAX,
        })
    }

    /// Return a lent connection under the command policy, or nothing for a
    /// connection that this query opened itself.
    pub(super) fn into_writer(self) -> anyhow::Result<Option<Connection>> {
        let Source::Writer(connection) = self.database else {
            return Ok(None);
        };
        connection.progress_handler(0, None::<fn() -> bool>)?;
        connection.authorizer(Some(super::command::authorize_command))?;
        Ok(Some(connection))
    }

    pub(crate) fn with_result_limit(mut self, bytes: usize) -> Self {
        self.result_limit = bytes;
        self
    }

    pub(crate) fn result_limit(&self) -> usize {
        self.result_limit
    }

    /// Restore this opener's policy before another read of the same immutable
    /// image reuses the connection. Whatever the previous caller installed, the
    /// next one starts with no progress handler, no result limit and the
    /// read-only authorizer. The page cache is released, so an idle connection
    /// keeps its parsed schema but no pages that no budget charges.
    pub(crate) fn prepare_reuse(&mut self) -> anyhow::Result<()> {
        self.result_limit = usize::MAX;
        let connection = self.database.connection();
        connection.progress_handler(0, None::<fn() -> bool>)?;
        connection.authorizer(Some(authorize_query))?;
        connection.release_memory()?;
        Ok(())
    }

    /// Application SQL retains the read-only authorizer and the reservation of
    /// framework tables. Framework receipt lookup uses its separate connection
    /// path; a query callback cannot depend on or expose those private rows.
    pub fn query_row<T>(
        &self,
        sql: &str,
        params: impl rusqlite::Params,
        read: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> anyhow::Result<T> {
        super::as_user_sql(|| self.connection().query_row(sql, params, read)).map_err(Into::into)
    }

    /// The borrow retains the generation pin for statements/cursors as well as
    /// the connection. Application query facades expose only read operations.
    pub fn connection(&self) -> &Connection {
        self.database.connection()
    }
}

/// Owns the pinned image only for a synchronous registered query. Cloned
/// Storage views carry the callback identity and cannot retain the image.
pub(crate) struct QueryFrame {
    lifetime: Arc<()>,
    // A callback may return a token, but never its raw statement or image pin.
    cursors: super::raft_cursors::RaftCursors,
    database: ImmutableQuery,
    storage: OnceCell<Arc<Resources>>,
    kv_present: OnceCell<bool>,
}

thread_local! {
    static CURRENT_QUERY: RefCell<Option<Rc<QueryFrame>>> = const { RefCell::new(None) };
}

impl QueryFrame {
    #[cfg(test)]
    pub(crate) fn run<T>(
        database: ImmutableQuery,
        callback: impl FnOnce(&Self) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        Self::run_returning(database, callback).0
    }

    /// Install this frame for one callback, and return the connection if no
    /// reference to the frame outlives it. The frame's cursors, cached raw
    /// statements, storage views and lifetime close first, so a later frame
    /// over the same image starts with none of them.
    pub(crate) fn run_returning<T>(
        database: ImmutableQuery,
        callback: impl FnOnce(&Self) -> anyhow::Result<T>,
    ) -> (anyhow::Result<T>, Option<ImmutableQuery>) {
        struct Installed;

        impl Drop for Installed {
            fn drop(&mut self) {
                CURRENT_QUERY.with(|current| current.borrow_mut().take());
            }
        }
        let frame = Rc::new(Self {
            lifetime: Arc::new(()),
            cursors: super::raft_cursors::RaftCursors::default(),
            database,
            storage: OnceCell::new(),
            kv_present: OnceCell::new(),
        });
        let result = (|| {
            let _installed = CURRENT_QUERY.with(|current| {
                let mut current = current.borrow_mut();
                anyhow::ensure!(current.is_none(), "nested Raft query");
                *current = Some(frame.clone());
                Ok::<_, anyhow::Error>(Installed)
            })?;
            let _cursors = frame.cursors.install();
            callback(&frame)
        })();
        let database = Rc::try_unwrap(frame).ok().map(Self::into_database);
        (result, database)
    }

    fn into_database(self) -> ImmutableQuery {
        let Self {
            lifetime,
            cursors,
            database,
            storage,
            // A cached flag holds no SQLite resource.
            kv_present: _,
        } = self;
        // Keep the frame's own drop order. Raw statements, including idle
        // cache entries, close before the connection is reused or closed.
        drop(lifetime);
        drop(cursors);
        drop(storage);
        database
    }

    pub(crate) fn database(&self) -> &ImmutableQuery {
        &self.database
    }

    pub(crate) fn storage(&self) -> Storage {
        let resources = self.storage.get_or_init(|| Arc::new(Resources::default()));
        Storage::raft_query(resources.clone())
    }

    fn kv_present(&self) -> rusqlite::Result<bool> {
        if let Some(present) = self.kv_present.get() {
            return Ok(*present);
        }
        let present = super::as_framework_sql(|| {
            self.database.connection().query_row(
                "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name='__sys_cell_kv')",
                [],
                |row| row.get(0),
            )
        })?;
        Ok(*self.kv_present.get_or_init(|| present))
    }
}

pub(super) fn active() -> bool {
    CURRENT_QUERY.with(|current| current.borrow().is_some())
}

pub(super) fn result_limit() -> Option<usize> {
    CURRENT_QUERY.with(|current| Some(current.borrow().as_ref()?.database.result_limit()))
}

pub(crate) fn filesystem_lifetime() -> Option<std::sync::Weak<()>> {
    CURRENT_QUERY.with(|current| Some(Arc::downgrade(&current.borrow().as_ref()?.lifetime)))
}

pub(super) fn with<T>(read: impl FnOnce(&Connection) -> T) -> Option<T> {
    CURRENT_QUERY.with(|current| {
        let current = current.borrow();
        Some(read(current.as_ref()?.database.connection()))
    })
}

pub(super) fn has_kv() -> rusqlite::Result<bool> {
    // Images written without SDK KV contain no KV schema.
    CURRENT_QUERY.with(|current| {
        current
            .borrow()
            .as_ref()
            .map_or(Ok(true), |frame| frame.kv_present())
    })
}

pub(crate) fn require_storage(resources: &Arc<Resources>) -> anyhow::Result<()> {
    CURRENT_QUERY.with(|current| {
        anyhow::ensure!(
            current
                .borrow()
                .as_ref()
                .and_then(|frame| frame.storage.get())
                .is_some_and(|owner| Arc::ptr_eq(owner, resources)),
            "storage is outside its committed query"
        );
        Ok(())
    })
}

pub fn open_immutable_generation(
    pin: GenerationPin,
    options: ImmutableQueryOptions,
) -> anyhow::Result<ImmutableQuery> {
    let database = cellule_ltx::generation::open_immutable(pin, options.services)?;
    configure(database, options.sqlite_vec)
}

/// Apply the same SQL limits and authorizer to an independently verified extent
/// view. This opener supplies no schema initialization or native read authority.
pub fn open_immutable_extent_image(
    image: cellule_ltx::internal::ExtentImage,
    options: ImmutableQueryOptions,
) -> anyhow::Result<ImmutableQuery> {
    let database = cellule_ltx::internal::open_extent_image(image, options.services)?;
    configure(database, options.sqlite_vec)
}

fn configure(database: ImmutableDatabase, sqlite_vec: bool) -> anyhow::Result<ImmutableQuery> {
    let connection = database.connection();
    if sqlite_vec {
        super::register_vec0_extension(connection)?;
    }
    let limits = crate::application::limits::current().sql;
    // SAFETY: the opener owns this live, unused connection. These policies
    // cannot create a journal, initialize a schema or write the pinned image.
    unsafe {
        let handle = connection.handle();
        if let Some(connection) = limits.connection {
            for (category, limit) in super::sqlite_limit_categories(connection) {
                ffi::sqlite3_limit(handle, category, limit);
            }
        }
        ffi::sqlite3_limit(handle, ffi::SQLITE_LIMIT_ATTACHED, 0);
        ffi::sqlite3_limit(handle, ffi::SQLITE_LIMIT_WORKER_THREADS, 0);
        let result = ffi::sqlite3_db_config(
            handle,
            ffi::SQLITE_DBCONFIG_DEFENSIVE,
            1,
            std::ptr::null_mut::<i32>(),
        );
        anyhow::ensure!(
            result == ffi::SQLITE_OK,
            "cannot enable defensive immutable SQLite"
        );
    }
    connection.authorizer(Some(authorize_query))?;
    Ok(ImmutableQuery {
        database: Source::Image(database),
        result_limit: usize::MAX,
    })
}

fn authorize_query(context: AuthContext<'_>) -> Authorization {
    if super::authorize_sql(context) != Authorization::Allow {
        return Authorization::Deny;
    }
    authorize_read_action(context)
}

pub(super) fn authorize_read_action(context: AuthContext<'_>) -> Authorization {
    match context.action {
        AuthAction::Read { .. }
        | AuthAction::Select
        | AuthAction::Recursive
        | AuthAction::Function { .. } => Authorization::Allow,
        AuthAction::Pragma {
            pragma_name,
            pragma_value,
        } => {
            let name = pragma_name.to_ascii_lowercase();
            let observation = matches!(
                name.as_str(),
                "table_info"
                    | "table_xinfo"
                    | "index_info"
                    | "index_xinfo"
                    | "index_list"
                    | "foreign_key_list"
                    | "foreign_key_check"
                    | "quick_check"
            ) || pragma_value.is_none()
                && matches!(
                    name.as_str(),
                    "page_count"
                        | "freelist_count"
                        | "page_size"
                        | "schema_version"
                        | "user_version"
                );
            if observation {
                Authorization::Allow
            } else {
                Authorization::Deny
            }
        }
        _ => Authorization::Deny,
    }
}
