// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Coalesce small local PUTs on the existing blocking workers. A leader
//! gathers only while waiting for SQLite admission, never on a timer.
use super::*;
use parking_lot::Mutex as Lock;
use std::sync::mpsc;

type Queue = Lock<Option<Vec<Waiting>>>;

const GROUP_LIMIT: usize = 16;

type Published = object_store::Result<(PutResult, Option<i64>)>;

#[derive(Default)]
pub(super) struct Puts {
    // Keep a warm writer without serializing other operations behind the
    // post-commit checkpoint on a checked-out connection.
    idle: Lock<Option<Connection>>,
    gathering: Queue,
    #[cfg(test)]
    joined: parking_lot::Condvar,
}

struct Put {
    key: String,
    body: Bytes,
    mode: PutMode,
    attributes: String,
    modified_ms: i64,
    staged: Option<i64>,
}

struct Waiting {
    put: Put,
    reply: mpsc::Sender<Published>,
    timing: timing::Timing,
}

impl fmt::Debug for Puts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Puts").finish_non_exhaustive()
    }
}

// Drop the senders on any early exit (including a failed BEGIN) so a
// cancelled async caller never strands an entered blocking worker.
struct Leader<'a>(Option<&'a Queue>);

impl Leader<'_> {
    fn close(&mut self) -> Vec<Waiting> {
        self.0
            .take()
            .and_then(|queue| queue.lock().take())
            .unwrap_or_default()
    }
}

impl Drop for Leader<'_> {
    fn drop(&mut self) {
        self.close();
    }
}

impl LocalStore {
    pub(super) fn put_sync_timed(
        &self,
        key: String,
        body: Bytes,
        options: PutOptions,
        timing: &timing::Timing,
    ) -> object_store::Result<PutResult> {
        let attributes = encode_attributes(&options.attributes)?;
        let modified_ms = crate::asyncrt::wall_ms();
        let mut connection = self.put_connection()?;
        timing.mark("connected");
        // The fixture observes a real entered SQLite connection without
        // locking out unrelated metadata/claim I/O while the worker pauses.
        #[cfg(test)]
        if let Some((prefix, gate)) = &self.put_gate {
            if key.starts_with(prefix) {
                gate.wait();
            }
        }
        if matches!(options.mode, PutMode::Update(_)) {
            // A cancelled lease renewal may commit before its retry arrives.
            // A WAL read can reject that retry's obsolete ETag even while a
            // different transaction holds the writer lock. A matching read
            // grants no permission to write; check again in the transaction.
            check_put_mode(&connection, &key, &options.mode)?;
        }
        let staged = if body.len() > READ_CHUNK_BYTES {
            timing.mark("body_staging");
            let id = self.stage_body(&mut connection, &key, &body)?;
            timing.mark("body_staged");
            Some(id)
        } else {
            None
        };
        let put = Put {
            key,
            body,
            attributes,
            modified_ms,
            mode: options.mode,
            staged,
        };
        let published = self.publish_put(&mut connection, put, timing);
        if published.is_err() {
            if let Some(id) = staged {
                self.retire_staged_body(&mut connection, id)?;
                self.drain_body(&mut connection, id)?;
            }
        }
        let (result, retired) = published?;
        if let Some(id) = retired {
            self.drain_body(&mut connection, id)?;
        }
        self.maintain_bodies(&mut connection)?;
        self.recycle_connection(connection);
        Ok(result)
    }

    fn put_connection(&self) -> object_store::Result<Connection> {
        let idle = self.puts.idle.lock().take();
        idle.map_or_else(|| self.connect(), Ok)
    }

    fn recycle_connection(&self, connection: Connection) {
        if connection.is_autocommit() {
            let old = self.puts.idle.lock().replace(connection);
            drop(old);
        }
    }

    fn publish_put(
        &self,
        connection: &mut Connection,
        put: Put,
        timing: &timing::Timing,
    ) -> Published {
        // Lease CAS keeps its independent admission and preflight read.
        // Staged bodies have their own expiration and cleanup protocol.
        let mut leader = Leader(None);
        if put.staged.is_none() && !matches!(put.mode, PutMode::Update(_)) {
            let mut gathering = self.puts.gathering.lock();
            match &mut *gathering {
                Some(batch) if batch.len() < GROUP_LIMIT - 1 => {
                    let (reply, result) = mpsc::channel();
                    batch.push(Waiting {
                        put,
                        reply,
                        timing: timing.clone(),
                    });
                    #[cfg(test)]
                    self.puts.joined.notify_all();
                    drop(gathering);
                    return result.recv().map_err(|_| {
                        message_error("local PUT group failed before confirmation")
                    })?;
                }
                None => {
                    *gathering = Some(Vec::new());
                    leader.0 = Some(&self.puts.gathering);
                    #[cfg(test)]
                    self.puts.joined.notify_all();
                }
                // A full group must not grow without bound or delay other writers.
                Some(_) => {}
            }
        }
        let writer = self.writer.lock();
        timing.mark("writer_admitted");
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        timing.mark("transaction_started");
        let waiting = leader.close();
        let first = put.apply(&transaction)?;
        let mut replies = Vec::with_capacity(waiting.len());
        for waiter in waiting {
            waiter.timing.mark("transaction_started");
            let result = waiter.put.apply(&transaction)?;
            replies.push((waiter.reply, waiter.timing, result));
        }
        // COMMIT can still be checkpointing after SQLite releases its
        // writer lock. Allow independent lease renewals during that time.
        drop(writer);
        timing.mark("commit_started");
        transaction.commit().map_err(db_error)?;
        timing.mark("committed");
        for (sender, trace, result) in replies {
            trace.mark("committed");
            let _ = sender.send(result);
        }
        first
    }
}

impl Put {
    // Conditional refusals are per key. Any SQLite error rolls back all
    // tentative ETags, including the results of earlier operations.
    fn apply(&self, transaction: &rusqlite::Transaction<'_>) -> object_store::Result<Published> {
        let Self {
            key,
            body,
            mode,
            attributes,
            modified_ms,
            staged,
        } = self;
        match check_put_mode(transaction, key, mode) {
            Ok(()) => {}
            Err(e @ (Error::AlreadyExists { .. } | Error::Precondition { .. })) => {
                return Ok(Err(e))
            }
            Err(error) => return Err(error),
        }
        let retired = LocalStore::retire_body_for_key(transaction, key)?;
        if let Some(id) = staged {
            LocalStore::publish_body(transaction, *id)?;
        }
        let etag = transaction
            .prepare_cached(
                "UPDATE __sys_local_sequence SET next_etag = next_etag + 1
                 WHERE singleton = 1 RETURNING next_etag - 1",
            )
            .map_err(db_error)?
            .query_row([], |row| row.get::<_, i64>(0))
            .map_err(db_error)?;
        // Reserve the body without binding a full-size copy. Incremental
        // writes share the transaction with the ETag check and metadata.
        let rowid = transaction
            .prepare_cached(
                "INSERT INTO __sys_local_objects(key, body, etag, modified_ms, attributes, body_id, body_size)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(key) DO UPDATE SET
                   body = excluded.body,
                   etag = excluded.etag,
                   modified_ms = excluded.modified_ms,
                   attributes = excluded.attributes,
                   body_id = excluded.body_id,
                   body_size = excluded.body_size
                 RETURNING rowid",
            )
            .map_err(db_error)?
            .query_row(
                params![
                    key,
                    rusqlite::blob::ZeroBlob(if staged.is_some() { 0 } else { i32::try_from(body.len()).map_err(db_error)? }),
                    etag,
                    modified_ms,
                    attributes,
                    staged,
                    staged.map(|_| body.len())
                ],
                |row| row.get::<_, i64>(0),
            )
            .map_err(db_error)?;
        if staged.is_none() {
            let mut blob = transaction
                .blob_open(
                    rusqlite::MAIN_DB,
                    "__sys_local_objects",
                    "body",
                    rowid,
                    false,
                )
                .map_err(db_error)?;
            blob.write_all_at(body, 0).map_err(db_error)?;
        }
        Ok(Ok((
            PutResult {
                e_tag: Some(etag.to_string()),
                version: None,
            },
            retired,
        )))
    }
}

fn check_put_mode(connection: &Connection, key: &str, mode: &PutMode) -> object_store::Result<()> {
    if matches!(mode, PutMode::Overwrite) {
        return Ok(());
    }
    let current = connection
        .prepare_cached("SELECT etag FROM __sys_local_objects WHERE key = ?1")
        .map_err(db_error)?
        .query_row([key], |row| row.get::<_, i64>(0))
        .optional()
        .map_err(db_error)?;
    match mode {
        PutMode::Create if current.is_some() => Err(already_exists(key)),
        PutMode::Update(version)
            if !current.is_some_and(|etag| {
                version.e_tag.as_deref() == Some(etag.to_string().as_str())
            }) =>
        {
            Err(precondition(key))
        }
        _ => Ok(()),
    }
}

#[cfg(all(test, not(cellule_internal_tests)))]
#[path = "local_store_writer_tests.rs"]
mod tests;
