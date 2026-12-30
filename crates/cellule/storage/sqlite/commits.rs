// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Proof that a failed request left a cell's database as it was.
//!
//! An error alone does not say whether the request wrote something before it
//! failed. SQLite does: it calls a hook before every commit, also for a
//! statement outside a transaction. A request changed nothing if no commit
//! began while it ran and no write still waits for one.

use super::*;

/// Follows the commits of one cell's database from the moment it is made.
pub(crate) struct CommitWatch(Option<Watched>);

struct Watched {
    scope: String,
    commits: Arc<AtomicU64>,
    before: u64,
}

impl CommitWatch {
    /// For storage whose commits this process does not decide alone. It never
    /// proves anything.
    pub(crate) fn blind() -> Self {
        Self(None)
    }

    pub(crate) fn begin(scope: &str) -> Self {
        Self(dbs(|dbs| {
            let commits = dbs.borrow().get(scope)?.commits()?;
            Some(Watched {
                scope: scope.to_string(),
                before: commits.load(Ordering::Relaxed),
                commits,
            })
        }))
    }

    /// Counts from here on. Call it after a write that is not part of the change,
    /// such as moving a clock. A blind watch stays blind.
    pub(crate) fn restart(&mut self) {
        if let Some(scope) = self.0.as_ref().map(|watched| watched.scope.clone()) {
            *self = Self::begin(&scope);
        }
    }

    /// The reply to an operator whose request failed with `error`.
    pub(crate) fn refusal(&self, error: &anyhow::Error) -> serde_json::Value {
        crate::refusal::body(error.to_string(), self.unchanged())
    }

    /// Whether the database is certainly as it was. The commits of requests that
    /// ran in between count too, so `false` only means that there is no proof.
    pub(crate) fn unchanged(&self) -> bool {
        self.0.as_ref().is_some_and(|watched| {
            dbs(|dbs| {
                dbs.borrow().get(&watched.scope).is_some_and(|cell| {
                    // A database that was opened again counts from zero.
                    cell.commits
                        .get()
                        .is_some_and(|commits| Arc::ptr_eq(commits, &watched.commits))
                        && watched.commits.load(Ordering::Relaxed) == watched.before
                        && cell.connection.is_autocommit()
                        // Writes made while a `RETURNING` cursor is open commit
                        // with its last row, outside any explicit transaction.
                        && !has_uncommitted_write(&cell.connection)
                })
            })
        })
    }
}

impl OpenCell {
    /// The first watch installs the hook, so a cell that no operator reaches
    /// pays nothing for it.
    fn commits(&self) -> Option<Arc<AtomicU64>> {
        if let Some(commits) = self.commits.get() {
            return Some(commits.clone());
        }
        let commits = Arc::new(AtomicU64::new(0));
        let counter = commits.clone();
        self.connection
            .commit_hook(Some(move || {
                counter.fetch_add(1, Ordering::Relaxed);
                false // Let the commit go on.
            }))
            .ok()?;
        Some(self.commits.get_or_init(|| commits).clone())
    }
}

/// Counts a COMMIT that failed. SQLite can refuse one before it calls the hook,
/// but a failed COMMIT must never pass for proof that nothing was written.
pub(super) fn failed(scope: &str) {
    dbs(|dbs| {
        if let Some(commits) = dbs.borrow().get(scope).and_then(|cell| cell.commits.get()) {
            commits.fetch_add(1, Ordering::Relaxed);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn in_cell(name: &str, test: impl FnOnce(&str) -> anyhow::Result<()>) -> anyhow::Result<()> {
        let cells = Cells::default();
        let _installed = cells.install();
        let directory = tempfile::tempdir()?;
        let scope = format!("Counter:{name}");
        open(
            &scope,
            directory.path().join("cell.sqlite").to_str().unwrap(),
        )?;
        run(&scope, "CREATE TABLE parent(id INTEGER PRIMARY KEY)")?;
        run(
            &scope,
            "CREATE TABLE child(parent REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)",
        )?;
        test(&scope)
    }

    fn run(scope: &str, sql: &str) -> anyhow::Result<()> {
        with(scope, |connection| {
            without_sql_authorizer(connection, || connection.execute_batch(sql))
        })
        .context("no database")?
        .map_err(Into::into)
    }

    fn control(scope: &str, action: &str) -> anyhow::Result<()> {
        transaction_control(scope, action, false, "")
            .map(|_| ())
            .map_err(anyhow::Error::msg)
    }

    #[test]
    fn a_refused_or_rolled_back_change_is_proven_absent() -> anyhow::Result<()> {
        in_cell("refused", |scope| {
            let watch = CommitWatch::begin(scope);
            assert!(run(scope, "INSERT INTO missing VALUES(1)").is_err());
            assert!(watch.unchanged());

            control(scope, "start")?;
            run(scope, "INSERT INTO parent VALUES(1)")?;
            assert!(!watch.unchanged(), "the transaction can still commit");
            control(scope, "rollback")?;
            assert!(watch.unchanged());
            Ok(())
        })
    }

    #[test]
    fn every_kind_of_commit_ends_the_proof() -> anyhow::Result<()> {
        in_cell("commits", |scope| {
            for sql in [
                "INSERT INTO parent VALUES(1)",
                "CREATE TABLE later(id)",
                "UPDATE parent SET id=2",
            ] {
                let watch = CommitWatch::begin(scope);
                run(scope, sql)?;
                assert!(!watch.unchanged(), "{sql}");
            }
            let watch = CommitWatch::begin(scope);
            put_json(scope, "key", &serde_json::json!(1))?;
            assert!(!watch.unchanged(), "a key is written outside a transaction");

            let watch = CommitWatch::begin(scope);
            control(scope, "start")?;
            run(scope, "INSERT INTO parent VALUES(3)")?;
            control(scope, "commit")?;
            assert!(!watch.unchanged());
            Ok(())
        })
    }

    #[test]
    fn a_restarted_watch_forgets_what_came_before_and_stays_blind() -> anyhow::Result<()> {
        in_cell("restart", |scope| {
            let mut watch = CommitWatch::begin(scope);
            run(scope, "INSERT INTO parent VALUES(1)")?;
            assert!(!watch.unchanged());
            watch.restart();
            assert!(watch.unchanged());
            run(scope, "INSERT INTO parent VALUES(2)")?;
            assert!(!watch.unchanged());

            let mut blind = CommitWatch::blind();
            blind.restart();
            assert!(!blind.unchanged());
            Ok(())
        })
    }

    #[test]
    fn a_write_that_waits_for_an_open_cursor_is_not_absent() -> anyhow::Result<()> {
        in_cell("cursor", |scope| {
            let insert = "INSERT INTO parent VALUES(1),(2) RETURNING id";
            let (cursor, ..) = sql_cursor_start(scope, insert, &[]).map_err(anyhow::Error::msg)?;
            let watch = CommitWatch::begin(scope);
            run(scope, "UPDATE parent SET id=id+10")?;
            assert_eq!(
                with(scope, |connection| connection.is_autocommit()),
                Some(true),
                "SQLite reports no transaction"
            );
            assert!(!watch.unchanged(), "the cursor's last row commits it");
            while sql_cursor_next(cursor)
                .map_err(anyhow::Error::msg)?
                .0
                .is_some()
            {}
            assert!(!watch.unchanged());
            assert!(CommitWatch::begin(scope).unchanged());
            Ok(())
        })
    }

    #[test]
    fn a_failed_commit_proves_nothing() -> anyhow::Result<()> {
        in_cell("failed", |scope| {
            let watch = CommitWatch::begin(scope);
            control(scope, "start")?;
            run(scope, "INSERT INTO child VALUES(99)")?;
            assert!(control(scope, "commit").is_err(), "the parent is missing");
            control(scope, "rollback")?;
            assert!(!watch.unchanged());
            Ok(())
        })
    }

    #[test]
    fn a_watch_does_not_outlive_its_database() -> anyhow::Result<()> {
        let cells = Cells::default();
        let _installed = cells.install();
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("cell.sqlite");
        let scope = "Counter:reopened";
        open(scope, path.to_str().unwrap())?;
        let watch = CommitWatch::begin(scope);
        assert!(watch.unchanged());
        close(scope);
        assert!(!watch.unchanged());
        open(scope, path.to_str().unwrap())?;
        assert!(CommitWatch::begin(scope).unchanged());
        assert!(!watch.unchanged(), "another connection may have written");
        assert!(!CommitWatch::blind().unchanged());
        assert!(!CommitWatch::begin("Counter:absent").unchanged());
        Ok(())
    }
}
