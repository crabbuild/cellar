// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn bulk_storage_writes_preserve_warm_statements() -> anyhow::Result<()> {
    let cells = Cells::default();
    let _installed = cells.install();
    let directory = tempfile::tempdir()?;
    let scope = "Counter:bulk-cache";
    open(
        scope,
        directory.path().join("cell.sqlite").to_str().unwrap(),
    )?;
    put_json(scope, "count", &serde_json::json!(0))?;
    let read = || -> anyhow::Result<(String, i32)> {
        with(scope, |connection| -> anyhow::Result<_> {
            let mut query = connection.prepare_cached(KV_GET_SQL)?;
            let value = query.query_row([scope, "count"], |row| row.get::<_, String>(0))?;
            Ok((
                value,
                query.get_status(rusqlite::StatementStatus::RePrepare),
            ))
        })
        .unwrap()
    };
    assert_eq!(read()?.1, 0);
    for nested in [false, true] {
        if nested {
            transaction_control(scope, "start", false, "").map_err(anyhow::Error::msg)?;
        }
        for value in 1..=10 {
            put_many_json(scope, &[("count".into(), serde_json::json!(value))])?;
            put_many_serialized(scope, &[("clone".into(), vec![value])])?;
            assert_eq!(delete_many(scope, &["clone".into()])?, 1);
            let (stored, reprepares) = read()?;
            assert_eq!(stored, value.to_string());
            assert_eq!(
                reprepares, 0,
                "bulk operation expired a warm query (nested={nested})"
            );
        }
        if nested {
            transaction_control(scope, "rollback", false, "").map_err(anyhow::Error::msg)?;
        }
    }
    close(scope);
    Ok(())
}

#[test]
fn warm_lists_compile_nothing() -> anyhow::Result<()> {
    let cells = Cells::default();
    let _installed = cells.install();
    let directory = tempfile::tempdir()?;
    let scope = "Counter:list-cache";
    open(
        scope,
        directory.path().join("cell.sqlite").to_str().unwrap(),
    )?;
    for key in ["a/1", "a/2", "a/3", "b/1"] {
        put_json(scope, key, &serde_json::json!(key))?;
    }
    let list = |after: Option<&str>, limit| -> anyhow::Result<Vec<String>> {
        let rows = list_stored_with_options(scope, None, None, after, Some("a/"), limit, false)?;
        Ok(rows.into_iter().map(|(key, _)| key).collect())
    };
    let compiled = with(scope, watch_compilations).unwrap();
    assert_eq!(list(Some("a/0"), Some(1))?, ["a/1"]);
    let warm = compiled.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(list(Some("a/1"), Some(2))?, ["a/2", "a/3"]);
    assert_eq!(list(Some("a/2"), None)?, ["a/3"]);
    assert_eq!(compiled.load(std::sync::atomic::Ordering::Relaxed), warm);
    close(scope);
    Ok(())
}

#[test]
fn allocation_observations_preserve_warm_statements_and_sql_restrictions() -> anyhow::Result<()> {
    let cells = Cells::default();
    let _installed = cells.install();
    let directory = tempfile::tempdir()?;
    let scope = "Counter:allocation-cache";
    open(
        scope,
        directory.path().join("cell.sqlite").to_str().unwrap(),
    )?;
    put_json(scope, "count", &serde_json::json!(42))?;
    with(scope, |connection| -> anyhow::Result<()> {
        let mut query = connection.prepare_cached(KV_GET_SQL)?;
        for _ in 0..10 {
            let (allocated, used) = sql_page_usage(scope).map_err(anyhow::Error::msg)?;
            assert!(allocated >= used && used > 0);
            assert_eq!(sql_database_size(scope).map_err(anyhow::Error::msg)?, used);
            assert_eq!(connection_database_size(connection), used);
            assert!(sql_schema_version(connection) > 0);
            assert_eq!(
                query.query_row([scope, "count"], |row| row.get::<_, String>(0))?,
                "42"
            );
        }
        assert_eq!(query.get_status(rusqlite::StatementStatus::RePrepare), 0);
        Ok(())
    })
    .unwrap()?;
    for query in [
        "PRAGMA page_count",
        "PRAGMA freelist_count",
        "PRAGMA page_size",
        "PRAGMA page_size=8192",
        "PRAGMA auto_vacuum",
        "PRAGMA auto_vacuum=1",
        "SELECT * FROM pragma_page_count()",
        "SELECT * FROM pragma_freelist_count()",
        "SELECT * FROM pragma_page_size()",
        "SELECT * FROM pragma_auto_vacuum()",
    ] {
        assert!(sql_exec(scope, query, &[]).is_err(), "allowed {query}");
        assert!(
            sql_cursor_start(scope, query, &[]).is_err(),
            "cached {query}"
        );
        assert!(
            sql_run(
                scope,
                &SqlRequest::Prepared {
                    sql: query.into(),
                    params: Vec::new(),
                    first: false,
                }
            )
            .is_err(),
            "SQL binding allowed {query}"
        );
    }
    let request = SqlRequest::Batch {
        statements: vec![
            SqlPreparedRequest {
                sql: "SELECT 42".into(),
                params: Vec::new(),
            },
            SqlPreparedRequest {
                sql: "SELECT * FROM __sys_cell_metadata".into(),
                params: Vec::new(),
            },
        ],
    };
    assert!(
        sql_run(scope, &request).is_err(),
        "metadata accounting leaked host authority to the next statement"
    );
    assert!(with(scope, Connection::is_autocommit).unwrap());
    assert!(!USER_SQL.with(std::cell::Cell::get));
    close(scope);
    Ok(())
}

#[test]
fn bulk_failures_rollback_only_their_atomic_boundary() -> anyhow::Result<()> {
    let cells = Cells::default();
    let _installed = cells.install();
    let directory = tempfile::tempdir()?;
    let scope = "Counter:bulk-rollback";
    open(
        scope,
        directory.path().join("cell.sqlite").to_str().unwrap(),
    )?;
    with(scope, |connection| {
        connection.execute_batch(
            "CREATE TRIGGER reject_bulk_insert BEFORE INSERT ON __sys_cell_kv
         WHEN NEW.k='reject' BEGIN SELECT RAISE(ABORT,'rejected bulk insert'); END;
         CREATE TRIGGER reject_bulk_delete BEFORE DELETE ON __sys_cell_kv
         WHEN OLD.k='delete-reject' BEGIN SELECT RAISE(ABORT,'rejected bulk delete'); END;",
        )
    })
    .unwrap()?;
    for nested in [false, true] {
        if nested {
            transaction_control(scope, "start", false, "").map_err(anyhow::Error::msg)?;
            put_json(scope, "outer", &serde_json::json!(42))?;
        }
        assert!(put_many_json(
            scope,
            &[
                ("partial-json".into(), serde_json::json!(1)),
                ("reject".into(), serde_json::json!(2))
            ]
        )
        .is_err());
        assert!(get_stored(scope, "partial-json")?.is_none());
        assert!(put_many_serialized(
            scope,
            &[
                ("partial-clone".into(), vec![1]),
                ("reject".into(), vec![2])
            ]
        )
        .is_err());
        assert!(get_stored(scope, "partial-clone")?.is_none());
        put_many_json(
            scope,
            &[
                ("delete-first".into(), serde_json::json!(1)),
                ("delete-reject".into(), serde_json::json!(2)),
            ],
        )?;
        assert!(delete_many(scope, &["delete-first".into(), "delete-reject".into()]).is_err());
        assert!(get_stored(scope, "delete-first")?.is_some());
        assert!(get_stored(scope, "delete-reject")?.is_some());
        if nested {
            assert!(get_stored(scope, "outer")?.is_some());
            transaction_control(scope, "commit", false, "").map_err(anyhow::Error::msg)?;
        }
        assert!(with(scope, Connection::is_autocommit).unwrap());
        assert!(sql_critical_error(scope).is_none());
    }
    assert!(get_stored(scope, "outer")?.is_some());
    close(scope);
    Ok(())
}

#[test]
fn storage_observations_never_reserve_the_writer() -> anyhow::Result<()> {
    let cells = Cells::default();
    let _installed = cells.install();
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("cell.sqlite");
    let scope = "Counter:reader";
    open(scope, path.to_str().unwrap())?;
    put_many_json(
        scope,
        &[
            ("a".into(), serde_json::json!(1)),
            ("b".into(), serde_json::json!(2)),
        ],
    )?;
    let position = write_position(scope)?;
    let writer = Connection::open(&path)?;
    writer.execute_batch("BEGIN IMMEDIATE")?;
    with(scope, |connection| {
        connection.busy_timeout(std::time::Duration::ZERO)
    })
    .unwrap()?;
    let read = (|| -> anyhow::Result<()> {
        assert!(get_stored(scope, "a")?.is_some());
        assert_eq!(get_many_stored(scope, &["a".into(), "b".into()])?.len(), 2);
        assert!(sql_database_size(scope).map_err(anyhow::Error::msg)? > 0);
        assert!(sql_page_usage(scope).map_err(anyhow::Error::msg)?.0 > 0);
        assert_eq!(write_position(scope)?, position);
        assert!(with(scope, Connection::is_autocommit).unwrap());
        Ok(())
    })();
    writer.execute_batch("ROLLBACK")?;
    read?;
    close(scope);
    Ok(())
}

#[test]
fn storage_transactions_do_not_expire_prepared_queries() -> anyhow::Result<()> {
    let cells = Cells::default();
    let _installed = cells.install();
    let directory = tempfile::tempdir()?;
    let scope = "Counter:transactions";
    open(
        scope,
        directory.path().join("cell.sqlite").to_str().unwrap(),
    )?;
    put_json(scope, "count", &serde_json::json!(0))?;
    with(scope, |connection| -> anyhow::Result<()> {
        let mut statement = connection.prepare_cached(KV_GET_SQL)?;
        for value in 0..10 {
            transaction_control(scope, "start", false, "").map_err(anyhow::Error::msg)?;
            assert_eq!(
                statement.query_row([scope, "count"], |row| row.get::<_, String>(0))?,
                value.to_string()
            );
            connection
                .prepare_cached(KV_PUT_SQL)?
                .execute(rusqlite::params![scope, "count", (value + 1).to_string()])?;
            transaction_control(scope, "commit", false, "").map_err(anyhow::Error::msg)?;
        }
        assert_eq!(
            statement.get_status(rusqlite::StatementStatus::RePrepare),
            0,
            "transaction boundaries expired a warm query"
        );
        Ok(())
    })
    .unwrap()?;
    close(scope);
    Ok(())
}

#[test]
fn transaction_privilege_never_authorizes_application_sql() -> anyhow::Result<()> {
    let cells = Cells::default();
    let _installed = cells.install();
    let directory = tempfile::tempdir()?;
    let scope = "Counter:authority";
    open(
        scope,
        directory.path().join("cell.sqlite").to_str().unwrap(),
    )?;
    // Prime the host's cached BEGIN/COMMIT before trying the same text through
    // the application's separate SQL statement cache.
    transaction_control(scope, "start", false, "").map_err(anyhow::Error::msg)?;
    transaction_control(scope, "commit", false, "").map_err(anyhow::Error::msg)?;
    for sql in [
        "BEGIN IMMEDIATE",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT cells_tx_1",
        "RELEASE cells_tx_1",
        "ATTACH ':memory:' AS other",
        "PRAGMA synchronous=OFF",
        "SELECT * FROM __sys_cell_metadata",
    ] {
        for _ in 0..2 {
            assert!(sql_exec(scope, sql, &[]).is_err(), "accepted {sql}");
            assert!(sql_cursor_start(scope, sql, &[]).is_err(), "cached {sql}");
            as_storage_transaction(|| {
                assert!(sql_exec(scope, sql, &[]).is_err(), "privileged {sql}");
                assert!(
                    sql_cursor_start(scope, sql, &[]).is_err(),
                    "privileged cached {sql}"
                );
            });
        }
    }
    let panic = std::panic::catch_unwind(|| {
        as_storage_transaction(|| panic!("transaction control interrupted"));
    });
    assert!(panic.is_err());
    assert!(!STORAGE_TRANSACTION.with(std::cell::Cell::get));
    assert!(with(scope, |connection| connection.execute_batch("BEGIN"))
        .unwrap()
        .is_err());
    close(scope);
    Ok(())
}

#[test]
fn batch_unwinding_rolls_back_without_leaking_authority() -> anyhow::Result<()> {
    let cells = Cells::default();
    let _installed = cells.install();
    let directory = tempfile::tempdir()?;
    let scope = "Counter:batch-panic";
    open(
        scope,
        directory.path().join("cell.sqlite").to_str().unwrap(),
    )?;
    for nested in [false, true] {
        if nested {
            transaction_control(scope, "start", false, "").map_err(anyhow::Error::msg)?;
            put_json(scope, "outer", &serde_json::json!(42))?;
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            with_mut(scope, |connection| {
                with_storage_batch(connection, |connection| -> anyhow::Result<()> {
                    connection
                        .prepare_cached(KV_PUT_SQL)?
                        .execute([scope, "partial", "1"])?;
                    panic!("interrupt framework batch");
                })
            })
        }));
        assert!(result.is_err());
        assert!(!STORAGE_TRANSACTION.with(std::cell::Cell::get));
        assert!(get_stored(scope, "partial")?.is_none());
        assert!(sql_exec(scope, "SAVEPOINT unauthorized", &[]).is_err());
        if nested {
            assert!(get_stored(scope, "outer")?.is_some());
            transaction_control(scope, "commit", false, "").map_err(anyhow::Error::msg)?;
        }
        assert!(with(scope, Connection::is_autocommit).unwrap());
    }
    as_user_sql(|| {
        let interrupted =
            std::panic::catch_unwind(|| as_framework_sql(|| panic!("metadata interruption")));
        assert!(interrupted.is_err());
        assert!(USER_SQL.with(std::cell::Cell::get));
    });
    assert!(!USER_SQL.with(std::cell::Cell::get));
    close(scope);
    Ok(())
}

#[test]
fn eager_sql_reuses_user_statements_and_refreshes_columns() -> anyhow::Result<()> {
    let cells = Cells::default();
    let _installed = cells.install();
    let directory = tempfile::tempdir()?;
    let scope = "Counter:eager";
    let path = directory.path().join("cell.sqlite");
    open(scope, path.to_str().unwrap())?;
    let exec = |sql: &str, binds: &[serde_json::Value]| {
        sql_exec(scope, sql, binds).map_err(anyhow::Error::msg)
    };
    exec(
        "CREATE TABLE t(n INTEGER UNIQUE); INSERT INTO t VALUES(0)",
        &[],
    )?;
    let prepares = Arc::new(AtomicU64::new(0));
    let observed = prepares.clone();
    with(scope, |c| {
        c.authorizer(Some(move |context: rusqlite::hooks::AuthContext<'_>| {
            observed.fetch_add(1, Ordering::Relaxed);
            authorize_sql(context)
        }))
    })
    .unwrap()?;
    let update = "UPDATE t SET n=n+? RETURNING n";
    assert_eq!(exec(update, &[1.into()])?.2, 1);
    let before = prepares.load(Ordering::Relaxed);
    assert!(before > 0);
    assert_eq!(
        exec(update, &[2.into()])?,
        (vec!["n".into()], vec![vec![serde_json::json!(3)]], 1)
    );
    assert_eq!(prepares.load(Ordering::Relaxed), before);
    assert!(as_read_only_sql(|| exec(update, &[1.into()])).is_err());
    assert!(exec(update, &[]).is_err());
    let query = "SELECT * FROM t";
    assert_eq!(exec(query, &[])?.0, ["n"]);
    exec("ALTER TABLE t ADD COLUMN x BLOB", &[])?;
    let blob = serde_json::json!({"__cellule_bytes":[0,255]});
    exec("UPDATE t SET x=?", std::slice::from_ref(&blob))?;
    let (names, rows, _) = exec(query, &[])?;
    assert_eq!(names, ["n", "x"]);
    assert_eq!(rows, vec![vec![serde_json::json!(3), blob]]);
    assert!(exec("INSERT INTO t VALUES(?,NULL)", &[3.into()]).is_err());
    assert_eq!(exec("INSERT INTO t VALUES(?,NULL)", &[4.into()])?.2, 1);
    close(scope);
    open(scope, path.to_str().unwrap())?;
    assert_eq!(exec(query, &[])?.1.len(), 2);
    close(scope);
    Ok(())
}

#[test]
fn eager_sql_isolated_from_framework_and_busy_cursor() -> anyhow::Result<()> {
    let cells = Cells::default();
    let _installed = cells.install();
    let directory = tempfile::tempdir()?;
    let scope = "Counter:eager-cursor";
    open(
        scope,
        directory.path().join("cell.sqlite").to_str().unwrap(),
    )?;
    set_actor_name(scope, "alice")?;
    let privileged = "SELECT actor_name FROM __sys_cell_metadata WHERE scope=?1";
    assert!(sql_exec(scope, privileged, &[scope.into()]).is_err());
    let query = "SELECT ? AS n UNION ALL SELECT 42";
    let (id, _, _, _, _) =
        sql_cursor_start(scope, query, &[1.into()]).map_err(anyhow::Error::msg)?;
    let (_, rows, _) = sql_exec(scope, query, &[2.into()]).map_err(anyhow::Error::msg)?;
    assert_eq!(rows[0][0], 2);
    assert_eq!(
        sql_cursor_next(id).map_err(anyhow::Error::msg)?.0,
        Some(vec![SqlValue::Integer(42)])
    );
    sql_cursor_close(id);
    let (id, _, _, _, reused) =
        sql_cursor_start(scope, query, &[3.into()]).map_err(anyhow::Error::msg)?;
    assert!(reused);
    sql_cursor_close(id);
    assert!(sql_exec(scope, "SELECT 1; SELECT * FROM __sys_cell_metadata", &[]).is_err());
    close(scope);
    Ok(())
}

#[test]
fn shared_sql_reuses_statements_with_fresh_columns_and_counts() -> anyhow::Result<()> {
    let cells = Cells::default();
    let _installed = cells.install();
    let directory = tempfile::tempdir()?;
    let scope = "Database:shared";
    open(
        scope,
        directory.path().join("cell.sqlite").to_str().unwrap(),
    )?;
    let prepared = |sql: &str, params: &[serde_json::Value]| SqlPreparedRequest {
        sql: sql.into(),
        params: params.to_vec(),
    };
    let run = |sql: &str, params: &[serde_json::Value]| {
        let SqlPreparedRequest { sql, params } = prepared(sql, params);
        let request = SqlRequest::Prepared {
            sql,
            params,
            first: false,
        };
        match sql_run(scope, &request) {
            Ok(SqlResponse::Prepared(result)) => Ok(result),
            Ok(_) => unreachable!("one prepared statement"),
            Err(failure) => Err(anyhow::anyhow!(failure.message)),
        }
    };
    assert!(
        run("CREATE TABLE t(n INTEGER UNIQUE)", &[])?
            .meta
            .changed_db
    );
    let prepares = Arc::new(AtomicU64::new(0));
    let observed = prepares.clone();
    with(scope, |c| {
        c.authorizer(Some(move |context: rusqlite::hooks::AuthContext<'_>| {
            if USER_SQL.with(std::cell::Cell::get) {
                observed.fetch_add(1, Ordering::Relaxed);
            }
            authorize_sql(context)
        }))
    })
    .unwrap()?;

    let insert = "INSERT INTO t(n) VALUES(?)";
    assert!(run(insert, &[1.into()])?.meta.changed_db);
    let before = prepares.load(Ordering::Relaxed);
    assert!(before > 0);
    let meta = run(insert, &[2.into()])?.meta;
    assert_eq!(
        (meta.changes, meta.rows_written, meta.last_row_id),
        (1, 1, 2)
    );
    // A batch and a single request share one program.
    let batch = SqlRequest::Batch {
        statements: vec![prepared(insert, &[3.into()]), prepared(insert, &[4.into()])],
    };
    assert!(sql_run(scope, &batch).is_ok());
    assert_eq!(prepares.load(Ordering::Relaxed), before);

    // A failed run leaves neither its bindings nor a broken program behind.
    assert!(run(insert, &[4.into()]).is_err());
    assert!(run(insert, &[]).is_err());
    assert_eq!(run(insert, &[5.into()])?.meta.changes, 1);
    assert!(!run("UPDATE t SET n=0 WHERE n=99", &[])?.meta.changed_db);

    // Scan counts belong to one run, and columns to the current schema.
    let query = "SELECT * FROM t";
    let first = run(query, &[])?;
    let second = run(query, &[])?;
    assert_eq!((first.rows.len(), first.meta.rows_read), (5, 5));
    assert_eq!((second.rows.len(), second.meta.rows_read), (5, 5));
    assert!(
        run("ALTER TABLE t ADD COLUMN x TEXT DEFAULT 'new'", &[])?
            .meta
            .changed_db
    );
    let widened = run(query, &[])?;
    assert_eq!(widened.columns, ["n", "x"]);
    assert_eq!(widened.rows[0], [serde_json::json!(1), "new".into()]);

    // A read-only request never runs a write that a writer left in the cache.
    let write = SqlRequest::ReadOnly {
        sql: insert.into(),
        params: vec![9.into()],
        first: false,
    };
    assert!(sql_run(scope, &write).is_err());
    assert_eq!(run(query, &[])?.rows.len(), 5);
    assert!(run("SELECT 1; SELECT 2", &[]).is_err());
    assert_eq!(run("SELECT 1;", &[])?.rows.len(), 1);
    assert!(run("  -- nothing", &[]).is_err());
    assert!(with(scope, Connection::is_autocommit).unwrap());
    close(scope);
    Ok(())
}
