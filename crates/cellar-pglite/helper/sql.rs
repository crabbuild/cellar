// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The native role enforces object privileges. A separate syntax allowlist
//! limits session state and utility commands before PostgreSQL parses SQL.

use super::{budget::Budget, native::Backend, protocol::Failure};
use anyhow::{bail, ensure, Result};
use cellar_pglite::{
    Outcome, Query, ResultSet, Statement, Value, MAX_FRAME, MAX_ROWS, MAX_SQL_BYTES, MAX_STATEMENTS,
};
use sqlparser::{
    ast::{AlterTableOperation as Alter, ObjectType, Statement as Ast},
    dialect::PostgreSqlDialect,
    parser::Parser,
};

fn validate(sql: &str, read_only: bool) -> Result<bool> {
    ensure!(sql.len() <= MAX_SQL_BYTES, "SQL statement too large");
    let parsed = Parser::parse_sql(&PostgreSqlDialect {}, sql)
        .map_err(|_| anyhow::anyhow!("unsupported or invalid PostgreSQL syntax"))?;
    let [statement] = parsed.as_slice() else {
        bail!("one PostgreSQL statement required")
    };
    let allowed = match statement {
        Ast::Query(_) => true,
        _ if read_only => false,
        Ast::Insert(_)
        | Ast::Update(_)
        | Ast::Delete(_)
        | Ast::CreateIndex(_)
        | Ast::Merge(_)
        | Ast::Truncate(_) => true,
        Ast::CreateView(view) => !view.temporary && !view.materialized,
        Ast::CreateTable(table) => {
            !table.temporary
                && !table.external
                && !table.transient
                && !table.volatile
                && table.on_commit.is_none()
        }
        Ast::AlterTable(table) => table.operations.iter().all(|op| {
            matches!(
                op,
                Alter::AddColumn { .. }
                    | Alter::AddConstraint { .. }
                    | Alter::DropColumn { .. }
                    | Alter::DropConstraint { .. }
                    | Alter::RenameColumn { .. }
                    | Alter::RenameTable { .. }
            )
        }),
        Ast::Drop {
            object_type: ObjectType::Table | ObjectType::Index | ObjectType::View,
            temporary: false,
            ..
        } => true,
        _ => false,
    };
    ensure!(
        allowed,
        "PostgreSQL statement not permitted in this operation"
    );
    Ok(matches!(
        statement,
        Ast::Insert(_) | Ast::Update(_) | Ast::Delete(_) | Ast::Merge(_)
    ))
}

pub fn bootstrap(db: &mut Backend) -> Result<()> {
    for sql in [
        "CREATE ROLE cellar_app NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS",
        "REVOKE CREATE, TEMPORARY ON DATABASE postgres FROM PUBLIC",
        "REVOKE ALL ON SCHEMA public FROM PUBLIC",
        "CREATE SCHEMA app",
        "GRANT USAGE, CREATE ON SCHEMA app TO cellar_app",
        "CREATE SCHEMA cellar_private",
        "REVOKE ALL ON SCHEMA cellar_private FROM PUBLIC",
        "CREATE TABLE cellar_private.history (name text PRIMARY KEY, seq bigint GENERATED ALWAYS AS IDENTITY)",
        "CREATE TABLE cellar_private.boundary (singleton bool PRIMARY KEY CHECK (singleton), ticket bigint NOT NULL)",
        "INSERT INTO cellar_private.boundary VALUES (true,0)",
    ] {
        db.control(sql)?;
    }
    // Only built-in functions exist at bootstrap. Let PostgreSQL quote
    // their signatures, before application SQL is admitted. No procedural
    // language extension needs to load in the private helper.
    let functions=db.text(r#"SELECT string_agg(oid::regprocedure::text,',') FROM pg_catalog.pg_proc
              WHERE pronamespace='pg_catalog'::regnamespace AND prokind='f'
              AND (proname IN ('set_config','setseed','load_extension','loread','lowrite',
                 'loopen','loclose','lo_create','lo_creat','lo_unlink','lo_put','lo_get',
                 'lo_from_bytea','lo_import','lo_export','pg_notify')
                OR proname ~ '^pg_(advisory|try_advisory|sleep|read_|stat_file|ls_|terminate_|cancel_|reload_|rotate_|log_|create_|drop_|replication_|logical_|switch_|promote|wal_|backup_|export_|import_|start_|stop_|snapshot_|control_|write_|sync_|set_)')
        "#)?;
    db.control(&format!(
        "REVOKE EXECUTE ON FUNCTION {functions} FROM PUBLIC"
    ))?;
    Ok(())
}

fn restrict(db: &mut Backend) -> Result<()> {
    db.control("SET LOCAL SESSION AUTHORIZATION cellar_app")?;
    db.control("SET LOCAL search_path=app")?;
    Ok(())
}

pub fn verify_role(db: &mut Backend) -> Result<()> {
    // Standalone startup does not populate the session_authorization GUC.
    // Establish a rollback target before the first SET LOCAL.
    db.control("SET SESSION AUTHORIZATION postgres")?;
    db.control("BEGIN")?;
    restrict(db)?;
    let safe = db.text(
        "SELECT (current_user = 'cellar_app' AND session_user = 'cellar_app' AND
        current_setting('is_superuser')='off' AND
        NOT has_schema_privilege('cellar_private','USAGE') AND
        NOT has_database_privilege(current_database(),'TEMPORARY') AND
        NOT has_function_privilege('pg_catalog.set_config(text,text,boolean)','EXECUTE') AND
        NOT has_function_privilege('pg_catalog.pg_read_file(text)','EXECUTE'))::text",
    )?;
    ensure!(
        safe == "true",
        "helper could not establish the restricted SQL role"
    );
    db.control("ROLLBACK")?;
    ensure!(
        db.text("SELECT current_user::text")? == "postgres",
        "lost control authority"
    );
    Ok(())
}

fn run(db: &mut Backend, q: &Query, migration: Option<String>) -> Result<(Vec<ResultSet>, bool)> {
    ensure!(
        (1..=MAX_STATEMENTS).contains(&q.statements.len()),
        "invalid PostgreSQL batch size"
    );
    let mut plain_dml = migration.is_none();
    for stmt in &q.statements {
        plain_dml &= validate(&stmt.sql, q.read_only)?;
    }
    restrict(db)?;
    let mut results = Vec::new();
    let mut bytes = 0;
    let mut rows = 0;
    for stmt in &q.statements {
        let result = db.run(stmt)?;
        rows += result.rows.len();
        ensure!(rows <= MAX_ROWS, "PostgreSQL batch row limit exceeded");
        if migration.is_none() {
            bytes += serde_json::to_vec(&result)?.len();
            ensure!(
                bytes <= MAX_FRAME - 4096,
                "PostgreSQL batch response too large"
            );
            results.push(result);
        }
    }
    db.control("SET LOCAL SESSION AUTHORIZATION postgres")?;
    db.control("SET LOCAL search_path=pg_catalog")?;
    if !q.read_only {
        ensure!(db.text("SELECT (NOT EXISTS (SELECT 1 FROM pg_class WHERE relpersistence <> 'p' AND relnamespace='app'::regnamespace))::text")?=="true","only permanent objects are supported");
        if let Some(name) = migration {
            ensure!(
                !name.is_empty() && name.len() <= 256,
                "invalid migration name"
            );
            let mut record = Statement::new("INSERT INTO cellar_private.history(name) VALUES($1)");
            record.params.push(Value::Text(name));
            db.run(&record)?;
        }
        db.control("UPDATE cellar_private.boundary SET ticket=ticket+1")?;
    }
    Ok((results, plain_dml))
}

/// Once COMMIT has been submitted, errors propagate out of the process.
/// Only a confirmed rollback is safe to report as a refusal.
pub fn transaction(
    db: &mut Backend,
    budget: &mut Budget,
    q: Query,
    migration: Option<String>,
) -> Result<Outcome> {
    let start = std::time::Instant::now();
    db.control(if q.read_only {
        "BEGIN READ ONLY"
    } else {
        "BEGIN"
    })?;
    let result = run(db, &q, migration);
    budget.timing.sql_us = start.elapsed().as_micros() as u64;
    let result = result.and_then(|(results, plain_dml)| {
        if !q.read_only {
            budget.check_write(db, plain_dml)?;
        }
        Ok(results)
    });
    match result {
        Ok(results) => {
            let start = std::time::Instant::now();
            ensure!(
                db.control("COMMIT")?.command == "COMMIT",
                "unexpected commit response"
            );
            let position = super::position(db)?;
            if !q.read_only {
                budget.check_flush(position.flushed)?;
            }
            budget.timing.commit_us = start.elapsed().as_micros() as u64;
            Ok(Outcome::Applied { position, results })
        }
        Err(e) => {
            ensure!(
                db.control("ROLLBACK")?.command == "ROLLBACK",
                "rollback failed"
            );
            let code = e
                .downcast_ref::<Failure>()
                .map_or("SQL_ERROR", |f| &f.code)
                .to_owned();
            // PostgreSQL can retain uncommitted WAL, or empty relation
            // pages, even after a confirmed rollback. Fence that working
            // copy so another transaction cannot carry it into the archive.
            let rebuild = !q.read_only && budget.check_write(db, false).is_err();
            Ok(Outcome::Refused {
                rebuild,
                code,
                message: e.to_string(),
            })
        }
    }
}

/// Preserve the operator's source, including quoted semicolons. Each piece
/// still goes through both the allowlist and PostgreSQL's single Parse.
fn split_script(source: &str) -> Result<Vec<Statement>> {
    use sqlparser::tokenizer::{Token, Tokenizer};
    ensure!(source.len() <= MAX_SQL_BYTES, "PostgreSQL script too large");
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, source)
        .tokenize_with_location()
        .map_err(|_| anyhow::anyhow!("invalid PostgreSQL script"))?;
    let mut statements = Vec::new();
    let mut chars = source.char_indices();
    let mut line = 1;
    let mut column = 1;
    let mut start = 0;
    let mut content = false;
    for token in tokens {
        match token.token {
            Token::Whitespace(_) => continue,
            Token::SemiColon => {
                let mut end = None;
                for (offset, c) in chars.by_ref() {
                    let here = (line, column);
                    if c == '\n' {
                        line += 1;
                        column = 1;
                    } else {
                        column += 1;
                    }
                    if here == (token.span.start.line, token.span.start.column) {
                        ensure!(c == ';', "invalid SQL script separator");
                        end = Some(offset);
                        break;
                    }
                }
                let end = end.ok_or_else(|| anyhow::anyhow!("missing SQL script separator"))?;
                if content {
                    statements.push(Statement::new(&source[start..end]));
                }
                start = end + 1;
                content = false;
            }
            _ => content = true,
        }
    }
    if content {
        statements.push(Statement::new(&source[start..]));
    }
    Ok(statements)
}

pub fn script(
    db: &mut Backend,
    budget: &mut Budget,
    migration: Option<String>,
    source: &str,
) -> Result<Outcome> {
    let statements = match split_script(source) {
        Ok(statements) => statements,
        Err(e) => {
            return Ok(Outcome::Refused {
                rebuild: false,
                code: "SQL_ERROR".into(),
                message: e.to_string(),
            })
        }
    };
    transaction(
        db,
        budget,
        Query {
            statements,
            read_only: false,
        },
        migration,
    )
}
