// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellar.

// The SQL CLI reads operator input and migration files outside node storage.
#![allow(clippy::disallowed_methods)]
// Reaching stdout past `Output` is what mixed the result rows and the
// summary onto one stream here in the first place.

//! `cellar sql` — run SQL and migrations against a deployed SQL database.
//!
//! A SQL database is a cell, so it is only reachable through the node that owns
//! it. This command accepts explicit managed node entrances or finds the fleet
//! through the node leases in the bucket. It reads the same shared secret and
//! then sends the SQL to a live node's `/runtime/` route, which forwards to the
//! owner. The CLI therefore holds no ownership logic and no SQLite: it reaches
//! the database over the dispatch a Worker's `env.DB` reaches it over.
//!
//! The route is authenticated. A SQL database holds application data and
//! answers arbitrary SQL, and its scope is an HMAC over the database identity
//! rather than a secret. The signed `/do/` route for ordinary cells refuses a
//! SQL scope and sends the caller here, where each statement is bounded.

use std::path::PathBuf;

use anyhow::{anyhow, bail, Context};
use serde_json::Value;

use crate::cli_options::FleetFlags;
use crate::cli_options::FLEET_HELP;
use crate::cli_output::{align, Format, Output, Record};
use crate::note;
use crate::operator_cell::{Fleet, Reachable, Subject};
use std::borrow::Cow;

/// One row of a `sql execute` result set.
///
/// The text is rendered when the set is laid out, because a column's width
/// depends on every row in it. The JSON keeps the column names as keys, so
/// `--json` output is self-describing without the header line.
struct Row {
    object: Value,
    text: String,
}

impl Record for Row {
    fn json(&self) -> Value {
        self.object.clone()
    }

    fn text(&self) -> Cow<'_, str> {
        Cow::Borrowed(&self.text)
    }
}

/// One migration, listed rather than applied.
struct Pending {
    name: String,
}

impl Record for Pending {
    fn json(&self) -> Value {
        serde_json::json!({ "migration": self.name })
    }

    fn text(&self) -> Cow<'_, str> {
        Cow::Borrowed(&self.name)
    }
}

/// A SQL value as a table cell. JSON keeps the real type; this is only the
/// human rendering, so a string prints bare and a null prints as nothing.
fn cell(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

pub async fn run(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(command) = Command::parse(arguments)? else {
        print_help();
        return Ok(());
    };
    let project = crate::deploy::read_sql_project(command.project.clone())?;
    // The declaration, not just the name: `migrations_dir` belongs to the
    // binding, so the directory has to come from the database the command
    // names or one database's migrations reach another.
    let declaration = project
        .databases
        .iter()
        .find(|database| database.database_name == command.database)
        .ok_or_else(|| {
            anyhow!(
                "the project declares no SQL database named {:?}; it declares {}",
                command.database,
                if project.databases.is_empty() {
                    "none".to_string()
                } else {
                    project
                        .databases
                        .iter()
                        .map(|database| format!("{:?}", database.database_name))
                        .collect::<Vec<_>>()
                        .join(", ")
                }
            )
        })?;
    let scope = crate::engine_api::sql_cell_scope(&declaration.database_identity);
    let storage = command.fleet.clone().resolve("cellar sql")?;
    let fleet = Fleet {
        bucket: &storage.bucket,
        endpoint: storage.endpoint.as_deref(),
        region: &storage.region,
        unsafe_public_advertise: command.unsafe_public_advertise,
    };
    let subject = Subject {
        noun: "database",
        source: "sql",
        // A migration on a large table is not a diagnostic ping.
        timeout: std::time::Duration::from_secs(120),
    };
    let database = if command.entrances.is_empty() {
        Reachable::open(fleet, subject, scope, Some(&declaration.database_identity)).await?
    } else {
        Reachable::open_at(
            fleet,
            subject,
            scope,
            Some(&declaration.database_identity),
            command.entrances,
        )
        .await?
    };

    let mut out = Output::new(if command.json {
        Format::Json
    } else {
        Format::Text
    });
    match command.action {
        Action::Execute { command: sql, file } => {
            let source = match (sql, file) {
                (Some(sql), _) => sql,
                (None, Some(file)) => std::fs::read_to_string(&file)
                    .with_context(|| format!("read {}", file.display()))?,
                (None, None) => unreachable!("parse refuses neither --command nor --file"),
            };
            let result = database.exec(&source, declaration).await?;
            // The rows, not only the count: an operator running a SELECT is
            // asking for its result, and `wrangler sql execute` prints it.
            for (index, set) in result
                .get("results")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .enumerate()
            {
                let columns: Vec<String> = set
                    .get("columns")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect();
                let values: Vec<Vec<Value>> = set
                    .get("rows")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_array)
                    .map(|row| row.to_vec())
                    .collect();
                let cells: Vec<Vec<String>> = values
                    .iter()
                    .map(|row| row.iter().map(cell).collect())
                    .collect();
                let (header, rule, lines) = align(&columns, &cells);
                // A blank line between result sets, so several statements
                // read as several tables rather than one ragged one.
                if index > 0 {
                    out.header("")?;
                }
                out.header(&header)?;
                out.header(&rule)?;
                for (row, text) in values.iter().zip(lines) {
                    let object =
                        Value::Object(columns.iter().cloned().zip(row.iter().cloned()).collect());
                    out.row(&Row { object, text })?;
                }
            }
            // stderr, not stdout. This line used to follow the rows on the
            // same stream, so `cellar sql execute | jq` parsed prose.
            let count = result
                .get("count")
                .and_then(Value::as_u64)
                .unwrap_or_default();
            let milliseconds = result
                .get("duration")
                .and_then(Value::as_f64)
                .unwrap_or_default();
            // "0.00 sec" reads as a missing measurement rather than a fast
            // statement, the same way "0.0s" did on a listing summary.
            let took = if milliseconds < 1000.0 {
                format!("{}ms", milliseconds.round() as u64)
            } else {
                format!("{:.2} sec", milliseconds / 1000.0)
            };
            note!("Executed {count} statement(s) in {took}");
        }
        Action::Postgres(action) => {
            anyhow::ensure!(
                declaration.engine == crate::application::sql::Engine::Pglite,
                "PostgreSQL maintenance requires a PGlite database"
            );
            let object = database
                .call(serde_json::json!({"engine":"pglite", "maintenance":action}))
                .await?;
            let text = serde_json::to_string_pretty(&object)?;
            out.row(&Row { object, text })?;
        }
        Action::MigrationsList => {
            let pending = database.pending(declaration).await?;
            if pending.is_empty() {
                note!("No migrations to apply.");
                return out.finish();
            }
            note!("Migrations to be applied:");
            for migration in &pending {
                out.row(&Pending {
                    name: migration.name.clone(),
                })?;
            }
        }
        Action::MigrationsApply => {
            let pending = database.pending(declaration).await?;
            if pending.is_empty() {
                note!("No migrations to apply.");
                return out.finish();
            }
            for migration in pending {
                database.apply(&migration, declaration).await?;
                // Applying is an action, not data: its progress belongs on
                // stderr so a redirect of the listing stays parseable.
                note!("Applied {}", migration.name);
            }
        }
    }
    out.finish()
}

struct Migration {
    name: String,
    sql: String,
}

/// One entrance into the fleet: a node's address and the identity a request
/// to it must be signed for.
impl Reachable {
    async fn exec(
        &self,
        source: &str,
        declaration: &crate::deploy::SqlDeclaration,
    ) -> anyhow::Result<Value> {
        if declaration.engine == crate::application::sql::Engine::Pglite {
            return self
                .call(serde_json::json!({"engine":"pglite","exec":{"sql":source}}))
                .await;
        }
        // `rows: true` is the CLI's difference from the Worker binding's
        // exec(): the operator asked to see the result, not only the count.
        self.call(serde_json::json!({ "exec": { "sql": source, "rows": true } }))
            .await
    }

    /// Every migration file the database has not recorded, in wrangler's
    /// order. The bookkeeping table is the binding's `migrations_table`,
    /// validated at config read and accessed through the protected ledger API.
    async fn pending(
        &self,
        declaration: &crate::deploy::SqlDeclaration,
    ) -> anyhow::Result<Vec<Migration>> {
        let directory = declaration.migrations_dir.as_deref().ok_or_else(|| {
            anyhow!(
                "this project.json declares several SQL databases using the same engine. \
                 Set `migrations_dir` on each binding for {:?}",
                declaration.database_name
            )
        })?;
        let on_disk = read_migrations(directory)?;
        let history = if declaration.engine == crate::application::sql::Engine::Pglite {
            self.call(serde_json::json!({"engine":"pglite","migrations":{}}))
                .await?
        } else {
            self.call(serde_json::json!({"migrations": {"table": declaration.migrations_table}}))
                .await?
        };
        let applied = history
            .get("names")
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow!("the database reply carried no migration history"))?
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect::<std::collections::BTreeSet<_>>();
        Ok(on_disk
            .into_iter()
            .filter(|migration| !applied.contains(&migration.name))
            .collect())
    }

    /// The cell applies the file and records it in one transaction, so a
    /// migration that fails part-way rolls back whole and a re-run starts
    /// clean. The CLI sends the file and the name separately and joins no SQL:
    /// the name reaches the bookkeeping row as a bound parameter, and a file
    /// that ends in a comment or an unterminated statement is refused by the
    /// cell rather than repaired by a guess here.
    async fn apply(
        &self,
        migration: &Migration,
        declaration: &crate::deploy::SqlDeclaration,
    ) -> anyhow::Result<()> {
        if declaration.engine == crate::application::sql::Engine::Pglite {
            self.call(serde_json::json!({"engine":"pglite","migrate":{"name":migration.name,"sql":migration.sql}})).await
                .with_context(||format!("apply {}",migration.name))?;
            return Ok(());
        }
        let table = &declaration.migrations_table;
        self.call(serde_json::json!({
            "migrate": { "name": migration.name, "sql": migration.sql, "table": table },
        }))
        .await
        .with_context(|| format!("apply {}", migration.name))?;
        Ok(())
    }
}

fn has_sql_extension(path: &std::path::Path) -> bool {
    path.extension()
        .and_then(std::ffi::OsStr::to_str)
        .is_some_and(|extension| extension.eq_ignore_ascii_case("sql"))
}

fn read_migrations(directory: &std::path::Path) -> anyhow::Result<Vec<Migration>> {
    if !directory.exists() {
        bail!(
            "no migrations directory at {}; create it, or set `migrations_dir` \
             on the sql_databases entry",
            directory.display()
        );
    }
    let mut migrations = Vec::new();
    for entry in
        std::fs::read_dir(directory).with_context(|| format!("read {}", directory.display()))?
    {
        let path = entry?.path();
        // A directory is never a migration, whatever it is named — but a
        // directory HOLDING migrations is a layout this command does not
        // read, and skipping it silently would apply half a schema.
        if path.is_dir() {
            let nested = std::fs::read_dir(&path)
                .map(|entries| {
                    entries
                        .flatten()
                        .any(|entry| has_sql_extension(&entry.path()))
                })
                .unwrap_or(false);
            if nested {
                bail!(
                    "{} holds .sql files, and cellar reads migrations from a flat \
                     directory only; move them into {} itself",
                    path.display(),
                    directory.display()
                );
            }
            continue;
        }
        if !has_sql_extension(&path) {
            continue;
        }
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| anyhow!("migration {} has a non-UTF-8 name", path.display()))?
            .to_string();
        let sql =
            std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
        migrations.push(Migration { name, sql });
    }
    // Wrangler orders migrations by their numeric prefix, not by the file
    // name as text: `10_` runs after `9_`, where a text sort runs it first
    // and the ALTERs land before the CREATE they depend on. A file without
    // the prefix has no place in that order, so it is refused rather than
    // guessed about.
    let mut ordered = Vec::with_capacity(migrations.len());
    for migration in migrations {
        let digits: String = migration
            .name
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        if digits.is_empty() {
            bail!(
                "migration {:?} has no numeric prefix; wrangler names migrations \
                 NNNN_description.sql, and the prefix is the application order",
                migration.name
            );
        }
        // A parse failure past this point is overflow, not absence: 20 or
        // more digits do not fit a u64. Reporting that as "no numeric
        // prefix" sent the operator to rename a file that plainly starts
        // with digits.
        let number: u64 = digits.parse().map_err(|_| {
            anyhow!(
                "migration {:?} has a numeric prefix that does not fit in an \
                 unsigned 64-bit number; use a shorter prefix",
                migration.name
            )
        })?;
        ordered.push((number, migration));
    }
    ordered.sort_by(|left, right| (left.0, &left.1.name).cmp(&(right.0, &right.1.name)));
    Ok(ordered
        .into_iter()
        .map(|(_, migration)| migration)
        .collect())
}

/// Every node with an unexpired lease and a usable address, as (id, address).
/// The id is not decoration: a peer signature binds the node it is addressed
/// to. Any of them will do, because the route forwards to the owner, so the
/// CLI does not resolve ownership and cannot race a cell that moves while it
/// works. They are all returned rather than only the first, because a lease
/// outlives the node that wrote it and a draining node keeps its lease while
/// it refuses work.
enum Action {
    /// Exactly one of the two, enforced at parse.
    Execute {
        command: Option<String>,
        file: Option<PathBuf>,
    },
    Postgres(String),
    MigrationsList,
    MigrationsApply,
}

struct Command {
    action: Action,
    database: String,
    project: Option<PathBuf>,
    fleet: FleetFlags,
    json: bool,
    unsafe_public_advertise: bool,
    entrances: Vec<(String, String)>,
}

impl Command {
    fn parse(arguments: Vec<String>) -> anyhow::Result<Option<Self>> {
        let mut arguments = arguments.into_iter().peekable();
        let Some(first) = arguments.next() else {
            return Ok(None);
        };
        let action = match first.as_str() {
            "--help" | "-h" | "help" => return Ok(None),
            "execute" => None,
            "postgres" => match arguments.next().as_deref() {
                Some("--help" | "-h" | "help") => return Ok(None),
                Some(action @ ("status" | "checkpoint" | "snapshot")) => {
                    Some(Action::Postgres(action.into()))
                }
                _ => bail!("expected PostgreSQL status, checkpoint or snapshot"),
            },
            // An option in the subcommand slot means the subcommand is
            // missing, not that the option names one. Reporting `--bucket` as
            // an unknown subcommand would send an operator looking for a
            // spelling mistake they did not make.
            "migrations" => match arguments.next().as_deref() {
                Some("apply") => Some(Action::MigrationsApply),
                Some("list") => Some(Action::MigrationsList),
                Some(other) if !other.starts_with('-') => {
                    bail!("unknown `cellar sql migrations` subcommand: {other}")
                }
                _ => bail!("`cellar sql migrations` needs `apply` or `list`"),
            },
            other => bail!("unknown `cellar sql` subcommand: {other}"),
        };
        let database = arguments
            .next()
            .filter(|value| !value.starts_with('-'))
            .ok_or_else(|| anyhow!("cellar sql needs a database name"))?;

        let mut sql = None;
        let mut file = None;
        let mut project = None;
        let mut fleet = FleetFlags::default();
        let mut json = false;
        let mut unsafe_public_advertise = false;
        let mut entrances = Vec::new();
        while let Some(argument) = arguments.next() {
            let mut value = |flag: &str| {
                arguments
                    .next()
                    .ok_or_else(|| anyhow!("{flag} requires a value"))
            };
            match argument.as_str() {
                "--command" => sql = Some(value("--command")?),
                "--file" => file = Some(PathBuf::from(value("--file")?)),
                "--json" => json = true,
                "--unsafe-public-advertise" => unsafe_public_advertise = true,
                "--entrance" => entrances.push(value("--entrance")?),
                "--help" | "-h" => return Ok(None),
                other => {
                    // The fleet flags are shared, so `--bucket gs://name`
                    // resolves here exactly as it does for every other
                    // command rather than through a second copy of the rule.
                    if fleet.consume(other, &mut value)? {
                        continue;
                    }
                    if other.starts_with('-') {
                        bail!("unknown option: {other}; run `cellar sql --help` for usage")
                    }
                    project = Some(PathBuf::from(other));
                }
            }
        }
        anyhow::ensure!(
            entrances.len() <= 32,
            "at most 32 SQL entrances may be configured"
        );
        let mut nodes = std::collections::BTreeSet::new();
        let entrances = entrances
            .into_iter()
            .map(|value| -> anyhow::Result<_> {
                let (node, address) = value
                    .split_once('=')
                    .context("--entrance requires NODE=HOST:PORT")?;
                let address = address.trim();
                crate::machine::validate_node_name(node)?;
                anyhow::ensure!(nodes.insert(node.to_owned()), "duplicate SQL entrance node");
                let advertise = crate::startup::parse_advertise(address)?;
                anyhow::ensure!(
                    !advertise.is_public_ip() || unsafe_public_advertise,
                    "public SQL entrance requires --unsafe-public-advertise"
                );
                Ok((node.to_owned(), address.to_owned()))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let action = match action {
            Some(action) => {
                // Accepting the flag and ignoring it would tell an operator
                // their SQL ran when nothing read it.
                if sql.is_some() || file.is_some() {
                    if matches!(action, Action::Postgres(_)) {
                        bail!("PostgreSQL maintenance takes no --command or --file");
                    }
                    bail!(
                        "`cellar sql migrations` takes no --command or --file; \
                         migrations come from the migrations directory"
                    );
                }
                action
            }
            None => {
                if sql.is_some() == file.is_some() {
                    bail!("cellar sql execute requires exactly one of --command or --file");
                }
                Action::Execute { command: sql, file }
            }
        };
        Ok(Some(Self {
            action,
            database,
            project,
            // Resolution is deferred to `run`, so the missing-bucket message
            // is the one every command shares.
            fleet: fleet.with_environment(),
            json,
            unsafe_public_advertise,
            entrances,
        }))
    }
}

pub fn print_help() {
    let text = format!(
        r#"cellar sql — run SQL and migrations against a deployed SQL database

USAGE:
  cellar sql execute DATABASE (--command SQL | --file PATH) [PROJECT] --bucket NAME
  cellar sql migrations apply DATABASE [PROJECT] --bucket NAME
  cellar sql migrations list  DATABASE [PROJECT] --bucket NAME
  cellar sql postgres (status | checkpoint | snapshot) DATABASE [PROJECT] --bucket NAME

DATABASE is the `database_id` of an SQL binding in a native project.json, or a
`database_name` that `sql_databases` declares in a wrangler.jsonc. PROJECT is
that file or its directory, and defaults to the working directory. Wrangler's
file wins in a directory that holds both. Its `database_id` is the stable
database identity; without one, cellar uses the `database_name`.

cellar sql signs each request with the peer secret in the configured bucket.
Use --entrance NODE=HOST:PORT for managed Raft nodes without Fleet node leases;
repeat it for alternate entrances. Each node routes to the database's group.
Without explicit entrances, cellar discovers live node leases in the bucket.
Timeouts and unknown mutation outcomes are never retried automatically.

Migration files use `NNNN_description.sql` and run in numeric order. The `sql`
extension is ASCII case-insensitive. A native project defaults to `migrations/`
for one SQLite database and `migrations-postgres/` for one PGlite database.
For multiple databases using the same engine, set `migrations_dir` on each
binding in project.json. All aliases must agree on the directory.

`postgres status` reports the current owner's durability and recovery counters.
`postgres checkpoint` requests a checkpoint. `postgres snapshot` publishes
a new recovery point. Both can stall requests.

In a wrangler.jsonc, `migrations_dir` on the
sql_databases entry moves the directory, and `migrations_table` renames the
bookkeeping table. cellar records applied migrations in that table
(`__sys_sql_migrations` by default). Custom names must start with
`__sys_sql_migrations_`. History is accessed through the protected ledger API.

`execute` prints a table, and every message goes to stderr, so its stdout
carries only result rows. Pass --json for one JSON object per row.

OPTIONS:
  --command SQL       SQL to run; several statements are permitted
  --file PATH         Read the SQL from a file instead
  --json              Print one JSON object per row instead of a table
  --entrance NODE=HOST:PORT
                      Explicit authenticated node entrance; repeat up to 32 times
{FLEET_HELP}
  --unsafe-public-advertise
                      Permit a node whose advertised address is a public IP
  -h, --help          Show this help"#
    );
    let _ = Output::new(Format::Text).help(&text);
}
