// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Run a fixed Linux job in a disposable guest and keep its output in a Cellar cell.

mod host;

use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::sdk::{http::Response, Cell, Context, HandlerFuture, Invocation, Output};
use cellar_container::{
    unkernel::{Config, Image, Unkernel},
    Adapter, Limits, Operation, Ownership,
};
use host::{Host, CLASS};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};

// Only this program supplies shell source. The guest file must be fresh on every run.
const SCRIPT: &str = r#"test ! -e /tmp/scores
printf '12\n18\n25\n' > /tmp/scores
uname -s
total=0
while read -r score; do total=$((total + score)); done < /tmp/scores
printf 'total=%d\n' "$total"
printf 'processed %s scores\n' "$(wc -l < /tmp/scores)" >&2"#;

struct JobLog {
    adapter: Option<Adapter>,
}

impl JobLog {
    async fn run(&self, context: &Context) -> Result<Value> {
        let session = self.adapter.as_ref().context("compute disabled")?.session();
        let limits = Limits {
            max_body_bytes: 4096,
        };
        session
            .execute(context, Operation::Start, json!({"options": {}}), &limits)
            .await?;
        let output = session
            .execute(
                context,
                Operation::ExecOutput,
                json!({"options": {"cmd": ["sh", "-ec", SCRIPT]}, "max_bytes": 4096}),
                &limits,
            )
            .await;
        // Await cleanup even when execution failed. Never replay the command.
        let cleanup = session
            .execute(context, Operation::Destroy, json!({}), &limits)
            .await;
        let output = output?;
        cleanup?;
        Ok(output)
    }
}

impl Cell for JobLog {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            // This SQLite database belongs to the named cell, outside guest RAM.
            let storage = context.storage()?;
            storage.sql(
                "CREATE TABLE IF NOT EXISTS runs (
                    id INTEGER PRIMARY KEY, stdout TEXT NOT NULL,
                    stderr TEXT NOT NULL, exit_code INTEGER NOT NULL
                )",
                &[],
            )?;
            let (columns, rows, _) = match request.method.as_str() {
                "POST" => {
                    let result = self.run(&context).await?;
                    let text = |key: &str| -> Result<Value> {
                        let encoded = result[key].as_str().context("missing command stream")?;
                        Ok(Value::String(String::from_utf8(STANDARD.decode(encoded)?)?))
                    };
                    let code = result["exit_code"].as_i64().context("missing exit code")?;
                    storage.sql(
                        "INSERT INTO runs (stdout, stderr, exit_code) VALUES (?, ?, ?)
                         RETURNING id, stdout, stderr, exit_code",
                        &[text("stdout")?, text("stderr")?, code.into()],
                    )?
                }
                "GET" => storage.sql(
                    "SELECT id, stdout, stderr, exit_code FROM runs ORDER BY id DESC LIMIT 10",
                    &[],
                )?,
                _ => anyhow::bail!("unsupported request"),
            };
            let records: Vec<Value> = rows
                .into_iter()
                .map(|row| Value::Object(columns.iter().cloned().zip(row).collect()))
                .collect();
            Ok(Output::Http(
                Response::from_json(&records)?.into_http(&context)?,
            ))
        })
    }
}

fn main() -> Result<()> {
    const USAGE: &str = "usage: native-unkernel run [DATA_DIR] [KERNEL] | history [DATA_DIR]";
    let mut args = std::env::args_os().skip(1);
    let action = args.next().context(USAGE)?;
    let directory = args
        .next()
        .map(PathBuf::from)
        .unwrap_or_else(|| "examples/.cellar/native-unkernel".into());
    let adapter =
        match action.to_str() {
            Some("run") => {
                let kernel = args
                    .next()
                    .map(PathBuf::from)
                    .unwrap_or_else(|| "tools/qualification/unkernel/unkernel.wasm".into());
                ensure!(args.next().is_none(), USAGE);
                #[expect(
                    clippy::disallowed_methods,
                    reason = "The CLI loads the operator's kernel before the Cellar node starts"
                )]
                let bytes = std::fs::read(&kernel).with_context(|| {
                    format!(
                        "read {} (run python3 tools/qualification/unkernel/fetch.py first)",
                        kernel.display()
                    )
                })?;
                let image = Arc::new(Image::compile(&bytes)?);
                let config = Config::wasmtime(CLASS, image, Ownership::LocalChecksAndExpiry)?
                    .limits(1, 96, Duration::from_secs(60))?;
                Some(Adapter::new(Arc::new(Unkernel::new(config))))
            }
            Some("history") if args.next().is_none() => None,
            _ => anyhow::bail!(USAGE),
        };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    let records = runtime.block_on(async {
        let method = if adapter.is_some() { "POST" } else { "GET" };
        let host = Host::start(directory, 1, move || {
            Arc::new(JobLog {
                adapter: adapter.clone(),
            })
        })
        .await?;
        let result = host.call("demo", method).await;
        host.shutdown().await?;
        result
    })?;
    cellar::cli_output::Output::new(cellar::cli_output::Format::Text)
        .line(format_args!("{}", serde_json::to_string_pretty(&records)?))?;
    Ok(())
}
