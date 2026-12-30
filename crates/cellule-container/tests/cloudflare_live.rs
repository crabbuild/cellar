// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Live qualification of the Cloudflare provider against a deployed gateway.
//!
//! Ignored by default: it creates billable Cloudflare Containers and a
//! snapshot. Deploy `examples/cloudflare-sandbox-gateway`, then run:
//!
//! ```sh
//! CELLULE_CLOUDFLARE_GATEWAY=https://<worker>.<subdomain>.workers.dev/ \
//! CELLULE_CLOUDFLARE_TOKEN_FILE=/path/to/gateway-secret \
//! cargo nextest run -p cellule-container --test cloudflare_live --run-ignored ignored-only
//! ```
//!
//! Every step runs through a real Cellule node, the durable binding journal and
//! the native output gate, as an application would.
#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::*;
use cellule_container::{cloudflare, Adapter, Limits, Operation, Ownership, Validation};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;

const MARKER: &str = "/root/cellule-live/marker";
const SERVED: &str = "/usr/local/lib/python3.13";

struct Root {
    adapter: Adapter,
}

fn decode(value: &Value) -> Result<Vec<u8>> {
    Ok(STANDARD.decode(value.as_str().context("expected base64")?)?)
}

/// Drain one stream of an interactive process until EOF, or until `until`.
async fn drain(
    session: &cellule_container::Session,
    context: &Context,
    operation: Operation,
    id: &str,
    until: Option<&[u8]>,
) -> Result<Vec<u8>> {
    let limits = Limits {
        max_body_bytes: 65_536,
    };
    let mut output = Vec::new();
    loop {
        let started = std::time::Instant::now();
        let chunk = decode(
            &session
                .execute(context, operation, json!({"id":id}), &limits)
                .await?,
        )?;
        eprintln!(
            "    {} {id}: {} bytes in {:.2}s",
            operation.name(),
            chunk.len(),
            started.elapsed().as_secs_f64()
        );
        if chunk.is_empty() {
            return Ok(output);
        }
        output.extend(chunk);
        if until.is_some_and(|marker| output.windows(marker.len()).any(|w| w == marker)) {
            return Ok(output);
        }
    }
}

impl Root {
    async fn route(&self, context: &Context, url: &url::Url) -> Result<Value> {
        let session = self.adapter.session();
        let limits = Limits {
            max_body_bytes: 65_536,
        };
        let limits = &limits;
        let session = &session;
        let run = |operation: Operation, input: Value| async move {
            let started = std::time::Instant::now();
            let result = session.execute(context, operation, input, limits).await;
            eprintln!(
                "    {}: {} in {:.2}s",
                operation.name(),
                if result.is_ok() { "ok" } else { "error" },
                started.elapsed().as_secs_f64()
            );
            result
        };
        let query = |key: &str| {
            url.query_pairs()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value.into_owned())
        };
        Ok(match url.path().rsplit('/').next().unwrap() {
            "capabilities" => run(Operation::Capabilities, json!({})).await?,
            "start" => {
                let mut options = json!({});
                if let Some(snapshot) = query("snapshot") {
                    options["snapshot"] = json!(snapshot);
                }
                run(Operation::Start, json!({ "options": options })).await?
            }
            "refuse" => {
                // Malformed snapshot IDs never reach the gateway.
                let error = run(
                    Operation::Start,
                    json!({"options":{"snapshot":"not a snapshot"}}),
                )
                .await
                .unwrap_err();
                ensure!(error.is::<Validation>(), "{error:#}");
                json!(true)
            }
            "running" => run(Operation::Running, json!({})).await?,
            "reconcile" => run(Operation::Reconcile, json!({})).await?,
            "destroy" => run(Operation::Destroy, json!({})).await?,
            "buffered" => {
                let plain = run(Operation::ExecOutput, json!({"options":{"cmd":["python3","-I","-c",
                    "import sys; sys.stdout.buffer.write(b'\\x00\\xff'); sys.stderr.write('err'); sys.exit(7)"]},
                    "max_bytes":64})).await?;
                ensure!(
                    plain == json!({"exit_code":7,"stdout":"AP8=","stderr":STANDARD.encode("err")})
                );
                let terminal = run(Operation::ExecOutput, json!({"options":{"cmd":["sh","-c",
                    "stty size; test -t 1 && echo tty"],"pty":{"cols":33,"rows":7}},"max_bytes":64})).await?;
                ensure!(
                    decode(&terminal["stdout"])? == b"7 33\r\ntty\r\n",
                    "terminal exec: {terminal}"
                );
                json!(true)
            }
            "files" => {
                run(
                    Operation::ExecOutput,
                    json!({"options":{"cmd":["mkdir","-p","/tmp/cellule-live"]},"max_bytes":64}),
                )
                .await?;
                let path = "/tmp/cellule-live/a'é ?.bin";
                run(
                    Operation::WriteFile,
                    json!({"path":path,"data":"AP8q","mode":384}),
                )
                .await?;
                let stat = run(Operation::StatFile, json!({"path":path})).await?;
                ensure!(stat["mode"] == 384 && stat["size"] == 3 && stat["kind"] == "file");
                let listing = run(
                    Operation::ListFiles,
                    json!({"path":"/tmp/cellule-live","max_bytes":1024,"max_entries":10}),
                )
                .await?;
                ensure!(listing == json!([stat]), "listing: {listing}");
                ensure!(
                    run(Operation::ReadFile, json!({"path":path,"max_bytes":3})).await? == "AP8q"
                );
                json!(true)
            }
            "interactive" => {
                // Stdin, stdout and exit through an invocation-owned process.
                let id = run(Operation::Exec, json!({"options":{"cmd":["cat"]}})).await?;
                let id = id.as_str().context("process ID")?.to_owned();
                run(
                    Operation::WriteStdin,
                    json!({"id":id,"data":STANDARD.encode("hello\n")}),
                )
                .await?;
                run(Operation::CloseStdin, json!({"id":id})).await?;
                ensure!(
                    drain(session, context, Operation::ReadStdout, &id, None).await? == b"hello\n"
                );
                ensure!(drain(session, context, Operation::ReadStderr, &id, None)
                    .await?
                    .is_empty());
                ensure!(run(Operation::WaitExec, json!({"id":id})).await? == 0);
                let info = run(Operation::ExecInfo, json!({"id":id})).await?;
                // The PID is reported only when Cloudflare supplies a real one.
                ensure!(
                    info["is_pty"] == false
                        && (info["pid"].is_null()
                            || info["pid"].as_u64().is_some_and(|pid| pid >= 2)),
                    "info: {info}"
                );
                eprintln!("process info: {info}");
                let error = run(Operation::ResizeExec, json!({"id":id,"cols":10,"rows":10}))
                    .await
                    .unwrap_err();
                ensure!(error.is::<Validation>(), "{error:#}");
                run(Operation::Release, json!({"id":id})).await?;
                let error = run(Operation::ReadStdout, json!({"id":id}))
                    .await
                    .unwrap_err();
                ensure!(error.is::<Validation>(), "{error:#}");

                // A terminal reports its size, follows a resize and echoes input.
                let id = run(Operation::Exec, json!({"options":{"cmd":["sh","-c",
                    "stty size; read line; stty size; echo got:$line"],"pty":{"cols":80,"rows":24}}})).await?;
                let id = id.as_str().context("terminal ID")?.to_owned();
                ensure!(run(Operation::ExecInfo, json!({"id":id})).await?["is_pty"] == true);
                let first =
                    drain(session, context, Operation::ReadStdout, &id, Some(b"24 80")).await?;
                ensure!(
                    first.ends_with(b"24 80") || first.ends_with(b"24 80\r\n"),
                    "{first:?}"
                );
                run(Operation::ResizeExec, json!({"id":id,"cols":120,"rows":40})).await?;
                run(
                    Operation::WriteStdin,
                    json!({"id":id,"data":STANDARD.encode("abc\n")}),
                )
                .await?;
                let rest = String::from_utf8(
                    drain(session, context, Operation::ReadStdout, &id, None).await?,
                )?;
                ensure!(
                    rest.contains("40 120") && rest.contains("got:abc"),
                    "{rest:?}"
                );
                ensure!(run(Operation::WaitExec, json!({"id":id})).await? == 0);

                // Signals reach the process; the exit status reports them.
                let id = run(Operation::Exec, json!({"options":{"cmd":["sleep","300"]}})).await?;
                run(Operation::KillExec, json!({"id":id,"signal":9})).await?;
                ensure!(run(Operation::WaitExec, json!({"id":id})).await? == 137);

                // Return a live handle to show it cannot cross invocations.
                run(Operation::Exec, json!({"options":{"cmd":["sleep","30"]}})).await?
            }
            "foreign" => {
                let id = query("id").context("id")?;
                let error = run(Operation::ReadStdout, json!({"id":id}))
                    .await
                    .unwrap_err();
                ensure!(error.is::<Validation>(), "{error:#}");
                json!(true)
            }
            "port" => {
                let server = run(
                    Operation::Exec,
                    json!({"options":{"cmd":["python3","-m","http.server","8080",
                    "--bind","0.0.0.0","--directory",SERVED]}}),
                )
                .await?;
                run(
                    Operation::WaitPort,
                    json!({"port":8080,"timeout_ms":60_000}),
                )
                .await?;
                let request = json!({"url":"http://container/","method":"GET","headers":[["x-cellule","live"]],"body":""});
                let listing = run(Operation::Fetch, json!({"port":8080,"request":request})).await?;
                ensure!(listing["status"] == 200, "{listing}");
                ensure!(String::from_utf8(decode(&listing["body"])?)?.contains("os.py"));
                let size = run(
                    Operation::ExecOutput,
                    json!({"options":{"cmd":["stat","-c","%s",
                    format!("{SERVED}/os.py")]},"max_bytes":64}),
                )
                .await?;
                let size: usize = String::from_utf8(decode(&size["stdout"])?)?
                    .trim()
                    .parse()?;
                let head = run(
                    Operation::FetchStream,
                    json!({"port":8080,"request":
                    {"url":"http://container/os.py","method":"GET","headers":[],"body":""}}),
                )
                .await?;
                ensure!(head["status"] == 200, "{head}");
                let mut body = decode(&head["body"])?;
                let stream = head["stream"].as_str().context("stream ID")?.to_owned();
                loop {
                    let frame = run(Operation::ReadResponse, json!({"id":stream})).await?;
                    if frame["done"] == true {
                        break;
                    }
                    body.extend(decode(&frame["body"])?);
                }
                ensure!(
                    body.len() == size,
                    "streamed {} of {size} bytes",
                    body.len()
                );
                ensure!(run(Operation::CancelResponse, json!({"id":stream}))
                    .await?
                    .is_null());
                let redirect = run(
                    Operation::Fetch,
                    json!({"port":8080,"request":
                    {"url":"http://container/encodings","method":"GET","headers":[],"body":""}}),
                )
                .await?;
                ensure!(
                    redirect["status"] == 301,
                    "redirects are returned: {redirect}"
                );
                let error = run(Operation::WaitPort, json!({"port":8081,"timeout_ms":1_500}))
                    .await
                    .unwrap_err();
                ensure!(!error.is::<Validation>(), "{error:#}");
                run(Operation::KillExec, json!({"id":server,"signal":15})).await?;
                json!({"streamed":size})
            }
            "snapshot" => {
                let marker = query("marker").context("marker")?;
                run(
                    Operation::ExecOutput,
                    json!({"options":{"cmd":["mkdir","-p","/root/cellule-live"]},"max_bytes":64}),
                )
                .await?;
                run(
                    Operation::WriteFile,
                    json!({"path":MARKER,"data":STANDARD.encode(&marker),"mode":420}),
                )
                .await?;
                let snapshot = run(Operation::Snapshot, json!({"name":"cellule-live"})).await?;
                ensure!(snapshot["name"] == "cellule-live", "{snapshot}");
                ensure!(
                    decode(
                        &run(Operation::ReadFile, json!({"path":MARKER,"max_bytes":64})).await?
                    )? == marker.as_bytes(),
                    "the source keeps running after a snapshot"
                );
                snapshot
            }
            "marker" => run(Operation::ReadFile, json!({"path":MARKER,"max_bytes":64})).await?,
            _ => anyhow::bail!("unknown test route"),
        })
    }
}

impl Cell for Root {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let url = url::Url::parse(&request.url)?;
            let value = self.route(&context, &url).await?;
            Ok(Output::Http(
                http::Response::from_json(&value)?.into_http(&context)?,
            ))
        })
    }
}

struct App(Arc<Root>);

impl Application for App {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let response = context
                .namespace("COUNTERS")?
                .get_by_name("live")
                .fetch(&context, request)
                .await?;
            Ok(Output::Http(response))
        })
    }

    fn supports_cell(&self, class: &str) -> bool {
        class == "Counter"
    }

    fn create_cell(&self, _: Context, _: &CellIdentity) -> Result<Arc<dyn Cell>> {
        Ok(self.0.clone())
    }
}

async fn call(client: &reqwest::Client, address: &str, route: &str) -> Result<Value> {
    let started = std::time::Instant::now();
    let reply = client.get(format!("{address}/{route}")).send().await?;
    let status = reply.status();
    let body = reply.text().await?;
    eprintln!(
        "{route}: {status} in {:.2}s",
        started.elapsed().as_secs_f64()
    );
    ensure!(status.is_success(), "{route}: {status} {body}");
    Ok(serde_json::from_str(&body)?)
}

async fn node(path: &std::path::Path, root: Arc<Root>) -> Result<(cellule::sdk::Node, String)> {
    native::start_configured(path, Arc::new(App(root)), |config, _, _| {
        config.runtime.handler_budget = Duration::from_secs(90);
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "creates billable Cloudflare Containers; needs a deployed gateway"]
async fn cloudflare_gateway_sessions_ports_and_snapshots() -> Result<()> {
    let gateway = std::env::var("CELLULE_CLOUDFLARE_GATEWAY")
        .context("CELLULE_CLOUDFLARE_GATEWAY names the deployed Worker URL")?;
    let token = std::fs::read_to_string(
        std::env::var("CELLULE_CLOUDFLARE_TOKEN_FILE")
            .context("CELLULE_CLOUDFLARE_TOKEN_FILE names the gateway secret")?,
    )?;
    let profile =
        std::env::var("CELLULE_CLOUDFLARE_PROFILE").unwrap_or_else(|_| "cellule-python-v1".into());
    let provider = cloudflare::Cloudflare::new(
        cloudflare::Config::new(
            &gateway,
            "cellule-live-qualification",
            token.trim(),
            &profile,
            Ownership::LocalChecksAndExpiry,
        )?
        .lifetime_ms(900_000)?,
    );
    let root = Arc::new(Root {
        adapter: Adapter::new(Arc::new(provider)),
    });
    let db = tempfile::tempdir()?;
    let http = reqwest::Client::new();
    let marker = format!("{:032x}", rand::random::<u128>());

    let (first, address) = node(db.path(), root.clone()).await?;
    let result = async {
        let caps = call(&http, &address, "capabilities").await?;
        ensure!(
            caps["exec_pty"] == true && caps["max_body_bytes"] == 65_536,
            "{caps}"
        );
        ensure!(call(&http, &address, "refuse").await? == true);
        ensure!(call(&http, &address, "start").await? == "1");
        ensure!(call(&http, &address, "running").await? == true);
        ensure!(call(&http, &address, "buffered").await? == true);
        ensure!(call(&http, &address, "files").await? == true);
        let leaked = call(&http, &address, "interactive").await?;
        let leaked = leaked.as_str().context("live handle")?;
        ensure!(call(&http, &address, &format!("foreign?id={leaked}")).await? == true);
        eprintln!("port: {}", call(&http, &address, "port").await?);
        let snapshot = call(&http, &address, &format!("snapshot?marker={marker}")).await?;
        eprintln!("snapshot: {snapshot}");
        let id = snapshot["id"].as_str().context("snapshot ID")?.to_owned();
        ensure!(call(&http, &address, "destroy").await?.is_null());
        ensure!(
            call(&http, &address, "reconcile").await?
                == json!({"state":"deleted","generation":"1"})
        );
        // A new generation starts from the snapshot instead of the image.
        ensure!(call(&http, &address, &format!("start?snapshot={id}")).await? == "2");
        Ok::<_, anyhow::Error>(id)
    }
    .await;
    first.shutdown(ShutdownMode::Preserve).await?;
    let snapshot = result?;

    // A replacement Cellule host recovers the journaled generation and keeps
    // using the running sandbox restored from the snapshot.
    let (second, address) = node(db.path(), root).await?;
    let result = async {
        ensure!(
            call(&http, &address, "reconcile").await?
                == json!({"state":"running","generation":"2"})
        );
        let restored = decode(&call(&http, &address, "marker").await?)?;
        ensure!(restored == marker.as_bytes(), "restored marker differs");
        ensure!(call(&http, &address, "interactive").await?.is_string());
        ensure!(call(&http, &address, "destroy").await?.is_null());
        ensure!(
            call(&http, &address, "reconcile").await?
                == json!({"state":"deleted","generation":"2"})
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    second.shutdown(ShutdownMode::Preserve).await?;
    eprintln!("snapshot to delete after qualification: {snapshot}");
    result
}
