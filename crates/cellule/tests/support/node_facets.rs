// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A deleted facet leaves rows in its followers' journals and in bundles. The
//! owner dies here while they still hold them, so its successor recovers every
//! row that was ever acknowledged and must still tell the facets apart.
use super::*;
use reqwest::Method;

/// A cell and each of its facets keep lines, and pass a path on to a facet.
struct Notes(&'static str);

fn segments(url: &str) -> Vec<String> {
    url.split('/').skip(3).map(String::from).collect()
}

async fn ask(context: &Context, name: &str, rest: &[&str]) -> Result<String> {
    let class = context.exported_cell_class("Page")?;
    let page = context.facets()?.get(context, name, move |_| {
        Box::pin(async move { Ok(facets::Startup::new(class)) })
    })?;
    let request = Request {
        url: format!("http://page/{}", rest.join("/")),
        method: "POST".into(),
        body: Vec::new().into(),
        headers: Vec::new(),
        entrypoint: None,
    };
    let reply = page.fetch(context, request).await?;
    Ok(String::from_utf8(reply.body)?)
}

impl Cell for Notes {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let path = segments(&request.url);
            let path: Vec<&str> = path.iter().map(String::as_str).collect();
            let storage = context.storage()?;
            let text = match path.as_slice() {
                ["node"] => self.0.to_string(),
                ["add", label, lines] => {
                    storage.sql("CREATE TABLE IF NOT EXISTS lines(label TEXT)", &[])?;
                    for _ in 0..lines.parse::<u32>()? {
                        storage.sql("INSERT INTO lines VALUES(?)", &[serde_json::json!(label)])?;
                    }
                    "added".into()
                }
                ["read"] => {
                    storage.sql("CREATE TABLE IF NOT EXISTS lines(label TEXT)", &[])?;
                    let (_, rows, _) = storage.sql(
                        "SELECT label, count(*) FROM lines GROUP BY label ORDER BY label",
                        &[],
                    )?;
                    serde_json::to_string(&rows)?
                }
                ["delete", name] => {
                    context.facets()?.delete(&context, name).await?;
                    "deleted".into()
                }
                ["roll-back-delete", name] => {
                    let outer = context.clone();
                    let name = name.to_string();
                    let refused = storage
                        .transaction(&context, move |_| async move {
                            outer.facets()?.delete(&outer, &name).await
                        })
                        .await;
                    format!("{:#}", refused.err().context("deleted in a transaction")?)
                }
                ["in", name, rest @ ..] => ask(&context, name, rest).await?,
                _ => anyhow::bail!("no route {path:?}"),
            };
            Ok(response(text))
        })
    }
}

fn notes(node: &'static str) -> Result<CompiledApplications> {
    CompiledApplications::default().register("embedded-node", "test", move || {
        let front = Registry::new(|context, event| {
            Box::pin(async move {
                let Invocation::Fetch(request) = event else {
                    return Ok(Output::Done);
                };
                let cell = context.namespace("ACCOUNTS")?.get_by_name("notes");
                Ok(Output::Http(cell.fetch(&context, request).await?))
            })
        });
        Ok(Arc::new(
            front
                .cell("Account", move |_, _| Ok(Arc::new(Notes(node))))?
                .cell("Page", move |_, _| Ok(Arc::new(Notes(node))))?,
        ))
    })
}

/// Wait until the followers can prove a write of `node`.
async fn witnessed(bucket: &Bucket, node: &str) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let (bytes, _) = bucket
                .get(&format!("nodes/{node}.json"))
                .await?
                .context("missing node record")?;
            let record: serde_json::Value = serde_json::from_slice(&bytes)?;
            if record["log"]["state"] == "open"
                && record["log"]["ensemble"]
                    .as_array()
                    .is_some_and(|members| !members.is_empty())
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .with_context(|| format!("waiting for the followers of {node}"))?
}

/// Ask until the successor owns the cell. Only for paths that can repeat.
async fn settled(client: &reqwest::Client, node: &Node, path: &str) -> Result<String> {
    let started = std::time::Instant::now();
    loop {
        match call(client, node, Method::POST, path).await {
            Ok(text) => return Ok(text),
            Err(error) if started.elapsed() > Duration::from_secs(20) => {
                return Err(error.context(format!("{path} after the takeover")))
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

/// `upload` is the pause between bucket uploads. A long one leaves every row to
/// the followers, a short one puts the deleted rows into bundles first.
async fn a_facet_never_meets_the_rows_of_a_deleted_one(upload: Duration) -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let directory = tempfile::tempdir()?;
            let bucket = Bucket::open_dev(&directory.path().join("facets.sqlite"))?;
            let core = Executor::new("facets-core")?;
            let start = |name: &'static str| {
                let bucket = bucket.clone();
                let directory = directory.path().join(name);
                let core = &core;
                async move {
                    let (config, mut services) =
                        inputs(name, &directory, core, Some(bucket), 0).await?;
                    let fleet = services.fleet.as_mut().context("fleet inputs")?;
                    fleet.replication.flush_interval = upload;
                    Node::start(config, services, graph(), notes(name)?).await
                }
            };
            let first = start("facets-a").await?;
            let second = start("facets-b").await?;
            for node in [&first, &second] {
                ready(node).await?;
                witnessed(&bucket, &node.info().node).await?;
            }
            let client = client()?;
            let owner = call(&client, &first, Method::POST, "/node").await?;
            let (owner, successor) = if owner == "facets-a" {
                (first, second)
            } else {
                (second, first)
            };
            let ask = |path: String| {
                let (client, owner) = (&client, &owner);
                async move { call(client, owner, Method::POST, &path).await }
            };
            // Each acknowledged call ends in a cut of its own, so the deleted
            // facets reach further than their successors do.
            for page in ["again", "gone", "kept", "outer/in/inner"] {
                for _ in 0..5 {
                    ask(format!("/in/{page}/add/old/2")).await?;
                }
            }
            ensure!(
                ask("/roll-back-delete/kept".into())
                    .await?
                    .contains("open transaction"),
                "a transaction deleted a facet"
            );
            if upload < Duration::from_secs(1) {
                tokio::time::sleep(upload * 4).await;
            }
            for page in ["again", "gone"] {
                ask(format!("/delete/{page}")).await?;
            }
            ask("/in/outer/delete/inner".into()).await?;
            for page in ["again", "outer/in/inner", "outer/in/inner/in/deep"] {
                ask(format!("/in/{page}/add/new/1")).await?;
            }
            // The incarnation of `inner` is no level of its own.
            ensure!(
                ask("/in/outer/in/inner/in/deep/in/deeper/read".into())
                    .await
                    .is_err(),
                "a facet opened below the deepest level"
            );
            ensure!(
                matches!(owner.cancel().await?, NodeOutcome::Cancelled),
                "forced close fabricated graceful proof"
            );
            // The fixture's node lease lasts one second.
            tokio::time::sleep(Duration::from_millis(1200)).await;
            for (page, expected) in [
                ("again", r#"[["new",1]]"#),
                ("gone", "[]"),
                ("kept", r#"[["old",10]]"#),
                ("outer/in/inner", r#"[["new",1]]"#),
                ("outer/in/inner/in/deep", r#"[["new",1]]"#),
            ] {
                let lines = settled(&client, &successor, &format!("/in/{page}/read")).await?;
                ensure!(lines == expected, "{page} holds {lines}, not {expected}");
            }
            // The successor's own deletions replace a facet that it restored.
            for path in ["/delete/kept", "/in/kept/add/last/1"] {
                call(&client, &successor, Method::POST, path).await?;
            }
            let lines = call(&client, &successor, Method::POST, "/in/kept/read").await?;
            ensure!(lines == r#"[["last",1]]"#, "kept holds {lines}");
            stopped(successor).await
        })
        .await;
    domain.shutdown().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_successor_tells_a_facet_from_a_deleted_one_in_the_journals() -> Result<()> {
    a_facet_never_meets_the_rows_of_a_deleted_one(Duration::from_secs(30)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_successor_tells_a_facet_from_a_deleted_one_in_the_bucket() -> Result<()> {
    a_facet_never_meets_the_rows_of_a_deleted_one(Duration::from_millis(100)).await
}
