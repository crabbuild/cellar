// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! What a caller without credentials can learn from a node, or do to it.

use super::*;

/// Answers with the names of the headers that reached it.
struct Headers;

impl Cell for Headers {
    fn invoke(self: Arc<Self>, _: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let names: Vec<_> = request.headers.iter().map(|(name, _)| &**name).collect();
            Ok(response(names.join(",")))
        })
    }
}

async fn node(
    name: &str,
    directory: &Path,
    core: &Executor,
    configure: impl FnOnce(&mut NodeConfig),
) -> Result<Node> {
    let applications = CompiledApplications::default().register("embedded-node", "test", || {
        Ok(Arc::new(
            Registry::new(|_, _| {
                Box::pin(async {
                    Err(anyhow::anyhow!("table `secrets` is missing").context("read the ledger"))
                })
            })
            .cell("Account", |_, _| Ok(Arc::new(Headers)))?,
        ))
    })?;
    let (mut config, services) = inputs(name, directory, core, None, 0).await?;
    configure(&mut config);
    let node = Node::start(config, services, graph(), applications).await?;
    ready(&node).await?;
    Ok(node)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_handlers_hide_their_error_unless_the_operator_exposes_it() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let core = Executor::new("ingress-errors-core")?;
    for (expose, expected) in [
        (false, "Worker failed"),
        (
            true,
            "Worker failed: read the ledger: table `secrets` is missing",
        ),
    ] {
        let name = format!("ingress-errors-{expose}");
        let node = node(&name, &directory.path().join(&name), &core, |config| {
            config.expose_errors = expose;
        })
        .await?;
        let client = client()?;
        let url = format!("http://{}/", node.info().public_address);
        let upgrade = client
            .get(&url)
            .header("connection", "upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==");
        let mut replies = Vec::new();
        for request in [client.get(&url), upgrade] {
            let reply = request.send().await?;
            replies.push((reply.status().as_u16(), reply.text().await?));
        }
        stopped(node).await?;
        for reply in replies {
            ensure!(reply == (500, expected.to_string()), "{expose}: {reply:?}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn internal_cell_routes_need_the_fleet_signature() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let core = Executor::new("ingress-signature-core")?;
    let node = node("ingress-signature", directory.path(), &core, |_| {}).await?;
    let client = client()?;
    let auth = PeerAuth::new([11; 32], "diagnostics")?;
    let target = node.info().node.clone();
    let mut replies = Vec::new();
    for path in ["/do/Account:one", "/cell/Account:one", "/evict/Account:one"] {
        let url = format!("http://{}{path}", node.info().internal_address);
        let request = || client.post(&url).header("x-example", "kept").body("body");
        let stranger =
            PeerAuth::new([12; 32], "stranger")?.sign(request(), "POST", path, b"body", &target)?;
        let signed = auth.sign(request(), "POST", path, b"body", &target)?;
        for request in [request(), stranger, signed] {
            let reply = request.send().await?;
            replies.push((path, reply.status().as_u16(), reply.text().await?));
        }
    }
    stopped(node).await?;
    for reply in replies.chunks(3) {
        ensure!(
            reply[0].1 == 401 && reply[1].1 == 401 && reply[2].1 == 200,
            "{reply:?}"
        );
    }
    let seen = &replies[2].2;
    ensure!(
        seen.contains("x-example") && !seen.contains("x-cells-peer-"),
        "the cell saw {seen}"
    );
    Ok(())
}
