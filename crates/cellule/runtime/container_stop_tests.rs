// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The stop of a cell whose container the engine does not release.

use super::*;
use crate::application::{Application, Cell, HandlerFuture, Invocation, Output, Registry};
use crate::container::{image_reference, ContainerSpec, EngineOptions};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{UnixListener, UnixStream};

#[path = "../tests/support/html.rs"]
mod fixture;

const CELL: &str = "Sandbox:kept";
const SCRIPT: &str = "container-stop";

struct Sandbox;

impl Cell for Sandbox {
    fn invoke(
        self: Arc<Self>,
        _: crate::application::Context,
        _: Invocation,
    ) -> HandlerFuture<Output> {
        Box::pin(async { Ok(Output::Done) })
    }
}

/// Answer one request as an engine that holds no container.
async fn answer(mut stream: UnixStream) -> std::io::Result<()> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await?);
    }
    let list = String::from_utf8_lossy(&head).contains("/containers/json?");
    let answer = if list { "200 OK" } else { "404 Not Found" };
    let answer = format!("HTTP/1.1 {answer}\r\ncontent-length: 2\r\nconnection: close\r\n\r\n[]");
    stream.write_all(answer.as_bytes()).await
}

/// The core restarts a cell in place when its stop fails, so a failed stop
/// must not leave the old runtime behind.
#[tokio::test]
async fn a_cell_starts_again_after_its_container_could_not_be_released() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let socket = directory.path().join("engine.sock");
    let listener = UnixListener::bind(&socket)?;
    let gone = Arc::new(AtomicBool::new(false));
    let hang_up = gone.clone();
    let engine = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            if !hang_up.load(Ordering::SeqCst) {
                let _ = answer(stream).await;
            }
        }
    });
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    domain.services().configure_containers(EngineOptions {
        capacity: None,
        socket,
        namespace: None,
        runtime: None,
        dns: Vec::new(),
        network_helper: None,
    })?;
    let cells = directory.path().join("cells");
    let result = domain
        .run(async move {
            let application = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) }))
                .cell("Sandbox", |_, _| Ok(Arc::new(Sandbox)))?;
            let mut graph = fixture::graph(SCRIPT, "", vec!["Sandbox".into()]);
            graph.primary.containers = vec![ContainerSpec {
                class_name: "Sandbox".into(),
                image: image_reference(&"a".repeat(64)),
                instance_type: None,
                max_instances: None,
                runtime: None,
                exposed_ports: Vec::new(),
            }];
            graph.primary.fence_image = Some(image_reference(&"b".repeat(64)));
            let application = Arc::new(application) as Arc<dyn Application>;
            let runtime = RuntimeManager::start(
                Generation::build_native(
                    1,
                    graph,
                    fixture::generation_options(),
                    HashMap::from([(SCRIPT.into(), application)]),
                )?,
                fixture::runtime_options(cells),
            )?;
            let fresh = cellule_logic::RestoreSpec {
                epoch: 1,
                fresh: true,
                took_over: false,
                resume_local: false,
                prior: None,
            };
            runtime.restore_cell(CELL, &fresh).await?;
            runtime.start_cell(CELL.into(), 1, true).await?;
            runtime.publish_cell(CELL, 1)?;

            let leave = StopMode::Evict {
                preserve_local: false,
                abandon: None,
            };
            gone.store(true, Ordering::SeqCst);
            let stopped = runtime.stop_cell(CELL, 1, leave.clone()).await;
            assert!(stopped.is_err(), "the engine was gone");
            gone.store(false, Ordering::SeqCst);

            runtime.start_cell(CELL.into(), 1, false).await?;
            runtime.publish_cell(CELL, 1)?;
            runtime.stop_cell(CELL, 1, leave).await
        })
        .await;
    domain.shutdown().await;
    engine.abort();
    result?
}
