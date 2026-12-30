// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use anyhow::Context as _;
use cellule_container::unkernel::{Gateway, Image, WorkspaceFenced};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UdpSocket},
};

#[path = "gateway_pressure.rs"]
mod pressure;

fn shell(script: &str) -> Job {
    Job::new(["sh", "-ec", script])
}

pub(super) async fn invoke(root: &Root, context: &Context, phase: &str) -> Result<()> {
    let started = cellule::asyncrt::instant();
    let provider = &root.0;
    let mut parts = phase.split('-').skip(1);
    let action = parts.next().unwrap();
    let tcp = parts.next().unwrap().parse::<u16>()?;
    let udp = parts.next().unwrap().parse::<u16>()?;
    let fetch = format!("wget -T 3 -qO- http://mirror.test:{tcp}/");
    let query = format!("printf 'question' | nc -u -w 1 echo.test {udp}");
    let offline = "if ip route | grep -q 'dev eth0'; then exit 11; fi; test ! -s /etc/resolv.conf; cat /tmp/base";
    let verify = |result: containers::ExecOutput, expected: &[u8]| -> Result<()> {
        ensure!(
            result.exit_code == 0 && result.stdout == expected,
            "{result:?}"
        );
        ensure!(provider.network_stats(context)?.active_flows == 0);
        Ok(())
    };
    match action {
        "heartbeat" => return Box::pin(pressure::heartbeat(provider, context, tcp)).await,
        "pressure" => return Box::pin(pressure::invoke(provider, context, tcp, udp)).await,
        "template" => {
            let template = provider
                .prepare(context, shell(&format!("{fetch} > /tmp/base")).gateway())
                .await?;
            let stats = provider.network_stats(context)?;
            ensure!(stats.active_flows == 0 && stats.tcp_connections == 1);
            *root.1.lock().unwrap() = Some(template);
        }
        "clone" => {
            let template = root
                .1
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| anyhow::anyhow!("missing prepared template"))?;
            let stats = provider.network_stats(context)?;
            verify(
                provider
                    .run_prepared(context, &template, shell(offline))
                    .await?,
                b"ready",
            )?;
            ensure!(provider.network_stats(context)? == stats);
            verify(
                provider
                    .run_prepared(context, &template, shell(&query).gateway())
                    .await?,
                b"answer",
            )?;
            let after = provider.network_stats(context)?;
            ensure!(after.leases > stats.leases && after.udp_flows == 1);
        }
        "setup" => {
            let mut ws = provider.create_workspace(context, "packages").await?;
            let offline_setup = shell("test ! -s /etc/resolv.conf; echo local >/tmp/base");
            verify(ws.run(context, offline_setup).await?, b"")?;
            ensure!(ws.resident());
            *root.2.lock().unwrap() = Some(ws);
        }
        "attach" => {
            let mut ws = root
                .2
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| anyhow::anyhow!("missing warm workspace"))?;
            ensure!(ws.resident());
            verify(
                ws.run(context, shell(&format!("{fetch} > /tmp/base")).gateway())
                    .await?,
                b"",
            )?;
            ensure!(ws.generation() == 2 && !ws.resident());
            ws.save_template(context, "packages").await?;
        }
        "recover" => {
            let mut stale = provider.workspace(context, "packages").await?;
            let mut ws = provider.workspace(context, "packages").await?;
            ensure!(stale
                .run(context, shell(&fetch).gateway())
                .await
                .unwrap_err()
                .is::<WorkspaceFenced>());
            let stats = provider.network_stats(context)?;
            verify(ws.run(context, shell(offline)).await?, b"ready")?;
            ensure!(provider.network_stats(context)? == stats);
            ensure!(ws.generation() == 3);
            ws.hibernate(context).await?;
        }
        "narrowed" => {
            let mut ws = provider.workspace(context, "packages").await?;
            let stats = provider.network_stats(context)?;
            let script =
                format!("if nslookup mirror.test; then exit 12; fi >/dev/null 2>&1; {query}");
            verify(ws.run(context, shell(&script).gateway()).await?, b"answer")?;
            ensure!(ws.generation() == 4 && !ws.resident());
            let after = provider.network_stats(context)?;
            ensure!(after.denied > stats.denied && after.tcp_connections == 0);
        }
        "rollback" => {
            let mut ws = provider.workspace(context, "packages").await?;
            let job = shell("rm /tmp/base; exit 7").gateway();
            ensure!(ws.run(context, job).await?.exit_code == 7 && ws.generation() == 4);
            ensure!(!ws.resident() && provider.network_stats(context)?.active_flows == 0);
        }
        "fork" => {
            let ws = provider.workspace(context, "packages").await?;
            ensure!(ws.generation() == 4);
            let mut child = ws.fork(context, "trial").await?;
            verify(child.run(context, shell(offline)).await?, b"ready")?;
            child.delete(context).await?;
        }
        "derived" => {
            let mut sandbox = provider
                .sandbox_from_template(context, "trial", "packages")
                .await?;
            ensure!(sandbox.generation() == 1 && provider.active_guests() == 0);
            let stats = provider.network_stats(context)?;
            let command = format!(
                "test \"$(cat /tmp/base)\" = ready; if nslookup mirror.test; then exit 12; fi >/dev/null 2>&1; {query} > /tmp/base; cat /tmp/base"
            );
            verify(sandbox.run(shell(&command).gateway()).await?, b"answer")?;
            let after = provider.network_stats(context)?;
            ensure!(after.denied > stats.denied && after.tcp_connections == 0);
            ensure!(sandbox.generation() == 2);
        }
        "reopen" => {
            let mut sandbox = provider.sandbox(context, "trial").await?;
            ensure!(sandbox.generation() == 2);
            ensure!(sandbox
                .run(shell(&query).gateway())
                .await
                .unwrap_err()
                .is::<Validation>());
            ensure!(sandbox.read_file("/tmp/base", 6).await? == b"answer");
            sandbox.delete().await?;
        }
        "saved" => {
            let template = provider.load_template(context, "packages").await?;
            verify(
                provider
                    .run_prepared(context, &template, shell(&query).gateway())
                    .await?,
                b"answer",
            )?;
        }
        "withdraw" => {
            let scope = &context.identity().context("missing scope")?.scope;
            let before = provider.network_stats(context)?;
            let run = provider.run(context, shell("sleep 30").gateway());
            let revoke = async {
                while provider.network_stats(context)?.leases == before.leases {
                    cellule::asyncrt::sleep(Duration::from_millis(5)).await;
                }
                provider.revoke_gateway(scope)
            };
            let (result, revoked) = futures_util::future::join(
                run,
                cellule::asyncrt::timeout(Duration::from_secs(20), revoke),
            )
            .await;
            revoked??;
            ensure!(result
                .unwrap_err()
                .downcast_ref::<cellule_container::Cancelled>()
                .is_some_and(|e| !e.before_dispatch()));
            ensure!(provider
                .run(context, shell("true").gateway())
                .await
                .unwrap_err()
                .is::<Validation>());
            ensure!(provider.network_stats(context)?.active_flows == 0);
        }
        "revoked" => {
            let mut ws = provider.workspace(context, "packages").await?;
            let template = provider.load_template(context, "packages").await?;
            ensure!(ws
                .run(context, shell(&query).gateway())
                .await
                .unwrap_err()
                .is::<Validation>());
            ensure!(provider
                .run_prepared(context, &template, shell(&query).gateway())
                .await
                .unwrap_err()
                .is::<Validation>());
            ensure!(
                matches!(provider.prepare(context, shell(&fetch).gateway()).await, Err(e) if e.is::<Validation>())
            );
            ensure!(ws.generation() == 4 && !ws.resident());
            let out = ws.run(context, shell(offline)).await?;
            ensure!(out.exit_code == 0 && out.stdout == b"ready");
            ws.delete(context).await?;
            provider.delete_template(context, "packages").await?;
        }
        _ => anyhow::bail!("unexpected gateway step"),
    }
    eprintln!(
        "gateway {action} completed in {:?}",
        cellule::asyncrt::instant().saturating_duration_since(started)
    );
    Ok(())
}

fn kernel() -> Result<Arc<Image>> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/unkernel.wasm");
    Ok(Arc::new(Image::compile(&std::fs::read(path)?)?))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn gateway_templates_and_durable_workspaces() -> Result<()> {
    exercise_gateway(kernel()?, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runs two concurrent Linux gateway lifecycles with the pinned kernel"]
async fn gateway_under_load() -> Result<()> {
    let image = kernel()?;
    // Share only the compiled image. Both instances must drain on failure.
    let (left, right) = tokio::join!(
        exercise_gateway(image.clone(), false),
        exercise_gateway(image, false)
    );
    left?;
    right
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release scale, IPv4 and IPv6 loopback and pinned kernel"]
async fn gateway_mixed_load() -> Result<()> {
    let image = kernel()?;
    for round in 1..=3 {
        let jobs = (0..4).map(|i| exercise_gateway(image.clone(), i % 2 == 1));
        for result in futures_util::future::join_all(jobs).await {
            result?;
        }
        eprintln!("completed 4 independent gateway lifecycles in round {round}");
    }
    Ok(())
}

async fn exercise_gateway(image: Arc<Image>, ipv6: bool) -> Result<()> {
    let bind = if ipv6 { "[::1]:0" } else { "127.0.0.1:0" };
    let listener = TcpListener::bind(bind).await?;
    let datagrams = UdpSocket::bind(bind).await?;
    let tcp = listener.local_addr()?.port();
    let udp = datagrams.local_addr()?.port();
    let ns = cellule::native::cell_id::Namespace::new(
        "Counter",
        format!(
            "cells:v1:{}:{}:Counter",
            native::SCRIPT.len(),
            native::SCRIPT
        ),
    );
    let scope = ns.id_from_name("alice").scope();
    let serve = async {
        for _ in 0..2 {
            let (mut socket, _) = listener.accept().await?;
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                ensure!(request.len() < 4096);
                request.push(socket.read_u8().await?);
            }
            ensure!(request.starts_with(b"GET / HTTP/1."));
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nready",
                )
                .await?;
            socket.shutdown().await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let echo = async {
        let mut buf = [0; 64];
        for _ in 0..4 {
            let (n, sender) = datagrams.recv_from(&mut buf).await?;
            ensure!(&buf[..n] == b"question");
            datagrams.send_to(b"answer", sender).await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let run = async {
        let directory = tempfile::tempdir()?;
        use std::net::SocketAddr;
        let policy = match datagrams.local_addr()? {
            SocketAddr::V4(addr) => Gateway::default().allow_udp("echo.test", addr)?,
            SocketAddr::V6(addr) => Gateway::default().allow_udp_v6("echo.test", addr)?,
        };
        let both = match listener.local_addr()? {
            SocketAddr::V4(addr) => policy.clone().allow_tcp("mirror.test", addr)?,
            SocketAddr::V6(addr) => policy.clone().allow_tcp_v6("mirror.test", addr)?,
        };
        for (policy, phases) in [
            (Some(both), &["template", "clone", "setup", "attach"][..]),
            (
                Some(policy),
                &[
                    "recover", "narrowed", "rollback", "fork", "derived", "saved", "withdraw",
                ],
            ),
            (None, &["revoked", "reopen"]),
        ] {
            let mut config =
                Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry)?
                    .checkpoint_key([42; 32]);
            if let Some(policy) = policy {
                config = config.allow_gateway(&scope, policy)?;
            }
            let paths: Vec<_> = phases
                .iter()
                .map(|action| format!("link-{action}-{tcp}-{udp}"))
                .collect();
            let steps: Vec<_> = paths
                .iter()
                .zip(phases)
                .map(|(p, action)| (p.as_str(), usize::from(*action == "setup")))
                .collect();
            exercise(&directory, config, 2, 120, &steps).await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::time::timeout(Duration::from_secs(120), async {
        tokio::try_join!(serve, echo, run)
    })
    .await??;
    ensure!(
        tokio::time::timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err()
    );
    Ok(())
}
