// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Repeat bounded jobs against private upstreams. Count only bytes that the
//! guest verifies and require all flow slots back between jobs.
use super::*;
use sha2::{Digest, Sha256};
use std::net::SocketAddr;

const CONNECTIONS: u64 = 32;
const DATAGRAMS: u64 = 8;
const BYTES: usize = 256 << 10;

fn body() -> Vec<u8> {
    (0..=255u8).cycle().take(BYTES).collect()
}

fn header() -> String {
    format!("HTTP/1.1 200 OK\r\nContent-Length: {BYTES}\r\nConnection: close\r\n\r\n")
}

pub(super) async fn invoke(
    provider: &Unkernel,
    context: &Context,
    tcp: u16,
    udp: u16,
) -> Result<()> {
    let digest = format!("{:x}", Sha256::digest(body()));
    let command = format!(
        r#"if nslookup refused.test >/dev/null 2>&1; then exit 7; fi
printf 'GET /invalid HTTP/1.1\r\nHost: other.test:{tcp}\r\n\r\n' | nc -w 1 checked.test {tcp} >/dev/null 2>&1 || :
printf 'GET /invalid HTTP/1.1\r\nHost: secure.test:{tcp}\r\n\r\n' | nc -w 1 secure.test {tcp} >/dev/null 2>&1 || :
i=0
while [ "$i" -lt {CONNECTIONS} ]; do
    if [ "$((i % 2))" = 0 ]; then host=mirror.test; else host=checked.test; fi
    wget -T 15 -qO /tmp/block http://$host:{tcp}/block-$i
    test "$(stat -c %s /tmp/block)" = {BYTES}
    echo "{digest}  /tmp/block" | sha256sum -c - >/dev/null
    i=$((i+1))
done
i=0
while [ "$i" -lt {DATAGRAMS} ]; do
    reply=$(printf "ask-%s" "$i" | nc -u -w 1 echo.test {udp})
    test "$reply" = "ok-$i"
    i=$((i+1))
done
printf passed"#
    );
    let prior = provider.network_stats(context)?;
    let result = provider.run(context, shell(&command).gateway()).await?;
    let after = provider.network_stats(context)?;
    ensure!(
        result.exit_code == 0 && result.stdout == b"passed",
        "{result:?} {after:?}"
    );
    let received = CONNECTIONS * (header().len() + BYTES) as u64 + 4 * DATAGRAMS;
    ensure!(
        after.active_flows == 0
            && after.tcp_connections == prior.tcp_connections + CONNECTIONS
            && after.udp_flows > prior.udp_flows
            && after.leases > prior.leases
            && after.dns_queries > prior.dns_queries
            && after.denied >= prior.denied + 3
            && after.limited == prior.limited
            && after.bytes_received == prior.bytes_received + received
            && after.bytes_sent > prior.bytes_sent + 5 * DATAGRAMS,
        "{prior:?} -> {after:?}"
    );
    cellule::note!("gateway counters {}", serde_json::to_string(&after)?);
    Ok(())
}

async fn serve(listener: &TcpListener) -> Result<()> {
    let data = body();
    let head = header();
    for i in 0..CONNECTIONS {
        let (mut socket, _) = listener.accept().await?;
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            ensure!(request.len() < 4096);
            request.push(socket.read_u8().await?);
        }
        ensure!(request.starts_with(format!("GET /block-{i} HTTP/").as_bytes()));
        socket.write_all(head.as_bytes()).await?;
        socket.write_all(&data).await?;
        socket.shutdown().await?;
    }
    Ok(())
}

async fn echo(socket: &UdpSocket) -> Result<()> {
    let mut data = [0; 64];
    for i in 0..DATAGRAMS {
        let (size, peer) = socket.recv_from(&mut data).await?;
        ensure!(&data[..size] == format!("ask-{i}").as_bytes());
        ensure!(socket.send_to(format!("ok-{i}").as_bytes(), peer).await? == 4);
    }
    Ok(())
}

pub(super) async fn heartbeat(provider: &Unkernel, ctx: &Context, port: u16) -> Result<()> {
    let before = provider.network_stats(ctx)?;
    let command = format!(
        r#"(for n in 0 1 2 3 4 5 6; do
    if [ "$n" != 0 ]; then sleep 6; fi
    printf "%s" "$n"
done; sleep 1) | nc -w 65 mirror.test {port}"#
    );
    let out = provider.run(ctx, shell(&command).gateway()).await?;
    let after = provider.network_stats(ctx)?;
    ensure!(out.exit_code == 0 && out.stdout == b"0123456", "{out:?}");
    ensure!(
        after.active_flows == 0
            && after.tcp_connections == before.tcp_connections + 1
            && after.bytes_sent == before.bytes_sent + 7
            && after.bytes_received == before.bytes_received + 7,
        "{before:?} -> {after:?}"
    );
    Ok(())
}

async fn long_connection(listener: &TcpListener) -> Result<()> {
    let (mut stream, _) = listener.accept().await?;
    let start = std::time::Instant::now();
    for byte in b"0123456" {
        ensure!(stream.read_u8().await? == *byte);
        stream.write_all(&[*byte]).await?;
    }
    stream.shutdown().await?;
    ensure!(start.elapsed() >= Duration::from_secs(30));
    Ok(())
}

async fn pressure(image: Arc<Image>, bind: &str, endurance: bool) -> Result<()> {
    let listener = TcpListener::bind(bind).await?;
    let socket = UdpSocket::bind(bind).await?;
    let gateway = Gateway::default()
        .limits(16, 10 << 20, 10 << 20)?
        .allow_http_host("checked.test", listener.local_addr()?)?
        .allow_tls_sni("secure.test", listener.local_addr()?)?;
    let gateway = match (listener.local_addr()?, socket.local_addr()?) {
        (SocketAddr::V4(tcp), SocketAddr::V4(udp)) => gateway
            .allow_tcp("mirror.test", tcp)?
            .allow_udp("echo.test", udp)?,
        (SocketAddr::V6(tcp), SocketAddr::V6(udp)) => gateway
            .allow_tcp_v6("mirror.test", tcp)?
            .allow_udp_v6("echo.test", udp)?,
        _ => anyhow::bail!("address family mismatch"),
    };
    let ns = cellule::native::cell_id::Namespace::new(
        "Counter",
        format!(
            "cells:v1:{}:{}:Counter",
            native::SCRIPT.len(),
            native::SCRIPT
        ),
    );
    let scope = ns.id_from_name("alice").scope();
    let provider = Arc::new(Unkernel::new(
        Config::wasmtime("Counter", image, Ownership::LocalChecksAndExpiry)?
            .limits(1, 96, Duration::from_secs(120))?
            .allow_gateway(&scope, gateway)?,
    ));
    let dir = tempfile::tempdir()?;
    let (node, addr) = native::start_configured(
        dir.path(),
        Arc::new(App(provider.clone(), Default::default())),
        |config, _, _| {
            config.runtime.handler_budget = Duration::from_secs(125);
            config.actor.core.operation_deadline_ms = Some(130_000);
        },
    )
    .await?;
    let run=async {
        let url=format!("{addr}/link-pressure-{}-{}",listener.local_addr()?.port(),socket.local_addr()?.port());
        let http=reqwest::Client::builder().timeout(Duration::from_secs(135)).build()?;
        if endurance {
            let request = async {
                let response = http.get(url.replace("link-pressure-", "link-heartbeat-")).send().await?;
                ensure!(response.status().is_success() && response.text().await? == "true");
                Ok::<_,anyhow::Error>(())
            };
            tokio::time::timeout(Duration::from_secs(140),async { tokio::try_join!(long_connection(&listener),request) }).await??;
            ensure!(provider.active_guests() == 0);
        }
        let started=std::time::Instant::now();
        let mut waves=0u64;
        while waves<4 || started.elapsed()<Duration::from_secs(if endurance {600} else {60}){
            let client=async {
                let response=http.get(&url).send().await?;
                let status=response.status();
                let text=response.text().await?;
                ensure!(status.is_success() && text=="true","{status} {text}");
                Ok::<_,anyhow::Error>(())
            };
            tokio::time::timeout(Duration::from_secs(140),async { tokio::try_join!(serve(&listener),echo(&socket),client) }).await??;
            ensure!(provider.active_guests()==0);
            waves+=1;
        }
        let elapsed=started.elapsed().as_secs_f64();
        let bytes=waves*CONNECTIONS*BYTES as u64;
        cellule::note!("gateway_load {}",json!({"bind":bind,"seconds":elapsed,"connections":waves*CONNECTIONS,
            "udp_exchanges":waves*DATAGRAMS,"verified_bytes":bytes,"bytes_per_second":bytes as f64/elapsed}));
        Ok::<_,anyhow::Error>(())
    }.await;
    let closed = node.shutdown(ShutdownMode::Preserve).await?;
    run?;
    ensure!(
        matches!(closed,NodeOutcome::Stopped(report) if report.cells_drained && report.application_work_drained && !report.drain_timed_out)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "sustained private TCP and UDP load with the pinned kernel"]
async fn sustained_gateway() -> Result<()> {
    let image = kernel()?;
    let (v4, v6) = tokio::join!(
        pressure(image.clone(), "127.0.0.1:0", false),
        pressure(image, "[::1]:0", false)
    );
    v4?;
    v6
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "long-lived connections followed by ten minutes of private TCP and UDP churn"]
async fn gateway_endurance() -> Result<()> {
    let image = kernel()?;
    let (v4, v6) = tokio::join!(
        pressure(image.clone(), "127.0.0.1:0", true),
        pressure(image, "[::1]:0", true)
    );
    v4?;
    v6
}
