// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An owner tells the nodes that call it how long its lease runs.
//!
//! Each node looks at the lease of every owner it uses again and again. As
//! reads of the bucket, that would grow with the square of the fleet.

use crate::ownership_store::NodeLeaseWire;
use crate::peer_auth::{self, PeerAuth};
use anyhow::Context;
use cellule_logic::NodeLeaseRecord;
use std::future::Future;
use std::time::Duration;

pub(crate) const CHALLENGE: &str = "x-cells-lease-challenge";
pub(crate) const PROOF: &str = "x-cells-lease-proof";
pub(crate) const PATH: &str = "/peer/lease";
/// An owner that needs longer counts as silent.
const ANSWER_LIMIT: Duration = Duration::from_secs(1);
const MAX_RECORD_BYTES: usize = 1 << 20;

/// Look at the lease of `owner` again, which was at `addr` so far. `stored`
/// reads the bucket, for an owner that does not answer.
pub(crate) async fn refresh<E>(
    http: &reqwest::Client,
    auth: &PeerAuth,
    owner: &str,
    addr: &str,
    generation: &str,
    lineage: Option<&str>,
    stored: impl Future<Output = Result<Option<NodeLeaseRecord>, E>>,
) -> Result<Option<NodeLeaseRecord>, E> {
    // A simulated fleet has no wire between its nodes.
    if !cfg!(all(test, cellule_internal_tests)) {
        match crate::asyncrt::timeout(
            ANSWER_LIMIT,
            ask(http, auth, owner, addr, generation, lineage),
        )
        .await
        {
            Ok(Ok(lease)) => return Ok(Some(lease.into_record(String::new()))),
            Ok(Err(error)) => {
                let error = format!("{error:#}");
                tracing::debug!(event = "peer_lease_untold", %owner, %error, "asking the bucket");
            }
            Err(_) => {
                tracing::debug!(event = "peer_lease_silent", %owner, "asking the bucket");
            }
        }
    }
    stored.await
}

pub(crate) async fn ask(
    http: &reqwest::Client,
    auth: &PeerAuth,
    owner: &str,
    addr: &str,
    generation: &str,
    lineage: Option<&str>,
) -> anyhow::Result<NodeLeaseWire> {
    let lineage = lineage.context("no lease lineage")?;
    let challenge = crate::peer_probe::lease_challenge();
    let request = http
        .get(format!("http://{addr}{PATH}"))
        .header(CHALLENGE, &challenge);
    let request = auth.sign(request, "GET", PATH, &[], owner)?;
    let mut answer = request.send().await?.error_for_status()?;
    peer_auth::validate_response(answer.headers())?;
    let mut record = Vec::new();
    while let Some(chunk) = answer.chunk().await? {
        anyhow::ensure!(
            record.len().saturating_add(chunk.len()) <= MAX_RECORD_BYTES,
            "the lease of node {owner} is too large"
        );
        record.extend_from_slice(&chunk);
    }
    let proof = answer
        .headers()
        .get(PROOF)
        .context("unsigned peer lease")?
        .to_str()?;
    crate::peer_probe::verify_lease(generation, &challenge, &record, proof)?;
    let lease: NodeLeaseWire = serde_json::from_slice(&record).context("decode a node lease")?;
    anyhow::ensure!(
        lease.node == owner
            && lease.addr == addr
            && lease.lineage == lineage
            && lease.peer_protocol == peer_auth::PROTOCOL_VERSION
            && lease.generation == generation
            && lease.probe_public_key == generation,
        "lease identity changed"
    );
    Ok(lease)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn signer() -> crate::peer_probe::PeerProbeSigner {
        crate::peer_probe::PeerProbeSigner::from_secret([3; 32])
    }

    /// An owner that takes one request and gives `answer`, or none.
    async fn owner(answer: Option<String>) -> anyhow::Result<String> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        let serving = addr.clone();
        crate::asyncrt::try_spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(stream.read_u8().await.unwrap());
            }
            assert!(head.starts_with(b"GET /peer/lease HTTP/1.1\r\n"));
            if let Some(answer) = answer {
                let (headers, body) = answer.split_once("\r\n\r\n").unwrap();
                let answer = if let Some(mode) = body.strip_prefix("proof-") {
                    let head = std::str::from_utf8(&head).unwrap();
                    let challenge = head
                        .lines()
                        .find_map(|line| line.strip_prefix("x-cells-lease-challenge: "))
                        .unwrap();
                    let mut value = record(2_000);
                    value["addr"] = serving.into();
                    if mode == "different" {
                        value["node"] = "other".into();
                    }
                    let body = value.to_string();
                    let challenge = if mode == "stale" {
                        &"00".repeat(32)
                    } else {
                        challenge
                    };
                    let proof = signer().lease_proof(challenge, body.as_bytes()).unwrap();
                    let headers = headers.split("content-length:").next().unwrap();
                    format!(
                        "{headers}{PROOF}: {proof}\r\ncontent-length: {}\r\n\r\n{body}",
                        body.len()
                    )
                } else {
                    answer
                };
                stream.write_all(answer.as_bytes()).await.unwrap();
            }
            // It stays connected, as a frozen process does.
            std::future::pending::<()>().await
        })?
        .detach();
        Ok(addr)
    }

    fn answer(status: &str, body: &str) -> Option<String> {
        Some(format!(
            "HTTP/1.1 {status}\r\n{}: {}\r\ncontent-length: {}\r\n\r\n{body}",
            peer_auth::RESPONSE_VERSION_HEADER,
            peer_auth::PROTOCOL_VERSION_TEXT,
            body.len()
        ))
    }

    fn record(expires_ms: u64) -> serde_json::Value {
        serde_json::json!({
            "lineage": "00000000000000000000000000000001",
            "node": "owner",
            "expires_ms": expires_ms,
            "addr": "owner:8081",
            "probe_public_key": signer().public_key_hex(),
            "peer_protocol": 1,
            "paced_handoff": true,
            "generation": signer().public_key_hex(),
        })
    }

    #[tokio::test]
    async fn the_bucket_is_read_only_for_an_owner_that_does_not_tell() -> anyhow::Result<()> {
        let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain
            .run(async {
                let http = reqwest::Client::builder().no_proxy().build()?;
                let auth = PeerAuth::new([0; 32], "caller")?;
                let told = record(2_000).to_string();
                let nobody = {
                    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
                    listener.local_addr()?.to_string()
                };
                for (case, addr, expected) in [
                    ("told", owner(answer("200 OK", "proof-valid")).await?, 2_000),
                    (
                        "stale",
                        owner(answer("200 OK", "proof-stale")).await?,
                        1_000,
                    ),
                    (
                        "changed",
                        owner(answer("200 OK", "proof-different")).await?,
                        1_000,
                    ),
                    ("unsigned", owner(answer("200 OK", &told)).await?, 1_000),
                    // An owner of an older version, and one without a lease.
                    ("old", owner(answer("404 Not Found", "{}")).await?, 1_000),
                    ("none", owner(answer("503 Busy", "{}")).await?, 1_000),
                    ("garbage", owner(answer("200 OK", "{}")).await?, 1_000),
                    ("silent", owner(None).await?, 1_000),
                    ("gone", nobody, 1_000),
                ] {
                    let mut read = false;
                    let stored = async {
                        read = true;
                        let lease: NodeLeaseWire = serde_json::from_value(record(1_000))?;
                        Ok::<_, anyhow::Error>(Some(lease.into_record("stored".into())))
                    };
                    let lease = refresh(
                        &http,
                        &auth,
                        "owner",
                        &addr,
                        &signer().public_key_hex(),
                        Some("00000000000000000000000000000001"),
                        stored,
                    )
                    .await?;
                    let lease = lease.context(case)?;
                    assert_eq!(lease.expires_ms, expected, "{case}");
                    assert_eq!(lease.generation, signer().public_key_hex(), "{case}");
                    assert_eq!(read, expected == 1_000, "{case}");
                }
                Ok(())
            })
            .await;
        domain.shutdown().await;
        result?
    }
}
