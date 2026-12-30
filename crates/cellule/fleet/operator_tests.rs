// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! What the error of an operator call proves about the change it was to make.

use super::*;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// What a node does with a request that arrived whole.
#[derive(Clone)]
enum Node {
    Answers(u16, Value),
    /// The reply stops in the middle.
    BreaksOff,
    HangsUp,
    StaysSilent,
}

fn reachable(addresses: &[String], timeout: Duration) -> anyhow::Result<Reachable> {
    let path = "/runtime/cell";
    Ok(Reachable {
        http: http(timeout).no_proxy().build()?,
        auth: crate::peer_auth::PeerAuth::new([7; 32], "operator-test")?,
        entrances: addresses
            .iter()
            .map(|address| Entrance {
                node: "node".into(),
                url: format!("http://{address}{path}"),
                path: path.into(),
            })
            .collect(),
        subject: Subject {
            noun: "database",
            source: "operator-test",
            timeout,
        },
        max_response_bytes: Some(1024),
    })
}

/// Serves one change. A redirect leads to the `next` node.
async fn serve(listener: &TcpListener, node: Node, next: Option<&String>) -> anyhow::Result<()> {
    let (mut stream, _) = listener.accept().await?;
    let mut request = Vec::new();
    while !arrived(&request) {
        if stream.read_buf(&mut request).await? == 0 {
            return Ok(());
        }
    }
    let (status, body, length) = match node {
        Node::Answers(status, body) => {
            let body = body.to_string();
            let length = body.len();
            (status, body, length)
        }
        Node::BreaksOff => (200, "{\"result\":".into(), 100),
        Node::HangsUp => return Ok(()),
        Node::StaysSilent => return closed(stream).await,
    };
    let location = next
        .filter(|_| status == 307)
        .map_or_else(String::new, |next| {
            format!("location: http://{next}/runtime/cell\r\n")
        });
    let head = format!(
        "HTTP/1.1 {status} Test\r\nconnection: close\r\n{location}content-length: {length}\r\n\r\n"
    );
    stream.write_all((head + &body).as_bytes()).await?;
    stream.shutdown().await?;
    closed(stream).await
}

/// Whether a request is here with its whole JSON body.
fn arrived(request: &[u8]) -> bool {
    let head = request.windows(4).position(|end| end == b"\r\n\r\n");
    head.is_some_and(|end| serde_json::from_slice::<Value>(&request[end + 4..]).is_ok())
}

/// Waits until the caller has gone.
async fn closed(mut stream: TcpStream) -> anyhow::Result<()> {
    let mut rest = Vec::new();
    let _ = stream.read_to_end(&mut rest).await;
    Ok(())
}

/// Sends one change to a fleet of these nodes, which are asked in this order. It need
/// not reach all of them.
async fn change(nodes: &[Node]) -> anyhow::Result<anyhow::Result<Value>> {
    let mut listeners = Vec::new();
    let mut addresses = Vec::new();
    for _ in nodes {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        addresses.push(listener.local_addr()?.to_string());
        listeners.push(listener);
    }
    let silent = nodes.iter().any(|node| matches!(node, Node::StaysSilent));
    let fleet = reachable(&addresses, Duration::from_secs(if silent { 1 } else { 30 }))?;
    let serving = async {
        for (index, (listener, node)) in listeners.iter().zip(nodes).enumerate() {
            serve(listener, node.clone(), addresses.get(index + 1)).await?;
        }
        std::future::pending::<anyhow::Result<_>>().await
    };
    crate::asyncrt::select_biased! { "the nodes serve only until the change has its result";
        result = fleet.call(json!({"op":"purge"})) => Ok(result),
        failed = serving => failed,
    }
}

fn refusal(result: anyhow::Result<Value>) -> (FailedChange, String) {
    let error = result.expect_err("the change must fail");
    (FailedChange::of(&error), error.to_string())
}

#[tokio::test]
async fn only_the_reply_of_a_node_proves_a_refusal() -> anyhow::Result<()> {
    let done = change(&[Node::Answers(200, json!({"result":{"changes":1}}))]).await?;
    assert_eq!(done?, json!({"changes":1}));
    for (status, body, outcome, reason) in [
        (
            400,
            json!({"error":"no such table: a","outcome":"not_committed"}),
            FailedChange::Refused,
            "no such table: a",
        ),
        // Event cells answer with a structured error and status 200.
        (
            200,
            json!({"error":{"code":"Forbidden"},"outcome":"not_committed"}),
            FailedChange::Refused,
            "{\"code\":\"Forbidden\"}",
        ),
        // An older node, or a commit that failed.
        (
            400,
            json!({"error":"no such table: a"}),
            FailedChange::Unknown,
            "no such table: a",
        ),
        (
            503,
            json!({"error":"dispatcher unavailable","outcome":"unknown"}),
            FailedChange::Unknown,
            "dispatcher unavailable",
        ),
        // The last node is at the door of a drain or has no dispatcher.
        (
            503,
            json!({"error":"dispatcher unavailable"}),
            FailedChange::NotSubmitted,
            "dispatcher unavailable",
        ),
        (
            503,
            json!({"error":"draining","draining":true}),
            FailedChange::NotSubmitted,
            "draining",
        ),
        (200, json!({}), FailedChange::Unknown, "no result"),
        (502, json!("bad gateway"), FailedChange::Unknown, "502"),
    ] {
        let case = format!("{status} {body}");
        let (proof, text) = refusal(change(&[Node::Answers(status, body)]).await?);
        assert_eq!(proof, outcome, "{case}");
        assert!(text.contains(reason), "{case}: {text}");
    }
    Ok(())
}

#[tokio::test]
async fn a_lost_reply_proves_nothing_and_says_what_happened() -> anyhow::Result<()> {
    let broken = "the connection broke before the whole answer arrived";
    for (node, reason) in [
        (Node::HangsUp, broken),
        (Node::BreaksOff, broken),
        (Node::StaysSilent, "the node did not answer in time"),
    ] {
        let (proof, text) = refusal(change(&[node]).await?);
        assert_eq!(proof, FailedChange::Unknown, "{text}");
        assert!(text.contains(reason), "{text}");
    }
    Ok(())
}

#[tokio::test]
async fn a_change_that_no_node_took_was_not_submitted() -> anyhow::Result<()> {
    let nobody = {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        listener.local_addr()?.to_string()
    };
    let second = Duration::from_secs(1);
    for fleet in [vec![nobody.clone()], vec![nobody.clone(), nobody]] {
        let fleet = reachable(&fleet, second)?;
        let (proof, text) = refusal(fleet.call(json!({"op":"purge"})).await);
        assert_eq!(proof, FailedChange::NotSubmitted, "{text}");
        assert!(text.contains("could not connect to the node"), "{text}");
    }
    let (proof, _) = refusal(reachable(&[], second)?.call(json!({})).await);
    assert_eq!(proof, FailedChange::NotSubmitted);
    Ok(())
}

#[tokio::test]
async fn the_node_that_took_the_change_decides() -> anyhow::Result<()> {
    let drains = Node::Answers(503, json!({"error":"draining","draining":true}));
    let refuses = json!({"error":"taken","outcome":"not_committed"});
    let (proof, text) = refusal(change(&[drains.clone(), Node::Answers(400, refuses)]).await?);
    assert_eq!(proof, FailedChange::Refused);
    assert!(text.starts_with("taken\n"), "{text}");
    assert!(text.contains("the node refused before dispatch"), "{text}");
    let (proof, text) = refusal(change(&[drains, Node::HangsUp]).await?);
    assert_eq!(proof, FailedChange::Unknown, "{text}");
    Ok(())
}

#[tokio::test]
async fn a_change_that_a_node_took_goes_to_no_other() -> anyhow::Result<()> {
    let again = Node::Answers(200, json!({"result":"made a second time"}));
    for (first, outcome) in [
        (Node::HangsUp, FailedChange::Unknown),
        (Node::BreaksOff, FailedChange::Unknown),
        (Node::StaysSilent, FailedChange::Unknown),
        (
            Node::Answers(503, json!({"error":"too much to do"})),
            FailedChange::Unknown,
        ),
        // To the other node.
        (Node::Answers(307, json!({})), FailedChange::Unknown),
        (
            Node::Answers(400, json!({"error":"taken","outcome":"not_committed"})),
            FailedChange::Refused,
        ),
    ] {
        let (proof, text) = refusal(change(&[first, again.clone()]).await?);
        assert_eq!(proof, outcome, "{text}");
    }
    Ok(())
}
