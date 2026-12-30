// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellule.

//! Reaching a reserved-class cell from outside the fleet.
//!
//! The operator commands have to find a live node, sign a request with
//! the fleet secret, and post it to `/runtime/<scope>`, which forwards to the
//! cell's owner. Neither can open the object in the bucket instead: that writes
//! behind the fence, and the owner's next flush overwrites it. Neither can name
//! one node either, because an operator's internal listener has an ephemeral
//! port by default. Neither constraint becomes less true for the second command
//! that meets them.
//!
//! So this is that machinery, once. It was `sql_cli`'s, and it was already
//! generic in everything but the noun in its messages and the label it signs
//! with -- which is the shape that gets copied rather than shared. What stays
//! in `sql_cli` is what is actually about SQL: `exec`, `query`, and the
//! migration ledger, which extend `Reachable` from there.

use std::time::Duration;

use anyhow::{anyhow, bail, Context};
use serde_json::Value;

use crate::bucket::Bucket;
use crate::refusal::{unsent, FailedChange};

/// What a command is reaching, for the operator reading the error.
pub(crate) struct Subject {
    /// The resource as an operator names it: "database", "namespace".
    pub(crate) noun: &'static str,
    /// The `peer_auth` source label, which is what appears in a node's log.
    pub(crate) source: &'static str,
    /// How long one call may take. A migration on a large table is not a
    /// diagnostic ping, so this is the handler budget's order and not the
    /// probe's.
    pub(crate) timeout: Duration,
}

/// Where the fleet is, and how much the caller trusts what it advertises.
pub(crate) struct Fleet<'a> {
    pub(crate) bucket: &'a str,
    pub(crate) endpoint: Option<&'a str>,
    pub(crate) region: &'a str,
    pub(crate) unsafe_public_advertise: bool,
}

pub(crate) struct Entrance {
    node: String,
    url: String,
    path: String,
}

/// A database resolved to the nodes that can carry SQL to it.
pub(crate) struct Reachable {
    http: reqwest::Client,
    /// The fleet's shared peer secret, read from the bucket. `/runtime/` refuses
    /// an unsigned request, because a SQL database holds application data and
    /// answers arbitrary SQL.
    auth: crate::peer_auth::PeerAuth,
    /// Every node with a live lease. Any one of them forwards to the owner, so
    /// the list is a set of equal entrances and not a route: it stays correct
    /// even when the cell moves between calls.
    entrances: Vec<Entrance>,
    subject: Subject,
    max_response_bytes: Option<usize>,
}

impl Reachable {
    pub(crate) async fn open(
        fleet: Fleet<'_>,
        subject: Subject,
        scope: String,
        name: Option<&str>,
    ) -> anyhow::Result<Self> {
        Self::open_route(fleet, subject, scope, name, "runtime").await
    }

    /// Explicit private entrances bootstrap a managed Raft deployment without
    /// requiring legacy ownership leases. Data execution stays server-owned.
    pub(crate) async fn open_at(
        fleet: Fleet<'_>,
        subject: Subject,
        scope: String,
        name: Option<&str>,
        entrances: Vec<(String, String)>,
    ) -> anyhow::Result<Self> {
        let bucket = crate::fleet::bucket_client(fleet.bucket, fleet.endpoint, fleet.region)?;
        Self::from_entrances(&bucket, subject, scope, name, entrances).await
    }

    pub(crate) async fn open_inventory(
        fleet: Fleet<'_>,
        subject: Subject,
        scope: String,
    ) -> anyhow::Result<Self> {
        Self::open_route(fleet, subject, scope, None, "event-inventory").await
    }

    pub(crate) async fn open_state(
        fleet: Fleet<'_>,
        subject: Subject,
        scope: String,
    ) -> anyhow::Result<Self> {
        Self::open_route(fleet, subject, scope, None, "event-state").await
    }

    pub(crate) async fn open_source(
        fleet: Fleet<'_>,
        subject: Subject,
        scope: String,
    ) -> anyhow::Result<Self> {
        Self::open_route(fleet, subject, scope, None, "outbox").await
    }

    pub(crate) async fn open_stream(
        fleet: Fleet<'_>,
        subject: Subject,
        scope: String,
    ) -> anyhow::Result<Self> {
        Self::open_route(fleet, subject, scope, None, "streams").await
    }

    pub(crate) async fn open_catalog(
        fleet: Fleet<'_>,
        subject: Subject,
        scope: String,
    ) -> anyhow::Result<Self> {
        Self::open_route(fleet, subject, scope, None, "catalogs").await
    }

    async fn open_route(
        fleet: Fleet<'_>,
        subject: Subject,
        scope: String,
        name: Option<&str>,
        route: &str,
    ) -> anyhow::Result<Self> {
        let bucket = crate::fleet::bucket_client(fleet.bucket, fleet.endpoint, fleet.region)?;
        if route == "runtime" {
            return Self::from_bucket(&bucket, fleet.unsafe_public_advertise, subject, scope, name)
                .await;
        }
        let nodes = live_nodes(&bucket, fleet.unsafe_public_advertise, subject.source).await?;
        Self::from_entrances_route(&bucket, subject, scope, name, nodes, route).await
    }

    pub(crate) async fn from_bucket(
        bucket: &Bucket,
        unsafe_public_advertise: bool,
        subject: Subject,
        scope: String,
        name: Option<&str>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            cellule_logic::cell::valid_cell_scope(&scope)
                && crate::deploy::is_reserved_scope(&scope),
            "invalid operator cell scope"
        );
        let nodes = live_nodes(bucket, unsafe_public_advertise, subject.source).await?;
        Self::from_entrances(bucket, subject, scope, name, nodes).await
    }

    pub(crate) async fn from_entrances(
        bucket: &Bucket,
        subject: Subject,
        scope: String,
        name: Option<&str>,
        nodes: Vec<(String, String)>,
    ) -> anyhow::Result<Self> {
        Self::from_entrances_route(bucket, subject, scope, name, nodes, "runtime").await
    }

    pub(crate) async fn from_entrances_route(
        bucket: &Bucket,
        subject: Subject,
        scope: String,
        name: Option<&str>,
        nodes: Vec<(String, String)>,
        route: &str,
    ) -> anyhow::Result<Self> {
        if route == "runtime" {
            anyhow::ensure!(
                cellule_logic::cell::valid_cell_scope(&scope)
                    && crate::deploy::is_reserved_scope(&scope),
                "invalid operator cell scope"
            );
        }
        anyhow::ensure!(!nodes.is_empty(), "no current routing entrance observed");
        // The same secret and the same source shape `cellule diagnose` uses.
        let auth = crate::peer_auth::PeerAuth::new(
            crate::peer_auth::load_existing(bucket).await?,
            subject.source,
        )?;
        let http = http(subject.timeout)
            .build()
            .with_context(|| format!("build the {} client", subject.noun))?;
        let mut path = format!("/{route}/{scope}");
        if let Some(name) = name {
            // An operator command can be the first request to construct a
            // reserved cell. A later named binding call cannot repair the
            // identity that the existing activation already cached.
            path.push('?');
            path.push_str(
                &url::form_urlencoded::Serializer::new(String::new())
                    .append_pair("name", name)
                    .finish(),
            );
        }
        Ok(Self {
            http,
            auth,
            subject,
            max_response_bytes: if route == "event-inventory" {
                Some(crate::runtime::event_inventory::MAX_REPLY_BYTES)
            } else if route == "event-state" {
                Some(crate::runtime::event_state::MAX_REPLY_BYTES)
            } else if route == "filesystem-state" {
                Some(crate::runtime::filesystem_state::MAX_REPLY_BYTES)
            } else if route == "filesystem" {
                Some(crate::filesystem_state::MAX_REPLY_BYTES)
            } else {
                matches!(route, "outbox" | "streams" | "catalogs" | "websockets")
                    .then_some(crate::runtime::source_control::MAX_REPLY_BYTES)
            },
            entrances: nodes
                .into_iter()
                .map(|(node, addr)| Entrance {
                    node,
                    url: format!("http://{addr}{path}"),
                    path: path.clone(),
                })
                .collect(),
        })
    }

    /// A web console must bound transport memory even if a peer predates
    /// server-side result budgets. This does not imply a write was rolled back.
    pub(crate) fn with_response_limit(mut self, limit: usize) -> Self {
        self.max_response_bytes = Some(limit);
        self
    }

    /// Bind durable operator receipts to the authenticated console principal.
    /// The host supplies this label; request bodies cannot choose it.
    pub(crate) async fn with_operator(
        mut self,
        bucket: &Bucket,
        operator: &str,
    ) -> anyhow::Result<Self> {
        self.auth = crate::peer_auth::PeerAuth::new(
            crate::peer_auth::load_existing(bucket).await?,
            operator,
        )?;
        Ok(self)
    }

    /// The signed query is refused by old entrances before dispatch. New
    /// entrances use a read-only RPC, which old cron owners cannot interpret
    /// as their legacy fetch/arm protocol.
    pub(crate) fn with_cron_history(mut self) -> Self {
        for entrance in &mut self.entrances {
            let suffix = if entrance.path.contains('?') {
                "&inspection=cron_history_v1"
            } else {
                "?inspection=cron_history_v1"
            };
            entrance.path.push_str(suffix);
            entrance.url.push_str(suffix);
        }
        self
    }

    /// A lease outlives the node that wrote it, and a node that drains keeps
    /// its lease while it refuses work, so the first entrance in the list is
    /// not always usable. Move to the next one when a node cannot be reached
    /// or is draining, because in both cases the request provably did not run.
    /// Nothing else is retried: a timeout is not evidence that the work was
    /// refused, and re-sending a migration that in fact ran would apply it
    /// twice.
    ///
    /// [`FailedChange::of`] tells what the error of a failed call proves.
    pub(crate) async fn call(&self, body: Value) -> anyhow::Result<Value> {
        // Signed per entrance, because the signature binds the node it is
        // addressed to: a signature for one node is not replayable at another.
        let payload = serde_json::to_vec(&body)
            .context("encode the request")
            .map_err(unsent)?;
        let mut refused = Vec::new();
        for (index, entrance) in self.entrances.iter().enumerate() {
            let last = index + 1 == self.entrances.len();
            let url = &entrance.url;
            let request = self
                .auth
                .sign(
                    self.http.post(url).body(payload.clone()),
                    "POST",
                    &entrance.path,
                    &payload,
                    &entrance.node,
                )
                .with_context(|| format!("sign the request to {}", entrance.node))
                .map_err(unsent)?;
            let response = match request.send().await {
                Ok(response) => response,
                Err(error) if error.is_connect() && !last => {
                    refused.push(format!("{url}: {}", reason(&error)));
                    continue;
                }
                Err(error) => {
                    let subject = format!("reach the {} at {url}", self.subject.noun);
                    return Err(transport(error, &subject, &refused));
                }
            };
            let status = response.status();
            let text = match self.max_response_bytes {
                Some(limit) => bounded_reply(response, limit).await?,
                None => response
                    .text()
                    .await
                    .map_err(|error| transport(error, "read the reply", &[]))?,
            };
            // The dispatcher refusing at the door is the doc comment's
            // criterion exactly: the request provably did not run, so the
            // next entrance is safe to try where a timeout would not be.
            let value: Value = serde_json::from_str(&text)
                .with_context(|| format!("decode the reply ({status}): {text}"))?;
            let at_the_door = unsubmitted_refusal(status, &value);
            if at_the_door && !last {
                refused.push(format!("{url}: the node refused before dispatch"));
                continue;
            }
            let failure = if let Some(error) = value.get("error") {
                error.as_str().map_or_else(|| error.to_string(), Into::into)
            } else if !status.is_success() {
                format!(
                    "the {} refused the request ({status}): {text}",
                    self.subject.noun
                )
            } else if let Some(result) = value.get("result") {
                return Ok(result.clone());
            } else {
                format!("the reply carried no result: {text}")
            };
            let failure = anyhow!("{failure}{}", report(&refused));
            return Err(if at_the_door {
                unsent(failure)
            } else if crate::refusal::proven(&value) {
                FailedChange::Refused.with(failure)
            } else {
                failure
            });
        }
        Err(unsent(anyhow!(
            "no node in the fleet answered{}",
            report(&refused)
        )))
    }
}

/// The client of operator calls. It follows no redirect: a node that answers with
/// one has taken the change already, and nobody else may get it.
fn http(timeout: Duration) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        // A migration on a large table is not a diagnostic ping, so this
        // budget is the handler budget's order rather than the probe's.
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
}

/// Why an exchange with a node failed, in words. The error itself can name
/// addresses and repeats them in its causes, so it stays the cause.
fn reason(error: &reqwest::Error) -> &'static str {
    if error.is_builder() {
        "the request could not be built"
    // Connecting has a limit of its own, so such an error can be both.
    } else if error.is_connect() {
        "could not connect to the node"
    } else if error.is_timeout() {
        "the node did not answer in time"
    } else {
        "the connection broke before the whole answer arrived"
    }
}

/// The error of an exchange that failed while the caller was `doing` something.
/// Only a request that never had a connection was certainly not sent.
pub(crate) fn transport(error: reqwest::Error, doing: &str, refused: &[String]) -> anyhow::Error {
    let sent = !(error.is_connect() || error.is_builder());
    let text = format!("{doing}: {}{}", reason(&error), report(refused));
    let error = anyhow::Error::new(error).context(text);
    if sent {
        error
    } else {
        unsent(error)
    }
}

fn unsubmitted_refusal(status: reqwest::StatusCode, body: &Value) -> bool {
    // An unknown outcome overrides textual errors, including an error message
    // containing these words after a mutation committed. Only the actual
    // top-level door refusals can authorize trying another entrance.
    status == reqwest::StatusCode::SERVICE_UNAVAILABLE
        && body.get("outcome").is_none()
        && (body.get("draining").and_then(Value::as_bool) == Some(true)
            || body.get("error").and_then(Value::as_str) == Some("dispatcher unavailable"))
}

pub(crate) async fn bounded_reply(
    mut response: reqwest::Response,
    limit: usize,
) -> anyhow::Result<String> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| transport(error, "read the operator reply", &[]))?
    {
        anyhow::ensure!(
            bytes.len().saturating_add(chunk.len()) <= limit,
            "operator reply exceeds the dashboard byte limit; write outcome may be unknown"
        );
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8(bytes).context("operator reply is not UTF-8")
}

async fn live_nodes(
    bucket: &Bucket,
    unsafe_public_advertise: bool,
    source: &str,
) -> anyhow::Result<Vec<(String, String)>> {
    let nodes = crate::fleet::node_lease_ids(bucket).await?;
    if nodes.is_empty() {
        bail!("no node leases in the bucket; cellule {source} needs a running fleet");
    }
    let mut reachable = Vec::new();
    let mut refused = Vec::new();
    for node in &nodes {
        let lease = match crate::fleet::live_node_lease(bucket, node).await {
            Ok(Some(lease)) => lease,
            Ok(None) => continue,
            Err(error) => {
                refused.push(format!("{node}: {error}"));
                continue;
            }
        };
        let advertise = match crate::startup::parse_advertise(&lease.addr) {
            Ok(advertise) => advertise,
            Err(error) => {
                refused.push(format!(
                    "{node}: malformed address {:?}: {error}",
                    lease.addr
                ));
                continue;
            }
        };
        if advertise.is_public_ip() && !unsafe_public_advertise {
            refused.push(format!(
                "{node}: public advertise address {}; use a private overlay or \
                 --unsafe-public-advertise",
                lease.addr
            ));
            continue;
        }
        reachable.push((node.clone(), lease.addr.clone()));
    }
    if reachable.is_empty() {
        bail!(
            "no node in the fleet is reachable; every lease is expired or refused{}",
            report(&refused)
        );
    }
    Ok(reachable)
}

/// Indented detail under a refusal, or nothing when there is none to give.
pub(crate) fn report(refused: &[String]) -> String {
    if refused.is_empty() {
        String::new()
    } else {
        format!("\n  {}", refused.join("\n  "))
    }
}

#[cfg(test)]
#[path = "operator_tests.rs"]
mod tests;
