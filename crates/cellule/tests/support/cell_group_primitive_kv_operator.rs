// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise authenticated KV conditional edits across reply loss and replacement.

use super::{
    evidence::{Outcome, OutcomeKind},
    primitive_driver::{Deployment, FamilyDriver, Faults, Path, Phase, Record},
    primitive_kv_identity,
    primitive_relay::Relay,
};
use anyhow::{ensure, Context as _, Result};
use base64::Engine as _;
use cellule::sdk::kv::{EditExpiration, EditIdentity, RevisionCondition};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};

const PRIMARY: &str = "primitive/k0";
const OTHER: &str = "primitive/k1";
const KEY: &str = "case26/operator-revision";
const CONDITION: &str = "cellule::sdk::kv::RevisionCondition";
const VALIDATE: &str = "cellule::sdk::kv::RevisionCondition::validate";
const EXPIRATION: &str = "cellule::sdk::kv::EditExpiration";
const EDIT_IDENTITY: &str = "cellule::sdk::kv::EditIdentity";
const ORIGINAL: &str = "original";
const COMMITTED: &str = "committed";

#[derive(Default)]
pub(super) struct KvOperator {
    records: Vec<Record>,
    initial: Option<Entry>,
    committed: Option<Entry>,
    edit: Option<PendingEdit>,
}

struct PendingEdit {
    request: Value,
    receipt_identity: String,
}

struct Entry {
    state: Value,
    revision: String,
    number: u64,
    history: String,
    payload: String,
}

impl Entry {
    fn new(state: Value, phase: &str, expected: &[u8], expiration: Option<u64>) -> Result<Self> {
        let bytes = if expected.len() > cellule_logic::kv::MAX_INLINE_VALUE_BYTES {
            ensure!(
                state["valueEncoding"] == "base64",
                "expected external KV bytes"
            );
            base64::engine::general_purpose::STANDARD
                .decode(state["value"].as_str().context("external KV bytes")?)?
        } else {
            serde_json::from_value::<Vec<u8>>(state["value"].clone())?
        };
        ensure!(
            state["found"] == true
                && bytes == expected
                && state["tag"] == "text"
                && state["metadata"] == metadata(phase)
                && state["expiration"] == json!(expiration),
            "unexpected persisted operator value, metadata or expiry for {phase}"
        );
        let revision = state["revision"]
            .as_str()
            .context("KV revision")?
            .to_owned();
        RevisionCondition {
            revision: Some(revision.clone()),
        }
        .validate()?;
        let (history, number) = revision
            .strip_prefix("cg1:")
            .and_then(|rest| rest.split_once(':'))
            .context("operator revision has no shared-group history")?;
        let (number, history) = (number.parse()?, history.to_owned());
        Ok(Self {
            state,
            revision,
            number,
            history,
            payload: format!("{}/{}", bytes.len(), hex::encode(Sha256::digest(&bytes))),
        })
    }

    fn expiry(&self) -> Result<u64> {
        self.state["expiration"]
            .as_u64()
            .context("initial absolute KV expiry")
    }

    fn proof_identity(&self) -> String {
        format!("{}/{}", self.revision, self.payload)
    }
}

fn metadata(text: &str) -> String {
    json!({"phase":text}).to_string()
}

fn external_value() -> Vec<u8> {
    vec![b'v'; cellule_logic::kv::MAX_INLINE_VALUE_BYTES + 1]
}

fn edit(revision: Option<&str>, text: &str, expiration: EditExpiration) -> Value {
    json!({
        "op":"edit", "key": KEY,
        "condition": RevisionCondition { revision: revision.map(str::to_owned) },
        "expiration_mode": expiration,
        "value": base64::engine::general_purpose::STANDARD.encode(text),
        "metadata":metadata(text), "tag":"text",
    })
}

async fn call(
    deployment: &Deployment,
    slot: usize,
    namespace: &str,
    body: &Value,
) -> Result<Value> {
    deployment
        .operator()?
        .call(
            deployment,
            slot,
            &cellule::engine_api::kv_cell_scope(namespace, 0),
            &format!("{namespace}/0"),
            body,
        )
        .await
}

fn inspect() -> Value {
    json!({"op":"get","key":KEY})
}

fn applied() -> Value {
    json!({"ok":true,"conflict":false})
}

fn conflict() -> Value {
    json!({"ok":false,"conflict":true})
}

async fn refusal(deployment: &Deployment, slot: usize, condition: Option<&str>) -> Result<()> {
    let result = call(
        deployment,
        slot,
        PRIMARY,
        &edit(condition, "refused", EditExpiration::Never),
    )
    .await?;
    ensure!(
        result == conflict(),
        "KV condition changed retained data: {result}"
    );
    Ok(())
}

impl KvOperator {
    fn committed_record(
        &mut self,
        deployment: &Deployment,
        symbol: &'static str,
        entry: &Entry,
        identity: &str,
    ) -> Result<()> {
        let state = serde_json::to_vec(&entry.state)?;
        let result = serde_json::to_vec(&applied())?;
        let outcome = Outcome::new(OutcomeKind::Committed, &result, &state, None);
        self.records.push(Record {
            symbol,
            identity: identity.to_owned(),
            expected: outcome.clone(),
            observed: outcome,
            proof: deployment.configuration.minimum.clone(),
            duplicate_commits: 0,
        });
        Ok(())
    }

    async fn baseline(&mut self, deployment: &Deployment) -> Result<()> {
        let expiry = u64::try_from(cellule::asyncrt::wall_ms())? + 1_200_000;
        let create = edit(
            None,
            ORIGINAL,
            EditExpiration::At {
                timestamp_ms: expiry,
            },
        );
        ensure!(
            call(deployment, 0, PRIMARY, &inspect()).await?
                == json!({"found":false,"revision":null})
        );
        ensure!(call(deployment, 0, PRIMARY, &create).await? == applied());
        let before = Entry::new(
            call(deployment, 1, PRIMARY, &inspect()).await?,
            ORIGINAL,
            ORIGINAL.as_bytes(),
            Some(expiry),
        )?;
        refusal(deployment, 1, None).await?;
        let foreign = if deployment.configuration.occupancy == 2 {
            ensure!(call(deployment, 0, OTHER, &create).await? == applied());
            let other = Entry::new(
                call(deployment, 1, OTHER, &inspect()).await?,
                ORIGINAL,
                ORIGINAL.as_bytes(),
                Some(expiry),
            )?;
            ensure!(
                other.history != before.history && other.number == before.number,
                "foreign cell control must expose the same sequence in a different history"
            );
            other.revision
        } else {
            let digest = if before.history == "01".repeat(32) {
                "02"
            } else {
                "01"
            };
            format!("cg1:{}:{}", digest.repeat(32), before.number)
        };
        refusal(deployment, 1, Some(&foreign)).await?;
        let decimal = before.number.to_string();
        refusal(deployment, 1, Some(&decimal)).await?;
        let malformed = RevisionCondition {
            revision: Some(format!("0{decimal}")),
        };
        ensure!(malformed.validate().is_err());
        let request = edit(
            malformed.revision.as_deref(),
            "refused",
            EditExpiration::Never,
        );
        let operator = deployment.operator()?;
        let (status, reply) = operator
            .wire(
                deployment,
                1,
                operator.address(1)?,
                &cellule::engine_api::kv_cell_scope(PRIMARY, 0),
                "primitive/k0/0",
                &request,
            )
            .await?;
        ensure!(
            status == 400
                && reply["error"]
                    .as_str()
                    .is_some_and(|error| error.contains("KV_ERROR")),
            "malformed revision lost its public validation error: {status} {reply}"
        );
        let unchanged = call(deployment, 2, PRIMARY, &inspect()).await?;
        ensure!(
            unchanged == before.state,
            "a refused edit changed KV state: {unchanged}"
        );
        self.committed_record(deployment, CONDITION, &before, &before.revision)?;
        self.records.push(Record {
            symbol: VALIDATE,
            identity: format!("invalid/{decimal}"),
            expected: Outcome::new(
                OutcomeKind::Refused,
                b"",
                &serde_json::to_vec(&before.state)?,
                Some("KV_ERROR"),
            ),
            observed: Outcome::new(
                OutcomeKind::Refused,
                b"",
                &serde_json::to_vec(&unchanged)?,
                Some("KV_ERROR"),
            ),
            proof: "none".into(),
            duplicate_commits: 0,
        });
        self.initial = Some(before);
        Ok(())
    }

    async fn cut(
        &mut self,
        deployment: &Deployment,
        leader: Option<usize>,
        faults: &mut Faults,
    ) -> Result<()> {
        let ingress = leader.unwrap_or(0);
        let before = self.initial.as_ref().context("operator baseline")?;
        let expected = external_value();
        let mut request = edit(Some(&before.revision), COMMITTED, EditExpiration::Preserve);
        request["value"] = json!(base64::engine::general_purpose::STANDARD.encode(&expected));
        let identity = EditIdentity {
            history: hex::decode(&before.history)?
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid KV history size"))?,
            client: [229; 12],
            sequence: 1,
            retry_until_ms: u64::try_from(cellule::asyncrt::wall_ms())? + 590_000,
        };
        request["op"] = json!("edit-identified");
        request["request_identity"] = serde_json::to_value(&identity)?;
        let operator = deployment.operator()?;
        let relay = Relay::start(operator.address(ingress)?.parse()?).await?;
        relay.arm();
        let lost = operator
            .wire(
                deployment,
                ingress,
                &relay.address().to_string(),
                &cellule::engine_api::kv_cell_scope(PRIMARY, 0),
                "primitive/k0/0",
                &request,
            )
            .await;
        ensure!(
            lost.is_err(),
            "operator caller received the successful reply"
        );
        relay.settled(1)?;
        let observed = call(deployment, (ingress + 1) % 3, PRIMARY, &inspect()).await?;
        let after = Entry::new(observed, COMMITTED, &expected, Some(before.expiry()?))?;
        ensure!(
            after.history == before.history && after.number == before.number + 1,
            "lost operator reply did not leave exactly one conditional edit"
        );
        let receipt_identity = format!(
            "kv-edit/{}/{}/{}/{}",
            hex::encode(identity.history),
            hex::encode(identity.client),
            identity.sequence,
            after.revision,
        );
        if leader.is_none() {
            faults.push(Path::Admin, "commit-reply-lost", &receipt_identity);
        }
        faults.push(Path::Admin, "kv-edit-reply-lost", &after.proof_identity());
        self.committed = Some(after);
        self.edit = Some(PendingEdit {
            request,
            receipt_identity,
        });
        if let Some(leader) = leader {
            // The voter can still be completing an apply or checkpoint after the
            // independent read proves the edit. The kill guard checks the exact
            // term and history of the aligned leader once it is ready.
            super::primitive_leader::settled(deployment, &[0, 1, 2], "kv", |_, ready| {
                ready.member == leader + 1
            })
            .await?;
        }
        Ok(())
    }

    async fn reconcile(
        &mut self,
        deployment: &Deployment,
        joined: Option<usize>,
        faults: &mut Faults,
    ) -> Result<()> {
        let committed = self.committed.as_ref().context("lost conditional edit")?;
        let edit_request = self.edit.as_ref().context("original conditional request")?;
        let request = &edit_request.request;
        // Retry through a different ingress from both the dropped reply and
        // the independent read that observed its committed value.
        let verifier = joined.unwrap_or(2);
        let retained = Entry::new(
            call(deployment, verifier, PRIMARY, &inspect()).await?,
            COMMITTED,
            &external_value(),
            Some(committed.expiry()?),
        )?;
        ensure!(
            retained.state == committed.state,
            "replaying voter did not observe the original revision and value"
        );
        ensure!(
            call(deployment, verifier, PRIMARY, request).await? == applied(),
            "identified edit did not return the original success receipt"
        );
        let mut changed = request.clone();
        changed["metadata"] = json!(metadata("changed-input"));
        let operator = deployment.operator()?;
        let (status, reply) = operator
            .wire(
                deployment,
                verifier,
                operator.address(verifier)?,
                &cellule::engine_api::kv_cell_scope(PRIMARY, 0),
                "primitive/k0/0",
                &changed,
            )
            .await?;
        ensure!(
            status == 409 && reply["error"] == "CommandConflict",
            "an occupied signed edit identity accepted different input: {status} {reply}"
        );
        refusal(
            deployment,
            verifier,
            self.initial.as_ref().map(|entry| entry.revision.as_str()),
        )
        .await?;
        ensure!(call(deployment, 0, PRIMARY, &inspect()).await? == committed.state);
        faults.push(
            Path::Admin,
            "kv-edit-receipt-replayed",
            &retained.proof_identity(),
        );
        if joined.is_none() {
            faults.push(
                Path::Admin,
                "kv-edit-conflict-refused",
                &edit_request.receipt_identity,
            );
        }
        faults.push(
            Path::Admin,
            "kv-revision-recovered",
            &retained.proof_identity(),
        );
        if joined.is_none() {
            faults.push(
                Path::Admin,
                "same-id-reconciled",
                &edit_request.receipt_identity,
            );
        }
        let receipt_identity = edit_request.receipt_identity.clone();
        self.committed_record(deployment, EDIT_IDENTITY, &retained, &receipt_identity)?;
        let clear = edit(
            Some(&retained.revision),
            "unexpiring",
            EditExpiration::Never,
        );
        ensure!(call(deployment, verifier, PRIMARY, &clear).await? == applied());
        let cleared = Entry::new(
            call(deployment, 1, PRIMARY, &inspect()).await?,
            "unexpiring",
            b"unexpiring",
            None,
        )?;
        ensure!(cleared.history == retained.history && cleared.number == retained.number + 1);
        self.committed_record(deployment, EXPIRATION, &cleared, &cleared.revision)
    }
}

impl FamilyDriver for KvOperator {
    fn entries(&self) -> &'static [&'static str] {
        &["kv-operator-revisions"]
    }

    fn coverage(&self) -> Vec<(&'static str, Vec<Path>)> {
        [CONDITION, VALIDATE, EXPIRATION, EDIT_IDENTITY]
            .into_iter()
            .map(|symbol| (symbol, vec![Path::Admin]))
            .collect()
    }

    fn prepare<'a>(&'a mut self, deployment: &'a Deployment) -> BoxFuture<'a, Result<()>> {
        Box::pin(primitive_kv_identity::prepare(deployment))
    }

    fn phase<'a>(
        &'a mut self,
        phase: Phase,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            match phase {
                Phase::Baseline => self.baseline(deployment).await,
                Phase::LoseReplies { leader } => self.cut(deployment, leader, faults).await,
                Phase::Minority { survivor } => {
                    let operator = deployment.operator()?;
                    let committed = self
                        .committed
                        .as_ref()
                        .context("lost edit before minority")?;
                    let proposed =
                        edit(Some(&committed.revision), "minority", EditExpiration::Never);
                    let scope = cellule::engine_api::kv_cell_scope(PRIMARY, 0);
                    for request in [inspect(), proposed] {
                        let (status, result) = operator
                            .wire(
                                deployment,
                                survivor,
                                operator.address(survivor)?,
                                &scope,
                                "primitive/k0/0",
                                &request,
                            )
                            .await?;
                        ensure!(
                            status == 503 && result["outcome"] == "unknown",
                            "operator {} did not refuse without a quorum: {status} {result}",
                            request["op"]
                        );
                    }
                    Ok(())
                }
                Phase::Reconcile { joined } => self.reconcile(deployment, joined, faults).await,
            }
        })
    }

    fn records(&mut self, path: Path) -> Result<Vec<Record>> {
        ensure!(
            path == Path::Admin,
            "KV revisions require the operator path"
        );
        Ok(std::mem::take(&mut self.records))
    }
}
