// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Read the guest's original Queue send receipt and both brokers' settled
//! messages without submitting another command.
use crate::{
    configuration::{cluster, Namespace, TIMEOUT},
    guest_binding_receipt::{self, Child},
    queue::{DEAD, GUEST},
};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    engine_api::queue_cell_scope,
    sdk::consensus::{
        CellHistory, CellId, Durability, ProposalId, QueryConsistency, QueryOptions, RaftCells,
    },
};
use cellule_native::clone::{Object, StructuredValue, Value as CloneValue, ViewKind};
use rand::RngCore as _;
use serde::Deserialize;
use serde_json::{json, Map, Value};

const OPERATOR_READ: &str = "__cellule_queue_operator_read";

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Stage {
    BeforeWrite,
    Original,
    ChangedInput,
    Settlement,
}

pub(super) async fn observe(
    service: &RaftCells,
    source: CellId,
    stage: Stage,
    minimum: Durability,
) -> Result<Value> {
    if matches!(stage, Stage::Settlement) {
        return settlement(service).await;
    }
    let source = guest_binding_receipt::source_history(service, source).await?;
    let target = history(service, Namespace::GuestQueue, GUEST[0]).await?;
    if matches!(stage, Stage::BeforeWrite) {
        ensure!(
            source.is_none() && target.is_none(),
            "guest Queue source or target already exists"
        );
        return Ok(json!({"source_absent":true, "target_absent":true}));
    }
    let source = source.context("guest source history")?;
    let child = Child {
        // The original publish is the fresh source's first send to this queue.
        // Delivery records and state reads enter the source; they use no lane.
        id: guest_binding_receipt::first_lane(&source, 1)?,
        target: target.context("guest Queue history")?,
        contract: "__queueSend",
    };
    if matches!(stage, Stage::ChangedInput) {
        let changed = json!({"id":"original", "settle":"retry"});
        return child
            .conflict(service, send_request(&changed)?, minimum)
            .await;
    }
    let original = json!({"id":"original", "settle":"ack"});
    let result = child
        .receipt(service, send_request(&original)?, minimum)
        .await?;
    let mut observed = child.identity(&source, minimum, &result);
    observed["reply"] = guest_binding_receipt::named_reply(&result)?;
    Ok(observed)
}

async fn history(
    service: &RaftCells,
    namespace: Namespace,
    queue: &str,
) -> Result<Option<CellHistory>> {
    Ok(service
        .resolve_cell_history(
            cluster()?,
            namespace.id()?,
            CellId::new(queue_cell_scope(queue))?,
            QueryOptions::default(),
        )
        .await?)
}

/// Rebuild the producer's `__queueSend` input for one JSON body with no delay.
fn send_request(body: &Value) -> Result<Vec<u8>> {
    let body = cellule_native::json::stringify(&StructuredValue::from_json(body.clone())?)?
        .context("JSON Queue body")?
        .into_bytes();
    let length = u64::try_from(body.len())?;
    let mut graph = StructuredValue::from_json(json!([{ "entries": [{
        "body": null, "contentType": "json", "size": body.len(), "delaySeconds": 0,
    }] }]))?;
    // The producer appends the body buffer and its Uint8 view, then points
    // the entry's body at the view.
    let buffer = u32::try_from(graph.objects.len())?;
    graph.objects.push(Object::ArrayBuffer {
        bytes: body,
        max_length: None,
        immutable: false,
    });
    graph.objects.push(Object::View {
        buffer,
        kind: ViewKind::Uint8,
        offset: 0,
        length,
        flags: 0,
    });
    let entry = graph
        .objects
        .iter_mut()
        .find_map(|object| match object {
            Object::Object(properties) => properties.iter_mut().find(|(key, _)| {
                matches!(key, CloneValue::String(key) if key.iter().copied().eq("body".encode_utf16()))
            }),
            _ => None,
        })
        .context("Queue send entry body")?;
    entry.1 = CloneValue::Reference(buffer + 1);
    guest_binding_receipt::named_request(GUEST[0], &graph)
}

/// Peek every guest queue and dead-letter queue through the pinned operator
/// read. A queue whose cell was never created reports null.
async fn settlement(service: &RaftCells) -> Result<Value> {
    let mut queues = Map::new();
    let selected = GUEST
        .into_iter()
        .map(|queue| (Namespace::GuestQueue, queue))
        .chain(DEAD.into_iter().map(|queue| (Namespace::DeadLetter, queue)));
    for (namespace, queue) in selected {
        let messages = match history(service, namespace, queue).await? {
            Some(history) => peek(service, history, queue).await?,
            None => Value::Null,
        };
        queues.insert(queue.into(), messages);
    }
    Ok(Value::Object(queues))
}

async fn peek(service: &RaftCells, history: CellHistory, queue: &str) -> Result<Value> {
    let cell = service.cell(history)?;
    let mut invocation = [0; 16];
    cellule::asyncrt::rng("guest-queue-observer").fill_bytes(&mut invocation);
    let input = StructuredValue::from_json(json!([{"op":"peek"}]))?;
    let response = cell
        .query(
            ProposalId::new(invocation)?,
            &cell.contract(OPERATOR_READ)?,
            guest_binding_receipt::named_request(queue, &input)?,
            QueryOptions {
                consistency: QueryConsistency::Linearizable,
                timeout: TIMEOUT,
                ..Default::default()
            },
        )
        .await?;
    let mut reply = guest_binding_receipt::named_reply(&response.result)?;
    let messages = reply["messages"].take();
    ensure!(messages.is_array(), "Queue peek omitted its messages");
    Ok(messages)
}
