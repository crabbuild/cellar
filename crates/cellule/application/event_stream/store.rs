// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{
    authority::{Action, Authority},
    config::{Definition, Grant, Retention, Start},
    error::{error, DeliveryError, ErrorCode},
    Envelope,
};
use crate::application::storage::{SqlRow, SqlValue};
use crate::application::{Context, Result, Storage};
use anyhow::Context as _;
use base64::Engine;
use rand::RngCore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;

pub(crate) fn text(row: &SqlRow, key: &str) -> Result<String> {
    match row.get(key) {
        Some(SqlValue::Text(value)) => Ok(value.clone()),
        _ => Err(anyhow::anyhow!("invalid stored stream {key}")),
    }
}

pub(crate) fn number(row: &SqlRow, key: &str) -> Result<i64> {
    match row.get(key) {
        Some(SqlValue::Integer(value)) => Ok(*value),
        _ => Err(anyhow::anyhow!("invalid stored stream {key}")),
    }
}

pub(crate) fn operator(row: &SqlRow) -> Result<Option<String>> {
    match row.get("operator") {
        Some(SqlValue::Null) => Ok(None),
        Some(SqlValue::Text(value)) if !value.is_empty() && value.len() <= 256 => {
            Ok(Some(value.clone()))
        }
        _ => Err(error(
            ErrorCode::UnsupportedProtocol,
            "invalid stored operator provenance",
        )),
    }
}

pub(crate) fn uuid(label: &'static str) -> String {
    let mut bytes = [0; 16];
    crate::asyncrt::rng(label).fill_bytes(&mut bytes);
    bytes[6] = (bytes[6] & 15) | 64;
    bytes[8] = (bytes[8] & 63) | 128;
    hex::encode(bytes)
}

pub(crate) fn validate_id(id: &str) -> Result<()> {
    if id.len() != 32
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(error(
            ErrorCode::InvalidRequest,
            "invalid operation identity",
        ));
    }
    Ok(())
}

pub(crate) fn authority(context: &Context, action: Action) -> Result<Authority> {
    let authority = context
        .event_authority
        .clone()
        .ok_or_else(|| error(ErrorCode::Forbidden, "event RPC has no host authority"))?;
    let scope = &context
        .identity()
        .ok_or_else(|| error(ErrorCode::Forbidden, "event RPC requires a system cell"))?
        .scope;
    validate_authority(scope, &authority, action)?;
    Ok(authority)
}

pub(crate) fn validate_authority(scope: &str, authority: &Authority, action: Action) -> Result<()> {
    authority.validate()?;
    if authority.action != action {
        return Err(error(
            ErrorCode::Forbidden,
            "event RPC action does not match its authority",
        ));
    }
    super::validate_target(scope, authority)
}

pub(crate) fn authorize<'a>(
    definition: &'a Definition,
    authority: &Authority,
    action: Action,
    subscription: Option<&str>,
) -> Result<&'a Grant> {
    if !definition.resource.same_identity(&authority.resource) || authority.action != action {
        return Err(error(
            ErrorCode::Forbidden,
            "event resource or operation authority mismatch",
        ));
    }
    let grant = definition
        .grants
        .iter()
        .find(|grant| grant.id == authority.grant && grant.principal == authority.principal)
        .ok_or_else(|| {
            error(
                ErrorCode::Forbidden,
                "event resource grant is absent or revoked",
            )
        })?;
    let allowed = match action {
        Action::Resolve => {
            grant.publish || grant.read || grant.administer || !grant.subscriptions.is_empty()
        }
        Action::Configure | Action::Administer => grant.administer,
        Action::Append => grant.publish,
        Action::Read => grant.read,
        Action::Consume => subscription
            .is_some_and(|name| grant.subscriptions.iter().any(|allowed| allowed == name)),
    };
    if !allowed {
        return Err(error(
            ErrorCode::Forbidden,
            "event resource grant denies this operation",
        ));
    }
    Ok(grant)
}

pub(crate) fn load(db: &Storage) -> Result<(Definition, SqlRow)> {
    let (definition, row) = load_state(db)?;
    if text(&row, "lifecycle")? == "deleted" {
        return Err(error(
            ErrorCode::DestinationDeleted,
            "stream incarnation was deleted",
        ));
    }
    Ok((definition, row))
}

/// Capture durable deadline authority outside the operation's rollback scope.
/// Call only after authorization. A refusal or deduplicated mutation must not
/// forget observed expiry and authorize old receipts after wall-clock rollback.
pub(crate) fn clock(db: &Storage) -> Result<i64> {
    db.tx(|tx| {
        let (_, row) = load(tx)?;
        let prior = number(&row, "logical_ms")?;
        let now = crate::asyncrt::wall_ms().max(prior).max(0);
        if now != prior {
            tx.system_sql(
                "UPDATE __sys_stream SET logical_ms=? WHERE singleton=1",
                &[now.into()],
            )?;
        }
        Ok(now)
    })
}

pub(crate) fn resolve(context: &Context, body: &Value) -> Result<Value> {
    let caller = authority(context, Action::Resolve)?;
    resolve_read(&context.storage()?, &caller, body)
}

pub(crate) fn resolve_read(db: &Storage, caller: &Authority, body: &Value) -> Result<Value> {
    let encoded = body["binding"]
        .as_str()
        .context("binding resolution request missing")?;
    if encoded.len() > (64usize << 10).div_ceil(3) * 4 {
        return Err(error(
            ErrorCode::PayloadTooLarge,
            "binding resolution request too large",
        ));
    }
    let bytes = base64::engine::general_purpose::STANDARD.decode(encoded)?;
    if bytes.len() > 64 << 10 {
        return Err(error(
            ErrorCode::PayloadTooLarge,
            "binding resolution request too large",
        ));
    }
    let binding: super::Binding = serde_json::from_slice(&bytes)?;
    binding.validate()?;
    let (definition, _) = load(db)?;
    authorize_binding(&definition, caller, &binding)?;
    for name in &binding.subscriptions {
        if db
            .system_sql_read(
                "SELECT id FROM __sys_stream_subscriptions WHERE name=? AND state!='deleted'",
                &[name.clone().into()],
            )?
            .is_empty()
        {
            return Err(error(
                ErrorCode::SubscriptionReset,
                "bound subscription is not live",
            ));
        }
    }
    Ok(
        json!({"resource":definition.resource,"state":"active","revision":definition.revision.to_string()}),
    )
}

/// Check all captured capabilities against one definition. Activation may use
/// this only when an independent current catalog proof binds that exact data;
/// the broker still separately checks its own current grants and subscriptions.
pub(super) fn authorize_binding(
    definition: &Definition,
    caller: &Authority,
    binding: &super::Binding,
) -> Result<()> {
    let grant = authorize(definition, caller, Action::Resolve, None)?;
    if binding.principal != caller.principal
        || binding.grant != caller.grant
        || binding.resource != definition.resource
        || (binding.publish && !grant.publish)
        || (binding.read && !grant.read)
        || (binding.administer && !grant.administer)
        || binding
            .subscriptions
            .iter()
            .any(|name| !grant.subscriptions.contains(name))
    {
        return Err(error(
            ErrorCode::Forbidden,
            "binding does not match current resource identity or grants",
        ));
    }
    Ok(())
}

pub(crate) fn load_state(db: &Storage) -> Result<(Definition, SqlRow)> {
    let present = db.system_sql_read(
        "SELECT name FROM sqlite_schema WHERE type='table' AND name='__sys_stream'",
        &[],
    )?;
    if present.is_empty() {
        return Err(error(
            ErrorCode::NotInitialized,
            "stream is not provisioned",
        ));
    }
    let row = db
        .system_sql_read("SELECT * FROM __sys_stream WHERE singleton=1", &[])?
        .into_iter()
        .next()
        .ok_or_else(|| error(ErrorCode::NotInitialized, "stream is not provisioned"))?;
    let definition: Definition = serde_json::from_str(&text(&row, "definition")?)?;
    Ok((definition, row))
}

pub(crate) fn decode_definition(encoded: &str) -> Result<(Definition, String)> {
    let maximum = super::config::MAX_DEFINITION_BYTES;
    if encoded.len() > maximum.div_ceil(3) * 4 {
        return Err(error(
            ErrorCode::PayloadTooLarge,
            "stream definition exceeds its bound",
        ));
    }
    let bytes = base64::engine::general_purpose::STANDARD.decode(encoded)?;
    if bytes.len() > maximum {
        return Err(error(
            ErrorCode::PayloadTooLarge,
            "stream definition exceeds its bound",
        ));
    }
    let definition: Definition = serde_json::from_slice(&bytes)?;
    definition.validate()?;
    let digest = hex::encode(Sha256::digest(serde_json::to_vec(&definition)?));
    Ok((definition, digest))
}

pub(crate) fn initialize(context: &Context, body: &Value) -> Result<Value> {
    let caller = authority(context, Action::Configure)?;
    let identity = context.identity().context("stream identity is missing")?;
    initialize_storage(
        &context.storage()?,
        &identity.scope,
        &caller,
        body,
        crate::asyncrt::wall_ms,
    )
}

/// Inspect an exact compiled configuration without opening schema, sampling
/// time, rearming maintenance or acquiring a command/lease sequence. Genesis
/// already records this receipt; later configuration still needs a mutation.
pub(super) fn configuration_receipt_read(
    db: &Storage,
    scope: &str,
    caller: &Authority,
    body: &Value,
) -> Result<Value> {
    validate_authority(scope, caller, Action::Configure)?;
    caller.require_provisioning()?;
    let operation = body["operation"].as_str().ok_or_else(|| {
        error(
            ErrorCode::InvalidRequest,
            "configuration operation is missing",
        )
    })?;
    validate_id(operation)?;
    let encoded = body["definition"]
        .as_str()
        .ok_or_else(|| error(ErrorCode::InvalidRequest, "stream definition is missing"))?;
    let (desired, digest) = decode_definition(encoded)?;
    if !desired.resource.same_identity(&caller.resource)
        || super::cell_scope(&desired.resource)? != scope
    {
        return Err(error(
            ErrorCode::Forbidden,
            "configuration names a different resource",
        ));
    }
    let (current, row) = load(db)?;
    if !current.resource.same_identity(&caller.resource) {
        return Err(error(
            ErrorCode::Forbidden,
            "stored configuration names a different resource",
        ));
    }
    if text(&row, "config_operation")? != operation {
        authorize(&current, caller, Action::Configure, None)?;
        return Err(error(
            ErrorCode::OperationUnknown,
            "stream configuration operation is missing",
        ));
    }
    // Preserve exact receipt replay for its original caller even if that
    // accepted configuration removed the caller's grant. This is history, not
    // deployment readiness; the catalog and partition resolve proofs still gate it.
    if text(&row, "config_principal")? != caller.principal
        || text(&row, "config_grant")? != caller.grant
    {
        return Err(error(
            ErrorCode::Forbidden,
            "configuration receipt belongs to another caller",
        ));
    }
    if text(&row, "config_digest")? != digest {
        return Err(error(
            ErrorCode::ConfigConflict,
            "configuration operation arguments differ",
        ));
    }
    Ok(
        json!({"revision":number(&row,"revision")?.to_string(),"resource":desired.resource.id,"operation":operation,"digest":digest}),
    )
}

/// Configure an owned image; exact receipt replay never samples fresh time.
/// Creation supplies its captured clock without constructing an activation.
pub(super) fn initialize_storage(
    db: &Storage,
    scope: &str,
    caller: &Authority,
    body: &Value,
    initial_time: impl FnOnce() -> i64,
) -> Result<Value> {
    validate_authority(scope, caller, Action::Configure)?;
    let operation = body["operation"].as_str().ok_or_else(|| {
        error(
            ErrorCode::InvalidRequest,
            "configuration operation is missing",
        )
    })?;
    validate_id(operation)?;
    let encoded = body["definition"]
        .as_str()
        .ok_or_else(|| error(ErrorCode::InvalidRequest, "stream definition is missing"))?;
    let (desired, digest) = decode_definition(encoded)?;
    if !desired.resource.same_identity(&caller.resource)
        || super::cell_scope(&desired.resource)? != scope
    {
        return Err(error(
            ErrorCode::Forbidden,
            "configuration names a different resource",
        ));
    }
    super::schema::open(db)?;
    let prior = db
        .system_sql("SELECT * FROM __sys_stream WHERE singleton=1", &[])?
        .into_iter()
        .next();
    let now = if let Some(prior) = &prior {
        if text(prior, "lifecycle")? == "deleted" {
            return Err(error(
                ErrorCode::DestinationDeleted,
                "stream incarnation was deleted",
            ));
        }
        // Preserve exact receipt replay by its original caller, including a
        // configuration that removed that caller's grant. This returns history
        // without sampling time or making a new deadline decision.
        if text(prior, "config_operation")? == operation
            && text(prior, "config_digest")? == digest
            && text(prior, "config_principal")? == caller.principal
            && text(prior, "config_grant")? == caller.grant
        {
            return Ok(
                json!({"revision":number(prior,"revision")?.to_string(),"resource":desired.resource.id,"operation":operation,"digest":digest}),
            );
        }
        let current: Definition = serde_json::from_str(&text(prior, "definition")?)?;
        authorize(&current, caller, Action::Configure, None)?;
        clock(db)?
    } else {
        caller.require_provisioning()?;
        authorize(&desired, caller, Action::Configure, None)?;
        initial_time().max(0)
    };
    db.tx(|tx| {
        let prior=tx.system_sql("SELECT * FROM __sys_stream WHERE singleton=1",&[])?.into_iter().next();
        if let Some(ref prior)=prior {
            if text(prior,"lifecycle")?=="deleted" { return Err(error(ErrorCode::DestinationDeleted,"stream incarnation was deleted")); }
            if text(prior,"config_operation")?==operation && text(prior,"config_digest")?==digest
                && text(prior,"config_principal")?==caller.principal && text(prior,"config_grant")?==caller.grant {
                return Ok(json!({"revision":number(prior,"revision")?.to_string(),"resource":desired.resource.id,"operation":operation,"digest":digest}));
            }
            let current:Definition=serde_json::from_str(&text(prior,"definition")?)?;
            authorize(&current,caller,Action::Configure,None)?;
            if current.resource.name!=desired.resource.name || desired.revision<=current.revision || desired.max_bytes<number(prior,"bytes")?
                || desired.max_records<number(prior,"rows")? {
                return Err(error(ErrorCode::ConfigConflict,"configuration revision or live capacity conflicts"));
            }
        } else {
            caller.require_provisioning()?;
            authorize(&desired,caller,Action::Configure,None)?;
            if desired.revision!=1 { return Err(error(ErrorCode::ConfigConflict,"new streams start at revision one")); }
        }
        let next=prior.as_ref().map(|row|number(row,"next_offset")).transpose()?.unwrap_or(1);
        let earliest=prior.as_ref().map(|row|number(row,"earliest_offset")).transpose()?.unwrap_or(1);
        for sub in &desired.subscriptions {
            let start=serde_json::to_string(&sub.start)?;
            let existing=tx.system_sql("SELECT * FROM __sys_stream_subscriptions WHERE name=? AND state!='deleted'",&[sub.name.clone().into()])?;
            if let Some(existing)=existing.first() {
                if text(existing,"start")?!=start || text(existing,"state")?=="deleted" {
                    return Err(error(ErrorCode::ConfigConflict,"subscription start or incarnation conflicts"));
                }
                if sub.required && (text(existing,"state")?=="expired" || number(existing,"checkpoint")?<earliest-1) {
                    return Err(error(ErrorCode::ConfigConflict,"required subscription history is already expired; reset explicitly"));
                }
                tx.system_sql("UPDATE __sys_stream_subscriptions SET required=? WHERE id=?",&[i64::from(sub.required).into(),text(existing,"id")?.into()])?;
            } else {
                let first=match sub.start { Start::Earliest=>earliest,Start::Latest=>next,Start::Offset(offset)=>offset };
                cellule_logic::event_stream::cursor(earliest,next,first).map_err(|_|error(ErrorCode::InvalidCursor,"subscription start is not retained"))?;
                tx.system_sql("INSERT INTO __sys_stream_subscriptions(id,name,generation,start,checkpoint,required) VALUES(?,?,?,?,?,?)",
                    &[uuid("stream-subscription-id").into(),sub.name.clone().into(),uuid("stream-subscription-generation").into(),start.into(),(first-1).into(),i64::from(sub.required).into()])?;
            }
        }
        // Dropping an existing subscription is an explicit lifecycle operation.
        let active=tx.system_sql("SELECT name FROM __sys_stream_subscriptions WHERE state!='deleted'",&[])?;
        if active.iter().any(|row|text(row,"name").is_ok_and(|name|!desired.subscriptions.iter().any(|sub|sub.name==name))) {
            return Err(error(ErrorCode::ConfigConflict,"configuration cannot silently remove a subscription"));
        }
        let limits=crate::application::limits::current().events;
        if active.len()>limits.max_subscriptions { return Err(error(ErrorCode::SubscriptionLimit,"subscription count exceeds host policy")); }
        let definition=serde_json::to_string(&desired)?;
        tx.system_sql("INSERT INTO __sys_stream(singleton,definition,revision,lifecycle,config_operation,config_digest,config_principal,config_grant)
            VALUES(1,?,?,'active',?,?,?,?) ON CONFLICT(singleton) DO UPDATE SET definition=excluded.definition,
            revision=excluded.revision,config_operation=excluded.config_operation,config_digest=excluded.config_digest,
            config_principal=excluded.config_principal,config_grant=excluded.config_grant",
            &[definition.into(),desired.revision.into(),operation.into(),digest.clone().into(),caller.principal.clone().into(),caller.grant.clone().into()])?;
        // Configuration can release retention protection or change age limits.
        // New streams acquire their first clock with creation. Existing clocks
        // already committed independently of this configuration's rollback.
        tx.system_sql("UPDATE __sys_stream SET logical_ms=max(logical_ms,?) WHERE singleton=1",&[now.into()])?;
        // Persist the replacement deadline in the configuration transaction.
        schedule(tx,&desired)?;
        Ok(json!({"revision":desired.revision.to_string(),"resource":desired.resource.id,"operation":operation,"digest":digest}))
    })
}

fn retention_frontier(db: &Storage, definition: &Definition, now: i64) -> Result<i64> {
    let checkpoints = if definition.retention == Retention::Required {
        db.system_sql("SELECT checkpoint FROM __sys_stream_subscriptions INDEXED BY __sys_stream_required_frontier WHERE required=1 AND state!='deleted' ORDER BY checkpoint LIMIT 1",&[])?
            .iter().map(|row|number(row,"checkpoint")).collect::<Result<Vec<_>>>()?
    } else {
        vec![]
    };
    let leases = db
        .system_sql(
            "SELECT first_offset FROM __sys_stream_leases WHERE expires_ms>? ORDER BY subscription LIMIT 129",
            &[now.into()],
        )?
        .iter()
        .map(|row| number(row, "first_offset"))
        .collect::<Result<Vec<_>>>()?;
    if leases.len() > 128 {
        return Err(error(
            ErrorCode::UnsupportedProtocol,
            "stream lease inventory exceeds the current definition bound",
        ));
    }
    Ok(cellule_logic::event_stream::deletion_frontier(
        i64::MAX,
        checkpoints,
        leases,
    )?)
}

pub(crate) fn sweep(
    db: &Storage,
    definition: &Definition,
    now: i64,
    incoming_rows: i64,
    incoming_bytes: i64,
) -> Result<bool> {
    let row = db
        .system_sql("SELECT * FROM __sys_stream WHERE singleton=1", &[])?
        .remove(0);
    let total_rows = number(&row, "rows")?;
    let total_bytes = number(&row, "bytes")?;
    let earliest = number(&row, "earliest_offset")?;
    let next = number(&row, "next_offset")?;
    let frontier = retention_frontier(db, definition, now)?;
    let limits = crate::application::limits::current().events;
    let count = (frontier.min(next - 1) - (earliest - 1))
        .max(0)
        .min(i64::try_from(limits.sweep_rows)?);
    if count == 0 {
        return Ok(false);
    }
    let candidates = db.system_sql(
        "SELECT size,append_ms FROM __sys_stream_events WHERE offset BETWEEN ? AND ? ORDER BY offset",
        &[earliest.into(), (earliest + (count - 1)).into()],
    )?;
    // The primary key makes this bounded interval contiguous only when all
    // its rows exist. Never let pruning conceal a gap in the retained image.
    if candidates.len() != usize::try_from(count)? {
        return Err(error(
            ErrorCode::UnsupportedProtocol,
            "stream retention interval is not contiguous",
        ));
    }
    let cutoff = now.saturating_sub(definition.max_age_ms);
    let mut rows = 0i64;
    let mut bytes = 0i64;
    for candidate in candidates {
        let pressure = total_rows - rows > definition.max_records.saturating_sub(incoming_rows)
            || total_bytes - bytes > definition.max_bytes.saturating_sub(incoming_bytes);
        if number(&candidate, "append_ms")? > cutoff && !pressure {
            break;
        }
        let size = number(&candidate, "size")?;
        if rows > 0 && bytes.saturating_add(size) > i64::try_from(limits.sweep_bytes)? {
            break;
        }
        rows += 1;
        bytes = bytes
            .checked_add(size)
            .ok_or_else(|| anyhow::anyhow!("stream sweep byte overflow"))?;
    }
    if rows > 0 {
        let new_earliest = earliest + rows;
        advance_pruned_producers(db, earliest, new_earliest)?;
        db.system_sql(
            "DELETE FROM __sys_stream_events WHERE offset>=? AND offset<?",
            &[earliest.into(), new_earliest.into()],
        )?;
        db.system_sql(
            "UPDATE __sys_stream SET rows=rows-?,bytes=bytes-?,earliest_offset=? WHERE singleton=1",
            &[rows.into(), bytes.into(), new_earliest.into()],
        )?;
        db.system_sql("UPDATE __sys_stream_subscriptions SET state='expired' WHERE state NOT IN ('deleted','expired') AND checkpoint+1<? AND required=0",
            &[new_earliest.into()])?;
    }
    Ok(rows > 0)
}

// The caller's sweep transaction owns the producer watermarks, event deletion,
// and stream counters. Each lane must give up exactly its next sequence prefix.
fn advance_pruned_producers(db: &Storage, first: i64, end: i64) -> Result<()> {
    let bounds = [first.into(), end.into()];
    let lanes = db.system_sql(
        "SELECT count(DISTINCT lane) AS lanes FROM __sys_stream_events WHERE offset>=? AND offset<?",
        &bounds,
    )?;
    let advanced = db.system_sql(
        "UPDATE __sys_stream_producers AS producer SET pruned_through=removed.last_sequence
         FROM (
             SELECT lane,min(sequence) AS first_sequence,max(sequence) AS last_sequence,
                    count(*) AS records
             FROM __sys_stream_events WHERE offset>=? AND offset<? GROUP BY lane
         ) AS removed
         WHERE producer.lane=removed.lane AND producer.pruned_through=removed.first_sequence-1
           AND removed.last_sequence-producer.pruned_through=removed.records
           AND removed.last_sequence<=producer.accepted_through
         RETURNING lane",
        &bounds,
    )?;
    if advanced.len() != usize::try_from(number(&lanes[0], "lanes")?)? {
        return Err(error(
            ErrorCode::UnsupportedProtocol,
            "stream retention interval conflicts with an accepted producer prefix",
        ));
    }
    Ok(())
}

pub(crate) fn schedule(db: &Storage, definition: &Definition) -> Result<()> {
    let logical = db.system_sql("SELECT logical_ms FROM __sys_stream WHERE singleton=1", &[])?;
    // Every mutation captures its durable clock before entering its rollback
    // scope. Reuse that sample instead of observing a later, unpersisted expiry.
    let now = number(&logical[0], "logical_ms")?.max(0);
    schedule_at(db, definition, now)
}

fn schedule_at(db: &Storage, definition: &Definition, now: i64) -> Result<()> {
    let frontier = retention_frontier(db, definition, now)?;
    // Append timestamps follow offset order. One primary-key read suffices;
    // a protected first record also protects every later record from sweeping.
    let oldest = db.system_sql(
        "SELECT offset,append_ms FROM __sys_stream_events ORDER BY offset LIMIT 1",
        &[],
    )?;
    let age = oldest
        .first()
        .map(|row| -> Result<Option<i64>> {
            // Preserve deadline overflow rejection even while a checkpoint blocks
            // reclamation, so later acknowledgment cannot reveal an invalid age.
            let deadline = number(row, "append_ms")?
                .checked_add(definition.max_age_ms)
                .ok_or_else(|| anyhow::anyhow!("stream age deadline overflow"))?;
            Ok((number(row, "offset")? <= frontier).then_some(deadline))
        })
        .transpose()?
        .flatten();
    let leases = db.system_sql(
        "SELECT min(expires_ms) AS expires FROM __sys_stream_leases",
        &[],
    )?;
    let expiry = match leases[0].get("expires") {
        Some(SqlValue::Integer(value)) => Some(*value),
        Some(SqlValue::Null) => None,
        _ => return Err(anyhow::anyhow!("invalid lease expiry")),
    };
    if let Some(deadline) = age.into_iter().chain(expiry).min() {
        // Eligible expired prefixes continue in bounded batches. Protected
        // prefixes await checkpoint/configuration transitions or lease expiry.
        db.schedule_work(
            cellule_logic::work::Reason::StreamMaintenance,
            deadline.max(now.saturating_add(1000)),
        )?;
    } else {
        db.clear_current_work(cellule_logic::work::Reason::StreamMaintenance)?;
    }
    Ok(())
}

pub(crate) fn append(context: &Context, body: &Value) -> Result<Value> {
    let metrics = context.io.host_services().events().metrics.clone();
    metrics.increment(crate::event_metrics::Counter::AppendCalls, 1);
    let caller = authority(context, Action::Append)?;
    let db = context.storage()?;
    let (definition, _) = load(&db)?;
    authorize(&definition, &caller, Action::Append, None)?;
    if body["protocol"].as_u64() != Some(1) {
        return Err(error(
            ErrorCode::UnsupportedProtocol,
            "unsupported stream append protocol",
        ));
    }
    let binding: super::Binding = serde_json::from_value(body["binding"].clone())?;
    if !binding.resource.same_identity(&caller.resource)
        || binding.principal != caller.principal
        || binding.grant != caller.grant
    {
        return Err(error(
            ErrorCode::Forbidden,
            "append packet does not match host authority",
        ));
    }
    let lane = body["lane"]
        .as_str()
        .ok_or_else(|| error(ErrorCode::InvalidRequest, "append lane is missing"))?;
    let records = body["records"]
        .as_array()
        .ok_or_else(|| error(ErrorCode::InvalidRequest, "append records are missing"))?;
    let limits = crate::application::limits::current().events;
    if records.is_empty() || records.len() > limits.batch_records() {
        return Err(error(
            ErrorCode::PayloadTooLarge,
            "append record count exceeds policy",
        ));
    }
    let mut decoded = Vec::new();
    let mut bytes = 0usize;
    for record in records {
        let encoded = record.as_str().ok_or_else(|| {
            error(
                ErrorCode::InvalidRequest,
                "append record is not encoded bytes",
            )
        })?;
        if encoded.len() > limits.event_bytes().div_ceil(3) * 4 {
            return Err(error(
                ErrorCode::PayloadTooLarge,
                "append envelope exceeds policy",
            ));
        }
        let raw = base64::engine::general_purpose::STANDARD.decode(encoded)?;
        bytes = bytes
            .checked_add(raw.len())
            .ok_or_else(|| error(ErrorCode::PayloadTooLarge, "append byte overflow"))?;
        if raw.len() > limits.event_bytes() || bytes > limits.batch_bytes() {
            return Err(error(
                ErrorCode::PayloadTooLarge,
                "append batch exceeds policy",
            ));
        }
        let envelope: Envelope = serde_json::from_slice(&raw)?;
        let expected = super::lane_identity(
            &definition.resource,
            &envelope.source,
            &envelope.source_incarnation,
        )?;
        if envelope.lane != lane
            || expected != lane
            || envelope.id != format!("v1:{lane}:{}", envelope.sequence)
            || envelope.source != caller.source.as_deref().unwrap_or_default()
            || envelope.family != definition.resource.family
            || envelope.key.len() > limits.max_key_bytes
        {
            return Err(error(
                ErrorCode::InvalidRequest,
                "append envelope identity conflicts",
            ));
        }
        validate_id(&envelope.source_incarnation)?;
        decoded.push((envelope, raw));
    }
    if decoded
        .iter()
        .any(|(_, raw)| raw.len() as i64 > definition.max_bytes)
    {
        return Err(error(
            ErrorCode::PayloadTooLarge,
            "event cannot fit stream capacity",
        ));
    }
    let (reply, skipped, ages) = append_records(&db, &definition, &caller, lane, &decoded, limits)?;
    metrics.increment(
        crate::event_metrics::Counter::DeduplicatedRecords,
        skipped as u64,
    );
    metrics.increment(
        crate::event_metrics::Counter::AppendedRecords,
        ages.len() as u64,
    );
    for age in ages {
        metrics.observe(crate::event_metrics::Histogram::SourceToAppend, age);
    }
    Ok(reply)
}

fn append_records(
    db: &Storage,
    definition: &Definition,
    caller: &Authority,
    lane: &str,
    decoded: &[(Envelope, Vec<u8>)],
    limits: cellule_logic::event_stream::Limits,
) -> Result<(Value, usize, Vec<u64>)> {
    let now = clock(db)?;
    // Capacity refusal is an application reply. A bounded sweep that made
    // progress must survive it, while SQL and authority errors roll back.
    let result = db.tx(|tx| {
        let producers=tx.system_sql("SELECT * FROM __sys_stream_producers WHERE lane=?",&[lane.into()])?;
        let high=producers.first().map(|producer|number(producer,"accepted_through")).transpose()?.unwrap_or(0);
        let sequences=decoded.iter().map(|(event,_)|event.sequence).collect::<Vec<_>>();
        let plan=cellule_logic::event_stream::append(high,&sequences).map_err(|failure| {
            let code=if matches!(failure,cellule_logic::event_stream::Failure::SequenceGap{..}) {ErrorCode::SequenceGap}else{ErrorCode::InvalidRequest};
            error(code,failure.to_string())
        })?;
        if let Some(producer)=producers.first() {
            if text(producer,"principal")?!=caller.principal || text(producer,"source")?!=decoded[0].0.source
                || text(producer,"incarnation")?!=decoded[0].0.source_incarnation || text(producer,"grant_id")?!=caller.grant {
                return Err(error(ErrorCode::Forbidden,"producer lane belongs to another source"));
            }
            if number(producer,"sealed")?!=0 && plan.skip!=decoded.len() { return Err(error(ErrorCode::ProducerSealed,"producer lane is sealed")); }
        } else {
            let count=tx.system_sql("SELECT count(*) AS n FROM __sys_stream_producers",&[])?;
            if number(&count[0],"n")?>=i64::try_from(limits.max_producer_lanes)? { return Err(error(ErrorCode::ProducerLimit,"stream producer metadata is full")); }
        }
        let pruned = producers.first()
            .map(|producer| number(producer, "pruned_through"))
            .transpose()?
            .unwrap_or(0);
        for (envelope, raw) in decoded.iter().take(plan.skip) {
            if envelope.sequence <= pruned {
                continue;
            }
            let prior = tx.system_sql(
                "SELECT envelope FROM __sys_stream_events WHERE lane=? AND sequence=?",
                &[lane.into(), envelope.sequence.into()],
            )?;
            let Some(SqlValue::Blob(bytes)) = prior.first().and_then(|row| row.get("envelope")) else {
                return Err(error(
                    ErrorCode::UnsupportedProtocol,
                    "accepted event bytes are missing from the retained producer prefix",
                ));
            };
            if bytes != raw {
                return Err(error(ErrorCode::ConfigConflict, "retained event identity has different bytes"));
            }
        }
        let count=i64::try_from(decoded.len()-plan.skip)?;
        let size=decoded.iter().skip(plan.skip).try_fold(0i64,|total,(_,raw)|total.checked_add(raw.len() as i64).ok_or_else(||anyhow::anyhow!("append byte overflow")))?;
        if count>0 {
            let stream_full = || {
                let mut failure = DeliveryError::new(
                    ErrorCode::StreamFull,
                    "stream capacity is protected or exhausted",
                );
                failure.data = json!({
                    "batch_bytes": definition.max_bytes.to_string(),
                    "batch_records": definition.max_records.to_string(),
                });
                failure
            };
            if count > definition.max_records || size > definition.max_bytes {
                return Ok(Err(stream_full()));
            }

            let reclaimed = sweep(tx, definition, now, count, size)?;
            let (_, current) = load(tx)?;
            if number(&current, "rows")? > definition.max_records - count
                || number(&current, "bytes")? > definition.max_bytes - size
            {
                if reclaimed {
                    schedule(tx, definition)?;
                }
                return Ok(Err(stream_full()));
            }
            let mut offset=number(&current,"next_offset")?;
            let mut byte_position=number(&current,"byte_position")?;
            for (envelope,raw) in decoded.iter().skip(plan.skip) {
                let next=offset.checked_add(1).ok_or_else(||error(ErrorCode::StreamFull,"stream offsets exhausted"))?;
                byte_position=cellule_logic::event_stream::advance_byte_position(byte_position,raw.len() as i64)?;
                tx.system_sql("INSERT INTO __sys_stream_events VALUES(?,?,?,?,?,?,?)",
                    &[offset.into(),lane.into(),envelope.sequence.into(),SqlValue::Blob(raw.clone()),(raw.len() as i64).into(),now.into(),byte_position.into()])?;
                offset=next;
            }
            tx.system_sql("UPDATE __sys_stream SET next_offset=?,rows=rows+?,bytes=bytes+?,byte_position=? WHERE singleton=1",
                &[offset.into(),count.into(),size.into(),byte_position.into()])?;
        }
        tx.system_sql("INSERT INTO __sys_stream_producers(lane,source,incarnation,principal,grant_id,accepted_through) VALUES(?,?,?,?,?,?)
            ON CONFLICT(lane) DO UPDATE SET accepted_through=excluded.accepted_through",
            &[lane.into(),decoded[0].0.source.clone().into(),decoded[0].0.source_incarnation.clone().into(),caller.principal.clone().into(),caller.grant.clone().into(),plan.accepted_through.into()])?;
        schedule(tx,definition)?;
        let ages = decoded.iter().skip(plan.skip).map(|(event,_)| now.saturating_sub(event.created_at_ms).max(0) as u64).collect::<Vec<_>>();
        Ok(Ok((json!({"protocol":1,"resource":definition.resource.id,"lane":lane,"accepted_through":plan.accepted_through.to_string(),
            "batch_bytes":definition.max_bytes.min(limits.batch_bytes() as i64).to_string(),
            "batch_records":definition.max_records.min(limits.batch_records() as i64).to_string()}), plan.skip, ages)))
    })?;
    result.map_err(Into::into)
}

pub(crate) fn read(context: &Context, body: &Value) -> Result<Value> {
    let caller = authority(context, Action::Read)?;
    let db = context.storage()?;
    read_selected(&db, &caller, body, command_result_limit()?)
}

/// Read the retained interval of one selected image. Expiry and reclamation
/// belong to committed maintenance; inspection cannot advance that frontier.
pub(crate) fn read_selected(
    db: &Storage,
    caller: &Authority,
    body: &Value,
    result_limit: usize,
) -> Result<Value> {
    let (definition, row) = load(db)?;
    authorize(&definition, caller, Action::Read, None)?;
    let earliest = number(&row, "earliest_offset")?;
    let next = number(&row, "next_offset")?;
    let requested = match body.get("next") {
        None | Some(Value::Null) => earliest,
        Some(_) => super::subscription_store::integer(body, "next")
            .map_err(|_| error(ErrorCode::InvalidCursor, "invalid cursor position"))?,
    };
    if let Err(failure) = cellule_logic::event_stream::cursor(earliest, next, requested) {
        let mut failure = super::DeliveryError::new(
            if requested < earliest {
                ErrorCode::CursorExpired
            } else {
                ErrorCode::InvalidCursor
            },
            failure.to_string(),
        );
        failure.data = json!({"earliest":earliest.to_string()});
        return Err(failure.into());
    }
    // A selected query has no asynchronous command dispatch capability. Its
    // owner supplies the response bound; only the command wrapper captures one.
    let budget = budgets_for_result(body, result_limit)?;
    let records = records(db, requested, next - 1, budget)?;
    let cursor = records
        .last()
        .map(|row| {
            super::subscription_store::integer(row, "offset")?
                .checked_add(1)
                .ok_or_else(|| error(ErrorCode::InvalidCursor, "cursor overflow"))
        })
        .transpose()?
        .unwrap_or(requested);
    Ok(
        json!({"resource":definition.resource.id,"next":cursor.to_string(),"earliest":earliest.to_string(),"end":next.to_string(),"records":records}),
    )
}

#[derive(Clone, Copy)]
pub(super) struct RecordBudget {
    count: usize,
    payload_bytes: usize,
    wire_bytes: usize,
}

pub(super) fn budgets(body: &Value) -> Result<RecordBudget> {
    budgets_for_result(body, command_result_limit()?)
}

fn command_result_limit() -> Result<usize> {
    crate::storage::capture_raft_dispatch()?
        .map(|dispatch| dispatch.result_limit())
        .transpose()
        .map(|limit| limit.unwrap_or(usize::MAX))
}

fn budgets_for_result(body: &Value, result_limit: usize) -> Result<RecordBudget> {
    let limits = crate::application::limits::current().events;
    let count = match body.get("max_records") {
        Some(value) => value
            .as_u64()
            .ok_or_else(|| error(ErrorCode::InvalidRequest, "invalid record budget"))?,
        None => 100,
    }
    .min(limits.batch_records() as u64) as usize;
    let payload_bytes = match body.get("max_bytes") {
        Some(value) => value
            .as_u64()
            .ok_or_else(|| error(ErrorCode::InvalidRequest, "invalid byte budget"))?,
        None => limits.batch_bytes() as u64,
    }
    .min(limits.batch_bytes() as u64) as usize;
    // Preserve the existing payload ceiling. Separately bound the wire:
    // 3 KiB covers the RPC and array framing, a 2 KiB encoded receipt,
    // and the bounded subscription identity and timestamps.
    let payload_bytes = payload_bytes.min(result_limit.saturating_sub(4096) / 4 * 3);
    let wire_bytes = result_limit.saturating_sub(3072);
    if count == 0 || payload_bytes == 0 || wire_bytes == 0 {
        return Err(error(
            ErrorCode::InvalidRequest,
            "batch budgets must be positive",
        ));
    }
    Ok(RecordBudget {
        count,
        payload_bytes,
        wire_bytes,
    })
}

// The clone object and keys "offset" and "envelope", a 19-digit offset, and
// string length prefixes, including a five-byte envelope length varint.
const RECORD_FRAMING_BYTES: usize = 48;

/// Inspect bounded metadata before copying payloads. Never materialize
/// max_records * max_event_bytes when the caller requested a small byte budget.
pub(super) fn records(
    db: &Storage,
    first: i64,
    last: i64,
    mut budget: RecordBudget,
) -> Result<Vec<Value>> {
    let interval = last.saturating_sub(first).saturating_add(1).max(0);
    let count = interval.min(i64::try_from(budget.count)?);
    if count == 0 {
        return Ok(Vec::new());
    }
    let selected_last = first
        .checked_add(count - 1)
        .ok_or_else(|| error(ErrorCode::InvalidCursor, "cursor overflow"))?;
    let rows = db.system_sql_read("SELECT offset,size FROM __sys_stream_events WHERE offset>=? AND offset<=? ORDER BY offset LIMIT ?",
        &[first.into(),selected_last.into(),count.into()])?;
    if rows.len() != usize::try_from(count)? {
        return Err(error(
            ErrorCode::InvalidCursor,
            "stream interval is not contiguous",
        ));
    }
    let mut records = Vec::new();
    let mut expected = first;
    for row in rows {
        let offset = number(&row, "offset")?;
        if offset != expected {
            return Err(error(
                ErrorCode::InvalidCursor,
                "stream interval is not contiguous",
            ));
        }
        let payload_bytes = usize::try_from(number(&row, "size")?)?;
        let wire_bytes = base64::encoded_len(payload_bytes, true)
            .and_then(|size| size.checked_add(RECORD_FRAMING_BYTES))
            .ok_or_else(|| {
                error(
                    ErrorCode::BatchTooSmall,
                    "event wire size exceeds batch budget",
                )
            })?;
        if payload_bytes > budget.payload_bytes || wire_bytes > budget.wire_bytes {
            if records.is_empty() {
                return Err(error(
                    ErrorCode::BatchTooSmall,
                    "first retained event exceeds batch budget",
                ));
            }
            break;
        }
        let payload = db.system_sql_read(
            "SELECT envelope FROM __sys_stream_events WHERE offset=?",
            &[offset.into()],
        )?;
        let Some(SqlValue::Blob(bytes)) = payload.first().and_then(|row| row.get("envelope"))
        else {
            return Err(anyhow::anyhow!("invalid stored event bytes"));
        };
        if bytes.len() != payload_bytes {
            return Err(anyhow::anyhow!("stored event size conflicts"));
        }
        budget.payload_bytes -= payload_bytes;
        budget.wire_bytes -= wire_bytes;
        records.push(json!({"offset":offset.to_string(),"envelope":base64::engine::general_purpose::STANDARD.encode(bytes)}));
        expected = offset
            .checked_add(1)
            .ok_or_else(|| error(ErrorCode::InvalidCursor, "cursor overflow"))?;
    }
    Ok(records)
}
