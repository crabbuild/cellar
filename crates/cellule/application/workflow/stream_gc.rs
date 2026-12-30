// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Reclaim discarded stream chunks before a restarted instance can run.
use super::{cell::*, *};
use crate::application::{ListOptions, Storage};

const CURSOR: &str = "streamGcAfter";
const CHUNKS: &str = "__wf.stream.";

fn keep_key(generation: &str, id: &str) -> String {
    format!("{}stream_keep.{id}", prefix(generation))
}

fn validate_id(id: &str) -> Result<()> {
    ensure!(
        name_valid(id, 36) && id.len() == 36,
        "invalid Workflow stream ID"
    );
    Ok(())
}

/// The new generation owns both the completed streams and interrupted
/// captures of any retained steps. The retry path still owns those captures.
pub(super) fn keep_step(
    storage: &Storage,
    generation: &str,
    record: &StructuredValue,
) -> Result<()> {
    if property(record, "pendingStream")?.is_some() {
        keep(storage, generation, &text(record, "pendingStream")?)?;
    }
    if property(record, "stream")?.is_some_and(|value| value.root == CloneValue::Boolean(true))
        && text(record, "status")? == "completed"
    {
        let output = property(record, "value")?.ok_or_else(|| error("missing stream output"))?;
        let manifest = property(&output, "__celluleWorkflowStream")?
            .ok_or_else(|| error("missing stream manifest"))?;
        if number(&manifest, "chunks")? > 0.0 {
            keep(storage, generation, &text(&manifest, "id")?)?;
        }
    }
    Ok(())
}

fn keep(storage: &Storage, generation: &str, id: &str) -> Result<()> {
    validate_id(id)?;
    storage.put_json(&keep_key(generation, id), &json!(true))
}

pub(super) fn begin(meta: &mut StructuredValue) -> Result<()> {
    if property(meta, "streamBytes")?.is_some() && number(meta, "streamBytes")? > 0.0 {
        // A second restart can discard streams skipped by the previous scan.
        put_field(meta, CURSOR, json!(""))?;
    } else if pending(meta)? {
        remove(meta, CURSOR)?;
    }
    Ok(())
}

pub(super) fn pending(meta: &StructuredValue) -> Result<bool> {
    Ok(property(meta, CURSOR)?.is_some())
}

fn batch_limit(storage: &Storage) -> Result<usize> {
    if !storage.is_raft() {
        return Ok(16);
    }
    let dispatch = crate::storage::capture_raft_dispatch()?
        .ok_or(crate::application::consensus::CommandFailure::UnsupportedCapability)?;
    // Charge by the largest possible chunk, leaving space for pages, the
    // accounting row and the next work installation.
    let bytes = dispatch.checkpoint_limit()?.saturating_sub(64 << 10);
    Ok((bytes / super::stream::CHUNK_BYTES).clamp(1, 4))
}

/// Advance one bounded scan under the instance writer. Byte accounting and
/// the cursor commit with the deletions, so a lost owner can retry safely.
pub(super) fn collect(storage: &Storage, meta: &mut StructuredValue) -> Result<()> {
    let generation = text(meta, "generation")?;
    let mut after = text(meta, CURSOR)?;
    let limit = batch_limit(storage)?;
    let entries = storage.list_clone(&ListOptions {
        prefix: Some(CHUNKS.into()),
        start_after: (!after.is_empty()).then(|| after.clone()),
        limit: Some(limit),
        ..Default::default()
    })?;
    let mut freed = 0_u64;
    for (key, stored) in &entries {
        let (id, _) = key
            .strip_prefix(CHUNKS)
            .and_then(|tail| tail.split_once(".chunk."))
            .ok_or_else(|| error("invalid Workflow stream chunk key"))?;
        validate_id(id)?;
        if storage.get(&keep_key(&generation, id))?.is_some() {
            // The slash sorts after every chunk of this retained stream.
            after = after.max(format!("{CHUNKS}{id}.chunk/"));
        } else {
            freed += super::stream::chunk_bytes(&stored.value)?.len() as u64;
            storage.delete(key)?;
            after = after.max(key.clone());
        }
    }
    if freed != 0 {
        let remaining = (number(meta, "streamBytes")? as u64)
            .checked_sub(freed)
            .ok_or_else(|| error("stream accounting corrupted"))?;
        put_field(meta, "streamBytes", json!(remaining))?;
    }
    if entries.len() == limit {
        put_field(meta, CURSOR, json!(after))?;
    } else {
        remove(meta, CURSOR)?;
    }
    Ok(())
}
