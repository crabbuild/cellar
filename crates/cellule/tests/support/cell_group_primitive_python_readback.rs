// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use serde_json::{json, Value};

/// Expected independent readback of the count and the original write's marker.
pub(super) fn expected(count: Option<u64>, marker: Option<u64>) -> Value {
    let marker = marker.map(|count| json!({"id": "original", "count": count}));
    let snapshots = json!({
        "count": {"present": count.is_some(), "value": count},
        "storage-marker": {"present": marker.is_some(), "value": marker},
    });
    json!({"initial": snapshots, "batch": snapshots, "marker": marker.unwrap_or(json!("absent"))})
}
