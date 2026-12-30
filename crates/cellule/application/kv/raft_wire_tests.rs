// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::application::consensus::{CellId, ClusterId, NamespaceId};

#[test]
fn identified_edit_reconstructs_both_envelopes_without_storage() -> Result<()> {
    let history = CellHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2; 16])?,
        cell: CellId::new("kv:identified-edit")?,
        incarnation: IncarnationId::new([3; 16])?,
    };
    let edit_identity = EditIdentity {
        history: crate::raft::cell_groups::cell_image_history_digest(&history),
        client: [4; 12],
        sequence: 1,
        retry_until_ms: 10_000,
    };
    let replacement = CellHistory {
        incarnation: IncarnationId::new([5; 16])?,
        ..history.clone()
    };
    let refused = edit_identity
        .bind(replacement)
        .expect_err("a replacement history accepted an old edit identity");
    assert_eq!(
        refused.downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::WrongIncarnation)
    );
    let identity = edit_identity.bind(history)?;
    let body = json!({"op":"edit", "key":"key", "value":base64::engine::general_purpose::STANDARD.encode(vec![3; policy::MAX_INLINE_VALUE_BYTES + 1]), "metadata":"m".repeat(1024)});
    let plan = |identity: &PutIdentity, body| PreparedEdit::new(identity, None, body, 1024);
    let wire = |prepared: &PreparedEdit| native_rpc::encode_request(None, &prepared.args, 1024);
    let first = plan(&identity, body.clone())?;
    let duplicate = plan(&identity, body.clone())?;
    assert_eq!(wire(&first)?, wire(&duplicate)?);
    assert_eq!(first.uploads.len(), 2);
    assert_eq!(duplicate.uploads.len(), 2);
    for ((original, original_bytes), (retry, retry_bytes)) in
        first.uploads.iter().zip(&duplicate.uploads)
    {
        assert_eq!(original.object, retry.object);
        assert_eq!(original_bytes, retry_bytes);
        assert!(!original.published && !retry.published);
    }
    let mut altered = body.clone();
    altered["metadata"] = json!("n".repeat(1024));
    assert_ne!(wire(&first)?, wire(&plan(&identity, altered)?)?);
    let extended = PutIdentity {
        retry_until_ms: identity.retry_until_ms + 1,
        ..identity
    };
    assert_ne!(wire(&first)?, wire(&plan(&extended, body)?)?);
    Ok(())
}
