// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Exact receipt identities for the package's sequential named calls.
use crate::configuration::{cluster, Namespace};
use anyhow::Result;
use cellar::{
    application::consensus::verification::cell_groups::cell_image_history_digest,
    sdk::consensus::{CellHistory, CellId, ClientId, CommandId, QueryOptions, RaftCells},
};
use sha2::{Digest, Sha256};

pub(super) fn first_lane(source: &CellHistory, sequence: u64) -> Result<CommandId> {
    let mut identity = Sha256::new();
    identity.update(b"cellar-native-binding-client-1");
    identity.update(cell_image_history_digest(source));
    identity.update(0_u64.to_be_bytes());
    let mut client: [u8; 16] = identity.finalize()[..16].try_into()?;
    client[..4].copy_from_slice(b"RCB1");
    Ok(CommandId::new(ClientId::new(client)?, sequence)?)
}

pub(super) async fn source_history(
    service: &RaftCells,
    source: CellId,
) -> Result<Option<CellHistory>> {
    Ok(service
        .resolve_cell_history(
            cluster()?,
            Namespace::Probe.id()?,
            source,
            QueryOptions::default(),
        )
        .await?)
}
