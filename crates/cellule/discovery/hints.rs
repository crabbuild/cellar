// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Advisory process-view hints. The revision is a duplicate key only. Even
//! a smaller revision can prompt verification after a forged high hint.
use super::{
    codec::{put_peer, Wire, PEER_BYTES},
    Lookup, NodeId, Peer,
};
use bytes::{Buf, BufMut};
use foca::{BroadcastHandler, Invalidates};
use std::{collections::BTreeMap, io};

const MAX_PENDING: usize = 256;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Hint {
    pub(crate) peer: Peer,
    pub(crate) revision: u64,
}

impl Hint {
    pub(crate) fn encode(self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(PEER_BYTES + 8);
        put_peer(&mut bytes, self.peer);
        bytes.put_u64(self.revision);
        bytes
    }
}

impl Invalidates for Hint {
    fn invalidates(&self, previous: &Self) -> bool {
        self.peer.node == previous.peer.node
    }
}

pub(crate) struct Hints<'a> {
    pub(crate) roster: &'a dyn Lookup,
    // One exact duplicate key per authorized identity, even after draining.
    pub(crate) seen: BTreeMap<NodeId, Hint>,
    pub(crate) pending: &'a parking_lot::Mutex<BTreeMap<NodeId, Hint>>,
}

impl BroadcastHandler<Peer> for Hints<'_> {
    type Key = Hint;
    type Error = io::Error;

    fn receive_item(&mut self, mut data: &[u8], sender: Option<&Peer>) -> io::Result<Option<Hint>> {
        if data.len() != PEER_BYTES + 8
            || sender.is_some_and(|s| self.roster.lookup(s.node) != Some(*s))
        {
            return Ok(None);
        }
        let Ok(peer) = Wire(self.roster).peer(&mut data) else {
            return Ok(None);
        };
        let hint = Hint {
            peer,
            revision: data.get_u64(),
        };
        let mut pending = self.pending.lock();
        if hint.revision == 0
            || self.seen.get(&peer.node) == Some(&hint)
            || (pending.len() >= MAX_PENDING && !pending.contains_key(&peer.node))
        {
            return Ok(None);
        }
        self.seen.insert(peer.node, hint);
        pending.insert(peer.node, hint);
        Ok(Some(hint))
    }
}
