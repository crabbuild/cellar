// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use cellule_logic::consensus::{NodeId, ProcessGeneration, ProposalId};
use foca::Identity;
use std::{collections::BTreeMap, convert::Infallible, num::NonZeroU64};

pub(crate) type Roster = BTreeMap<NodeId, Peer>;

pub(crate) trait Lookup: Sync {
    fn lookup(&self, node: NodeId) -> Option<Peer>;
}

impl Lookup for Roster {
    fn lookup(&self, node: NodeId) -> Option<Peer> {
        self.get(&node).copied()
    }
}

impl Lookup for parking_lot::RwLock<Roster> {
    fn lookup(&self, node: NodeId) -> Option<Peer> {
        self.read().lookup(node)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Peer {
    // Derived from the rooted role during decoding, never a wire assertion.
    pub(crate) service_only: bool,
    pub(crate) node: NodeId,
    pub(crate) boot: ProposalId,
    pub(crate) process: ProcessGeneration,
    pub(crate) epoch: u64,
    pub(crate) generation: NonZeroU64,
}

impl Identity for Peer {
    type Addr = NodeId;

    fn addr(&self) -> NodeId {
        self.node
    }

    fn renew(&self) -> Option<Self> {
        // Only the authority may supersede a down identity.
        None
    }

    fn win_addr_conflict(&self, other: &Self) -> bool {
        // A withdrawn service may subsequently receive managed admission.
        // Its catalog revision and the engine boot epoch are different clocks.
        if self.service_only != other.service_only {
            return self.node == other.node && !self.service_only;
        }
        self.node == other.node
            && (self.epoch > other.epoch
                || (self.epoch == other.epoch
                    && self.boot == other.boot
                    && self.process == other.process
                    && self.generation > other.generation))
    }
}

// Share the adapter between Cellule's labeled streams and seeded replay.
pub(crate) struct DiscoveryRng<R>(pub(crate) R);

impl<R: rand::RngCore> rand_10::TryRng for DiscoveryRng<R> {
    type Error = Infallible;

    fn try_next_u32(&mut self) -> Result<u32, Infallible> {
        Ok(self.0.next_u32())
    }

    fn try_next_u64(&mut self) -> Result<u64, Infallible> {
        Ok(self.0.next_u64())
    }

    fn try_fill_bytes(&mut self, dst: &mut [u8]) -> Result<(), Infallible> {
        self.0.fill_bytes(dst);
        Ok(())
    }
}
