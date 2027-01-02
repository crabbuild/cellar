// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Embedded discovery for verified, partition-local publications. Adapters
//! own authority, credential renewal and lifecycle policy. This module owns
//! the sockets, protocol state and advisory observations of one participant.
pub(crate) mod bindings;
pub(crate) mod bundle;
pub(crate) mod codec;
pub(crate) mod exchange;
pub(crate) mod hints;
mod identity;
pub(crate) mod observer;
pub(crate) mod routing;
pub(crate) mod runtime;
pub(crate) mod seeds;
pub(crate) mod tls;

use bundle::RaftFocaTrustChange;
use cellule_logic::consensus::NodeId;
pub(crate) use identity::{DiscoveryRng, Lookup, Peer, Roster};
use tls::{Advertisement, RaftFocaOptions};
