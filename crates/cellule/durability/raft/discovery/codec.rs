// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Fixed-width inner SWIM records. A real listener must first authenticate
//! the envelope, its scope, sequence number and sender. Resolve every
//! participant against the same roster, including relayed identities.
use super::{Lookup, NodeId, Peer, Roster};
use bytes::{Buf, BufMut};
use foca::{Codec, Header, Member, Message, State};
use std::io::{Error, ErrorKind};

fn invalid(reason: &'static str) -> Error {
    Error::new(ErrorKind::InvalidData, reason)
}

pub(super) const PEER_BYTES: usize = 16 + 16 + 16 + 8 + 8;
const MESSAGE_OFFSET: usize = 2 * PEER_BYTES + 2;
const TURN_UNDEAD: u8 = 10;

// The fixed header starts with two identities and the source incarnation.
// Only Gossip and Broadcast are optional. Never classify a probe or its
// reply as optional, even when it also carries membership updates.
pub(super) fn is_dissemination(packet: &[u8]) -> bool {
    matches!(packet.get(MESSAGE_OFFSET), Some(8 | 9))
}

pub(super) fn is_turn_undead(packet: &[u8]) -> bool {
    packet.get(MESSAGE_OFFSET) == Some(&TURN_UNDEAD)
}

pub(super) struct Wire<'a>(pub(super) &'a dyn Lookup);

pub(super) fn put_peer(buf: &mut impl BufMut, peer: Peer) {
    buf.put_slice(&peer.node.bytes());
    buf.put_slice(&peer.boot.bytes());
    buf.put_slice(&peer.process.bytes());
    buf.put_u64(peer.epoch);
    buf.put_u64(peer.generation.get());
}

impl Wire<'_> {
    pub(super) fn peer(&self, buf: &mut impl Buf) -> Result<Peer, Error> {
        if buf.remaining() < PEER_BYTES {
            return Err(invalid("short peer"));
        }
        let mut node = [0; 16];
        let mut boot = [0; 16];
        let mut process = [0; 16];
        buf.copy_to_slice(&mut node);
        buf.copy_to_slice(&mut boot);
        buf.copy_to_slice(&mut process);
        let epoch = buf.get_u64();
        let generation = buf.get_u64();
        let id = NodeId::new(node).map_err(|_| invalid("invalid node"))?;
        self.0
            .lookup(id)
            .filter(|p| {
                p.boot.bytes() == boot
                    && p.process.bytes() == process
                    && p.epoch == epoch
                    && p.generation.get() == generation
            })
            .ok_or_else(|| invalid("unverified discovery identity"))
    }
}

impl Codec<Peer> for Wire<'_> {
    type Error = Error;

    fn encode_header(
        &mut self,
        header: &Header<Peer>,
        mut buf: impl BufMut,
    ) -> Result<(), Self::Error> {
        use Message::*;
        let (tag, probe, extra) = match header.message {
            Ping(n) => (0, n, None),
            Ack(n) => (1, n, None),
            PingReq {
                target,
                probe_number,
            } => (2, probe_number, Some(target)),
            IndirectPing {
                origin,
                probe_number,
            } => (3, probe_number, Some(origin)),
            IndirectAck {
                target,
                probe_number,
            } => (4, probe_number, Some(target)),
            ForwardedAck {
                origin,
                probe_number,
            } => (5, probe_number, Some(origin)),
            Announce => (6, 0, None),
            Feed => (7, 0, None),
            Gossip => (8, 0, None),
            Broadcast => (9, 0, None),
            TurnUndead => (TURN_UNDEAD, 0, None),
        };
        let peers = if extra.is_some() { 3 } else { 2 };
        if buf.remaining_mut() < peers * PEER_BYTES + 4 {
            return Err(invalid("short header output"));
        }
        put_peer(&mut buf, header.src);
        put_peer(&mut buf, header.dst);
        buf.put_u16(header.src_incarnation);
        buf.put_u8(tag);
        buf.put_u8(probe);
        if let Some(peer) = extra {
            put_peer(&mut buf, peer);
        }
        Ok(())
    }

    fn decode_header(&mut self, mut buf: impl Buf) -> Result<Header<Peer>, Self::Error> {
        use Message::*;
        let src = self.peer(&mut buf)?;
        let dst = self.peer(&mut buf)?;
        if buf.remaining() < 4 {
            return Err(invalid("short header"));
        }
        let src_incarnation = buf.get_u16();
        let tag = buf.get_u8();
        let probe_number = buf.get_u8();
        let message = match (tag, probe_number) {
            (0, n) => Ping(n),
            (1, n) => Ack(n),
            (2, _) => PingReq {
                target: self.peer(&mut buf)?,
                probe_number,
            },
            (3, _) => IndirectPing {
                origin: self.peer(&mut buf)?,
                probe_number,
            },
            (4, _) => IndirectAck {
                target: self.peer(&mut buf)?,
                probe_number,
            },
            (5, _) => ForwardedAck {
                origin: self.peer(&mut buf)?,
                probe_number,
            },
            (6, 0) => Announce,
            (7, 0) => Feed,
            (8, 0) => Gossip,
            (9, 0) => Broadcast,
            (TURN_UNDEAD, 0) => TurnUndead,
            _ => return Err(invalid("invalid message")),
        };
        Ok(Header {
            src,
            dst,
            src_incarnation,
            message,
        })
    }

    fn encode_member(
        &mut self,
        member: &Member<Peer>,
        mut buf: impl BufMut,
    ) -> Result<(), Self::Error> {
        if buf.remaining_mut() < PEER_BYTES + 3 {
            return Err(invalid("short member output"));
        }
        put_peer(&mut buf, *member.id());
        buf.put_u16(member.incarnation());
        buf.put_u8(match member.state() {
            State::Alive => 0,
            State::Suspect => 1,
            State::Down => 2,
        });
        Ok(())
    }

    fn decode_member(&mut self, mut buf: impl Buf) -> Result<Member<Peer>, Self::Error> {
        let peer = self.peer(&mut buf)?;
        if buf.remaining() < 3 {
            return Err(invalid("short member"));
        }
        let incarnation = buf.get_u16();
        let state = match buf.get_u8() {
            0 => State::Alive,
            1 => State::Suspect,
            2 => State::Down,
            _ => return Err(invalid("invalid member state")),
        };
        Ok(Member::new(peer, incarnation, state))
    }
}

// A single stale piggyback would cause Foca to reject an entire probe
// or reply. Suppress only a superseded generation of the current boot or
// a known retired boot. Never consult retired identities for header, relay,
// member or broadcast authorization.
impl Wire<'_> {
    pub(super) fn prune_stale_members(
        &self,
        packet: &mut Vec<u8>,
        header_len: usize,
        message: &Message<Peer>,
        retired: &Roster,
    ) -> Result<(), Error> {
        if matches!(message, Message::Announce | Message::Broadcast) || packet.len() == header_len {
            return Ok(());
        }
        let records = packet
            .get_mut(header_len..)
            .ok_or_else(|| invalid("short header"))?;
        if records.len() < 2 {
            return Err(invalid("short member count"));
        }
        let count = u16::from_be_bytes([records[0], records[1]]);

        const SIZE: usize = PEER_BYTES + 3;
        let end = 2 + SIZE * usize::from(count);
        if end > records.len() {
            return Err(invalid("short membership block"));
        }
        let mut kept = 0u16;
        for i in 0..count {
            let start = 2 + SIZE * usize::from(i);
            let record = &records[start..start + SIZE];
            let id = NodeId::new(record[..16].try_into().map_err(|_| invalid("short node"))?)
                .map_err(|_| invalid("invalid node"))?;
            let generation = (&record[56..]).get_u64();
            let same_boot = |peer: &Peer| {
                record[16..32] == peer.boot.bytes()
                    && record[32..48] == peer.process.bytes()
                    && (&record[48..]).get_u64() == peer.epoch
            };
            if generation > 0 && record[SIZE - 1] <= 2 {
                let stale = match self.0.lookup(id) {
                    Some(peer) if same_boot(&peer) => generation < peer.generation.get(),
                    _ => retired
                        .get(&id)
                        .is_some_and(|peer| same_boot(peer) && generation <= peer.generation.get()),
                };
                if stale {
                    continue;
                }
            }
            if kept != i {
                records.copy_within(start..start + SIZE, 2 + usize::from(kept) * SIZE);
            }
            kept += 1;
        }
        if kept < count {
            records[..2].copy_from_slice(&kept.to_be_bytes());
            records.copy_within(end.., 2 + SIZE * usize::from(kept));
            packet.truncate(packet.len() - SIZE * usize::from(count - kept));
        }
        Ok(())
    }
}
