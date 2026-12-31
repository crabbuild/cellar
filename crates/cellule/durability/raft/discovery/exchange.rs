// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A Foca reply to the authenticated caller can travel with the receipt.
//! Only capture one exact response. Forwarded probes, broadcasts, timers
//! and notifications still follow their ordinary paths.
use super::{codec::Wire, hints::Hints, Lookup, Peer};
use bytes::{BufMut, Bytes};
use foca::{
    AccumulatingRuntime, Codec, Foca, Header, Member, Message, Notification, Runtime, State, Timer,
};
use std::time::Duration;

// Keep probes ahead of optional fanout. If a periodic gossip tick coincides
// with the failed probe, give the subject the first *optional* slot. Carry
// one displaced packet through the iterator without allocating another queue.
pub(super) fn protocol_packets<'a, 'roster, R: rand_10::Rng>(
    owner: &'a Foca<Peer, Wire<'roster>, R, Hints<'roster>>,
    runtime: &'a mut AccumulatingRuntime<Peer>,
    mut notice: Option<(Peer, Bytes)>,
) -> impl Iterator<Item = (Peer, Bytes)> + 'a + use<'a, 'roster, R> {
    std::iter::from_fn(move || {
        let Some(mut packet) = runtime.to_send() else {
            return notice.take();
        };
        if let Some(first) = &mut notice {
            if super::codec::is_dissemination(&packet.1) {
                std::mem::swap(first, &mut packet);
            }
        }
        Some(packet)
    })
    .filter(move |(target, packet)| {
        // Foca 2.0.0 can emit TurnUndead when a suspicion timer finds a
        // member but its incarnation check fails. The timer has already
        // run. Forward that terminal instruction only for an actual Down
        // of this exact identity, never for a peer that refuted the probe.
        if !super::codec::is_turn_undead(packet) {
            return true;
        }
        let down = owner
            .iter_membership_state()
            .any(|member| member.id() == target && member.state() == State::Down);
        if !down {
            tracing::debug!(
                event = "foca_stale_down_notice_suppressed",
                "discarded terminal notice without a matching Down member"
            );
        }
        down
    })
}

// Foca can distribute a suspicion without the subject ever receiving it.
// Copy just the local failed probe's current suspect record to that peer.
// A relay, an old timer or an already refuted suspicion cannot select a dial.
pub(super) fn suspicion_notice<R: rand_10::Rng>(
    owner: &mut Foca<Peer, Wire<'_>, R, Hints<'_>>,
    roster: &dyn Lookup,
    timer: &Timer<Peer>,
) -> anyhow::Result<Option<(Peer, Bytes)>> {
    let Timer::ChangeSuspectToDown {
        member_id,
        incarnation,
        ..
    } = timer
    else {
        return Ok(None);
    };
    let target = *member_id;
    if roster.lookup(target.node) != Some(target) {
        return Ok(None);
    }
    let Some(record) = owner
        .iter_members()
        .find(|member| {
            member.id() == &target
                && member.incarnation() == *incarnation
                && member.state() == State::Suspect
        })
        .cloned()
    else {
        return Ok(None);
    };
    // Foca owns the local incarnation. Its header-only Announce supplies
    // the current source without consuming any queued broadcasts or probes.
    // Only the single-record Gossip goes to the optional transport queue.
    let mut local = AccumulatingRuntime::new();
    owner.announce(target, &mut local)?;
    let Some((_, data)) = local.to_send() else {
        return Ok(None);
    };
    let header = Wire(roster).decode_header(&mut data.as_ref())?;
    let data = gossip(roster, header, target, Some(&record))?;
    tracing::debug!(
        event = "foca_suspicion_notice_queued",
        "queued direct suspicion"
    );
    Ok(Some((target, data)))
}

fn gossip(
    roster: &dyn Lookup,
    header: Header<Peer>,
    dst: Peer,
    record: Option<&Member<Peer>>,
) -> std::io::Result<Bytes> {
    let mut wire = Wire(roster);
    let mut data = Vec::new();
    wire.encode_header(
        &Header {
            dst,
            message: Message::Gossip,
            ..header
        },
        &mut data,
    )?;
    data.put_u16(u16::from(record.is_some()));
    if let Some(record) = record {
        wire.encode_member(record, &mut data)?;
    }
    Ok(data.into())
}

#[derive(Debug)]
pub(super) struct Expected {
    from: Peer,
    message: Message<Peer>,
    suspect: Option<u16>,
}

impl Expected {
    pub(super) fn for_request(
        roster: &dyn Lookup,
        request: &Header<Peer>,
        body: &[u8],
    ) -> Option<Self> {
        let mut suspect = None;
        let message = match request.message {
            Message::Announce => Message::Feed,
            Message::Ping(n) => Message::Ack(n),
            Message::IndirectPing {
                origin,
                probe_number,
            } => Message::IndirectAck {
                target: origin,
                probe_number,
            },
            Message::Gossip => {
                let mut records = body.strip_prefix(&[0, 1])?;
                let record = Wire(roster).decode_member(&mut records).ok()?;
                if !records.is_empty()
                    || record.id() != &request.dst
                    || record.state() != State::Suspect
                {
                    return None;
                }
                suspect = Some(record.incarnation());
                Message::Gossip
            }
            _ => return None,
        };
        Some(Self {
            from: request.dst,
            message,
            suspect,
        })
    }

    // The owner already holds its immutable identity for the entire dial.
    // Keep only the remote identity and message in each pending exchange.
    pub(super) fn matches(&self, recipient: Peer, reply: &Header<Peer>, body: &[u8]) -> bool {
        reply.src == self.from
            && reply.dst == recipient
            && reply.message == self.message
            && self
                .suspect
                .is_none_or(|prior| reply.src_incarnation > prior && body == [0, 0])
    }
}

pub(super) struct Capture<'a> {
    regular: &'a mut AccumulatingRuntime<Peer>,
    roster: &'a dyn Lookup,
    recipient: Peer,
    expected: Option<Expected>,
    reply: Option<Bytes>,
    refutation: Option<Header<Peer>>,
}

impl<'a> Capture<'a> {
    pub(super) fn new(
        regular: &'a mut AccumulatingRuntime<Peer>,
        roster: &'a dyn Lookup,
        request: &Header<Peer>,
        body: &[u8],
    ) -> Self {
        Self {
            regular,
            roster,
            recipient: request.src,
            expected: Expected::for_request(roster, request, body),
            reply: None,
            refutation: None,
        }
    }

    pub(super) fn finish(self) -> std::io::Result<Option<Bytes>> {
        if let Some(header) = self.refutation {
            tracing::debug!(
                event = "foca_suspicion_response_prepared",
                "mirrored Foca refutation"
            );
            return gossip(self.roster, header, self.recipient, None).map(Some);
        }
        Ok(self.reply)
    }
}

impl Runtime<Peer> for Capture<'_> {
    fn notify(&mut self, event: Notification<'_, Peer>) {
        self.regular.notify(event);
    }

    fn submit_after(&mut self, event: Timer<Peer>, after: Duration) {
        self.regular.submit_after(event, after);
    }

    fn send_to(&mut self, to: Peer, mut data: &[u8]) {
        let packet = data;
        if let Some(expected) = &self.expected {
            if self.reply.is_none()
                && self.refutation.is_none()
                && (self.recipient == to || expected.suspect.is_some())
            {
                if let Ok(header) = Wire(self.roster).decode_header(&mut data) {
                    if let Some(prior) = expected.suspect {
                        // Mirror the actual post-refutation incarnation. Keep
                        // Foca's original gossip to its chosen peers intact.
                        if header.src == expected.from
                            && header.dst == to
                            && header.message == Message::Gossip
                            && header.src_incarnation > prior
                        {
                            self.refutation = Some(header);
                        }
                    } else if expected.matches(self.recipient, &header, data) {
                        self.reply = Some(Bytes::copy_from_slice(packet));
                        return;
                    }
                }
            }
        }
        self.regular.send_to(to, packet);
    }
}
