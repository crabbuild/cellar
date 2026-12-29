// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A Foca reply to the authenticated caller can travel with the receipt.
//! Only capture one exact response. Forwarded probes, broadcasts, timers
//! and notifications still follow their ordinary paths.
use super::{codec::Wire, Lookup, Peer};
use bytes::Bytes;
use foca::{AccumulatingRuntime, Codec, Header, Message, Notification, Runtime, Timer};
use std::time::Duration;

#[derive(Debug)]
pub(super) struct Expected {
    from: Peer,
    message: Message<Peer>,
}

impl Expected {
    pub(super) fn for_request(request: &Header<Peer>) -> Option<Self> {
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
            _ => return None,
        };
        Some(Self {
            from: request.dst,
            message,
        })
    }

    // The owner already holds its immutable identity for the entire dial.
    // Keep only the remote identity and message in each pending exchange.
    pub(super) fn matches(&self, recipient: Peer, reply: &Header<Peer>) -> bool {
        reply.src == self.from && reply.dst == recipient && reply.message == self.message
    }
}

pub(super) struct Capture<'a> {
    regular: &'a mut AccumulatingRuntime<Peer>,
    roster: &'a dyn Lookup,
    recipient: Peer,
    expected: Option<Expected>,
    pub(super) reply: Option<Bytes>,
}

impl<'a> Capture<'a> {
    pub(super) fn new(
        regular: &'a mut AccumulatingRuntime<Peer>,
        roster: &'a dyn Lookup,
        request: &Header<Peer>,
    ) -> Self {
        Self {
            regular,
            roster,
            recipient: request.src,
            expected: Expected::for_request(request),
            reply: None,
        }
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
        if self.reply.is_none()
            && self.expected.as_ref().is_some_and(|expected| {
                self.recipient == to
                    && Wire(self.roster)
                        .decode_header(&mut data)
                        .is_ok_and(|h| expected.matches(self.recipient, &h))
            })
        {
            self.reply = Some(Bytes::copy_from_slice(packet));
        } else {
            self.regular.send_to(to, packet);
        }
    }
}
