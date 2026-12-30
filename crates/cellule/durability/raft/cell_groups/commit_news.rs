// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Commits that the next write can announce.
//!
//! Every append tells its follower what is committed. No append follows the
//! last commit of a burst, so Raft sends an empty one for that news alone, and
//! the follower answers it. In a busy group the next write is milliseconds away
//! and says the same. Keep such an append for a moment, and drop it once a later
//! message has brought its commit. To Raft this is only a slower network.

use ::raft::prelude::{Message, MessageType};

/// How long a follower can trail the last commit of a group that turns idle.
pub(super) const HOLD_MS: u64 = 10;

/// At most one append for each follower, with the time when it must leave.
#[derive(Default)]
pub(super) struct CommitNews(Vec<(u64, Message)>);

impl CommitNews {
    /// Take the appends out of `messages` that only announce a commit and
    /// `may_wait`. Any other message to a follower makes its older news
    /// redundant, sends it first, or leaves it waiting.
    pub(super) fn hold(
        &mut self,
        messages: Vec<Message>,
        due: u64,
        may_wait: impl Fn(&Message) -> bool,
    ) -> Vec<Message> {
        let mut sent = Vec::with_capacity(messages.len());
        for message in messages {
            let older = self.0.iter().position(|(_, news)| news.to == message.to);
            match message.get_msg_type() {
                MessageType::MsgAppend if message.entries.is_empty() && may_wait(&message) => {
                    // The follower has waited since the older news.
                    let due = older.map_or(due, |at| self.0.swap_remove(at).0);
                    self.0.push((due, message));
                    continue;
                }
                MessageType::MsgAppend | MessageType::MsgHeartbeat => {
                    if let Some(at) = older.filter(|&at| message.commit >= self.0[at].1.commit) {
                        self.0.swap_remove(at);
                    }
                }
                // The follower must apply this commit before its read.
                MessageType::MsgReadIndexResp => {
                    sent.extend(older.map(|at| self.0.swap_remove(at).1));
                }
                _ => (),
            }
            sent.push(message);
        }
        sent
    }

    /// When the first of these must leave.
    pub(super) fn due(&self) -> Option<u64> {
        self.0.iter().map(|(due, _)| *due).min()
    }

    pub(super) fn take_due(&mut self, now: u64) -> Vec<Message> {
        let (due, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.0)
            .into_iter()
            .partition(|(due, _)| *due <= now);
        self.0 = waiting;
        due.into_iter().map(|(_, message)| message).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ::raft::prelude::Entry;

    fn message(kind: MessageType, to: u64, commit: u64) -> Message {
        let mut message = Message {
            to,
            commit,
            ..Default::default()
        };
        message.set_msg_type(kind);
        message
    }

    fn append(to: u64, commit: u64) -> Message {
        Message {
            entries: vec![Entry::default()].into(),
            ..message(MessageType::MsgAppend, to, commit)
        }
    }

    fn news(to: u64, commit: u64) -> Message {
        message(MessageType::MsgAppend, to, commit)
    }

    fn held(commits: &[(u64, u64)]) -> CommitNews {
        let mut held = CommitNews::default();
        let messages = commits.iter().map(|&(to, commit)| news(to, commit));
        assert!(held.hold(messages.collect(), 10, |_| true).is_empty());
        held
    }

    #[test]
    fn the_last_commit_leaves_when_nothing_else_brings_it() {
        let mut held = held(&[(2, 7), (3, 7)]);
        assert_eq!(held.due(), Some(10));
        assert!(held.take_due(9).is_empty());
        assert_eq!(held.take_due(10), [news(2, 7), news(3, 7)]);
        assert_eq!(held.due(), None);
    }

    #[test]
    fn a_later_append_or_heartbeat_with_the_commit_replaces_the_news() {
        for later in [
            append(2, 7),
            append(2, 8),
            message(MessageType::MsgHeartbeat, 2, 7),
        ] {
            let mut held = held(&[(2, 7), (3, 7)]);
            assert_eq!(held.hold(vec![later.clone()], 15, |_| true), [later]);
            assert_eq!(held.take_due(10), [news(3, 7)]);
        }
    }

    #[test]
    fn a_heartbeat_to_a_follower_behind_the_commit_does_not_replace_it() {
        let mut held = held(&[(2, 7)]);
        let behind = message(MessageType::MsgHeartbeat, 2, 6);
        assert_eq!(held.hold(vec![behind.clone()], 15, |_| true), [behind]);
        assert_eq!(held.take_due(10), [news(2, 7)]);
    }

    #[test]
    fn newer_news_leaves_when_the_older_would_have() {
        let mut held = held(&[(2, 7)]);
        assert!(held.hold(vec![news(2, 8)], 15, |_| true).is_empty());
        assert_eq!(held.take_due(10), [news(2, 8)]);
    }

    #[test]
    fn a_read_hears_of_the_commit_before_its_answer() {
        let mut held = held(&[(2, 7), (3, 7)]);
        let answer = message(MessageType::MsgReadIndexResp, 2, 0);
        assert_eq!(
            held.hold(vec![answer.clone()], 15, |_| true),
            [news(2, 7), answer]
        );
        assert_eq!(held.take_due(10), [news(3, 7)]);
    }

    #[test]
    fn news_that_may_not_wait_leaves_at_once() {
        let mut held = held(&[(2, 7)]);
        assert_eq!(
            held.hold(vec![news(2, 8), news(3, 8)], 15, |_| false),
            [news(2, 8), news(3, 8)]
        );
        assert_eq!(held.due(), None);
    }
}
