// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! What a leader sends its followers, and when. Receivers refuse an append that
//! breaks its order or size rule, and the leader would then send it again.
use super::*;
use ::raft::storage::MemStorage;

fn options() -> RaftRuntimeOptions {
    RaftRuntimeOptions {
        max_proposal_bytes: 4096,
        max_message_bytes: 64 * 1024,
        ..Default::default()
    }
}

/// Member 1 leads voters 1 to 3, and member 2 holds its first entry. Its own
/// entries never sync here, so a commit needs both followers.
fn leader(options: &RaftRuntimeOptions) -> RawNode<MemStorage> {
    let mut node = RawNode::new(
        &raft_config(options, MemberId::new(1).unwrap(), 0),
        MemStorage::new_with_conf_state((vec![1, 2, 3], vec![])),
        &slog::Logger::root(slog::Discard, slog::o!()),
    )
    .unwrap();
    node.raft.become_candidate();
    node.raft.become_leader();
    answer(&mut node, 2, 1, None);
    node.raft.msgs.clear();
    node
}

/// A member accepts the log through `index`, or refuses an append after it
/// because its own log ends at `last`.
fn answer(node: &mut RawNode<MemStorage>, member: u64, index: u64, last: Option<u64>) {
    let mut message = Message {
        from: member,
        to: 1,
        term: node.raft.term,
        index,
        reject: last.is_some(),
        reject_hint: last.unwrap_or(0),
        ..Default::default()
    };
    message.set_msg_type(MessageType::MsgAppendResponse);
    node.step(message).unwrap();
}

fn propose(node: &mut RawNode<MemStorage>, entries: usize) {
    for _ in 0..entries {
        node.propose(vec![], vec![7; 32]).unwrap();
    }
}

fn appends(node: &RawNode<MemStorage>) -> Vec<&Message> {
    node.raft
        .msgs
        .iter()
        .filter(|message| message.to == 2 && message.get_msg_type() == MessageType::MsgAppend)
        .collect()
}

#[test]
fn entries_follow_their_append_after_a_rejection() {
    let mut node = leader(&options());
    propose(&mut node, 3);
    // Entries 2 to 4 are lost. A commit notice that follows them still waits
    // here when member 2 reports the gap.
    node.raft.msgs.clear();
    node.raft.bcast_append();
    assert!(appends(&node)
        .iter()
        .all(|message| message.index == 4 && message.entries.is_empty()));
    answer(&mut node, 2, 4, Some(1));

    let appends = appends(&node);
    for message in &appends {
        for (entry, index) in message.entries.iter().zip(message.index + 1..) {
            assert_eq!(entry.index, index, "{message:?}");
        }
    }
    assert!(appends
        .iter()
        .any(|message| message.index == 1 && message.entries.len() == 3));
}

#[test]
fn appends_to_a_peer_far_behind_fit_its_message_bound() {
    let options = options();
    let mut node = leader(&options);
    propose(&mut node, 4000);
    node.raft.msgs.clear();
    // Its answer opens the window for everything that waited.
    let sent = node.raft.prs().get(2).unwrap().next_idx - 1;
    answer(&mut node, 2, sent, None);

    let appends = appends(&node);
    assert!(appends.len() > 1 && appends[0].entries.len() > 100);
    for message in appends {
        assert!(message.compute_size() as usize <= options.max_message_bytes);
    }
}

/// The next append tells a follower of a commit. After the last one nothing
/// else would before a heartbeat, and a read on that follower may wait for it.
/// `CommitNews` decides when this append leaves the owner.
#[test]
fn raft_announces_the_last_commit_in_flight() {
    let mut node = leader(&options());
    propose(&mut node, 2);
    node.raft.msgs.clear();
    for member in [2, 3] {
        answer(&mut node, member, 2, None);
    }
    assert_eq!(node.raft.raft_log.committed, 2);
    assert!(appends(&node).is_empty());

    for member in [2, 3] {
        answer(&mut node, member, 3, None);
    }
    assert_eq!(node.raft.raft_log.committed, 3);
    let appends = appends(&node);
    assert_eq!(appends.len(), 1);
    assert!(appends[0].entries.is_empty() && appends[0].commit == 3);
}
