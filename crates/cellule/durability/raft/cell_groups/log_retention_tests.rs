// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

const NODE: CellGroupLogCapacity = CellGroupLogCapacity {
    bytes: 4 * 1024 * 1024,
    entries: 400,
};
const GROUP: CellGroupLogCapacity = CellGroupLogCapacity {
    bytes: 1024 * 1024,
    entries: 100,
};
const PROGRESS: CellGroupLogCapacity = CellGroupLogCapacity {
    bytes: 4096,
    entries: 4,
};

fn node(limits: CellGroupLogRetentionLimits) -> Arc<NodeLogRetention> {
    limits.validate().unwrap();
    NodeLogRetention::new(limits, Arc::new(AtomicBool::new(false)))
}

fn small() -> Arc<NodeLogRetention> {
    node(CellGroupLogRetentionLimits {
        node: NODE,
        group: GROUP,
        progress_node: PROGRESS,
        progress_group: PROGRESS,
    })
}

fn retained(bytes: usize, entries: usize) -> Charge {
    Charge::new(CellGroupLogCapacity { bytes, entries }, false)
}

#[test]
fn a_command_reserves_what_it_needs_and_not_its_largest_legal_entry() {
    let node = node(CellGroupLogRetentionLimits::default());
    let group = node.register(1, Charge::default()).unwrap();
    let envelope = crate::raft::hosting::EnvelopeLimits::default();
    // At their largest legal size, only three would fit in the group's bank.
    let commands: Vec<_> = (0..128)
        .map(|_| group.reserve_execution(envelope).unwrap())
        .collect();
    let usage = group.usage().unwrap();
    assert_eq!(usage.reserved_entries, 128);
    assert_eq!(usage.reserved_bytes, 128 * EXECUTION_BYTES);
    commands[0].encoded(1000).unwrap();
    assert_eq!(
        group.usage().unwrap().reserved_bytes,
        127 * EXECUTION_BYTES + 1064 + ENTRY_OVERHEAD
    );
    // An entry of the largest legal size still fits once it is known.
    commands[1].encoded(16 * 1024 * 1024).unwrap();
    assert_eq!(
        group.usage().unwrap().reserved_bytes,
        126 * EXECUTION_BYTES + 1064 + 16 * 1024 * 1024 + 64 + 2 * ENTRY_OVERHEAD
    );
    drop(commands);
    assert_eq!(group.usage().unwrap(), Default::default());
    assert_eq!(node.usage().unwrap(), Default::default());
}

#[test]
fn a_reservation_grows_only_into_free_capacity() {
    let node = small();
    let group = node.register(1, retained(900 * 1024, 1)).unwrap();
    let lease = group.reserve(64 * 1024, false).unwrap();
    let before = group.usage().unwrap();
    assert!(matches!(
        lease.encoded(200 * 1024),
        Err(LogError::Overloaded)
    ));
    // A refusal leaves the original reservation usable.
    assert_eq!(group.usage().unwrap(), before);
    lease.encoded(80 * 1024).unwrap();
    assert_eq!(
        group.usage().unwrap().reserved_bytes,
        80 * 1024 + 64 + ENTRY_OVERHEAD
    );
    drop(lease);
    assert_eq!(group.usage().unwrap().reserved_entries, 0);

    // Another group may hold the node's last bytes even when this one is empty.
    let filler: Vec<_> = (2..5)
        .map(|key| node.register(key, retained(1000 * 1024, 1)).unwrap())
        .collect();
    let other = node.register(9, Charge::default()).unwrap();
    let lease = other.reserve(64 * 1024, false).unwrap();
    assert!(matches!(
        lease.encoded(500 * 1024),
        Err(LogError::Overloaded)
    ));
    drop((lease, filler));
}

#[test]
fn a_growing_log_reports_its_share_before_it_refuses_writes() {
    let node = small();
    let bytes = node.register(1, retained(GROUP.bytes / 2 - 1, 1)).unwrap();
    assert!(!bytes.filled(2).unwrap());
    let entries = node.register(2, retained(1024, GROUP.entries / 2)).unwrap();
    assert!(entries.filled(2).unwrap());
    assert!(bytes.filled(4).unwrap() && !bytes.filled(1).unwrap());
    assert!(entries.reserve_execution(Default::default()).is_ok());

    // The node's bank can fill while no group reaches half of its own.
    let node = small();
    let groups: Vec<_> = (0..10)
        .map(|key| {
            node.register(key, retained(1024, 20 + key as usize))
                .unwrap()
        })
        .collect();
    let pressured: Vec<_> = groups
        .iter()
        .map(|group| group.filled(2).unwrap())
        .collect();
    assert_eq!(node.usage().unwrap().retained_entries, 245);
    assert!(!pressured[0] && pressured[9], "{pressured:?}");
}

#[test]
fn elections_report_a_filling_reserve_before_it_refuses_them() {
    let elections = |entries: usize| {
        Charge::new(
            CellGroupLogCapacity {
                bytes: 1024 * entries,
                entries,
            },
            true,
        )
    };
    let half = PROGRESS.entries / 2;
    let group = small().register(1, elections(half - 1)).unwrap();
    assert!(!group.elections_filled(2).unwrap());
    let group = small().register(1, elections(half)).unwrap();
    assert!(group.elections_filled(2).unwrap());
    // The rest of the log is far from full, and one more election still fits.
    assert!(!group.filled(2).unwrap());
    assert!(group.reserve(1024, true).is_ok());

    // The node's reserve can fill while no group uses half of its own. Then
    // each group with an election entry should release it, however few it has.
    let node = node(CellGroupLogRetentionLimits {
        node: NODE,
        group: GROUP,
        progress_node: CellGroupLogCapacity {
            bytes: 2 * PROGRESS.bytes,
            entries: 2 * PROGRESS.entries,
        },
        progress_group: PROGRESS,
    });
    let ordinary = node.register(0, retained(1024, 1)).unwrap();
    let mut groups = Vec::new();
    for key in 1..=PROGRESS.entries {
        assert!(groups
            .iter()
            .all(|group: &Arc<GroupLogRetention>| !group.elections_filled(2).unwrap()));
        groups.push(node.register(key as u64, elections(1)).unwrap());
    }
    assert!(groups
        .iter()
        .all(|group| group.elections_filled(2).unwrap()));
    assert!(!ordinary.elections_filled(2).unwrap());
}

#[test]
fn writer_cleanup_cannot_refund_a_pending_append() {
    let node = small();
    let group = node.register(1, Charge::default()).unwrap();
    let entry = Entry {
        index: 2,
        term: 1,
        data: vec![1].into(),
        ..Default::default()
    };
    let writer = group.reserve_entry(&entry).unwrap();
    let write = writer.clone();
    write
        .enter_persistence(crate::raft::completion::entry_digest(&entry).unwrap())
        .unwrap();
    writer.release().unwrap();
    drop(writer);
    assert_eq!(group.usage().unwrap().reserved_entries, 1);
    group
        .publish(Charge::entry(&entry).unwrap(), &[write])
        .unwrap();
    let usage = group.usage().unwrap();
    assert_eq!(usage.retained_entries, 1);
    assert_eq!(usage.reserved_entries, 0);
    assert_eq!(node.usage().unwrap(), usage);
}
