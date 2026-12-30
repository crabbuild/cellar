// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn invocation_preference_wraps_in_manifest_routing_order() -> anyhow::Result<()> {
    use crate::application::consensus::cell_routing_key;
    use cellule_logic::consensus::IncarnationId;
    let namespace = NamespaceId::new([13; 16])?;
    let mut cells = (0..16)
        .map(|index| CellId::new(format!("Counter:{index:02}")))
        .collect::<Result<Vec<_>, _>>()?;
    cells.sort_by_key(|cell| cell_routing_key(namespace, cell));
    let history = |cell: &CellId| -> anyhow::Result<CellHistory> {
        Ok(CellHistory {
            cluster: ClusterId::new([11; 16])?,
            namespace,
            cell: cell.clone(),
            incarnation: IncarnationId::new([12; 16])?,
        })
    };
    assert!(cells.windows(2).any(|pair| pair[0] > pair[1]));
    for pair in cells.windows(2) {
        assert!(!wraps_effect_cursor(Some(&pair[0]), &history(&pair[1])?));
    }
    assert!(wraps_effect_cursor(cells.last(), &history(&cells[0])?));
    assert!(wraps_effect_cursor(cells.first(), &history(&cells[0])?));
    Ok(())
}

#[test]
fn independent_work_keeps_discovery_behind_an_owned_callback() -> anyhow::Result<()> {
    let class = RaftClass::new("Counter", 1, [1; 32])?.durable_callbacks()?;
    let now = 20;
    let callback = EffectSummary {
        next_alarm_unix_millis: Some(10),
        ..Default::default()
    };
    assert!(native_callback_only(&class, callback, now));
    for independent in [
        EffectSummary::default(),
        EffectSummary {
            next_call_unix_millis: Some(now),
            ..callback
        },
        EffectSummary {
            next_outbox_unix_millis: Some(20),
            ..callback
        },
        EffectSummary {
            pending_calls: 1,
            ..callback
        },
        EffectSummary {
            pending_outbox: 1,
            ..callback
        },
        EffectSummary {
            pending_inbox: 1,
            ..callback
        },
    ] {
        assert!(!native_callback_only(&class, independent, now));
    }
    Ok(())
}

#[test]
fn owned_invocation_deadline_keeps_discovery_only_once_due() -> anyhow::Result<()> {
    let class = RaftClass::new("Counter", 1, [1; 32])?.durable_callbacks()?;
    let owned = EffectSummary {
        next_alarm_unix_millis: Some(10),
        next_call_unix_millis: Some(20),
        ..Default::default()
    };
    assert_eq!(
        [19, 20].map(|now| native_callback_only(&class, owned, now)),
        [true, false]
    );
    Ok(())
}

#[test]
fn compiled_alarms_keep_discovery_behind_an_owned_callback() -> anyhow::Result<()> {
    let class = RaftClass::new("Counter", 1, [1; 32])?
        .durable_callbacks()?
        .alarms(Default::default())?;
    assert!(!native_callback_only(
        &class,
        EffectSummary {
            next_alarm_unix_millis: Some(10),
            ..Default::default()
        },
        0
    ));
    Ok(())
}

#[test]
fn kv_payload_capabilities_keep_retirement_discovery() -> anyhow::Result<()> {
    use crate::application::{Application, Registry};
    let callback = EffectSummary {
        next_alarm_unix_millis: Some(10),
        ..Default::default()
    };
    for kv in [false, true] {
        let class = RaftClass::new("Counter", 1, [1; 32])?
            .initializer([2; 32], |_, _| Ok(()))?
            .json_cell_rpc("Run", [3; 32])?
            .durable_callbacks()?;
        let application = Registry::new(|_, _| {
            Box::pin(async { anyhow::bail!("discovery must not invoke the application") })
        })
        .raft_cell(class, |_, _| {
            anyhow::bail!("discovery must not construct a cell")
        })?;
        let options = crate::application::consensus::NativeCellConfiguration {
            do_classes: vec!["Counter".into()],
            kv_bindings: if kv {
                vec![("K".into(), "values".into())]
            } else {
                vec![]
            },
            ..Default::default()
        }
        .options("callback-discovery-guard");
        application.validate_configuration(&options)?;
        let configured = application.resolve_raft_class("Counter")?;
        assert_eq!(native_callback_only(&configured, callback, 0), !kv);
        if kv {
            let service = application.resolve_raft_class(crate::deploy::KV_CLASS)?;
            assert!(!native_callback_only(&service, callback, 0));
        }
    }
    Ok(())
}

fn group(byte: u8) -> GroupHistory {
    use cellule_logic::consensus::{ClusterId, GroupId, IncarnationId, NamespaceId};
    GroupHistory {
        cluster: ClusterId::new([1; 16]).unwrap(),
        namespace: NamespaceId::new([2; 16]).unwrap(),
        group: GroupId::new([byte; 16]).unwrap(),
        incarnation: IncarnationId::new([4; 16]).unwrap(),
    }
}

fn observed(error: CellGroupControllerError) -> anyhow::Error {
    anyhow::anyhow!("{error}")
}

/// Waiting entries for `group`, in due order.
fn waits(manager: &Manager, group: GroupHistory) -> Vec<u64> {
    manager
        .waiting
        .iter()
        .filter(|(_, waiting)| *waiting == group)
        .map(|(at, _)| *at)
        .collect()
}

#[test]
fn turn_outcomes_choose_who_waits() {
    use crate::raft::completion::RuntimeError;
    assert_eq!(after_turn(&Ok(true)), AfterTurn::Continue);
    assert_eq!(
        after_turn(&Err(Error::Runtime(RuntimeError::NotLeader))),
        AfterTurn::Dequeue
    );
    assert_eq!(
        after_turn(&Err(Error::Runtime(RuntimeError::NotReady))),
        AfterTurn::Defer
    );
    for result in [
        Ok(false),
        Err(Error::Runtime(RuntimeError::Overloaded)),
        Err(Error::Invalid("other")),
    ] {
        assert_eq!(after_turn(&result), AfterTurn::Delay);
    }
}

#[test]
fn not_ready_turn_waits_alone() -> anyhow::Result<()> {
    let (lagging, other) = (group(5), group(6));
    let mut manager = Manager::default();
    for group in [lagging, other] {
        manager
            .observe(group, LogIndex::new(7), Some(10))
            .map_err(observed)?;
    }
    manager.promote(100);
    // The worker re-registers the completed group before completion.
    manager
        .observe(lagging, LogIndex::new(7), Some(10))
        .map_err(observed)?;
    manager.schedule(lagging, None, AfterTurn::Defer, (1_000, Some(100)), 100);
    // The node's next turn starts at once, on the other due group.
    assert_eq!(manager.next_at, 1_000);
    assert!(!manager.ready.contains(&lagging));
    assert!(manager.ready.contains(&other));
    assert_eq!(waits(&manager, lagging), [200]);
    // The lagging group returns once its own interval has passed.
    manager.promote(199);
    assert!(!manager.ready.contains(&lagging));
    manager.promote(200);
    assert!(manager.ready.contains(&lagging));
    assert!(manager.deferred.is_empty() && waits(&manager, lagging).is_empty());
    // A node-wide delay remains for other failures and for a missing wall clock.
    manager.schedule(other, None, AfterTurn::Delay, (2_000, Some(300)), 100);
    assert_eq!(manager.next_at, 2_100);
    manager.schedule(lagging, None, AfterTurn::Defer, (3_000, None), 100);
    assert_eq!(manager.next_at, 3_100);
    assert!(manager.deferred.is_empty());
    Ok(())
}

#[test]
fn deferred_group_returns_on_its_next_publication() -> anyhow::Result<()> {
    let lagging = group(5);
    let mut manager = Manager::default();
    manager
        .observe(lagging, LogIndex::new(7), Some(10))
        .map_err(observed)?;
    manager.schedule(lagging, None, AfterTurn::Defer, (1_000, Some(100)), 100);
    // Re-registration at the same apply boundary is not a publication.
    manager
        .observe(lagging, LogIndex::new(7), Some(10))
        .map_err(observed)?;
    assert_eq!(waits(&manager, lagging), [200]);
    // Applying the next committed entry wakes the group before its interval.
    manager
        .observe(lagging, LogIndex::new(8), Some(10))
        .map_err(observed)?;
    assert_eq!(waits(&manager, lagging), [10]);
    assert!(manager.deferred.is_empty());
    manager.promote(100);
    assert!(manager.ready.contains(&lagging));
    Ok(())
}

#[test]
fn not_ready_groups_never_spin() -> anyhow::Result<()> {
    let groups = [group(5), group(6), group(7)];
    let mut manager = Manager::default();
    for group in groups {
        manager
            .observe(group, LogIndex::new(7), Some(10))
            .map_err(observed)?;
    }
    manager.promote(100);
    // Every due group refuses in turn, each deferred once.
    for (offset, group) in (0..).zip(groups) {
        manager
            .observe(group, LogIndex::new(7), Some(10))
            .map_err(observed)?;
        manager.schedule(
            group,
            None,
            AfterTurn::Defer,
            (1_000 + offset, Some(100 + offset)),
            100,
        );
    }
    // Nothing is ready, so launch waits the controller retry interval instead
    // of re-running a deferred group. Each group keeps one waiting entry.
    assert!(manager.ready.is_empty());
    manager.promote(199);
    assert!(manager.ready.is_empty());
    for (offset, group) in (0..).zip(groups) {
        assert_eq!(waits(&manager, group), [200 + offset]);
    }
    // A repeated refusal for a group replaces, rather than adds, its wait.
    manager.schedule(groups[0], None, AfterTurn::Defer, (1_100, Some(150)), 100);
    assert_eq!(waits(&manager, groups[0]), [250]);
    manager.promote(202);
    assert_eq!(manager.ready.len(), 2);
    assert!(!manager.ready.contains(&groups[0]));
    Ok(())
}

#[test]
fn deferral_keeps_later_due_times_and_idle_groups() -> anyhow::Result<()> {
    let (later, idle) = (group(5), group(6));
    let mut manager = Manager::default();
    manager
        .observe(later, LogIndex::new(7), Some(5_000))
        .map_err(observed)?;
    manager
        .observe(idle, LogIndex::new(7), None)
        .map_err(observed)?;
    manager.schedule(later, None, AfterTurn::Defer, (1_000, Some(100)), 100);
    assert_eq!(waits(&manager, later), [5_000]);
    // A group with nothing due is not rediscovered until it publishes again.
    manager.schedule(idle, None, AfterTurn::Defer, (1_000, Some(100)), 100);
    assert!(waits(&manager, idle).is_empty() && !manager.ready.contains(&idle));
    manager
        .observe(idle, LogIndex::new(8), Some(150))
        .map_err(observed)?;
    assert_eq!(waits(&manager, idle), [150]);
    Ok(())
}

#[test]
fn not_ready_turn_keeps_the_cell_cursor() -> anyhow::Result<()> {
    let lagging = group(5);
    let (before, selected) = (CellId::new("before")?, CellId::new("selected")?);
    let mut manager = Manager::default();
    manager
        .observe(lagging, LogIndex::new(7), Some(10))
        .map_err(observed)?;
    manager.cells.insert(lagging, before.clone());
    // The selected cell did not run, so the next turn selects it again.
    manager.schedule(
        lagging,
        Some(selected.clone()),
        AfterTurn::Defer,
        (1_000, Some(100)),
        100,
    );
    assert_eq!(manager.cells.get(&lagging), Some(&before));
    for outcome in [AfterTurn::Continue, AfterTurn::Delay] {
        manager.cells.insert(lagging, before.clone());
        manager.schedule(
            lagging,
            Some(selected.clone()),
            outcome,
            (2_000, Some(200)),
            100,
        );
        assert_eq!(manager.cells.get(&lagging), Some(&selected));
    }
    Ok(())
}

#[test]
fn dequeue_and_removal_clear_a_deferral() -> anyhow::Result<()> {
    let (dequeued, removed) = (group(5), group(6));
    let mut manager = Manager::default();
    for group in [dequeued, removed] {
        manager
            .observe(group, LogIndex::new(7), Some(10))
            .map_err(observed)?;
        manager.schedule(group, None, AfterTurn::Defer, (1_000, Some(100)), 100);
    }
    // Losing leadership while deferred drops the group until it publishes.
    manager.schedule(dequeued, None, AfterTurn::Dequeue, (1_100, Some(150)), 100);
    assert!(waits(&manager, dequeued).is_empty());
    manager
        .observe(dequeued, LogIndex::new(8), Some(10))
        .map_err(observed)?;
    assert_eq!(waits(&manager, dequeued), [10]);
    manager.remove(&removed);
    assert!(waits(&manager, removed).is_empty());
    assert!(manager.deferred.is_empty());
    Ok(())
}

#[test]
fn refused_callback_pauses_discovery_through_releases() {
    let busy = group(5);
    let mut manager = Manager::default();
    manager.schedule(busy, None, AfterTurn::Continue, (1_000, Some(100)), 100);
    assert_eq!(manager.start_at(), 1_000);
    // A callback refused before its claim pauses the node's next turn.
    manager.pause(1_000, 100);
    assert_eq!(manager.start_at(), 1_100);
    // Its own release and productive turns cannot readmit the cell sooner.
    manager.callback_released(1_010);
    manager.schedule(busy, None, AfterTurn::Continue, (1_020, Some(120)), 100);
    assert_eq!(manager.start_at(), 1_100);
    // Later refusals extend the pause; none shortens it.
    manager.pause(1_050, 100);
    assert_eq!(manager.start_at(), 1_150);
    manager.pause(1_000, 10);
    assert_eq!(manager.start_at(), 1_150);
    // After it passes, the ordinary schedule applies again.
    manager.schedule(busy, None, AfterTurn::Delay, (1_200, Some(300)), 100);
    assert_eq!(manager.start_at(), 1_300);
}

#[test]
fn dequeued_group_returns_on_its_next_observation() -> anyhow::Result<()> {
    let (follower, led) = (group(5), group(6));
    let mut manager = Manager::default();
    manager
        .observe(follower, LogIndex::new(7), Some(10))
        .map_err(observed)?;
    manager
        .observe(led, LogIndex::new(7), Some(10))
        .map_err(observed)?;
    manager.ready.insert(follower);
    // The worker re-registers the completed group before completion; dequeue
    // must win over that same-position observation.
    manager
        .observe(follower, LogIndex::new(7), Some(10))
        .map_err(observed)?;
    manager.dequeue(&follower);
    assert!(!manager.ready.contains(&follower));
    assert!(manager
        .waiting
        .iter()
        .all(|(_, waiting)| *waiting != follower));
    assert!(manager.waiting.contains(&(10, led)));
    // A later synced publication re-observes the follower group.
    manager
        .observe(follower, LogIndex::new(8), Some(10))
        .map_err(observed)?;
    assert!(manager.waiting.contains(&(10, follower)));
    Ok(())
}

#[test]
fn follower_completion_preserves_a_newer_due_publication() -> anyhow::Result<()> {
    let follower = group(5);
    let mut manager = Manager::default();
    let previous = LogIndex::new(7);
    manager
        .observe(follower, previous, Some(10))
        .map_err(observed)?;
    manager.promote(10);
    let completed = Completed {
        group: follower,
        hint_position: previous,
        cell: None,
        recovery_preference: RecoveryScanPreference::PreviousOperation,
        interval: 100,
        result: Err(Error::Runtime(RuntimeError::NotLeader)),
    };
    assert_eq!(manager.after_completed_turn(&completed), AfterTurn::Dequeue);

    manager
        .observe(follower, LogIndex::new(8), Some(10))
        .map_err(observed)?;
    let next = manager.after_completed_turn(&completed);
    manager.schedule(follower, None, next, (1_000, Some(100)), 100);
    assert!(manager.waiting.contains(&(10, follower)));
    manager.promote(100);
    assert!(manager.ready.contains(&follower));
    Ok(())
}

#[test]
fn released_callback_slot_skips_the_remaining_interval() {
    let mut manager = Manager {
        next_at: 5_000,
        ..Default::default()
    };
    manager.callback_released(1_000);
    assert_eq!(manager.next_at, 1_000);
    // A release never postpones an earlier turn.
    manager.callback_released(2_000);
    assert_eq!(manager.next_at, 1_000);
    // A running turn sets the next time when it completes; the controller
    // defers the release until then.
    manager.next_at = 5_000;
    manager
        .jobs
        .push(Box::pin(futures_util::future::pending::<Completed>()));
    manager.callback_released(1_000);
    assert_eq!(manager.next_at, 5_000);
}

#[test]
fn saturated_callback_slots_keep_the_skipped_cells_place() {
    use super::super::super::admission::CallbackCells;
    use cellule_logic::consensus::{ClusterId, IncarnationId, NamespaceId};
    let history = |name: &str| CellHistory {
        cluster: ClusterId::new([1; 16]).unwrap(),
        namespace: NamespaceId::new([2; 16]).unwrap(),
        incarnation: IncarnationId::new([3; 16]).unwrap(),
        cell: CellId::new(name).unwrap(),
    };
    let callbacks = std::sync::Arc::new(CallbackCells::new(2));
    let due = history("due");
    let admissible =
        |cursor: &mut Option<CellId>| callback_admissible(&callbacks, &due, cursor).unwrap();
    // With a free slot the turn proceeds past the selected cell.
    let mut cursor = Some(due.cell.clone());
    assert!(admissible(&mut cursor));
    assert_eq!(cursor, Some(due.cell.clone()));
    // The cell's own callback is still retained: its group's other due cells
    // go first, so the turn moves past it.
    let own = callbacks.acquire(&due).unwrap();
    assert!(!admissible(&mut cursor));
    assert_eq!(cursor, Some(due.cell.clone()));
    drop(own);
    // Every slot is held by other cells. The turn returns the cell's place, so
    // its group selects it again before cells that became due after it.
    let held = [
        callbacks.acquire(&history("a")).unwrap(),
        callbacks.acquire(&history("b")).unwrap(),
    ];
    assert!(!admissible(&mut cursor));
    assert_eq!(cursor, None);
    // The skip marked the slots, so the next release wakes discovery.
    assert!(callbacks.take_blocked());
    drop(held);
    let mut cursor = Some(due.cell.clone());
    assert!(admissible(&mut cursor));
    assert_eq!(cursor, Some(due.cell.clone()));
}
