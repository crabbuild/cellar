// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Enumerate core decisions across delayed replies and stale cleanup.
//! These tests do not simulate SQLite commits or object-store durability.
use cellule_logic::event_stream::{self, Acknowledgment, Failure, Lease, Receipt};
use cellule_logic::wake::{self, AlarmSnapshot, AlarmSource, PublicationId, Retirement, WakeCore};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::hash::{DefaultHasher, Hash as _, Hasher as _};

fn permutations<const N: usize>(
    mut order: [usize; N],
    mut check: impl FnMut(&[usize; N]),
) -> usize {
    fn visit<const N: usize>(
        order: &mut [usize; N],
        index: usize,
        check: &mut impl FnMut(&[usize; N]),
        count: &mut usize,
    ) {
        if index == N {
            check(order);
            *count += 1;
            return;
        }
        for next in index..N {
            order.swap(index, next);
            visit(order, index + 1, check, count);
            order.swap(index, next);
        }
    }
    let mut count = 0;
    visit(&mut order, 0, &mut check, &mut count);
    count
}

#[test]
fn late_wake_confirmations_and_old_owner_cleanup_preserve_the_successor() {
    let cell = "Order:a";
    let snapshots = [
        AlarmSnapshot::committed(
            Some(50),
            AlarmSource {
                id: PublicationId {
                    epoch: 1,
                    sequence: 1,
                },
                position: 1,
            },
        ),
        AlarmSnapshot::committed(
            Some(50),
            AlarmSource {
                id: PublicationId {
                    epoch: 1,
                    sequence: 2,
                },
                position: 2,
            },
        ),
        AlarmSnapshot::committed(
            Some(50),
            AlarmSource {
                id: PublicationId {
                    epoch: 2,
                    sequence: 3,
                },
                position: 3,
            },
        ),
    ];
    let keys: Vec<_> = snapshots
        .iter()
        .map(|s| wake::entry_key(50, cell, s.source().unwrap().id))
        .collect();
    let count = permutations([0, 1, 2, 3, 4, 5], |order| {
        let mut core = WakeCore::new();
        // All PUTs are already durable. Their callbacks can arrive later than
        // ownership replacement, retirement, or the end of the first activation.
        let mut persisted: BTreeSet<_> = keys.iter().cloned().collect();
        let mut confirmed = false;
        for &step in order {
            match step {
                0..=2 => core.confirm(cell, snapshots[step]),
                3 | 4 => {
                    let certificate = Retirement {
                        id: snapshots[1].source().unwrap().id,
                        at_ms: if step == 3 { Some(50) } else { None },
                    };
                    let eligible: BTreeSet<_> = if step == 3 {
                        [keys[0].clone()].into_iter().collect()
                    } else {
                        [keys[0].clone(), keys[1].clone()].into_iter().collect()
                    };
                    for key in core.retire(cell, certificate).unwrap() {
                        assert!(eligible.contains(&key), "unsafe cleanup in {order:?}");
                        persisted.remove(&key);
                    }
                }
                5 => core.forget(cell, 1),
                _ => unreachable!(),
            }
            confirmed |= step == 2;
            assert_eq!(
                core.covered(cell, snapshots[2]),
                confirmed,
                "the first activation's end uncovered its successor in {order:?}"
            );
            assert!(persisted.contains(&keys[2]), "successor lost in {order:?}");
            // Cache loss may require republishing, never a different identity.
            if let Some(publication) = core.publication(cell, snapshots[2]) {
                assert_eq!(publication.key, keys[2]);
            }
        }
        core.confirm(cell, snapshots[2]);
        assert!(core.covered(cell, snapshots[2]));
    });
    assert_eq!(count, 720);
}

/// One cell's alarms, its bucket and the cache between them. A minute stands
/// for an alarm that is due then, none for an alarm that was cleared.
#[derive(Clone, Debug, Default)]
struct WakeWorld {
    core: WakeCore,
    epoch: u64,
    /// The first installation that this activation could observe.
    restored: usize,
    /// What SQLite committed, and how much of it the followers hold.
    installed: Vec<Option<i64>>,
    proved: usize,
    /// Installations whose caller no longer waits for discovery.
    found: BTreeSet<usize>,
    /// Uploads that the bucket may still apply, and those it has not confirmed.
    uploading: BTreeMap<PublicationId, i64>,
    unconfirmed: BTreeMap<PublicationId, i64>,
    bucket: BTreeMap<PublicationId, i64>,
    record: Option<Retirement>,
    /// A certificate that has left the cache but may not have reached the bucket.
    retiring: Option<Retirement>,
}

impl WakeWorld {
    const CELL: &'static str = "Order:a";

    fn id(&self, index: usize) -> PublicationId {
        PublicationId {
            epoch: self.epoch,
            sequence: index as u64 + 1,
        }
    }

    fn snapshot(id: PublicationId, minute: Option<i64>) -> AlarmSnapshot {
        let position = id.sequence;
        AlarmSnapshot::committed(
            minute.map(|minute| minute * 60_000),
            AlarmSource { id, position },
        )
    }

    fn upload(&mut self, index: usize) {
        let (id, minute) = (self.id(index), self.installed[index].unwrap());
        self.uploading.insert(id, minute);
        self.unconfirmed.insert(id, minute);
    }

    fn install(&mut self, minute: Option<i64>) {
        self.installed.push(minute);
        let index = self.installed.len() - 1;
        if minute.is_none()
            || self
                .core
                .rely(Self::CELL, Self::snapshot(self.id(index), minute))
        {
            self.found.insert(index);
        } else {
            self.upload(index);
        }
    }

    fn confirm(&mut self, id: PublicationId) {
        let minute = self.unconfirmed.remove(&id).unwrap();
        self.core
            .confirm(Self::CELL, Self::snapshot(id, Some(minute)));
        if id.epoch == self.epoch {
            self.found.insert(id.sequence as usize - 1);
        }
    }

    /// Start to retire everything below one proved installation.
    fn retire(&mut self, index: usize) -> bool {
        let retirement = Retirement {
            id: self.id(index),
            at_ms: self.installed[index].map(|minute| minute * 60_000),
        };
        let taken = self.core.retire(Self::CELL, retirement).is_some();
        if taken {
            self.retiring = Some(retirement);
        }
        taken
    }

    fn publish_record(&mut self) {
        let retirement = self.retiring.unwrap();
        if self.record.is_none_or(|record| record.id < retirement.id) {
            self.record = Some(retirement);
        }
    }

    /// The followers hand the cell to a new activation: it knows what they
    /// hold and nothing about the bucket.
    fn activate(&mut self) {
        self.epoch += 1;
        self.restored = self.proved - 1;
        self.installed.truncate(self.proved);
        self.found.retain(|index| *index < self.proved);
    }

    /// An acknowledged alarm that a successor would find in SQLite has an
    /// entry that a scan opens no later than the alarm's own minute.
    fn check(&self) {
        let Some(index) = self.proved.checked_sub(1) else {
            return;
        };
        if let Some(minute) = self.installed[index].filter(|_| self.found.contains(&index)) {
            assert!(
                self.bucket.values().any(|entry| *entry <= minute),
                "no entry finds installation {index} of {self:?}"
            );
        }
    }

    /// Once the cell falls silent, its next upkeep leaves the newest alarm's
    /// own entry in the bucket and nothing else.
    fn check_upkeep(&self) {
        let mut world = self.clone();
        let Some(index) = world.installed.len().checked_sub(1) else {
            return;
        };
        world.proved = world.installed.len();
        let alarm = Self::snapshot(world.id(index), world.installed[index]);
        if world.core.publication(Self::CELL, alarm).is_some() {
            world.upload(index);
        }
        world.bucket.append(&mut world.uploading);
        for id in world.unconfirmed.keys().copied().collect::<Vec<_>>() {
            world.confirm(id);
        }
        assert!(world.retire(index), "upkeep refused in {self:?}");
        world.publish_record();
        let record = world.record.unwrap();
        world.bucket.retain(|id, _| !record.retires(*id));
        world.check();
        let left: Vec<_> = world.bucket.into_iter().collect();
        let own = world.installed[index].map(|minute| (alarm.source().unwrap().id, minute));
        assert_eq!(left, Vec::from_iter(own), "after {self:?}");
        assert_eq!(world.core.covered(Self::CELL, alarm), own.is_some());
    }

    /// Every state that one more step of any participant can lead to.
    fn next(&self, installations: usize, epochs: u64) -> Vec<Self> {
        let mut next = Vec::new();
        let mut step = |change: &dyn Fn(&mut Self)| {
            let mut world = self.clone();
            change(&mut world);
            next.push(world);
        };
        if self.installed.len() < installations {
            for minute in [None, Some(0), Some(1)] {
                step(&|world| world.install(minute));
            }
        }
        for (id, minute) in &self.uploading {
            step(&|world| {
                world.uploading.remove(id);
                world.bucket.insert(*id, *minute);
            });
        }
        for id in self
            .unconfirmed
            .keys()
            .filter(|id| !self.uploading.contains_key(id))
        {
            step(&|world| world.confirm(*id));
        }
        if self.proved < self.installed.len() {
            step(&|world| world.proved += 1);
        }
        if self.epoch < epochs && self.proved > 0 {
            step(&|world| world.activate());
        }
        // The news that the last activation gave the cell up can come late.
        if self.epoch > 1 {
            step(&|world| world.core.forget(Self::CELL, world.epoch - 1));
        }
        match self.retiring {
            // Upkeep works on an observation that newer ones may have passed.
            None => (self.restored..self.proved).for_each(|index| {
                let alarm = Self::snapshot(self.id(index), self.installed[index]);
                let own = alarm.source().unwrap().id;
                if alarm.at_ms().is_none() || self.core.covered(Self::CELL, alarm) {
                    step(&|world| {
                        world.retire(index);
                    });
                } else if !self.unconfirmed.contains_key(&own) && !self.bucket.contains_key(&own) {
                    step(&|world| world.upload(index));
                }
            }),
            // The record can arrive with its answer, without it, or not at all.
            Some(_) => {
                step(&|world| world.publish_record());
                step(&|world| world.retiring = None);
            }
        }
        if let Some(record) = self.record {
            for id in self.bucket.keys().filter(|id| record.retires(**id)) {
                step(&|world| {
                    world.bucket.remove(id);
                });
            }
        }
        next
    }
}

/// Visit every state that this many alarms and activations can reach.
fn explore(installations: usize, epochs: u64) -> usize {
    let start = WakeWorld {
        epoch: 1,
        ..Default::default()
    };
    let (mut seen, mut open) = (HashSet::new(), vec![start]);
    while let Some(world) = open.pop() {
        let mut hasher = DefaultHasher::new();
        format!("{world:?}").hash(&mut hasher);
        if seen.insert(hasher.finish()) {
            world.check();
            world.check_upkeep();
            open.extend(world.next(installations, epochs));
        }
    }
    seen.len()
}

#[test]
fn an_acknowledged_alarm_always_has_an_entry_that_finds_it() {
    // Three alarms of one activation, and two around the hand-over to a second.
    assert!(explore(3, 1) > 10_000);
    assert!(explore(2, 2) > 20_000);
}

#[test]
fn an_entry_finds_only_the_alarms_of_its_own_activation() {
    let alarm = |epoch, sequence| WakeWorld::snapshot(PublicationId { epoch, sequence }, Some(5));
    let mut core = WakeCore::new();
    core.confirm(WakeWorld::CELL, alarm(1, 1));
    assert!(core.rely(WakeWorld::CELL, alarm(1, 2)));
    // An owner in between may have retired the entry. This cache cannot know.
    assert!(!core.rely(WakeWorld::CELL, alarm(2, 3)));
}

#[test]
fn lease_settlement_expiry_extension_and_retention_orders_never_skip_progress() {
    let receipt = Receipt {
        subscription: [1; 16],
        incarnation: [2; 16],
        generation: 1,
        token: [3; 32],
        first: 1,
        last: 2,
    };
    let count = permutations([0, 1, 2, 3, 4, 5], |order| {
        let mut checkpoint = 0;
        let mut lease = Some(Lease {
            receipt: receipt.clone(),
            issued_at_ms: 0,
            expires_at_ms: 10,
        });
        let mut last_ack = None;
        let mut now = 0;
        let mut incarnation = [2; 16];
        let mut retained = BTreeSet::from([1, 2]);
        let mut advanced = false;
        for &step in order {
            match step {
                0 | 1 => {
                    let before = checkpoint;
                    let outcome = event_stream::acknowledge(
                        [1; 16],
                        incarnation,
                        checkpoint,
                        lease.as_ref(),
                        last_ack.as_ref(),
                        &receipt,
                        now,
                    );
                    // Independent decision table for the one issued receipt.
                    if incarnation != [2; 16] {
                        assert_eq!(outcome, Err(Failure::SubscriptionReset));
                    } else if advanced {
                        assert_eq!(outcome, Ok(Acknowledgment::AlreadyAcknowledged));
                    } else if now >= lease.as_ref().unwrap().expires_at_ms {
                        assert_eq!(outcome, Err(Failure::LeaseExpired));
                    } else {
                        assert_eq!(outcome, Ok(Acknowledgment::Advance { through: 2 }));
                        checkpoint = 2;
                        advanced = true;
                        last_ack = Some(receipt.clone());
                        lease = None;
                    }
                    if !matches!(outcome, Ok(Acknowledgment::Advance { .. })) {
                        assert_eq!(checkpoint, before);
                    }
                }
                2 => now = 10,
                3 => {
                    if let Some(current) = &mut lease {
                        let outcome = event_stream::extend(current, &receipt, now, 20, 30);
                        if now >= current.expires_at_ms {
                            assert_eq!(outcome, Err(Failure::LeaseExpired));
                        } else {
                            assert_eq!(outcome, Ok(20));
                            current.expires_at_ms = outcome.unwrap();
                        }
                    }
                }
                4 => {
                    let starts = lease
                        .as_ref()
                        .filter(|l| l.expires_at_ms > now)
                        .map(|l| l.receipt.first);
                    let frontier =
                        event_stream::deletion_frontier(2, [checkpoint], starts).unwrap();
                    assert!(frontier <= checkpoint);
                    retained.retain(|offset| *offset > frontier);
                }
                // A committed incarnation reset invalidates the old receipt.
                // This models the post-commit identity, not reset persistence.
                5 => {
                    incarnation = [4; 16];
                    lease = None;
                    last_ack = None;
                }
                _ => unreachable!(),
            }
            assert!(checkpoint == 0 || checkpoint == 2);
            assert!(advanced || retained == BTreeSet::from([1, 2]));
        }
    });
    assert_eq!(count, 720);
}
