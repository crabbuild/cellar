// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! PostgreSQL and LTX share a sequence allocator. The LTX ledger has no
//! knowledge of PostgreSQL transactions, so its truncate watermark alone
//! cannot release a mixed log. Keep one pin per unarchived PostgreSQL row
//! even if the submitting task disappears.

use super::{NodeLogManager, ShipEntry};
use crate::{asyncrt, ltx_repl::ShipCompletion};
use cellar_logic::exposure::{Grant, Row};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

struct PinRow {
    sequence: u64,
    cell: String,
    ticket: u64,
    durable: Arc<AtomicU64>,
}

#[derive(Default)]
pub(super) struct Pins {
    epoch: u64,
    last_sqlite: u64,
    covered_sqlite: u64,
    rows: Vec<PinRow>,
}

impl Pins {
    fn refresh(&mut self) {
        self.rows
            .retain(|row| row.durable.load(Ordering::Acquire) < row.ticket);
    }

    fn truncate(&mut self, epoch: u64, last: u64, sqlite: Option<u64>) -> u64 {
        self.refresh();
        if self.epoch != epoch {
            debug_assert!(self.rows.is_empty());
            self.epoch = epoch;
            self.last_sqlite = 0;
            self.covered_sqlite = 0;
        }
        if let Some(covered) = sqlite {
            self.covered_sqlite = self.covered_sqlite.max(covered.min(last));
        }
        let through = if self.last_sqlite <= self.covered_sqlite {
            last
        } else {
            self.covered_sqlite
        };
        self.rows
            .first()
            .map_or(through, |row| through.min(row.sequence - 1))
    }
}

pub(crate) struct PostgresRound {
    pub epoch: u64,
    pub grant: Option<Grant>,
    pub confirmation: Pin<Box<dyn Future<Output = ShipCompletion> + Send>>,
}

impl NodeLogManager {
    pub(crate) fn postgres_covered(&self, cell: Option<&str>) -> bool {
        let mut pins = self.postgres.lock().unwrap();
        pins.refresh();
        !pins
            .rows
            .iter()
            .any(|row| cell.is_none_or(|cell| row.cell == cell))
    }

    pub(crate) fn postgres_eligible(&self, epoch: u64, grant: Option<Grant>) -> bool {
        match grant {
            Some(grant) => self.proof_grant(true) == Some((epoch, grant)),
            None => {
                self.exposure.is_none()
                    && self.inner.lock().unwrap().as_ref().is_some_and(|s| {
                        s.epoch == epoch && s.is_active() && s.activated.load(Ordering::Acquire)
                    })
            }
        }
    }

    pub(crate) fn ship_postgres(
        &self,
        entry: ShipEntry,
        durable: Arc<AtomicU64>,
    ) -> Option<PostgresRound> {
        let current = self.inner.lock().unwrap();
        let shipper = current.as_ref().filter(|s| s.is_active())?;
        let epoch = shipper.epoch;
        let grant = if let Some(exposure) = &self.exposure {
            let mut ledger = exposure.lock().unwrap();
            let now = asyncrt::mono_ms();
            if !ledger.reserve(
                Row {
                    log_epoch: epoch,
                    cell: entry.cell.clone(),
                    cell_epoch: entry.epoch,
                    txid: entry.txid,
                },
                entry.bytes.len() as u64,
                durable.clone(),
                now,
            ) {
                return None;
            }
            Some(ledger.grant(now)?)
        } else {
            None
        };
        let mut pins = self.postgres.lock().unwrap();
        let last = shipper.seq.load(Ordering::SeqCst);
        let through = pins.truncate(epoch, last, None);
        let ticket = entry.txid;
        let cell = entry.cell.clone();
        let confirmation = shipper.ship_batch(vec![entry], through);
        let sequence = shipper.seq.load(Ordering::SeqCst);
        if sequence > last {
            pins.rows.push(PinRow {
                sequence,
                cell,
                ticket,
                durable,
            });
        }
        Some(PostgresRound {
            epoch,
            grant,
            confirmation,
        })
    }

    pub(super) fn ship_sqlite(
        &self,
        shipper: &super::FleetShipper,
        batch: Vec<ShipEntry>,
        covered: u64,
    ) -> Pin<Box<dyn Future<Output = ShipCompletion> + Send>> {
        let mut pins = self.postgres.lock().unwrap();
        let last = shipper.seq.load(Ordering::SeqCst);
        let through = pins.truncate(shipper.epoch, last, Some(covered));
        let confirmation = shipper.ship_batch(batch, through);
        let end = shipper.seq.load(Ordering::SeqCst);
        if end > last {
            pins.last_sqlite = end;
        }
        confirmation
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn neither_engine_can_truncate_the_other_engines_unarchived_rows() {
        let mut pins = Pins::default();
        assert_eq!(pins.truncate(1, 0, Some(0)), 0);
        pins.last_sqlite = 2;
        let durable = Arc::new(AtomicU64::new(4));
        pins.rows.push(PinRow {
            sequence: 3,
            cell: "a".into(),
            ticket: 5,
            durable: durable.clone(),
        });
        assert_eq!(pins.truncate(1, 3, None), 0);
        pins.last_sqlite = 4;
        assert_eq!(pins.truncate(1, 4, Some(4)), 2);
        durable.store(5, Ordering::Release);
        assert_eq!(pins.truncate(1, 4, None), 4);
        assert_eq!(pins.truncate(1, 6, None), 6);
        assert_eq!(pins.truncate(2, 0, None), 0);
    }
}
