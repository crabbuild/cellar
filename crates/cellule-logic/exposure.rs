// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One owner session's uncovered physical L0 rows. A failed or discarded
//! submission retains its reservation until contiguous coverage is observed.
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trip {
    Rows,
    Bytes,
    Age,
    ConflictingLength,
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub rows: u64,
    pub bytes: u64,
    pub age_ms: u64,
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Row {
    pub log_epoch: u64,
    pub cell: String,
    pub cell_epoch: u64,
    pub txid: u64,
}

struct Charge<W> {
    bytes: u64,
    since: u64,
    coverage: W,
}

/// A grant is valid only within the uninterrupted interval in which it
/// was issued. A trip invalidates pending grants even if recovery is fast.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Grant(u64);

pub struct Ledger<W> {
    limits: Limits,
    rows: BTreeMap<Row, Charge<W>>,
    bytes: u64,
    oldest: Option<u64>,
    trip: Option<Trip>,
    grant: Grant,
    // If a single row cannot fit an empty ledger, require that precise
    // row to reach storage. It was never submitted and consumes no credit.
    refused: Option<(W, u64)>,
    progressed: bool,
}

impl<W> Ledger<W> {
    pub fn new(limits: Limits) -> Option<Self> {
        (limits.rows > 0 && limits.bytes > 0 && limits.age_ms > 0).then(|| Self {
            limits,
            rows: BTreeMap::new(),
            bytes: 0,
            oldest: None,
            trip: None,
            grant: Grant(1),
            refused: None,
            progressed: false,
        })
    }

    pub fn rows(&self) -> u64 {
        self.rows.len() as u64
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn age(&self, now: u64) -> u64 {
        self.oldest.map_or(0, |t| now.saturating_sub(t))
    }

    pub fn trip(&self) -> Option<Trip> {
        self.trip
    }

    fn block(&mut self, reason: Trip) {
        if self.trip.is_none() {
            self.trip = Some(reason);
            self.progressed = false;
            self.grant.0 = self.grant.0.saturating_add(1);
        }
    }

    pub fn grant(&mut self, now: u64) -> Option<Grant> {
        if self.age(now) >= self.limits.age_ms {
            self.block(Trip::Age);
        }
        self.trip.is_none().then_some(self.grant)
    }

    /// Reserve before submission. A partial batch reservation is conservative
    /// on rejection, just like losing the response to an attempted append.
    pub fn reserve(&mut self, row: Row, bytes: u64, coverage: W, now: u64) -> bool {
        if self.grant(now).is_none() {
            return false;
        }
        if let Some(existing) = self.rows.get(&row) {
            if existing.bytes == bytes {
                return true;
            }
            self.block(Trip::ConflictingLength);
            return false;
        }
        if bytes == 0 || bytes > self.limits.bytes - self.bytes || self.rows() >= self.limits.rows {
            self.block(if self.rows() >= self.limits.rows {
                Trip::Rows
            } else {
                Trip::Bytes
            });
            self.refused = Some((coverage, row.txid));
            return false;
        }
        self.bytes += bytes;
        self.oldest.get_or_insert(now);
        self.rows.insert(
            row,
            Charge {
                bytes,
                since: now,
                coverage,
            },
        );
        true
    }

    /// Only the verified contiguous TXID watermark may refund a charge.
    /// Watermark handles survive cell eviction and pipeline resets.
    pub fn refresh(&mut self, now: u64, through: impl Fn(&W) -> u64) {
        self.grant(now);
        let mut oldest = None;
        self.rows.retain(|row, charge| {
            if through(&charge.coverage) >= row.txid {
                self.bytes -= charge.bytes;
                self.progressed = true;
                false
            } else {
                oldest = Some(oldest.map_or(charge.since, |old: u64| old.min(charge.since)));
                true
            }
        });
        self.oldest = oldest;
        if self.refused.as_ref().is_some_and(|(w, t)| through(w) >= *t) {
            self.refused = None;
            self.progressed = true;
        }
        if self.trip.is_some()
            && self.progressed
            && self.refused.is_none()
            && self.rows() < self.limits.rows.div_ceil(2)
            && self.bytes < self.limits.bytes.div_ceil(2)
            && self.age(now) < self.limits.age_ms.div_ceil(2)
            && self.grant.0 < u64::MAX
        {
            self.trip = None;
        }
    }
}
