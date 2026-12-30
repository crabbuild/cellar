// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Availability of one service process. Never a storage lease or voting right.
//! The adapter supplies wall and monotonic samples from one execution domain.

/// Lifetime on the authority's clock. Renew around one third of the lifetime.
pub const LIFETIME_MS: u64 = 15_000;
/// Maximum absolute offset of each participating clock from the store clock.
pub const OFFSET_MS: u64 = 500;

// Last-Modified may be truncated to the start of the commit second.
const PRECISION_MS: u64 = 1_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Sample {
    pub wall: u64,
    pub mono: u64,
}

/// A conditional write must commit in the previous window. For the first
/// heartbeat the window starts at issue. A delayed write cannot open a
/// second window after even the earliest conservative reader cutoff.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Window {
    pub sequence: u64,
    pub issued: u64,
    pub predecessor_expiry: u64,
}

impl Window {
    pub fn first(issued: u64) -> Option<Self> {
        let first = Self {
            sequence: 1,
            issued,
            predecessor_expiry: 0,
        };
        first.valid().then_some(first)
    }

    pub fn expiry(self) -> Option<u64> {
        self.issued.checked_add(LIFETIME_MS)
    }

    pub fn valid(self) -> bool {
        self.issued != 0
            && self.expiry().is_some()
            && match self.sequence {
                0 => false,
                1 => self.predecessor_expiry == 0,
                _ => {
                    self.issued < self.predecessor_expiry
                        && self.predecessor_expiry > LIFETIME_MS
                        && self.predecessor_expiry - self.issued < LIFETIME_MS
                }
            }
    }

    pub fn successor(self, issued: u64) -> Option<Self> {
        let next = Self {
            sequence: self.sequence.checked_add(1)?,
            issued,
            predecessor_expiry: self.expiry()?,
        };
        (self.valid() && next.valid()).then_some(next)
    }

    /// Translate to the local monotonic clock. The read cannot earn extra
    /// time by waiting for the body, a stalled task or a backward clock step.
    pub fn deadline(self, modified: u64, start: Sample, end: Sample) -> Option<u64> {
        let expiry = self.expiry()?;
        let cutoff = if self.sequence == 1 {
            expiry
        } else {
            self.predecessor_expiry
        };
        let latest = modified.checked_add(PRECISION_MS)?;
        if !self.valid()
            || modified == 0
            || latest.checked_add(OFFSET_MS)? < self.issued
            || latest.checked_add(2 * OFFSET_MS)? >= cutoff
            || modified > end.wall.checked_add(OFFSET_MS)?
            || self.issued > end.wall.checked_add(2 * OFFSET_MS)?
            || end.mono < start.mono
        {
            return None;
        }
        let until = |s: Sample| {
            s.mono
                .checked_add(expiry.checked_sub(s.wall.checked_add(OFFSET_MS)?)?)
        };
        let deadline = until(start)?.min(until(end)?);
        (deadline > end.mono).then_some(deadline)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validity_charges_read_latency_and_refuses_skew_and_overflow() {
        let w = Window::first(30_000).unwrap();
        let start = Sample {
            wall: 30_000,
            mono: 7,
        };
        let mut now = Sample {
            wall: 30_000,
            mono: 1_007,
        };
        assert_eq!(w.deadline(29_000, start, now), Some(14_507));
        assert_eq!(w.deadline(28_000, start, now), None);
        assert_eq!(w.deadline(31_000, start, now), None);
        now.mono = 14_507;
        assert_eq!(w.deadline(30_000, start, now), None);
        now = Sample {
            wall: 44_500,
            mono: 8,
        };
        assert_eq!(w.deadline(30_000, start, now), None);
        assert!(Window::first(u64::MAX).is_none());
        assert!(Window::first(0).is_none());
        assert!(w.deadline(u64::MAX, start, now).is_none());
    }

    #[test]
    fn delayed_renewal_cannot_revive_the_predecessor() {
        let w = Window::first(30_000).unwrap();
        let next = w.successor(35_000).unwrap();
        let now = Sample {
            wall: 46_000,
            mono: 7,
        };
        assert_eq!(next.deadline(35_000, now, now), Some(3_507));
        assert_eq!(next.deadline(43_000, now, now), None);
        assert_eq!(next.deadline(45_000, now, now), None);
        assert!(w.successor(30_000).is_none());
        assert!(w.successor(45_000).is_none());
        assert!(Window {
            sequence: u64::MAX,
            ..next
        }
        .successor(40_000)
        .is_none());
    }
}
