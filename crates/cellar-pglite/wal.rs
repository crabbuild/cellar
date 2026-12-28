// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Physical PostgreSQL WAL uses byte positions, independent of Cellar's
//! application tickets, node log offsets and SQLite transaction IDs.

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

pub const SEGMENT_SIZE: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cluster {
    pub system_id: u64,
    pub timeline: u32,
    pub build: String,
    pub block_size: u32,
    pub segment_size: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Lsn(pub u64);

impl FromStr for Lsn {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        let (hi, lo) = s.split_once('/').context("missing LSN separator")?;
        let parse = |part: &str| -> Result<u32> {
            ensure!(
                (1..=8).contains(&part.len()) && part.bytes().all(|x| x.is_ascii_hexdigit()),
                "invalid LSN"
            );
            Ok(u32::from_str_radix(part, 16)?)
        };
        Ok(Self(u64::from(parse(hi)?) << 32 | u64::from(parse(lo)?)))
    }
}

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 as u32)
    }
}

impl Lsn {
    pub fn segment_start(self) -> Self {
        Self(self.0 - self.0 % SEGMENT_SIZE)
    }

    pub fn filename(self, timeline: u32) -> String {
        format!(
            "{timeline:08X}{:08X}{:08X}",
            self.0 >> 32,
            (self.0 & 0xffff_ffff) / SEGMENT_SIZE
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_name_rolls_at_four_gib() {
        let first: Lsn = "0/FFFFFFFF".parse().unwrap();
        let next = Lsn(first.0 + 1);
        assert_eq!(first.filename(1), "0000000100000000000000FF");
        assert_eq!(next.filename(2), "000000020000000100000000");
        assert_eq!(next.to_string(), "1/0");
        for x in ["", "0/", "0/-1", "0/100000000", "1/0/0"] {
            assert!(x.parse::<Lsn>().is_err());
        }
    }
}
