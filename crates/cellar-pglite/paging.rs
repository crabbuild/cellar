// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Only full archive chunks contained inside an ordinary user relation
//! can be deferred. Catalogs, forks, transaction state, control data,
//! boundary chunks shared by files and every WAL byte remain eager.

use super::archive::{Inventory, Piece, PIECE_SIZE};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Range {
    pub path: String,
    pub offset: u64,
    pub piece: Piece,
}

pub type Plan = BTreeMap<u32, Range>;

fn relation(path: &str) -> bool {
    let Some(rest) = path.strip_prefix("base/") else {
        return false;
    };
    let Some((db, file)) = rest.split_once('/') else {
        return false;
    };
    let (number, suffix) = file.split_once('.').unwrap_or((file, "0"));
    db.parse::<u32>().is_ok()
        && number.parse::<u32>().is_ok_and(|v| v >= 16384)
        && suffix.parse::<u32>().is_ok()
}

pub fn plan(inventory: &Inventory, pieces: &[Piece]) -> Result<Plan> {
    inventory.check_pieces(pieces)?;
    let mut entries = Plan::new();
    let chunk = PIECE_SIZE as u64;
    let mut offset = 0_u64;
    let mut descriptors = 0;
    for (path, size) in inventory.entries() {
        let Some(length) = size else { continue };
        let end = offset
            .checked_add(length)
            .context("PostgreSQL file offset overflow")?;
        if relation(path) && descriptors < 128 {
            let first = offset.div_ceil(chunk);
            if first < end / chunk {
                descriptors += 1;
            }
            for index in first..end / chunk {
                let piece = pieces
                    .get(usize::try_from(index)?)
                    .context("missing deferred PostgreSQL chunk")?
                    .clone();
                ensure!(
                    piece.bytes as usize == PIECE_SIZE,
                    "partial PostgreSQL chunk"
                );
                entries.insert(
                    u32::try_from(index)?,
                    Range {
                        path: path.into(),
                        offset: index * chunk - offset,
                        piece,
                    },
                );
            }
        }
        offset = end;
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalogs_and_auxiliary_forks_are_never_deferred() {
        for name in ["base/5/16384", "base/5/24700.7"] {
            assert!(relation(name));
        }
        for name in [
            "base/5/1259",
            "global/20000",
            "base/5/30000_fsm",
            "base/5/30000_vm.2",
            "base/5/t1_17000",
            "base/5/20000/3",
        ] {
            assert!(!relation(name));
        }
    }
}
