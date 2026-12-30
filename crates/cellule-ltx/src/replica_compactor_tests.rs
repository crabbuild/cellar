// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A destination level that does not begin with the epoch, because a merged
//! file of a higher level holds the beginning.

use super::*;
use crate::client::object_store::{ObjectStoreClient, ObjectStoreConfig};
use crate::ltx::{encode_file_v0_5_2, Header, VERSION};

async fn add(client: &ObjectStoreClient, level: i32, min: u64, max: u64) {
    let header = Header {
        version: VERSION,
        flags: HEADER_FLAG_NO_CHECKSUM,
        page_size: 512,
        commit: 1,
        min_txid: TXID(min),
        max_txid: TXID(max),
        ..Default::default()
    };
    let bytes = encode_file_v0_5_2(&header, &[(1, vec![max as u8; 512])], 0).unwrap();
    let written = client.write_ltx_file(level, TXID(min), TXID(max), &bytes);
    written.await.unwrap();
}

/// Merges level 0 from `base` on. Returns the files that level 1 then holds
/// from there on, and whether the last one is new.
async fn compact(client: &ObjectStoreClient, base: u64) -> Result<(Vec<(u64, u64)>, bool)> {
    let compactor = ReplicaCompactor::new(client)
        .with_verification(true)
        .with_base(TXID(base));
    let result = compactor.compact_with_progress(1).await?;
    compactor.verify_level(1).await?;
    let listed = client.ltx_files(1, TXID(base)).await?;
    let names = |files: &[FileInfo]| -> Vec<_> {
        let names = files.iter().map(|file| (file.min_txid.0, file.max_txid.0));
        names.collect()
    };
    let files = names(&result.files);
    assert_eq!(files, names(&listed));
    let covered = files.last().map_or(base - 1, |(_, max)| *max);
    assert_eq!(result.covered_txid, TXID(covered));
    Ok((files, result.output.is_some()))
}

#[tokio::test]
async fn a_level_continues_from_its_base() {
    let store = std::sync::Arc::new(object_store::memory::InMemory::new());
    let client = ObjectStoreClient::with_store(ObjectStoreConfig::default(), store);
    for (min, max) in [(1, 10), (11, 20), (21, 30)] {
        add(&client, 1, min, max).await;
    }
    // A direct drain can begin before the end of level 1.
    add(&client, 0, 29, 35).await;
    let (files, new) = compact(&client, 21).await.unwrap();
    assert_eq!((files, new), (vec![(21, 30), (31, 35)], true));
    let (files, new) = compact(&client, 21).await.unwrap();
    assert_eq!((files, new), (vec![(21, 30), (31, 35)], false));

    // Nothing is left of the level, and then it begins again.
    let (files, new) = compact(&client, 36).await.unwrap();
    assert_eq!((files, new), (vec![], false));
    add(&client, 0, 36, 36).await;
    let (files, new) = compact(&client, 36).await.unwrap();
    assert_eq!((files, new), (vec![(36, 36)], true));

    // A gap is never published, neither after the base nor after the level.
    add(&client, 0, 38, 38).await;
    assert!(compact(&client, 36).await.is_err());
    assert!(compact(&client, 37).await.is_err());
    // A base that no file begins at hides a file that begins before it.
    assert!(compact(&client, 25).await.is_err());
}
