// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::paged::{EpochChainReader, RangeReader};
use crate::replica::calc_restore_plan;

const IMAGE: i32 = crate::compaction_level::SNAPSHOT_LEVEL;

/// An epoch that holds files by name only. A read answers with its number.
struct Epoch(u8, Vec<FileInfo>);

#[async_trait]
impl ReplicaClient for Epoch {
    async fn ltx_files(&self, level: i32, seek: TXID) -> Result<Vec<FileInfo>> {
        let files = self.1.iter().filter(|file| file.level == level);
        Ok(files
            .filter(|file| file.min_txid >= seek)
            .cloned()
            .collect())
    }

    async fn open_ltx_file(&self, level: i32, min_txid: TXID, max_txid: TXID) -> Result<Vec<u8>> {
        let name = (level, min_txid, max_txid);
        let mut names = self.1.iter().map(name_of);
        assert!(
            names.any(|held| held == name),
            "epoch {} lacks {name:?}",
            self.0
        );
        Ok(vec![self.0])
    }

    async fn write_ltx_file(&self, _: i32, _: TXID, _: TXID, _: &[u8]) -> Result<FileInfo> {
        unreachable!("a chain is only read here")
    }

    async fn delete_ltx_files(&self, _: &[FileInfo]) -> Result<()> {
        unreachable!("a chain is only read here")
    }

    async fn delete_all(&self) -> Result<()> {
        unreachable!("a chain is only read here")
    }
}

impl RangeReader for Epoch {
    fn read_range(&self, info: &FileInfo, _: u64, _: u64) -> Result<Vec<u8>> {
        assert!(self.1.contains(info), "epoch {} lacks {info:?}", self.0);
        Ok(vec![self.0])
    }
}

type Name = (i32, TXID, TXID);

fn name_of(file: &FileInfo) -> Name {
    (file.level, file.min_txid, file.max_txid)
}

/// An epoch with files of these levels and ranges. No two files of a test have
/// the same size.
fn epoch(number: u8, files: &[(i32, u64, u64)]) -> (u64, Epoch) {
    let files = files.iter().enumerate();
    let files = files.map(|(at, &(level, min, max))| FileInfo {
        level,
        min_txid: TXID(min),
        max_txid: TXID(max),
        size: i64::from(number) * 100 + at as i64,
        ..Default::default()
    });
    let mut files: Vec<_> = files.collect();
    files.sort_by_key(name_of);
    (u64::from(number), Epoch(number, files))
}

/// The files that a restore reads, each with its epoch, and where epochs begin.
async fn restore(epochs: Vec<(u64, Epoch)>) -> Result<(Vec<(u8, i32, u64, u64)>, Vec<(u64, u64)>)> {
    let chain = EpochChain::build(epochs).await?;
    let plan = calc_restore_plan(&chain, TXID(0)).await?;
    let readers = chain.spans.iter().map(|span| {
        let reader = Epoch(span.client.0, span.client.1.clone());
        (span.epoch, Box::new(reader) as Box<dyn RangeReader>)
    });
    let files = plan.iter().map(|file| (chain.epoch_of(file), file.clone()));
    let faults = EpochChainReader::new(readers.collect(), files);
    let mut read = Vec::new();
    for file in &plan {
        let (level, min, max) = name_of(file);
        let bytes = chain.open_ltx_file(level, min, max).await?;
        // The listed file, and not one of the same name in another epoch.
        assert_eq!(faults.read_range(file, 0, 1)?, bytes);
        assert_eq!(chain.epoch_of(file), u64::from(bytes[0]));
        read.push((bytes[0], level, min.0, max.0));
    }
    let spans = chain.spans().into_iter();
    Ok((read, spans.map(|(epoch, lo)| (epoch, lo.0)).collect()))
}

#[tokio::test]
async fn a_merged_file_is_a_shortcut_across_epochs() {
    let (read, spans) = restore(vec![
        epoch(3, &[(IMAGE, 1, 50), (1, 51, 60), (1, 61, 70), (0, 71, 75)]),
        // The merged file replaced everything but the marker, and more followed.
        epoch(4, &[(0, 76, 76), (2, 61, 90), (1, 91, 99)]),
    ])
    .await
    .unwrap();
    let expected = [
        (3, 9, 1, 50),
        (3, 1, 51, 60),
        (4, 2, 61, 90),
        (4, 1, 91, 99),
    ];
    assert_eq!(read, expected);
    assert_eq!(spans, [(3, 1), (4, 76)]);

    // It counts from its beginning on, also between files of its own level.
    let (read, _) = restore(vec![
        epoch(3, &[(IMAGE, 1, 50), (2, 51, 60), (1, 61, 70), (2, 71, 75)]),
        epoch(4, &[(0, 76, 76), (2, 55, 90)]),
    ])
    .await
    .unwrap();
    assert_eq!(read, [(3, 9, 1, 50), (3, 2, 51, 60), (4, 2, 55, 90)]);
}

#[tokio::test]
async fn a_late_merged_file_needs_nothing_that_was_deleted() {
    // Epoch 4 planned its merge when epoch 2 still held the image. Then a late
    // image of epoch 3 replaced it, and the owner deleted epoch 2.
    let three = [(0, 11, 11), (1, 12, 20), (IMAGE, 1, 15)];
    let four = [(0, 21, 21), (1, 22, 30)];
    let before = restore(vec![epoch(3, &three), epoch(4, &four)]);
    assert_eq!(before.await.unwrap().1, [(3, 1), (4, 21)]);

    let four = [four[0], four[1], (2, 11, 30)];
    let (read, spans) = restore(vec![epoch(3, &three), epoch(4, &four)])
        .await
        .unwrap();
    assert_eq!(read, [(3, 9, 1, 15), (4, 2, 11, 30)]);
    assert_eq!(spans, [(3, 1), (4, 21)]);
}

#[tokio::test]
async fn an_epoch_with_an_image_needs_no_other() {
    let (read, spans) = restore(vec![
        epoch(3, &[(1, 1, 20)]),
        epoch(4, &[(0, 21, 21), (IMAGE, 1, 40), (1, 41, 60)]),
    ])
    .await
    .unwrap();
    assert_eq!(read, [(4, 9, 1, 40), (4, 1, 41, 60)]);
    assert_eq!(spans, [(4, 1)]);

    // Its other files can begin right where the next epoch does.
    let (read, spans) = restore(vec![
        epoch(4, &[(IMAGE, 1, 40), (1, 41, 60)]),
        epoch(5, &[(0, 41, 41)]),
    ])
    .await
    .unwrap();
    assert_eq!(read, [(4, 9, 1, 40), (5, 0, 41, 41)]);
    assert_eq!(spans, [(4, 1), (5, 41)]);
}

#[tokio::test]
async fn an_epoch_that_began_after_the_cut_has_no_part() {
    // Epoch 4 lost the cell before its marker arrived, and so did its merge.
    // An image of it that arrives later ends after the cut.
    let (read, spans) = restore(vec![
        epoch(3, &[(1, 1, 10), (1, 11, 20)]),
        epoch(4, &[(0, 21, 21), (2, 11, 20), (IMAGE, 1, 21)]),
        epoch(5, &[(0, 21, 21), (1, 22, 30)]),
    ])
    .await
    .unwrap();
    let expected = [
        (3, 1, 1, 10),
        (3, 1, 11, 20),
        (5, 0, 21, 21),
        (5, 1, 22, 30),
    ];
    assert_eq!(read, expected);
    assert_eq!(spans, [(3, 1), (5, 21)]);
}

#[tokio::test]
async fn two_epochs_can_have_merged_the_same_range() {
    // Epoch 3 lost the cell during the merge that epoch 4 then did as well.
    let (read, _) = restore(vec![
        epoch(3, &[(IMAGE, 1, 10), (1, 11, 20), (1, 21, 30), (2, 11, 30)]),
        epoch(4, &[(0, 31, 31), (2, 11, 30), (1, 32, 40)]),
    ])
    .await
    .unwrap();
    let expected = [
        (3, 9, 1, 10),
        (4, 2, 11, 30),
        (4, 0, 31, 31),
        (4, 1, 32, 40),
    ];
    assert_eq!(read, expected);
}

#[tokio::test]
async fn a_chain_without_its_beginning_is_refused() {
    let gap = restore(vec![epoch(4, &[(0, 21, 21), (2, 11, 30)])]).await;
    assert!(gap.is_err());
    assert!(matches!(
        restore(Vec::new()).await,
        Err(Error::TxNotAvailable)
    ));
}
