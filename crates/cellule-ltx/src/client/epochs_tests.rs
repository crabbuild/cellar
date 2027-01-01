// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::ltx::{encode_file, Header, HEADER_FLAG_NO_CHECKSUM, VERSION};
use crate::paged::{EpochChainReader, RangeReader};
use crate::replica::calc_restore_plan;

const IMAGE: i32 = crate::compaction_level::SNAPSHOT_LEVEL;

/// An epoch with files that hold no pages. A test tells them apart by their time,
/// which is the number of their epoch.
#[derive(Clone)]
struct Epoch {
    number: u8,
    /// What its marker says.
    continued: u8,
    files: Vec<FileInfo>,
}

impl Epoch {
    fn read(&self, name: Name) -> Result<Vec<u8>> {
        if !self.files.iter().any(|file| name_of(file) == name) {
            return Err(Error::LTXMissing);
        }
        let (level, min_txid, max_txid) = name;
        let header = Header {
            version: VERSION,
            flags: HEADER_FLAG_NO_CHECKSUM,
            page_size: 4096,
            commit: 1,
            min_txid,
            max_txid,
            timestamp: self.number.into(),
            node_id: if level == 0 { self.continued.into() } else { 0 },
            ..Default::default()
        };
        encode_file(&header, &[], 0)
    }
}

#[async_trait]
impl ReplicaClient for Epoch {
    async fn ltx_files(&self, level: i32, seek: TXID) -> Result<Vec<FileInfo>> {
        let files = self.files.iter().filter(|file| file.level == level);
        Ok(files
            .filter(|file| file.min_txid >= seek)
            .cloned()
            .collect())
    }

    async fn open_ltx_file(&self, level: i32, min_txid: TXID, max_txid: TXID) -> Result<Vec<u8>> {
        self.read((level, min_txid, max_txid))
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
        assert!(self.files.contains(info));
        self.read(name_of(info))
    }
}

type Name = (i32, TXID, TXID);

fn name_of(file: &FileInfo) -> Name {
    (file.level, file.min_txid, file.max_txid)
}

/// An epoch that continues another one, with files of these levels and ranges. No
/// two files of a test have the same size.
fn epoch(number: u8, continued: u8, files: &[(i32, u64, u64)]) -> (u64, Epoch) {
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
    let epoch = Epoch {
        number,
        continued,
        files,
    };
    (u64::from(number), epoch)
}

/// The files that a restore reads, each with its epoch, and where epochs begin.
async fn restore(epochs: Vec<(u64, Epoch)>) -> Result<(Vec<(u8, i32, u64, u64)>, Vec<(u64, u64)>)> {
    let chain = EpochChain::build(epochs).await?;
    let plan = calc_restore_plan(&chain, TXID(0)).await?;
    let readers = chain.spans.iter().map(|span| {
        let reader: Box<dyn RangeReader> = Box::new(span.client.clone());
        (span.epoch, reader)
    });
    let files = plan.iter().map(|file| (chain.epoch_of(file), file.clone()));
    let faults = EpochChainReader::new(readers.collect(), files);
    let mut read = Vec::new();
    for file in &plan {
        let (level, min, max) = name_of(file);
        let bytes = chain.open_ltx_file(level, min, max).await?;
        // The listed file, and not one of the same name in another epoch.
        assert_eq!(faults.read_range(file, 0, 1)?, bytes);
        let epoch = Header::parse(&bytes)?.timestamp;
        assert_eq!(chain.epoch_of(file), epoch as u64);
        read.push((epoch as u8, level, min.0, max.0));
    }
    let spans = chain.spans().into_iter();
    Ok((read, spans.map(|(epoch, lo)| (epoch, lo.0)).collect()))
}

/// Why no restore of these epochs is possible.
async fn refusal(epochs: Vec<(u64, Epoch)>) -> String {
    restore(epochs).await.unwrap_err().to_string()
}

#[tokio::test]
async fn a_merged_file_is_a_shortcut_across_epochs() {
    let three = [(IMAGE, 1, 50), (1, 51, 60), (1, 61, 70), (0, 71, 75)];
    let (read, spans) = restore(vec![
        epoch(3, 0, &three),
        // The merged file replaced everything but the marker, and more followed.
        epoch(4, 3, &[(0, 76, 76), (2, 61, 90), (1, 91, 99)]),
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
    let three = [(IMAGE, 1, 50), (2, 51, 60), (1, 61, 70), (2, 71, 75)];
    let (read, _) = restore(vec![
        epoch(3, 0, &three),
        epoch(4, 3, &[(0, 76, 76), (2, 55, 90)]),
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
    let before = restore(vec![epoch(3, 2, &three), epoch(4, 3, &four)]);
    assert_eq!(before.await.unwrap().1, [(3, 1), (4, 21)]);

    let four = [four[0], four[1], (2, 11, 30)];
    let (read, spans) = restore(vec![epoch(3, 2, &three), epoch(4, 3, &four)])
        .await
        .unwrap();
    assert_eq!(read, [(3, 9, 1, 15), (4, 2, 11, 30)]);
    assert_eq!(spans, [(3, 1), (4, 21)]);
}

#[tokio::test]
async fn an_epoch_with_an_image_needs_no_other() {
    let (read, spans) = restore(vec![
        epoch(3, 0, &[(1, 1, 20)]),
        epoch(4, 3, &[(0, 21, 21), (IMAGE, 1, 40), (1, 41, 60)]),
    ])
    .await
    .unwrap();
    assert_eq!(read, [(4, 9, 1, 40), (4, 1, 41, 60)]);
    assert_eq!(spans, [(4, 1)]);

    // Its other files can begin right where the next epoch does.
    let (read, spans) = restore(vec![
        epoch(4, 0, &[(IMAGE, 1, 40), (1, 41, 60)]),
        epoch(5, 4, &[(0, 41, 41)]),
    ])
    .await
    .unwrap();
    assert_eq!(read, [(4, 9, 1, 40), (5, 0, 41, 41)]);
    assert_eq!(spans, [(4, 1), (5, 41)]);
}

#[tokio::test]
async fn a_late_file_does_not_change_what_an_epoch_continues() {
    // Epoch 4 took over after txid 20, but none of its files arrived. Epoch 3
    // did not know yet, and wrote 21. Epoch 5 found and continued that.
    let epochs = |four: &[(i32, u64, u64)]| {
        vec![
            epoch(3, 0, &[(IMAGE, 1, 10), (1, 11, 20), (0, 21, 21)]),
            epoch(4, 3, four),
            epoch(5, 3, &[(0, 22, 22), (1, 23, 30)]),
        ]
    };
    let (read, spans) = restore(epochs(&[])).await.unwrap();
    let expected = [
        (3, 9, 1, 10),
        (3, 1, 11, 20),
        (3, 0, 21, 21),
        (5, 0, 22, 22),
        (5, 1, 23, 30),
    ];
    assert_eq!(read, expected);
    assert_eq!(spans, [(3, 1), (5, 22)]);
    // Now they arrive, and some of them end where epoch 5 begins.
    let late: [&[_]; 7] = [
        &[(0, 21, 21)],
        &[(0, 21, 21), (0, 22, 22), (1, 21, 22)],
        &[(0, 22, 22), (2, 11, 21), (IMAGE, 1, 22)],
        &[(0, 21, 21), (2, 11, 21)],
        &[(0, 21, 21), (IMAGE, 1, 21)],
        &[(2, 11, 20)],
        &[(IMAGE, 1, 20)],
    ];
    for four in late {
        let after = restore(epochs(four)).await.unwrap();
        assert_eq!(after, (read.clone(), spans.clone()), "{four:?}");
    }
}

#[tokio::test]
async fn a_late_file_does_not_replace_a_marker_that_was_continued() {
    // The marker of epoch 4 arrived in time, and only then what epoch 3 wrote.
    let (read, spans) = restore(vec![
        epoch(3, 0, &[(IMAGE, 1, 10), (1, 11, 20), (0, 21, 21)]),
        epoch(4, 3, &[(0, 21, 21)]),
        epoch(5, 4, &[(0, 22, 22)]),
    ])
    .await
    .unwrap();
    let expected = [
        (3, 9, 1, 10),
        (3, 1, 11, 20),
        (4, 0, 21, 21),
        (5, 0, 22, 22),
    ];
    assert_eq!(read, expected);
    assert_eq!(spans, [(3, 1), (4, 21), (5, 22)]);
}

#[tokio::test]
async fn an_epoch_that_lost_its_marker_is_refused() {
    // To go back to epoch 3 would lose what epoch 4 wrote.
    let three = || epoch(3, 0, &[(1, 1, 10), (1, 11, 20)]);
    let lost = refusal(vec![three(), epoch(4, 3, &[(2, 11, 30)])]).await;
    assert!(lost.contains("epoch 4 has merged files, but not"), "{lost}");
    let four = epoch(4, 3, &[(2, 11, 30), (1, 22, 30)]);
    let lost = restore(vec![three(), four]).await;
    assert!(matches!(lost, Err(Error::LTXMissing)));
}

#[tokio::test]
async fn two_epochs_can_have_merged_the_same_range() {
    // Epoch 3 lost the cell during the merge that epoch 4 then did as well.
    let (read, _) = restore(vec![
        epoch(
            3,
            0,
            &[(IMAGE, 1, 10), (1, 11, 20), (1, 21, 30), (2, 11, 30)],
        ),
        epoch(4, 3, &[(0, 31, 31), (2, 11, 30), (1, 32, 40)]),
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
    let four = [(0, 21, 21), (2, 11, 30)];
    let gone = refusal(vec![epoch(4, 3, &four)]).await;
    assert!(
        gone.contains("epoch 4 continues epoch 3 after txid 20"),
        "{gone}"
    );

    // Another epoch that ends at the right place does not count, nor does the
    // right one if it ends elsewhere.
    for three in [(1, 1, 19), (1, 1, 21)] {
        let short = refusal(vec![
            epoch(2, 0, &[(1, 1, 20)]),
            epoch(3, 0, &[three]),
            epoch(4, 3, &four),
        ]);
        assert_eq!(short.await, gone);
    }

    // A marker cannot name its own epoch, or a later one.
    for continued in [4, 5] {
        let up = refusal(vec![epoch(3, 0, &[(1, 1, 20)]), epoch(4, continued, &four)]);
        let link = format!("epoch 4 continues epoch {continued} after txid 20");
        assert!(up.await.contains(&link));
    }
    assert!(matches!(
        restore(Vec::new()).await,
        Err(Error::TxNotAvailable)
    ));
}

#[tokio::test]
async fn a_marker_that_names_no_epoch_is_refused() {
    let unnamed = refusal(vec![
        epoch(3, 0, &[(1, 1, 20)]),
        epoch(4, 0, &[(0, 21, 21)]),
    ])
    .await;
    assert!(unnamed.contains("does not name the epoch"), "{unnamed}");
}

/// Numbers that only have to look uneven.
struct Uneven(u64);

impl Uneven {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) as usize % bound
    }
}

/// One that claimed the cell.
struct Owner {
    continued: u8,
    /// Its first transaction. Until that is stored, it does nothing else.
    first: u64,
    begun: bool,
    /// The epoch that wrote each transaction of the history that it serves.
    writers: Vec<u8>,
    /// Where its next merge of level 0 begins.
    unmerged: u64,
    files: Vec<(i32, u64, u64)>,
}

/// A cell and its owners, by epoch. An owner that lost it goes on for a while, and
/// what it sent can arrive at any time.
struct Cell {
    owners: Vec<Owner>,
    uploads: Vec<(usize, (i32, u64, u64))>,
    deletions: Vec<(usize, (i32, u64, u64))>,
}

impl Cell {
    /// Checks that a restore finds what the newest epoch in the bucket was built
    /// on, and all that it wrote. Returns that epoch and the oldest one it reads.
    async fn check(&self) -> (usize, usize) {
        let owners = self.owners.iter().zip(1..);
        let epochs = owners.map(|(owner, number)| epoch(number, owner.continued, &owner.files));
        let (read, spans) = restore(epochs.collect()).await.unwrap();
        let mut newest = self.owners.iter();
        let newest = newest.rposition(|owner| !owner.files.is_empty()).unwrap();
        let writers = &self.owners[newest].writers;
        assert_eq!(read.last().unwrap().3, writers.len() as u64);
        for (epoch, _, min, max) in read {
            let range = min as usize - 1..max as usize;
            let held = &self.owners[epoch as usize - 1].writers[range.clone()];
            assert_eq!(held, &writers[range]);
        }
        (newest, spans[0].0 as usize - 1)
    }

    async fn claim(&mut self, paged: bool) {
        let (newest, _) = self.check().await;
        let number = self.owners.len() as u8 + 1;
        let (continued, mut writers) = match paged {
            true => (newest as u8 + 1, self.owners[newest].writers.clone()),
            // It stores the whole database again, and counts from there.
            false => (0, Vec::new()),
        };
        writers.push(number);
        let first = writers.len() as u64;
        self.uploads.push((self.owners.len(), (0, first, first)));
        self.owners.push(Owner {
            continued,
            first,
            begun: false,
            writers,
            unmerged: first,
            files: Vec::new(),
        });
    }

    fn work(&mut self, at: usize, random: &mut Uneven) {
        let owner = &mut self.owners[at];
        let end = owner.writers.len() as u64;
        match random.below(6) {
            _ if !owner.begun => {}
            0 if owner.unmerged <= end => {
                self.uploads.push((at, (1, owner.unmerged, end)));
                owner.unmerged = end + 1;
            }
            1 => {
                let min = random.below(end as usize) as u64 + 1;
                let level = if min == 1 { IMAGE } else { 2 };
                self.uploads.push((at, (level, min, end)));
            }
            _ => {
                owner.writers.push(at as u8 + 1);
                owner.files.push((0, end + 1, end + 1));
            }
        }
    }

    fn arrive(&mut self, upload: usize) {
        let (at, file) = self.uploads.swap_remove(upload);
        let owner = &mut self.owners[at];
        owner.begun = true;
        owner.files.retain(|held| *held != file);
        owner.files.push(file);
    }

    /// The present owner decides what to delete: the files that a larger one has
    /// replaced, and the epochs that no restore reads.
    async fn clean(&mut self) {
        let present = self.owners.len() - 1;
        let owner = &self.owners[present];
        if !owner.begun {
            return;
        }
        let marker = (owner.first > 1).then_some((0, owner.first, owner.first));
        let replaced = owner.files.iter().filter(|file| {
            let least = if marker == Some(**file) {
                IMAGE
            } else {
                file.0
            };
            let mut others = owner.files.iter().filter(|other| other != file);
            others.any(|(level, min, max)| *level >= least && *min <= file.1 && file.2 <= *max)
        });
        let replaced = replaced.map(|file| (present, *file));
        self.deletions.extend(replaced);
        let (_, oldest) = self.check().await;
        for (epoch, owner) in self.owners[..oldest].iter().enumerate() {
            let files = owner.files.iter().map(|file| (epoch, *file));
            self.deletions.extend(files);
        }
    }
}

#[tokio::test]
async fn a_restore_finds_what_the_newest_epoch_was_built_on() {
    for life in 1..=200_u64 {
        let mut random = Uneven(life.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let first = Owner {
            continued: 0,
            first: 1,
            begun: true,
            writers: vec![1],
            unmerged: 1,
            files: vec![(0, 1, 1)],
        };
        let mut cell = Cell {
            owners: vec![first],
            uploads: Vec::new(),
            deletions: Vec::new(),
        };
        for _ in 0..80 {
            match random.below(10) {
                0 => cell.claim(random.below(4) > 0).await,
                1 => cell.clean().await,
                2 => {
                    for (at, file) in cell.deletions.drain(..) {
                        cell.owners[at].files.retain(|held| *held != file);
                    }
                }
                3 | 4 if !cell.uploads.is_empty() => {
                    cell.arrive(random.below(cell.uploads.len()));
                }
                _ => {
                    let recent = random.below(cell.owners.len().min(3));
                    cell.work(cell.owners.len() - 1 - recent, &mut random);
                }
            }
            cell.check().await;
        }
    }
}
