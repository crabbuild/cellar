// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::node_log::{AppendReq, SealReq, TailReq};
use cellule_ltx::DirectFileSystem;
use std::sync::Arc;

const LEADER: &str = "leader/11111111111111111111111111111111/generation";

fn state(end: u64) -> FollowerState {
    FollowerState {
        fragment_epoch: 7,
        end,
        ..Default::default()
    }
}

fn request(seq: u64, size: usize) -> AppendReq {
    AppendReq {
        leader: LEADER.into(),
        epoch: 7,
        truncate_to: 0,
        entries: vec![Entry {
            seq,
            cell: "test".into(),
            cell_epoch: 2,
            txid: seq,
            bytes: vec![seq as u8; size],
        }],
    }
}

fn test_domain(root: &Path) -> anyhow::Result<crate::asyncrt::ExecutionDomain> {
    let fs = Arc::new(cellule_ltx::host::RootedFileSystem::new(Arc::new(
        DirectFileSystem,
    )));
    fs.acquire_root(root)?;
    Ok(crate::asyncrt::ExecutionDomain::with_filesystem(
        tokio::runtime::Handle::current(),
        fs,
        None,
    ))
}

fn tail() -> TailReq {
    TailReq {
        leader: LEADER.into(),
    }
}

// Keep the original two-buffer framing as an independent fixture for
// recovery tests and a byte-for-byte reference for the journal writer.
impl Cursor {
    fn record(&self, body: &[u8]) -> (Vec<u8>, [u8; TAG]) {
        let tag = self.tag(body);
        let mut bytes = Vec::with_capacity(HEADER + body.len() + TRAILER);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&(body.len() as u32).to_le_bytes());
        bytes.extend_from_slice(body);
        bytes.extend_from_slice(&tag);
        bytes.push(COMPLETE);
        (bytes, tag)
    }

    /// A record of one entry, and the position after it.
    fn one(&self, seq: u64, size: usize) -> (Vec<u8>, Self) {
        let body = encode_committed_batch(state(seq), &request(seq, size).entries);
        let (record, tag) = self.record(&body);
        let mut next = self.clone();
        next.advance(record.len(), tag, state(seq));
        (record, next)
    }

    fn found(&self, image: &Image) -> anyhow::Result<(u64, Vec<Entry>)> {
        let mut cursor = self.clone();
        let mut entries = Vec::new();
        cursor.replay(&image.0, &mut entries)?;
        Ok((cursor.state.end, entries))
    }
}

/// A journal file in memory. It starts out blank.
#[derive(Clone)]
struct Image(Vec<u8>);

impl Image {
    fn new() -> Self {
        Self(BLANK.repeat(SIZE / BLOCK))
    }

    fn put(&mut self, offset: usize, bytes: &[u8]) {
        self.0[offset..offset + bytes.len()].copy_from_slice(bytes);
    }

    fn copies(&mut self, at: &Cursor, record: &[u8]) {
        for copy in [0, SECOND] {
            self.put(copy + at.offset, record);
        }
    }

    fn end(&mut self, at: &Cursor) {
        self.put(LIMIT + at.offset, &at.publication());
    }

    fn ready(&mut self, at: &Cursor) {
        self.put(READY, &at.ready_mark());
    }
}

#[test]
fn refill_resets_torn_bytes_without_overwriting_clean_gaps() {
    let mut image = Image::new().0;
    assert!(refill_ranges(&image).is_empty());
    image[0] = 0;
    image[2 * BLOCK - 1] = 0;
    image[LIMIT] = 0;
    image[READY] = 0;
    image[SIZE - 1] = 0;
    let ranges = refill_ranges(&image);
    assert_eq!(
        ranges,
        [
            0..2 * BLOCK,
            LIMIT..LIMIT + BLOCK,
            READY..READY + BLOCK,
            SIZE - BLOCK..SIZE
        ]
    );
    for range in ranges {
        image[range].fill(UNUSED);
    }
    assert!(unused(&image));
}

#[test]
fn fragmented_refill_keeps_the_largest_clean_gaps() {
    let mut image = Image::new().0;
    // A later, larger gap must displace an earlier gap, even if the
    // first two dirty blocks belong to different records.
    let slots = [0, 7, 9, 18, 24, 27, 39, 44, 48, 64];
    for slot in slots {
        image[LIMIT + slot * BLOCK] = 0;
    }
    let ranges = refill_ranges(&image);
    assert_eq!(ranges.len(), 8);
    assert_eq!(
        ranges.iter().map(Range::len).sum::<usize>(),
        (slots.len() + 3) * BLOCK
    );
    for range in ranges {
        image[range].fill(UNUSED);
    }
    assert!(unused(&image));
}

fn append_offset(store: &FollowerStore) -> usize {
    store.journals.lock().unwrap()[LEADER].cursor.offset
}

#[test]
fn marker_match_requires_the_exact_journal_checkpoint() -> anyhow::Result<()> {
    let mut cursor = Cursor::first(LEADER, "node", state(1))?;
    let encode = |node: &str, end: u64, start: Option<JournalStart>| {
        follower_state::encode_checkpoint(LEADER, node, state(end), start)
    };
    let start = cursor.start;
    let marker = encode("node", 1, Some(start))?;
    cursor.advance(BLOCK, [1; TAG], state(2));
    assert!(cursor.matches_marker(&marker, LEADER, "node")?);
    let mut spaced = marker.clone();
    spaced.push(b' ');
    assert!(cursor.matches_marker(&spaced, LEADER, "node")?);
    let other_file = JournalStart { file: 1, ..start };
    let mut other_chain = start;
    other_chain.chain[0] ^= 1;
    for (end, start) in [
        (2, Some(start)),
        (1, None),
        (1, Some(other_file)),
        (1, Some(other_chain)),
    ] {
        let changed = encode("node", end, start)?;
        assert!(!cursor.matches_marker(&changed, LEADER, "node")?);
    }
    let other = encode("other", 1, Some(start))?;
    assert!(cursor.matches_marker(&other, LEADER, "node").is_err());
    let mut corrupt = marker;
    // Still valid JSON of the same length, with a damaged checksum.
    let last_digit = corrupt.len() - 3;
    corrupt[last_digit] = if corrupt[last_digit] == b'0' {
        b'1'
    } else {
        b'0'
    };
    assert!(cursor.matches_marker(&corrupt, LEADER, "node").is_err());
    Ok(())
}

#[test]
fn direct_encoding_matches_standalone_batches_across_blocks() -> anyhow::Result<()> {
    let mut cursor = Cursor::first(LEADER, "node", state(1))?;
    for (start, sizes) in [
        (2, &[0][..]),
        (3, &[1, BLOCK, BLOCK + 1][..]),
        (6, &[64 * 1024][..]),
    ] {
        let entries: Vec<_> = sizes
            .iter()
            .enumerate()
            .flat_map(|(i, &size)| request(start + i as u64, size).entries)
            .collect();
        let end = entries.last().unwrap().seq;
        let body = encode_committed_batch(state(end), &entries);
        let cost = record_cost(&entries).unwrap();
        let (record, tag) = cursor.encode_record(state(end), &entries, cost);
        assert_eq!(record.len(), cost);
        let expected = cursor.record(&body);
        assert_eq!(record, expected.0);
        assert_eq!(tag, expected.1);
        assert_eq!(
            cursor.verified(&record),
            Some((body.as_slice(), cursor.tag(&body)))
        );
        cursor.advance(cost, tag, state(end));
    }
    Ok(())
}

#[test]
fn an_interrupted_append_preserves_the_previous_commit() -> anyhow::Result<()> {
    let begin = Cursor::first(LEADER, "node", state(1))?;
    let (first, next) = begin.one(2, 16);
    let (second, _) = next.one(3, 16);
    let mut image = Image::new();
    image.copies(&begin, &first);
    image.end(&begin);
    // The end in the next append is the one before it, whole or torn.
    for end in [0, 1, END_RECORD, PUBLICATION] {
        for n in [
            0,
            1,
            4,
            6,
            8,
            second.len() / 2,
            second.len() - 1,
            second.len(),
        ] {
            let mut torn = image.clone();
            torn.put(LIMIT + next.offset, &next.publication()[..end]);
            torn.copies(&next, &second[..n]);
            let (saved, entries) = begin.found(&torn)?;
            assert_eq!(saved, if n == second.len() { 3 } else { 2 });
            assert_eq!(entries[0].bytes, vec![2; 16]);
        }
    }
    image.copies(&next, &second);
    image.end(&next);
    image.0[HEADER + 2] ^= 1;
    assert_eq!(begin.found(&image)?.0, 3);
    image.0[SECOND + HEADER + 2] ^= 1;
    assert!(begin.found(&image).is_err());
    image.copies(&begin, &[UNUSED; BLOCK]);
    assert!(begin.found(&image).is_err());
    Ok(())
}

#[test]
fn wrong_session_conflict_and_damage_are_rejected() -> anyhow::Result<()> {
    let cursor = Cursor::first(LEADER, "node", state(1))?;
    assert_eq!(cursor.found(&Image::new())?.0, 1);
    assert!(cursor.found(&Image(vec![0; SIZE])).is_err());
    assert!(cursor.found(&Image(vec![UNUSED; SIZE - 1])).is_err());
    let (record, _) = cursor.one(2, 16);
    let mut image = Image::new();
    image.end(&cursor);
    image.put(0, &record);
    assert_eq!(cursor.found(&image)?.0, 2);
    let another = Cursor::first(LEADER, "another", state(1))?;
    assert!(another.found(&image).is_err());
    let mut conflict = image.clone();
    conflict.put(SECOND, &cursor.one(2, 32).0);
    assert!(cursor.found(&conflict).is_err());
    // A crash only leaves blanks. Two different bytes are never its work, even
    // if each copy alone looks like an interrupted append.
    image.put(SECOND, &record);
    image.0[HEADER + 2] ^= 1;
    image.0[SECOND + HEADER + 9] ^= 1;
    assert!(cursor.found(&image).is_err());
    image.0[SECOND + HEADER + 2] = UNUSED;
    image.0[HEADER + 9] = UNUSED;
    assert_eq!(cursor.found(&image)?.0, 1);
    Ok(())
}

#[test]
fn a_full_file_continues_only_with_the_same_chain() -> anyhow::Result<()> {
    let begin = Cursor::first(LEADER, "node", state(1))?;
    let mut full = Image::new();
    let mut cursor = begin.clone();
    // The last block of each region ends up in use.
    for seq in 2..=9 {
        let blocks = LIMIT / BLOCK / 8;
        let (record, next) = cursor.one(seq, blocks * BLOCK - 200);
        full.copies(&cursor, &record);
        full.end(&cursor);
        cursor = next;
    }
    assert_eq!(cursor.offset, LIMIT);
    assert_eq!(begin.found(&full)?.0, 9);
    full.end(&cursor);
    assert_eq!(begin.found(&full)?.0, 9);
    let turn = cursor.next(LEADER, "node")?;
    assert_eq!(turn.found(&Image::new())?.0, 9);
    let (record, _) = turn.one(10, 8);
    for copy in [0, SECOND] {
        let mut other = Image::new();
        other.end(&turn);
        other.put(copy, &record);
        assert_eq!(turn.found(&other)?.0, 10);
        // A chain that lacks the last row does not lead there. Without a mark,
        // the new row is the proof that recovery missed something.
        let short = Cursor::first(LEADER, "node", state(9))?;
        assert!(short.found(&other).is_err());
        assert!(check_spent(&other.0, state(9)).is_err());
        check_spent(&other.0, state(10))?;
    }
    Ok(())
}

#[test]
fn only_a_complete_mark_makes_the_other_file_ready() -> anyhow::Result<()> {
    let begin = Cursor::first(LEADER, "node", state(1))?;
    let ready = |image: &Image| begin.clone().replay(&image.0, &mut Vec::new());
    let (record, next) = begin.one(2, 16);
    let mut image = Image::new();
    image.copies(&begin, &record);
    image.end(&begin);
    assert!(!ready(&image)?);
    // An interrupted sync can keep any part of the mark.
    for n in [1, TAG / 2, TAG - 1] {
        let mut torn = image.clone();
        torn.put(READY, &begin.ready_mark()[..n]);
        assert!(!ready(&torn)?);
    }
    image.ready(&begin);
    assert!(ready(&image)?);
    // The mark belongs to the start of the file, and never to another one.
    let other = next.next(LEADER, "node")?;
    for (offset, bytes) in [
        (READY, &other.ready_mark()[..]),
        (READY + 1, &[0]),
        (READY + TAG, &[0]),
        (SECOND - 1, &[0]),
    ] {
        let mut wrong = image.clone();
        wrong.put(offset, bytes);
        assert!(ready(&wrong).is_err());
    }
    Ok(())
}

/// Between the first reply from the second file and the state.json that names
/// it, only the mark in the first file shows that the second one matters.
#[tokio::test]
async fn the_loss_of_the_second_file_shows_before_state_json_names_it() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            fill_both_files(&store).await?;
            let path = store.dir(LEADER).join(NAMES[1]);
            drop(store);
            let image = DirectFileSystem.read(&path)?;
            let zeroed = vec![0; SIZE];
            let mut swapped = image.clone();
            // Another sector of each copy: more than the last append can lose.
            swapped[0] ^= 1;
            swapped[SECOND] ^= 1;
            for damaged in [&zeroed[..], &image[..LIMIT], &[], &swapped] {
                DirectFileSystem.write(&path, damaged)?;
                assert!(fresh().tail(&tail()).await.is_err());
            }
            DirectFileSystem.remove_file(&path)?;
            assert!(fresh().tail(&tail()).await.is_err());
            DirectFileSystem.write(&path, &image)?;
            let saved = fresh().tail(&tail()).await?;
            assert!(saved.range.complete);
            assert_eq!((saved.range.end, saved.entries.len()), (11, 11));
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn rollover_preserves_live_rows_and_seal_across_restart() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            for n in 1..=10 {
                let mut req = request(n, 180_000);
                req.truncate_to = n.saturating_sub(5);
                assert!(store.append(req).await.ok);
            }
            let dir = store.dir(LEADER);
            assert_eq!(store.journals.lock().unwrap()[LEADER].cursor.start.file, 1);
            assert_eq!(store.latency.sync.snapshot()["count"], 9);
            assert_eq!(store.latency.journal.snapshot()["count"], 9);
            assert_eq!(store.latency.setup.snapshot()["count"], 1);
            assert_eq!(store.latency.rollover.snapshot()["count"], 1);
            let anchor = DirectFileSystem.read(&dir.join("state.json"))?;
            assert!(store.append(request(11, 8)).await.ok);
            assert_eq!(DirectFileSystem.read(&dir.join("state.json"))?, anchor);
            drop(store);
            let cold = fresh();
            let saved = cold.tail(&tail()).await?;
            assert!(saved.range.complete);
            assert_eq!((saved.range.base, saved.range.end), (5, 11));
            assert_eq!(saved.entries.len(), 6);
            for e in saved.entries {
                assert_eq!(
                    e.bytes,
                    vec![e.seq as u8; if e.seq == 11 { 8 } else { 180_000 }]
                );
            }
            assert!(cold.append(request(12, 8)).await.ok);
            let sealed = cold
                .seal(&SealReq {
                    leader: LEADER.into(),
                    epoch: 7,
                })
                .await?;
            assert_eq!(sealed.end, 12);
            assert!(!fresh().append(request(13, 8)).await.ok);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

/// Fill both files. The next append of this size needs the first one again.
async fn fill_both_files(store: &FollowerStore) -> anyhow::Result<()> {
    store.persist(LEADER, state(0))?;
    for seq in 1..=11 {
        assert!(store.append(request(seq, 180_000)).await.ok);
    }
    let journals = store.journals.lock().unwrap();
    let journal = &journals[LEADER];
    assert_eq!(journal.cursor.start.file, 1);
    assert!(journal.retired.is_some() && !journal.spare);
    assert!(!journal.fits(record_cost(&request(12, 180_000).entries).unwrap()));
    Ok(())
}

#[tokio::test]
async fn a_file_is_reused_only_after_its_rows_are_durable_elsewhere() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            fill_both_files(&store).await?;
            let dir = store.dir(LEADER);
            let mut pinned = store.open_journal(LEADER, 0)?;
            let before = NAMES.map(|name| DirectFileSystem.read(&dir.join(name)).unwrap());
            // Fail publication of the marker that names the second file.
            // Nothing may be blanked yet.
            let obstacle = dir.join("state.json.tmp");
            DirectFileSystem.create_dir_all(&obstacle)?;
            assert!(store.append(request(12, 180_000)).await.epoch.is_none());
            for (name, image) in NAMES.into_iter().zip(before) {
                assert_eq!(DirectFileSystem.read(&dir.join(name))?, image);
            }
            // Room for this one was there all along, and still is.
            assert!(store.append(request(12, 8)).await.ok);
            DirectFileSystem.remove_dir_all(&obstacle)?;
            assert!(store.append(request(13, 180_000)).await.ok);
            // Descriptors opened before that must see the file's second turn,
            // including a blank suffix in both copies and in the ends.
            let cursor = store.journals.lock().unwrap()[LEADER].cursor.clone();
            assert_eq!((cursor.start.file, cursor.checkpoint.end), (0, 12));
            let image = pinned.read_exact_at(0, SIZE)?;
            let begin = Cursor::new(LEADER, "node", cursor.checkpoint, cursor.start)?;
            for copy in [0, SECOND] {
                assert!(begin.verified(&image[copy..]).is_some());
                assert!(unused(&image[copy + cursor.offset..copy + LIMIT]));
            }
            assert_eq!(&image[LIMIT..LIMIT + PUBLICATION], &begin.publication());
            // This includes the mark from the first turn of the file.
            assert!(unused(&image[LIMIT + PUBLICATION..SECOND]));
            drop(store);
            let saved = fresh().tail(&tail()).await?;
            assert!(saved.range.complete);
            assert_eq!(saved.range.end, 13);
            assert_eq!(saved.entries.len(), 13);
            for entry in saved.entries {
                let size = if entry.seq == 12 { 8 } else { 180_000 };
                assert_eq!(entry.bytes, vec![entry.seq as u8; size]);
            }
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn rollover_refuses_a_substituted_marker_before_refilling() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let store = FollowerStore::new(root.path(), None, "node");
            fill_both_files(&store).await?;
            let dir = store.dir(LEADER);
            let path = dir.join("state.json");
            let marker = DirectFileSystem.read(&path)?;
            let images = NAMES.map(|name| DirectFileSystem.read(&dir.join(name)).unwrap());
            let start = Cursor::first(LEADER, "node", state(2))?.start;
            for (end, journal) in [(2, Some(start)), (6, None)] {
                let other = follower_state::encode_checkpoint(LEADER, "node", state(end), journal)?;
                DirectFileSystem.write(&path, &other)?;
                assert!(store.append(request(12, 180_000)).await.epoch.is_none());
                assert_eq!(DirectFileSystem.read(&path)?, other);
                for (name, image) in NAMES.into_iter().zip(&images) {
                    assert_eq!(&DirectFileSystem.read(&dir.join(name))?, image);
                }
            }
            DirectFileSystem.write(&path, &marker)?;
            assert!(store.append(request(12, 180_000)).await.ok);
            drop(store);
            let cold = FollowerStore::new(root.path(), None, "node");
            assert_eq!(cold.tail(&tail()).await?.range.end, 12);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn retry_republishes_the_exact_inactive_checkpoint_before_reuse() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let store = FollowerStore::new(root.path(), None, "node");
            store.persist(LEADER, state(0))?;
            for seq in 1..=3 {
                assert!(store.append(request(seq, 64)).await.ok);
            }
            let dir = store.dir(LEADER);
            let obstacle = dir.join("state.json.tmp");
            DirectFileSystem.create_dir_all(&obstacle)?;
            assert!(store.checkpoint_journal(LEADER).is_err());
            DirectFileSystem.remove_dir_all(&obstacle)?;
            // Simulate the visible marker after a rename with an uncertain
            // directory sync. A marker alone cannot substitute for the rows.
            let marker = follower_state::encode_checkpoint(LEADER, "node", state(3), None)?;
            DirectFileSystem.write(&dir.join("state.json"), &marker)?;
            assert!(store.append(request(4, 64)).await.ok);
            let checkpoint = store.journals.lock().unwrap()[LEADER].cursor.checkpoint;
            assert_eq!(checkpoint.end, 3);
            drop(store);
            let cold = FollowerStore::new(root.path(), None, "node");
            let saved = cold.tail(&tail()).await?;
            assert!(saved.range.complete);
            assert_eq!(saved.entries.len(), 4);
            assert_eq!(saved.range.end, 4);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn interrupted_refill_recovers_from_the_inactive_checkpoint() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            for seq in 1..=3 {
                assert!(store.append(request(seq, 64)).await.ok);
            }
            let dir = store.dir(LEADER);
            let (saved, _) = store.checkpoint_active(LEADER, None)?.unwrap();
            assert!(saved == state(3));
            assert!(!store.journals.lock().unwrap().contains_key(LEADER));
            drop(store);
            // One copy is blank again. The other one is torn, and so is the first
            // end, but the second old end remains intact.
            let mut file = DirectFileSystem.open_read_write(&dir.join(NAMES[0]))?;
            file.write_all_at_window(0, &vec![UNUSED; LIMIT])?;
            file.write_all_at(LIMIT as u64, &[UNUSED; PUBLICATION / 2])?;
            file.write_all_at(SECOND as u64, &[UNUSED; HEADER / 2])?;
            file.sync_all()?;
            let cold = fresh();
            let saved = cold.tail(&tail()).await?;
            assert!(saved.range.complete);
            assert_eq!(saved.range.end, 3);
            assert_eq!(saved.entries.len(), 3);
            for entry in saved.entries {
                assert_eq!(entry.bytes, vec![entry.seq as u8; 64]);
            }
            assert!(cold.append(request(4, 64)).await.ok);
            assert_eq!(fresh().tail(&tail()).await?.range.end, 4);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn seal_folds_the_journal_and_fences_restarts_with_retired_files() -> anyhow::Result<()> {
    for both in [false, true] {
        let root = tempfile::tempdir()?;
        let domain = test_domain(root.path())?;
        let result = domain
            .run(async {
                let fresh = || FollowerStore::new(root.path(), None, "node");
                let store = fresh();
                if both {
                    fill_both_files(&store).await?;
                } else {
                    store.persist(LEADER, state(0))?;
                    for seq in 1..=3 {
                        assert!(store.append(request(seq, 8)).await.ok);
                    }
                }
                let end = store.load(LEADER)?.end;
                let dir = store.dir(LEADER);
                let images = NAMES.map(|name| DirectFileSystem.read(&dir.join(name)).ok());
                assert_eq!(images.iter().flatten().count(), if both { 2 } else { 1 });
                let seal = SealReq {
                    leader: LEADER.into(),
                    epoch: 7,
                };
                let response = store.seal(&seal).await?;
                assert_eq!((response.fragment_epoch, response.end), (7, end));
                let first = if both { 7 } else { 2 };
                let batch = DirectFileSystem.read(&dir.join(format!("{first}-{end}.batch")))?;
                let batch = decode_committed_batch(&batch)?;
                assert_eq!(batch.state.sealed_to, 7);
                let marker = dir.join("state.json");
                let saved = follower_state::load(&DirectFileSystem, &marker, LEADER, "node")?;
                assert!(saved == Some((batch.state, None)));
                assert!(!store.append(request(end + 1, 8)).await.ok);
                drop(store);

                // Crash after the checkpoint directory sync, before unlinking the files.
                for (name, image) in NAMES.into_iter().zip(images) {
                    if let Some(image) = image {
                        DirectFileSystem.write(&dir.join(name), &image)?;
                    }
                }
                let cold = fresh();
                assert!(!cold.append(request(end + 1, 8)).await.ok);
                let recovered = cold.tail(&tail()).await?;
                assert!(recovered.range.complete);
                assert_eq!(recovered.entries.len() as u64, end);
                let size = if both { 180_000 } else { 8 };
                for entry in recovered.entries {
                    assert_eq!(entry.bytes, vec![entry.seq as u8; size]);
                }
                assert_eq!(cold.seal(&seal).await?.end, end);
                anyhow::Ok(())
            })
            .await?;
        domain.shutdown().await;
        result?;
    }
    Ok(())
}

#[tokio::test]
async fn failed_seal_keeps_the_journal_recoverable_before_retry() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            for seq in 1..=2 {
                assert!(store.append(request(seq, 8)).await.ok);
            }
            let dir = store.dir(LEADER);
            let marker = dir.join("state.json");
            let active = DirectFileSystem.read(&marker)?;
            let seal = SealReq {
                leader: LEADER.into(),
                epoch: 7,
            };
            let obstacle = dir.join("state.json.tmp");
            DirectFileSystem.create_dir_all(&obstacle)?;
            assert!(store.seal(&seal).await.is_err());
            assert_eq!(DirectFileSystem.read(&marker)?, active);
            assert_eq!(store.load(LEADER)?.sealed_to, 0);
            assert!(DirectFileSystem.metadata(&dir.join(NAMES[0]))?.is_file);
            drop(store);
            DirectFileSystem.remove_dir_all(&obstacle)?;
            let cold = fresh();
            assert_eq!(cold.seal(&seal).await?.end, 2);
            let recovered = fresh().tail(&tail()).await?;
            assert!(recovered.range.complete);
            assert_eq!(recovered.entries[1].bytes, vec![2; 8]);
            assert!(!fresh().append(request(3, 8)).await.ok);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn seal_rejects_substituted_authority_even_on_a_second_attempt() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let store = FollowerStore::new(root.path(), None, "node");
            store.persist(LEADER, state(0))?;
            for seq in 1..=3 {
                assert!(store.append(request(seq, 8)).await.ok);
            }
            let dir = store.dir(LEADER);
            let path = dir.join("state.json");
            let active = DirectFileSystem.read(&path)?;
            let seal = SealReq {
                leader: LEADER.into(),
                epoch: 7,
            };
            // A failed verification never reached publication. Even an
            // otherwise matching inactive checkpoint cannot explain it.
            let start = store.journals.lock().unwrap()[LEADER].cursor.start;
            for (saved, journal) in [(state(2), Some(start)), (state(3), None)] {
                let other = follower_state::encode_checkpoint(LEADER, "node", saved, journal)?;
                DirectFileSystem.write(&path, &other)?;
                assert!(store.seal(&seal).await.is_err());
                assert_eq!(DirectFileSystem.read(&path)?, other);
            }
            DirectFileSystem.write(&path, &active)?;
            assert_eq!(store.seal(&seal).await?.end, 3);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn uncertain_checkpoint_retries_preserve_the_exact_seal_and_grouped_rows(
) -> anyhow::Result<()> {
    for sealing in [false, true] {
        let root = tempfile::tempdir()?;
        let domain = test_domain(root.path())?;
        let result = domain
            .run(async {
                let fresh = || FollowerStore::new(root.path(), None, "node");
                let store = fresh();
                store.persist(LEADER, state(0))?;
                assert!(store.append(request(1, 8)).await.ok);
                let mut group = request(2, 8);
                group.entries.extend(request(3, 8).entries);
                assert!(store.append(group).await.ok);
                let dir = store.dir(LEADER);
                let obstacle = dir.join("state.json.tmp");
                let seal = SealReq {
                    leader: LEADER.into(),
                    epoch: 7,
                };
                DirectFileSystem.create_dir_all(&obstacle)?;
                if sealing {
                    assert!(store.seal(&seal).await.is_err());
                } else {
                    assert!(store.checkpoint_journal(LEADER).is_err());
                }
                DirectFileSystem.remove_dir_all(&obstacle)?;
                // Model a rename visible after a failed directory sync. The
                // marker alone must never suffice to certify the grouped rows.
                let marker = dir.join("state.json");
                let mut saved = state(3);
                if sealing {
                    saved.sealed_to = 7;
                }
                let bytes = follower_state::encode_checkpoint(LEADER, "node", saved, None)?;
                DirectFileSystem.write(&marker, &bytes)?;
                if sealing {
                    let mut probe = request(4, 8);
                    probe.entries.clear();
                    assert!(store.append(probe).await.epoch.is_none());
                    assert!(store.append(request(4, 8)).await.epoch.is_none());
                    assert_eq!(DirectFileSystem.read(&marker)?, bytes);
                }
                let response = store.seal(&seal).await?;
                assert_eq!((response.fragment_epoch, response.end), (7, 3));
                drop(store);
                let cold = fresh();
                assert_eq!(cold.load(LEADER)?.sealed_to, 7);
                assert!(!cold.append(request(4, 8)).await.ok);
                let recovered = cold.tail(&tail()).await?;
                assert!(recovered.range.complete);
                assert_eq!(recovered.entries.len(), 3);
                for entry in recovered.entries {
                    assert_eq!(entry.bytes, vec![entry.seq as u8; 8]);
                }
                anyhow::Ok(())
            })
            .await?;
        domain.shutdown().await;
        result?;
    }
    Ok(())
}

#[tokio::test]
async fn missing_file_cannot_credit_a_probe_or_a_shorter_cold_tail() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            for n in 1..=3 {
                assert!(store.append(request(n, 16)).await.ok);
            }
            let path = store.dir(LEADER).join(NAMES[0]);
            let bytes = DirectFileSystem.read(&path)?;
            DirectFileSystem.remove_file(&path)?;
            assert!(store.tail(&tail()).await.is_err());
            let mut probe = request(4, 8);
            probe.entries.clear();
            assert!(store.append(probe).await.epoch.is_none());
            assert!(fresh().tail(&tail()).await.is_err());
            DirectFileSystem.write(&path, &bytes)?;
            assert_eq!(store.tail(&tail()).await?.range.end, 3);
            assert!(store.append(request(4, LIMIT / 3)).await.ok);
            assert_eq!(fresh().tail(&tail()).await?.entries.len(), 4);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn failed_checkpoint_does_not_discard_the_file_or_allow_a_stale_anchor() -> anyhow::Result<()>
{
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            let dir = store.dir(LEADER);
            let path = dir.join("state.json");
            assert!(store.append(request(1, 8)).await.ok);
            let old = DirectFileSystem.read(&path)?;
            assert!(store.append(request(2, 8)).await.ok);
            let active = DirectFileSystem.read(&path)?;
            let obstacle = dir.join("state.json.tmp");
            DirectFileSystem.create_dir_all(&obstacle)?;
            assert!(store.tail(&tail()).await.is_err());
            assert!(store.append(request(3, 8)).await.epoch.is_none());
            assert_eq!(DirectFileSystem.read(&path)?, active);
            let journal = DirectFileSystem.metadata(&dir.join(NAMES[0]))?;
            assert_eq!(journal.len, SIZE as u64);
            drop(store);
            DirectFileSystem.remove_dir_all(&obstacle)?;
            DirectFileSystem.write(&path, &old)?;
            assert!(fresh().tail(&tail()).await.is_err());
            DirectFileSystem.write(&path, &active)?;
            let recovered = fresh().tail(&tail()).await?;
            assert!(recovered.range.complete);
            assert_eq!(recovered.range.end, 2);
            assert_eq!(recovered.entries[1].bytes, vec![2; 8]);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn cold_recovery_distinguishes_a_torn_append_from_damage() -> anyhow::Result<()> {
    #[derive(Clone, Copy, Debug)]
    enum Fault {
        TornAppend,
        TornEnd,
        LostPage,
        LostMarker,
        LostMarkers,
        LostRecord,
        LostUnpublishedRecord,
        WrongEnd,
        Gap,
    }
    use Fault::*;
    for fault in [
        TornAppend,
        TornEnd,
        LostPage,
        LostMarker,
        LostMarkers,
        LostRecord,
        LostUnpublishedRecord,
        WrongEnd,
        Gap,
    ] {
        let root = tempfile::tempdir()?;
        let domain = test_domain(root.path())?;
        let result = domain
            .run(async {
                let fresh = || FollowerStore::new(root.path(), None, "node");
                let store = fresh();
                store.persist(LEADER, state(0))?;
                for n in 1..=2 {
                    assert!(store.append(request(n, 8)).await.ok);
                }
                assert!(store.append(request(3, 4 * BLOCK)).await.ok);
                if !matches!(fault, TornAppend | LostUnpublishedRecord) {
                    store.publish_end(LEADER)?;
                }
                let end = (LIMIT + append_offset(&store)) as u64;
                let path = store.dir(LEADER).join(NAMES[0]);
                drop(store);
                let image = DirectFileSystem.read(&path)?;
                let mark = image[..LIMIT].iter().rposition(|&b| b != UNUSED).unwrap();
                assert_eq!(image[mark], COMPLETE);
                let mut file = DirectFileSystem.open_read_write(&path)?;
                let mut lose = |offset: usize, bytes: &[u8]| -> anyhow::Result<()> {
                    for copy in [0, SECOND] {
                        file.write_all_at((copy + offset) as u64, bytes)?;
                    }
                    Ok(())
                };
                match fault {
                    // The last sector of both copies landed before the middle one.
                    TornAppend => lose(2 * BLOCK, &[UNUSED; BLOCK])?,
                    LostMarkers => lose(mark, &[0])?,
                    LostRecord | LostUnpublishedRecord => lose(BLOCK, &[UNUSED; 5 * BLOCK])?,
                    Gap => lose(0, &[UNUSED; BLOCK])?,
                    TornEnd => {
                        file.write_all_at(end + 3, &[UNUSED; 19])?;
                        file.write_all_at((SECOND + 2 * BLOCK) as u64, &[UNUSED; BLOCK])?;
                    }
                    LostPage => file.write_all_at((2 * BLOCK) as u64, &[0; BLOCK])?,
                    LostMarker => file.write_all_at(mark as u64, &[0])?,
                    WrongEnd => file.write_all_at(end, &2u64.to_le_bytes())?,
                }
                file.sync_all()?;
                let cold = fresh();
                let observed = cold.tail(&tail()).await;
                match fault {
                    LostMarkers | LostRecord | WrongEnd | Gap => {
                        assert!(observed.is_err(), "{fault:?}");
                        assert!(fresh().tail(&tail()).await.is_err(), "{fault:?}");
                    }
                    _ => {
                        let saved = observed?;
                        // Until an end follows it, the loss of the whole last
                        // record looks like an append that never happened.
                        let end = match fault {
                            TornAppend | LostUnpublishedRecord => 2,
                            _ => 3,
                        };
                        assert!(saved.range.complete);
                        assert_eq!(saved.range.end, end);
                        assert_eq!(saved.entries.len() as u64, end);
                        for entry in saved.entries {
                            let size = if entry.seq == 3 { 4 * BLOCK } else { 8 };
                            assert_eq!(entry.bytes, vec![entry.seq as u8; size]);
                        }
                        assert!(cold.append(request(end + 1, 32)).await.ok);
                        assert_eq!(fresh().tail(&tail()).await?.range.end, end + 1);
                    }
                }
                anyhow::Ok(())
            })
            .await?;
        domain.shutdown().await;
        result?;
    }
    Ok(())
}

#[tokio::test]
async fn a_running_follower_notices_every_lost_append() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let store = FollowerStore::new(root.path(), None, "node");
            store.persist(LEADER, state(0))?;
            for seq in 1..=3 {
                assert!(store.append(request(seq, 8)).await.ok);
            }
            let path = store.dir(LEADER).join(NAMES[0]);
            let mut file = DirectFileSystem.open_read_write(&path)?;
            for copy in [0, SECOND] {
                file.write_all_at((copy + BLOCK) as u64, &[UNUSED; BLOCK])?;
            }
            assert!(store.tail(&tail()).await.is_err());
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[test]
fn a_published_end_survives_missing_headers_and_detects_stale_authority() -> anyhow::Result<()> {
    let begin = Cursor::first(LEADER, "node", state(1))?;
    let (record, next) = begin.one(2, 3 * BLOCK);
    let mut image = Image::new();
    image.end(&next);
    assert!(begin.found(&image).is_err());
    assert!(check_spent(&image.0, state(1)).is_err());
    check_spent(&image.0, state(2))?;
    // A part of the next end is enough to forbid a rollback. With one copy of
    // the record, it is only the last thing that a crash interrupted.
    for length in [1, END_RECORD, PUBLICATION] {
        let mut image = Image::new();
        image.put(LIMIT + next.offset, &next.publication()[..length]);
        assert!(begin.found(&image).is_err());
        image.end(&begin);
        image.put(SECOND, &record);
        assert_eq!(begin.found(&image)?.0, 2);
    }
    // Before that end, every set of sectors can only preserve the checkpoint or
    // the full, verified next row.
    for mask in 0..16 {
        let mut image = Image::new();
        for (i, chunk) in record.chunks(BLOCK).enumerate() {
            if mask & (1 << i) != 0 {
                image.put(i * BLOCK, chunk);
                image.put(SECOND + i * BLOCK, chunk);
            }
        }
        assert_eq!(begin.found(&image)?.0, if mask == 15 { 2 } else { 1 });
    }
    Ok(())
}

#[tokio::test]
async fn active_cursor_rechecks_the_original_marker_before_writing() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let store = FollowerStore::new(root.path(), None, "node");
            store.persist(LEADER, state(0))?;
            for seq in 1..=3 {
                assert!(store.append(request(seq, 8)).await.ok);
            }
            let dir = store.dir(LEADER);
            let marker = dir.join("state.json");
            let saved = DirectFileSystem.read(&marker)?;
            let before = DirectFileSystem.read(&dir.join(NAMES[0]))?;
            // A valid marker for a different checkpoint cannot authorize this chain.
            let start = store.journals.lock().unwrap()[LEADER].cursor.start;
            let other = follower_state::encode_checkpoint(LEADER, "node", state(2), Some(start))?;
            DirectFileSystem.write(&marker, &other)?;
            assert!(store.publish_end(LEADER).is_err());
            assert!(store.append(request(4, 8)).await.epoch.is_none());
            assert_eq!(DirectFileSystem.read(&dir.join(NAMES[0]))?, before);
            DirectFileSystem.write(&marker, &saved)?;
            drop(store);
            let cold = FollowerStore::new(root.path(), None, "node");
            assert_eq!(cold.tail(&tail()).await?.range.end, 3);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn contiguous_entries_share_one_sync_and_survive_cold_recovery() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            assert!(store.append(request(1, 8)).await.ok);
            let mut batch = request(2, 8);
            for seq in 3..=5 {
                batch.entries.extend(request(seq, 8).entries);
            }
            let reply = store.append(batch).await;
            assert!(reply.ok);
            assert_eq!(reply.end, 5);
            assert_eq!(reply.epoch, Some(7));
            assert_eq!(store.latency.sync.snapshot()["count"], 1);
            let metrics = super::super::latency::Sender::default();
            assert!(metrics.follower.set(store.latency.clone()).is_ok());
            let snapshot = metrics.snapshot();
            assert_eq!(snapshot["follower"]["committed_entries"], 4);
            assert_eq!(snapshot["follower"]["singleton_commits"], 0);
            drop(store);
            let saved = fresh().tail(&tail()).await?;
            assert!(saved.range.complete);
            assert_eq!(saved.range.end, 5);
            assert_eq!(saved.entries.len(), 5);
            for (i, entry) in saved.entries.iter().enumerate() {
                assert_eq!(entry.seq, i as u64 + 1);
                assert_eq!(entry.bytes, vec![i as u8 + 1; 8]);
            }
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn only_an_unchanged_warm_probe_can_reuse_the_fold_barrier() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            for seq in 1..=2 {
                assert!(store.append(request(seq, 8)).await.ok);
            }
            assert!(store
                .journal_commit(LEADER, state(2), state(2), &[], true)?
                .is_some());
            assert!(store
                .journal_commit(LEADER, state(2), state(2), &[], true)?
                .is_none());
            assert_eq!(fresh().tail(&tail()).await?.range.end, 2);
            assert!(store.append(request(3, 8)).await.ok);
            let mut changed = state(3);
            changed.base = 1;
            assert!(store
                .journal_commit(LEADER, state(3), changed, &[], true)?
                .is_none());
            let mut probe = request(4, 8);
            probe.entries.clear();
            probe.truncate_to = 1;
            assert!(store.append(probe).await.ok);
            drop(store);
            let saved = fresh().tail(&tail()).await?;
            assert_eq!(saved.range.end, 3);
            assert_eq!(saved.range.base, 1);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}
