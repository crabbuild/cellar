// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

const EPOCH: u64 = 7;

fn file(epoch: u64, level: i32, min_txid: u64, max_txid: u64, size: u64) -> HistoryFile {
    HistoryFile {
        epoch,
        level,
        min_txid,
        max_txid,
        size,
    }
}

fn own(level: i32, min_txid: u64, max_txid: u64) -> HistoryFile {
    file(EPOCH, level, min_txid, max_txid, 1)
}

/// A generator that needs no crate. The numbers only have to look uneven.
struct Uneven(u64);

impl Uneven {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) % bound
    }
}

/// A database of 2,048 pages. A file is as large as the pages that it holds.
type Pages = [u64; 32];

const DATABASE: u64 = 32 * 64;

fn size(pages: &Pages) -> u64 {
    pages.iter().map(|word| u64::from(word.count_ones())).sum()
}

/// What the bucket holds: each file with its pages.
#[derive(Default)]
struct Bucket(Vec<(HistoryFile, Pages)>);

impl Bucket {
    fn put(&mut self, mut file: HistoryFile, pages: Pages) -> HistoryFile {
        file.size = size(&pages);
        self.0.push((file, pages));
        file
    }

    fn pages(&self, file: &HistoryFile) -> Pages {
        let found = self.0.iter().find(|(held, _)| held.name() == file.name());
        found.expect("the owner deleted a file that it reads").1
    }

    fn merge(&mut self, merge: &Merge) -> HistoryFile {
        let mut pages = [0; 32];
        for source in &merge.sources {
            for (word, more) in pages.iter_mut().zip(self.pages(source)) {
                *word |= more;
            }
        }
        self.put(
            file(EPOCH, merge.level, merge.min_txid, merge.max_txid, 0),
            pages,
        )
    }

    fn listed(&self) -> Vec<HistoryFile> {
        let files = self.0.iter().map(|(file, _)| *file);
        files.filter(|file| file.epoch == EPOCH).collect()
    }
}

fn assert_complete(history: &History, through: u64) {
    let (mut reach, mut epoch) = (0, 0);
    for file in history.files() {
        assert!(file.min_txid <= reach + 1 && file.max_txid > reach);
        // A restore reads nothing of an earlier epoch after a later one began.
        assert!(file.epoch >= epoch);
        (reach, epoch) = (file.max_txid, file.epoch);
    }
    assert_eq!(reach, through);
}

/// Publishes 10,000 level 1 files, `apart_ms` one after another. The cell opens
/// from `plan`, the files of an earlier epoch.
fn busy_cell(plan: Vec<HistoryFile>, apart_ms: u64) {
    let mut bucket = Bucket::default();
    for file in &plan {
        bucket.put(*file, [u64::MAX; 32]);
    }
    let mut txid = plan.last().map_or(0, |file| file.max_txid);
    let mut history = History::new(EPOCH, plan);
    let mut random = Uneven(0x9E37_79B9_7F4A_7C15);
    let (mut published, mut rewritten, mut merges) = (0, 0, 0);
    for round in 0..10_000 {
        let now_ms = round * apart_ms;
        let mut pages = [0; 32];
        if txid == 0 {
            // An epoch without an older plan opens with an image.
            pages = [u64::MAX; 32];
        }
        for _ in 0..64 {
            let page = random.below(DATABASE);
            pages[page as usize / 64] |= 1 << (page % 64);
        }
        let mut level_one = bucket.listed();
        level_one.retain(|file| file.level == 1 && file.min_txid >= history.base());
        assert!(level_one.len() < MAX_FILES);
        let output = bucket.put(own(1, txid + 1, txid + 256), pages);
        txid += 256;
        published += output.size;
        history.set_level_one(level_one.into_iter().chain([output]), false, now_ms);
        if let Some(merge) = history.next_merge() {
            assert_eq!(merge.max_txid, txid);
            let file = bucket.merge(&merge);
            history.merged(&merge, file.size, now_ms);
            assert_eq!(history.base(), txid + 1);
            rewritten += file.size;
            merges += 1;
        }
        assert_complete(&history, txid);
        assert!(history.files().count() < MAX_FILES);
        assert!(total(&history.files().copied().collect::<Vec<_>>()) <= 15 * DATABASE);
        if history.sweep_ms().is_some_and(|due| due <= now_ms) {
            for gone in history.replaced(bucket.listed(), now_ms) {
                bucket.0.retain(|(file, _)| file.name() != gone.name());
            }
            history.swept(now_ms);
        }
        // Beside what a restore reads, the bucket holds at most what became
        // needless in two minutes, one until it may go and one until a sweep.
        let needless = 2 * KEEP_REPLACED_MS / apart_ms;
        assert!((bucket.listed().len() as u64) < MAX_FILES as u64 + needless + needless / 8 + 2);
    }
    assert!((600..1_400).contains(&merges), "{merges} merges");
    assert!(rewritten <= 3 * published, "{rewritten} after {published}");
}

#[test]
fn a_busy_cell_keeps_a_short_history() {
    busy_cell(Vec::new(), 2_500);
    busy_cell(Vec::new(), 90_000);
}

#[test]
fn a_busy_cell_that_continues_an_earlier_epoch_keeps_a_short_history() {
    let plan = vec![file(3, 9, 1, 900, 0), file(5, 1, 901, 1_000, 0)];
    busy_cell(plan.clone(), 2_500);
    busy_cell(plan, 90_000);
}

#[test]
fn a_long_history_becomes_short_step_by_step() {
    let files = |epoch| (0..3_000).map(move |at| file(epoch, 1, at * 10 + 1, at * 10 + 10, 100));
    let of_earlier_epoch = History::new(EPOCH, files(3).collect());
    let of_this_epoch = reopened(&files(EPOCH).collect::<Vec<_>>());
    for mut history in [of_earlier_epoch, of_this_epoch] {
        let (mut merges, mut bytes) = (0, 0);
        while let Some(merge) = history.next_merge() {
            assert!(merge.sources.len() <= MAX_SOURCES);
            history.merged(&merge, merge.bytes(), 0);
            assert_complete(&history, 30_000);
            merges += 1;
            bytes += merge.bytes();
        }
        // Each merge leaves one file of 32, and no byte is read again and again.
        assert!((90..110).contains(&merges), "{merges} merges");
        assert!(bytes <= 3 * 300_000, "read {bytes}");
        assert!(history.files().count() < MAX_FILES);
    }
}

#[test]
fn a_cell_stays_busy_while_its_long_history_becomes_short() {
    let mut history = History::new(
        EPOCH,
        (0..300)
            .map(|at| file(3, 1, at * 10 + 1, at * 10 + 10, 100))
            .collect(),
    );
    for at in 300..400 {
        let base = history.base();
        let merge = history.next_merge();
        // Level 1 grows during each merge, and goes on where it was.
        history.set_level_one([own(1, at * 10 + 1, at * 10 + 10)], false, 0);
        assert_eq!(history.base(), base);
        if let Some(merge) = merge {
            history.merged(&merge, merge.bytes(), 0);
        }
        assert_complete(&history, at * 10 + 10);
    }
    assert!(history.files().count() < MAX_FILES);
    assert!(history.files().all(|file| file.epoch == EPOCH));
}

/// How far a restore reads what this epoch left, if the next one began after
/// `cut`. It ignores every file that ends later, and it looks at no earlier epoch
/// once this one has an image.
fn restored_until(files: &[HistoryFile], cut: u64) -> u64 {
    let files = files.iter().filter(|file| file.max_txid <= cut);
    let is_own = |file: &&HistoryFile| file.epoch == EPOCH;
    let image = files.clone().filter(is_own).any(|file| file.level == 9);
    let files = files.filter(|file| is_own(file) || !image);
    end(&plan(files.copied().collect()))
}

#[test]
fn an_owner_that_lost_the_cell_hides_nothing_from_the_next_one() {
    let mut random = Uneven(0x9E37_79B9_7F4A_7C15);
    for count in 1..=200 {
        let earlier = (0..count).map(|at| {
            let size = random.below(1_000);
            file(3, 1, at * 10 + 1, at * 10 + 10, size)
        });
        let mut files: Vec<_> = earlier.collect();
        let mut history = History::new(EPOCH, files.clone());
        let first = count * 10 + 1;
        // The next owner has planned its reads. This one goes on for a while.
        let cut = first + random.below(20);
        files.extend((first..=cut).map(|txid| own(0, txid, txid)));
        for at in 0..4 {
            let output = file(EPOCH, 1, first + at * 10, first + at * 10 + 9, 100);
            files.push(output);
            history.set_level_one([output], true, 0);
            while let Some(merge) = history.next_merge() {
                let size = merge.bytes();
                files.push(file(
                    EPOCH,
                    merge.level,
                    merge.min_txid,
                    merge.max_txid,
                    size,
                ));
                history.merged(&merge, size, 0);
                let until = restored_until(&files, cut);
                assert_eq!(until, cut, "{count} files, then {:?}", files.last());
            }
        }
    }
}

#[test]
fn a_large_old_file_waits_until_the_newer_ones_are_as_large() {
    let files = |second| {
        let mut files = vec![file(EPOCH, 1, 1, 10, 100), file(EPOCH, 1, 11, 20, second)];
        files.extend((2..16).map(|at| file(EPOCH, 1, at * 10 + 1, at * 10 + 10, 5)));
        files
    };
    let merge = reopened(&files(5)).next_merge().unwrap();
    assert_eq!(merge.sources, files(5)[1..]);
    assert_eq!((merge.level, merge.min_txid, merge.max_txid), (2, 11, 160));

    // 14 files of 5 bytes and one of 30 are as large as the oldest.
    let merge = reopened(&files(30)).next_merge().unwrap();
    assert_eq!(merge.sources, files(30));
    assert_eq!((merge.level, merge.min_txid, merge.max_txid), (9, 1, 160));

    assert_eq!(reopened(&files(30)[..15]).next_merge(), None);
}

#[test]
fn a_merge_keeps_the_files_that_were_published_meanwhile() {
    let level_one = |count: u64| (0..count).map(|at| own(1, at * 10 + 1, at * 10 + 10));
    let mut history = reopened(&level_one(16).collect::<Vec<_>>());
    let merge = history.next_merge().unwrap();
    // A level 1 merge that began before this one ended reports its listing.
    history.set_level_one(level_one(17), false, 0);
    history.merged(&merge, 9, 0);
    let expected = [file(EPOCH, 9, 1, 160, 9), own(1, 161, 170)];
    assert!(history.files().eq(&expected));
    assert_eq!(history.base(), 161);
    // Another one began before and ends after.
    history.set_level_one(level_one(18), false, 0);
    assert_complete(&history, 180);
    assert_eq!(history.files().count(), 3);
}

#[test]
fn overlapping_files_become_one_range() {
    // A file of level 0 can begin inside a level 1 file and end after it.
    let mut earlier = vec![file(3, 1, 1, 100, 1_000), file(3, 0, 90, 120, 5)];
    earlier.extend((0..15).map(|at| file(4, 0, at + 121, at + 121, 1)));
    let merge = History::new(EPOCH, earlier).next_merge().unwrap();
    assert_eq!(merge.sources[0], file(3, 0, 90, 120, 5));
    assert_eq!((merge.level, merge.min_txid, merge.max_txid), (2, 101, 135));
}

fn reopened(listed: &[HistoryFile]) -> History {
    let mut history = History::reopened(EPOCH);
    assert!(history.is_unsure() && history.next_merge().is_none());
    assert!(history.found(listed.to_vec(), 0));
    assert!(!history.is_unsure());
    history
}

#[test]
fn a_reopened_epoch_finds_where_level_one_begins() {
    let base = |listed: &[HistoryFile]| reopened(listed).base();
    // Nothing, or only rows that no merge has read. They can have holes, since
    // most rows reach the bucket in the node's bundles.
    assert_eq!(base(&[]), 1);
    assert_eq!(base(&[own(0, 1, 3), own(0, 9, 9)]), 1);
    assert_eq!(base(&[own(0, 9, 9), own(1, 1, 8), own(1, 9, 20)]), 1);
    // What a merged file holds does not count.
    let listed = [
        own(0, 61, 61),
        own(1, 31, 40),
        own(1, 41, 60),
        own(1, 61, 70),
        own(1, 71, 80),
        own(2, 41, 60),
        own(9, 1, 30),
        own(9, 1, 40),
    ];
    let history = reopened(&listed);
    assert_eq!(history.base(), 61);
    let read = [listed[7], listed[5], listed[3], listed[4]];
    assert!(history.files().eq(&read));
    assert_eq!(base(&listed[5..]), 61);
    // An eviction that failed can leave an image that ends inside a file.
    assert_eq!(base(&[own(9, 1, 65), own(1, 61, 70), own(1, 71, 80)]), 61);
}

#[test]
fn a_reopened_epoch_deletes_what_an_earlier_activation_left() {
    let listed = [own(0, 5, 5), own(1, 1, 9), own(1, 10, 20), own(9, 1, 20)];
    let mut history = reopened(&listed);
    assert_eq!(history.sweep_ms(), Some(KEEP_REPLACED_MS));
    let too_early = history
        .clone()
        .replaced(listed.to_vec(), KEEP_REPLACED_MS - 1);
    assert!(too_early.is_empty());
    let left = history.replaced(listed.to_vec(), KEEP_REPLACED_MS);
    assert_eq!(left, [listed[1], listed[0], listed[2]]);
    history.swept(KEEP_REPLACED_MS);
    assert_eq!(history.sweep_ms(), None);
}

#[test]
fn an_unknown_result_of_a_merge_is_found() {
    let earlier: Vec<_> = (0..15)
        .map(|at| file(3, 1, at * 10 + 1, at * 10 + 10, 1))
        .collect();
    let mut history = History::new(EPOCH, earlier.clone());
    history.set_level_one([own(1, 151, 160)], false, 0);
    let merge = history.next_merge().unwrap();
    assert_eq!((merge.level, merge.max_txid), (9, 160));
    history.merge_failed();
    assert_eq!(history.next_merge(), None);

    // The file did not reach the bucket, so the same merge runs again.
    let mut without = history.clone();
    let own_files = [own(0, 151, 151), own(1, 151, 160)];
    assert!(without.found([&earlier[..], &own_files].concat(), 0));
    assert_eq!(without.next_merge(), Some(merge));
    assert_eq!(without.base(), 151);

    // It did, and another file has followed. A restore needs only this epoch.
    let listed = vec![own(1, 151, 160), own(1, 161, 170), own(9, 1, 160)];
    assert!(history.found(listed.clone(), 0));
    assert!(history.files().eq(&[listed[2], listed[1]]));
    assert_eq!(history.base(), 161);
    let gone = history.replaced(listed.clone(), KEEP_REPLACED_MS);
    assert_eq!(gone, [listed[0]]);
}

#[test]
fn a_restore_reads_the_file_that_reaches_furthest() {
    let read = |files: &[HistoryFile]| plan(files.to_vec());
    let image = own(9, 1, 40);
    assert_eq!(
        read(&[own(9, 1, 30), image, own(1, 1, 90)]),
        [image, own(1, 1, 90)]
    );
    let files = [own(1, 1, 10), own(1, 11, 20), own(2, 9, 30), own(1, 31, 40)];
    assert_eq!(read(&files), [files[0], files[2], files[3]]);
    // The same range at a higher level, and nothing after a hole.
    assert_eq!(
        read(&[own(1, 1, 10), own(2, 1, 10), own(1, 12, 20)]),
        [own(2, 1, 10)]
    );
    assert!(read(&[own(1, 2, 10)]).is_empty());
}

#[test]
fn an_owner_that_looks_again_keeps_what_it_continues() {
    let earlier = vec![
        file(3, 9, 1, 50, 100),
        file(3, 1, 51, 60, 1),
        file(3, 0, 61, 64, 1),
    ];
    let mut history = History::new(EPOCH, earlier.clone());
    assert!(history.continues());
    history.set_level_one([own(1, 65, 70)], false, 0);
    history.merge_failed();
    let mut listed = earlier.clone();
    listed.extend([own(0, 65, 65), own(0, 71, 71), own(1, 65, 70)]);
    // The former owner went on after this one had claimed the cell.
    listed.extend([
        file(3, 0, 65, 66, 1),
        file(3, 1, 61, 66, 1),
        file(3, 9, 1, 65, 1),
    ]);
    assert!(history.found(listed.clone(), 0));
    assert_eq!(history.base(), 65);
    let expected = earlier.iter().copied().chain([own(1, 65, 70)]);
    assert!(history.files().copied().eq(expected));

    // A late image of an earlier epoch replaces what the owner knew of it.
    listed.push(file(4, 9, 1, 62, 120));
    assert!(history.found(listed, 0));
    let read: Vec<_> = history.files().copied().collect();
    assert_eq!(read, [file(4, 9, 1, 62, 120), earlier[2], own(1, 65, 70)]);

    // Nothing is known about a bucket that shows less than before.
    let mut unsure = history.clone();
    unsure.merge_failed();
    for lacking in [vec![], earlier, vec![own(1, 65, 70)]] {
        assert!(!unsure.found(lacking, 0));
        assert!(unsure.is_unsure() && unsure.files().eq(history.files()));
    }
}

#[test]
fn an_epoch_with_its_own_image_never_reads_earlier_ones() {
    let mut history = reopened(&[]);
    assert!(!history.continues());
    assert!(history.found(vec![file(3, 9, 1, 60, 1)], 0));
    assert_eq!(history.files().count(), 0);
    assert_eq!(history.base(), 1);
}

#[test]
fn a_late_upload_does_not_stop_level_one_for_good() {
    let earlier = own(1, 1, 100);
    let mut history = reopened(&[earlier]);
    // A merge of level 0 was cancelled, and the next one published more. Then
    // the first file arrives, so the check of the second one fails.
    history.merge_failed();
    let mut listed = vec![earlier, own(1, 101, 200), own(1, 101, 250)];
    history.found(listed.clone(), 0);
    assert!(history.files().eq(&[earlier, listed[2]]));
    // Level 1 goes on after both, whether or not the late one is deleted.
    assert_eq!(history.base(), 251);
    history.set_level_one([own(1, 251, 260)], false, 0);
    history.set_level_one([own(1, 251, 260), own(1, 261, 270)], false, 0);
    assert_eq!(history.base(), 251);
    assert_complete(&history, 270);
    let late = history.replaced(listed.clone(), KEEP_REPLACED_MS);
    assert_eq!(late, [listed[1]]);

    // Here the longer file arrives last.
    listed.push(own(1, 201, 300));
    let history = reopened(&listed);
    assert_complete(&history, 300);
    assert_eq!(history.base(), 201);

    // A file that lies within another one can also be the late one.
    let history = reopened(&[
        earlier,
        own(1, 101, 250),
        own(1, 201, 240),
        own(1, 251, 300),
    ]);
    assert_complete(&history, 300);
    assert_eq!(history.base(), 251);
}

#[test]
fn an_image_that_ends_inside_a_new_file_hides_nothing() {
    // An eviction that failed left the image. The merge that runs meanwhile
    // began before the owner found it.
    let mut history = reopened(&[own(1, 1, 60), own(9, 1, 65)]);
    assert_eq!(history.base(), 66);
    history.set_level_one([own(1, 1, 60), own(1, 61, 90)], false, 0);
    assert_complete(&history, 90);
    assert_eq!(history.base(), 61);
}

/// What may go of files that the owner has known for a minute.
fn replaced(files: &[HistoryFile]) -> Vec<HistoryFile> {
    let mut history = History::new(EPOCH, Vec::new());
    assert!(history.replaced(files.to_vec(), 0).is_empty());
    history.replaced(files.to_vec(), KEEP_REPLACED_MS)
}

#[test]
fn only_a_file_that_another_one_holds_may_go() {
    let both = |a, b| replaced(&[a, b]);
    assert_eq!(both(own(0, 5, 5), own(1, 1, 9)), [own(0, 5, 5)]);
    assert_eq!(both(own(1, 1, 9), own(0, 5, 5)), [own(0, 5, 5)]);
    // The same range at a higher level, and a longer range at the same level.
    assert_eq!(both(own(1, 1, 9), own(9, 1, 9)), [own(1, 1, 9)]);
    assert_eq!(both(own(9, 1, 9), own(9, 1, 20)), [own(9, 1, 9)]);
    assert_eq!(both(own(2, 3, 9), own(2, 2, 9)), [own(2, 3, 9)]);
    // A restore starts at the newest image, so nothing below replaces one.
    assert!(both(own(9, 1, 9), own(1, 1, 20)).is_empty());
    // Level 0 goes once a merged file holds it.
    assert!(both(own(0, 5, 5), own(0, 1, 9)).is_empty());
    // Neither holds all of the other.
    assert!(both(own(0, 5, 10), own(1, 1, 9)).is_empty());
    assert!(both(own(2, 1, 9), own(2, 5, 10)).is_empty());
    assert!(replaced(&[own(0, 8, 12), own(1, 1, 10), own(1, 11, 20)]).is_empty());
    // One listing can show several steps.
    let files = [own(0, 5, 5), own(1, 1, 9), own(2, 1, 20), own(9, 1, 40)];
    assert_eq!(replaced(&files).len(), 3);
    assert!(replaced(&files[3..]).is_empty());
    // Levels that no owner writes.
    assert!(both(own(1, 1, 9), own(10, 1, 9)).is_empty());
    assert!(both(own(-1, 1, 9), own(1, 1, 9)).is_empty());
}

#[test]
fn the_beginning_of_an_epoch_stays_until_an_image_holds_it() {
    let earlier = vec![file(3, 9, 1, 50, 100), file(3, 1, 51, 60, 1)];
    let mut history = History::new(EPOCH, earlier);
    // A restore could not tell where the epoch begins without its first file.
    let mut listed = vec![own(0, 61, 61), own(0, 62, 62), own(1, 61, 70)];
    assert!(history.replaced(listed.clone(), 0).is_empty());
    let mut later = KEEP_REPLACED_MS;
    assert_eq!(history.replaced(listed.clone(), later), [own(0, 62, 62)]);
    listed.push(own(2, 51, 80));
    history.replaced(listed.clone(), later);
    later += KEEP_REPLACED_MS;
    let gone = history.replaced(listed.clone(), later);
    assert_eq!(gone, [own(1, 61, 70), own(0, 62, 62)]);

    listed.push(own(9, 1, 90));
    history.replaced(listed.clone(), later);
    later += KEEP_REPLACED_MS;
    assert_eq!(history.replaced(listed, later).len(), 4);
}

#[test]
fn a_file_stays_while_the_owner_reads_it() {
    let files = [own(1, 1, 9), own(1, 10, 20)];
    let mut history = reopened(&files);
    // The bucket holds the output of a merge, and the owner reads the two files
    // again: the merge still runs, or its answer was lost.
    let listed = [own(0, 5, 5), files[0], files[1], own(9, 1, 20)];
    let later = 2 * KEEP_REPLACED_MS;
    assert_eq!(history.replaced(listed.to_vec(), later), [own(0, 5, 5)]);
    history.set_level_one([own(1, 21, 30)], false, later);
    let later = later + KEEP_REPLACED_MS;
    assert_eq!(history.replaced(listed.to_vec(), later), [own(0, 5, 5)]);
}

#[test]
fn a_replaced_file_stays_for_a_minute() {
    let rows = [own(0, 5, 5), own(0, 15, 15), own(0, 25, 25)];
    let level_one = [own(1, 1, 9), own(1, 10, 20), own(1, 21, 30)];
    let listed: Vec<_> = rows.into_iter().chain(level_one).collect();
    let mut history = History::new(EPOCH, Vec::new());
    history.set_level_one([level_one[0]], true, 0);
    // One upload can need several merges. Only the first reports it.
    history.set_level_one([level_one[1]], false, 50_000);
    assert_eq!(history.sweep_ms(), Some(60_000));
    assert!(history.replaced(listed[..5].to_vec(), 59_999).is_empty());
    assert_eq!(history.replaced(listed[..5].to_vec(), 60_000), rows[..1]);
    history.swept(60_000);
    // The second one's turn comes later. The owner learns of the third file
    // from the listing, before the merge that publishes it ends.
    assert_eq!(history.sweep_ms(), Some(120_000));
    assert_eq!(history.replaced(listed[1..].to_vec(), 120_000), rows[1..2]);
    history.set_level_one([level_one[2]], false, 121_000);
    history.swept(120_000);
    assert_eq!(history.sweep_ms(), Some(180_000));
    assert_eq!(history.replaced(listed[2..].to_vec(), 180_000), rows[2..]);
    history.swept(180_000);
    assert_eq!(history.sweep_ms(), None);

    // A file that replaces nothing needs no deletion.
    history.set_level_one([own(1, 31, 40)], false, 200_000);
    assert_eq!(history.sweep_ms(), None);
    history.sweep_after(230_000);
    history.sweep_failed(290_000);
    assert_eq!(history.sweep_ms(), Some(590_000));
}

#[test]
fn a_merged_file_replaces_its_sources_after_a_minute() {
    let sources: Vec<_> = (0..16)
        .map(|at| own(1, at * 10 + 1, at * 10 + 10))
        .collect();
    let mut history = History::new(EPOCH, Vec::new());
    history.set_level_one(sources.clone(), false, 0);
    let merge = history.next_merge().unwrap();
    let mut listed = sources.clone();
    listed.push(own(9, 1, 160));
    history.merged(&merge, 9, 5_000);
    assert_eq!(history.sweep_ms(), Some(65_000));
    assert!(history.replaced(listed.clone(), 64_999).is_empty());
    assert_eq!(history.replaced(listed, 65_000), sources);
}

#[test]
fn the_fast_search_finds_what_the_rule_names() {
    const LATER: u64 = 2 * KEEP_REPLACED_MS;
    let mut random = Uneven(42);
    let (mut found, mut waiting) = (0, 0);
    for _ in 0..3_000 {
        // When the owner first saw each file. It lists all of them only later.
        let mut listed: Vec<(HistoryFile, u64)> = Vec::new();
        for _ in 0..random.below(14) {
            let min_txid = 1 + random.below(8);
            let level = [0, 1, 2, 9][random.below(4) as usize];
            let file = own(level, min_txid, min_txid + random.below(8));
            if listed.iter().all(|(other, _)| *other != file) {
                listed.push((
                    file,
                    [0, KEEP_REPLACED_MS + 1, LATER][random.below(3) as usize],
                ));
            }
        }
        let seen = |by: u64| {
            let seen = listed.iter().filter(move |(_, at)| *at <= by);
            seen.map(|(file, _)| *file).collect::<Vec<_>>()
        };
        let mut history = reopened(&seen(0));
        history.replaced(seen(KEEP_REPLACED_MS + 1), KEEP_REPLACED_MS + 1);
        history.swept(LATER);

        let read: Vec<_> = history.files().copied().collect();
        let may_go = |holds: &dyn Fn(u64) -> bool| -> Vec<_> {
            let needless = listed.iter().map(|(file, _)| file).filter(|file| {
                let held = listed.iter().any(|(by, at)| {
                    by != *file
                        && holds(*at)
                        && by.level > 0
                        && by.level >= file.level
                        && by.min_txid <= file.min_txid
                        && file.max_txid <= by.max_txid
                });
                held && !read.contains(file)
            });
            let mut needless: Vec<_> = needless.copied().collect();
            needless.sort_by_key(HistoryFile::name);
            needless
        };
        let now = may_go(&|at| at == 0);
        let mut replaced = history.replaced(seen(LATER), LATER);
        replaced.sort_by_key(HistoryFile::name);
        assert_eq!(replaced, now);
        // Another deletion follows only if more files can go then.
        history.swept(LATER);
        let more = may_go(&|_| true).len() > now.len();
        assert_eq!(history.sweep_ms().is_some(), more);
        found += now.len();
        waiting += usize::from(more);
    }
    assert!(found > 2_000 && waiting > 1_000, "{found} {waiting}");
}
