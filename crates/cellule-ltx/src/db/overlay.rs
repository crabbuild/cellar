// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Independently inspect complete committed WAL transactions. The caller owns
//! the private writer and excludes writes/checkpoints for the entire view.

use super::wal_index::WalIndexCut;
use super::*;
use crate::HostFile;
use std::collections::BTreeMap;

/// The committed frames of one WAL generation, as this owner last read them.
/// Frames only append until the header's salts change, and each frame's
/// checksum covers every frame before it.
#[derive(Clone)]
pub(super) struct CommittedWal {
    header: Vec<u8>,
    checksum: (u32, u32),
    /// Where each page's newest committed bytes start.
    pages: BTreeMap<u32, u64>,
    end: u64,
    /// `end` when the whole prefix was last read from the file.
    reread: u64,
}

impl CommittedWal {
    /// Pages whose newest committed bytes start at or after `since`.
    pub fn pages(&self, since: u64) -> impl Iterator<Item = u32> + '_ {
        self.pages
            .iter()
            .filter_map(move |(page, offset)| (*offset >= since).then_some(*page))
    }
}

pub(super) struct CommittedOverlay {
    wal: HostFile,
    cut: WalIndexCut,
    wal_length: u64,
    committed: CommittedWal,
    /// End of the frames an earlier observation had already read.
    since: Option<u64>,
    /// Fewest pages any commit after those frames left in the database.
    floor: u32,
    page_size: u32,
    length: u64,
}

fn exact(file: &mut HostFile, offset: u64, length: usize) -> Result<Vec<u8>> {
    let bytes = file.read_exact_at(offset, length)?;
    if bytes.len() != length {
        return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
    }
    Ok(bytes)
}

const WAL_READ_WINDOW: usize = 65536;

/// Stream exact committed frames through one bounded buffer.
struct WalWindow<'a> {
    file: &'a mut HostFile,
    next: u64,
    end: u64,
    bytes: Vec<u8>,
    cursor: usize,
}

impl WalWindow<'_> {
    fn read_into(&mut self, mut output: &mut [u8]) -> Result<()> {
        while !output.is_empty() {
            if self.cursor == self.bytes.len() {
                let length = self
                    .end
                    .saturating_sub(self.next)
                    .min(WAL_READ_WINDOW as u64) as usize;
                if length == 0 {
                    return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
                }
                // Zeroed memory this large comes from the kernel, page by page.
                self.bytes.resize(length, 0);
                self.file.read_exact_into_at(self.next, &mut self.bytes)?;
                self.next += length as u64;
                self.cursor = 0;
            }
            let length = output.len().min(self.bytes.len() - self.cursor);
            let (part, rest) = output.split_at_mut(length);
            part.copy_from_slice(&self.bytes[self.cursor..self.cursor + length]);
            self.cursor += length;
            output = rest;
        }
        Ok(())
    }
}

impl CommittedOverlay {
    /// Verify every committed frame that `previous` had not read. Its earlier
    /// frames need no second read to be used again: the checksum chain ends at
    /// SQLite's own committed frame, and callers keep what they derived from
    /// the verified bytes. They are still reread each time the log has doubled,
    /// a constant factor over its life, so a damaged prefix is noticed.
    pub fn open(
        db: &Db,
        length: u64,
        page_size: u32,
        max_wal_bytes: u64,
        previous: Option<&CommittedWal>,
    ) -> Result<Self> {
        if page_size != db.page_size
            || length == 0
            || length > crate::stream_snapshot::MAX_IMAGE_BYTES
            || !length.is_multiple_of(u64::from(page_size))
            || !(WAL_HEADER_SIZE as u64..=512 * 1024 * 1024).contains(&max_wal_bytes)
        {
            return Err(Error::Other("invalid image inspection bounds".into()));
        }
        let mut wal = db.host.open(&db.wal_path())?;
        let wal_length = wal.file_len()?;
        if wal_length < WAL_HEADER_SIZE as u64 || wal_length > max_wal_bytes {
            return Err(Error::Other("image inspection WAL budget exceeded".into()));
        }
        let header = exact(&mut wal, 0, WAL_HEADER_SIZE)?;
        let cut = WalIndexCut::capture(db)?;
        let mut reader = WalReader::new(&header).map_err(Error::from)?;
        if reader.page_size() != page_size {
            return Err(Error::Other("image inspection WAL page size".into()));
        }
        let frame_length = u64::from(page_size) + WAL_FRAME_HEADER_SIZE as u64;
        let committed_end = WAL_HEADER_SIZE as u64 + u64::from(cut.frames()) * frame_length;
        if !cut.matches_wal(&header)
            || u64::from(cut.pages()) * u64::from(page_size) != length
            || committed_end > wal_length
        {
            return Err(Error::Other(
                "committed WAL boundary differs from physical bytes".into(),
            ));
        }
        let previous = previous.filter(|previous| previous.header == header);
        if previous.is_some_and(|previous| previous.end > committed_end) {
            return Err(Error::Other("committed WAL lost frames".into()));
        }
        let resumed = previous.filter(|previous| committed_end / 2 < previous.reread);
        let mut offset = WAL_HEADER_SIZE as u64;
        let mut pages = BTreeMap::new();
        let mut reread = committed_end;
        if let Some(resumed) = resumed {
            reader.resume(resumed.checksum);
            offset = resumed.end;
            pages.clone_from(&resumed.pages);
            reread = resumed.reread;
        }
        let since = previous.map(|previous| previous.end);
        let mut pending = BTreeMap::new();
        let mut commit = cut.pages();
        let mut commit_end = offset;
        let mut floor = u32::MAX;
        if resumed.is_some_and(|resumed| resumed.end == committed_end)
            && !cut.matches_checksum(reader.checksum())
        {
            return Err(Error::Other(
                "committed WAL frame differs from SQLite's index".into(),
            ));
        }
        {
            let mut input = WalWindow {
                file: &mut wal,
                next: offset,
                end: committed_end,
                bytes: Vec::new(),
                cursor: 0,
            };
            let mut frame = [0; WAL_FRAME_HEADER_SIZE];
            let mut data = vec![0; page_size as usize];
            while offset < committed_end {
                // Header and page can cross read-window boundaries, including
                // SQLite's 64-KiB pages. Every frame still reaches the ordinary
                // checksum/salt verifier.
                input.read_into(&mut frame)?;
                input.read_into(&mut data)?;
                let (pgno, size) = reader
                    .consume_frame(&frame, &data, true)
                    .map_err(Error::from)?;
                if pgno == 0 || pgno == lock_pgno(page_size) {
                    return Err(Error::Other("invalid image inspection WAL page".into()));
                }
                pending.insert(pgno, offset + WAL_FRAME_HEADER_SIZE as u64);
                offset += frame_length;
                if offset == committed_end && (size == 0 || !cut.matches_last_frame(&frame)) {
                    return Err(Error::Other(
                        "committed WAL frame differs from SQLite's index".into(),
                    ));
                }
                if size != 0 {
                    while let Some((page, position)) = pending.pop_first() {
                        pages.insert(page, position);
                    }
                    // A truncated page must not reappear from an older transaction
                    // if a later commit grows the database again.
                    while pages.last_key_value().is_some_and(|(page, _)| *page > size) {
                        pages.pop_last();
                    }
                    commit = size;
                    commit_end = offset;
                    if since.is_none_or(|since| offset > since) {
                        floor = floor.min(size);
                    }
                }
                if previous.is_some_and(|previous| {
                    previous.end == offset && previous.checksum != reader.checksum()
                }) {
                    return Err(Error::Other("committed WAL prefix changed".into()));
                }
            }
        }
        if u64::from(commit) * u64::from(page_size) != length || commit_end != committed_end {
            return Err(Error::Other("SQL/WAL image geometry differs".into()));
        }
        let checksum = reader.checksum();
        Ok(Self {
            wal,
            cut,
            wal_length,
            committed: CommittedWal {
                header,
                checksum,
                pages,
                end: committed_end,
                reread,
            },
            since,
            floor,
            page_size,
            length,
        })
    }

    pub fn committed(&self) -> &CommittedWal {
        &self.committed
    }

    pub fn into_committed(self) -> CommittedWal {
        self.committed
    }

    /// Where this overlay continues the frames of an earlier observation. The
    /// log was reset since, or never observed, when there is none.
    pub fn since(&self) -> Option<u64> {
        self.since
    }

    /// Database bytes that no commit after `since` has cut off. A page beyond
    /// them may return without its own frame when the database grows again.
    pub fn floor(&self) -> u64 {
        u64::from(self.floor) * u64::from(self.page_size)
    }

    /// At most one 64 KiB output and one 64 KiB source buffer; no image buffer.
    pub fn read(&mut self, db: &Db, offset: u64, length: usize) -> Result<Vec<u8>> {
        let size = u64::from(self.page_size);
        if length == 0
            || length > 65536
            || !offset.is_multiple_of(size)
            || !(length as u64).is_multiple_of(size)
            || offset
                .checked_add(length as u64)
                .is_none_or(|end| end > self.length)
        {
            return Err(Error::Other("invalid committed overlay range".into()));
        }
        let mut output = Vec::with_capacity(length);
        let mut page = (offset / size + 1) as u32;
        let end = page + (length as u32 / self.page_size);
        let lock = lock_pgno(self.page_size);
        while page < end {
            if page == lock {
                output.resize(output.len() + self.page_size as usize, 0);
                page += 1;
            } else if let Some(offset) = self.committed.pages.get(&page) {
                output.extend_from_slice(&exact(&mut self.wal, *offset, self.page_size as usize)?);
                page += 1;
            } else {
                let next = self
                    .committed
                    .pages
                    .range(page..)
                    .next()
                    .map_or(end, |(page, _)| *page);
                let stop = if page < lock {
                    next.min(end).min(lock)
                } else {
                    next.min(end)
                };
                let count = (stop - page) * self.page_size;
                let base = output.len();
                output.resize(base + count as usize, 0);
                db.read_db_range((u64::from(page) - 1) * size, &mut output[base..])?;
                page = stop;
            }
        }
        Ok(output)
    }

    pub fn unchanged(&mut self, db: &Db) -> Result<()> {
        if self.wal.file_len()? != self.wal_length
            || exact(&mut self.wal, 0, WAL_HEADER_SIZE)? != self.committed.header
            || WalIndexCut::capture(db)? != self.cut
        {
            return Err(Error::Other("WAL changed during image inspection".into()));
        }
        Ok(())
    }
}
