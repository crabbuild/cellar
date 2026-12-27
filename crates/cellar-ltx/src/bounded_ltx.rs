// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Strict, allocation-bounded physical LTX verification for consensus inputs.

use crate::ltx::{
    checksum_page, is_valid_page_size, lock_pgno, Crc64, Header, PageHeader, Trailer, HEADER_SIZE,
    PAGE_HEADER_FLAG_SIZE, PAGE_HEADER_SIZE, TRAILER_SIZE,
};
use crate::CHECKSUM_FLAG;
use std::io::Read;
use twox_hash::XxHash32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodeLimits {
    pub max_encoded_bytes: usize,
    pub max_decoded_bytes: u64,
    pub max_pages: usize,
    pub max_image_bytes: u64,
    /// Scratch allocation advertised by a pre-v0.5.2 LZ4 frame. Independent
    /// 64-KiB blocks match Cellar's writer; larger formats require explicit bounds.
    pub max_frame_block_bytes: usize,
}

impl Default for DecodeLimits {
    fn default() -> Self {
        Self {
            max_encoded_bytes: 16 * 1024 * 1024,
            max_decoded_bytes: 64 * 1024 * 1024,
            max_pages: 131_072,
            max_image_bytes: 64 * 1024 * 1024,
            max_frame_block_bytes: 64 * 1024,
        }
    }
}

impl DecodeLimits {
    pub fn validate(&self) -> Result<(), DecodeError> {
        if self.max_encoded_bytes == 0
            || self.max_encoded_bytes > 512 * 1024 * 1024
            || self.max_decoded_bytes == 0
            || self.max_decoded_bytes > 256 * 1024 * 1024
            || self.max_pages == 0
            || self.max_pages > 524_288
            || self.max_image_bytes == 0
            || self.max_image_bytes > crate::stream_snapshot::MAX_IMAGE_BYTES
            || !matches!(
                self.max_frame_block_bytes,
                65_536 | 262_144 | 1_048_576 | 4_194_304
            )
        {
            return Err(DecodeError::InvalidLimits);
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("invalid bounded LTX decoder limits")]
    InvalidLimits,
    #[error("LTX input exceeds its encoded, decoded, page, image or frame bound")]
    Limit,
    #[error("invalid LTX structure: {0}")]
    Format(&'static str),
    #[error("LTX checksum mismatch")]
    Checksum,
    #[error("LTX decoding failed: {0}")]
    Codec(#[from] crate::Error),
}

/// Successful complete verification. Page bytes and metadata cannot be changed
/// independently after this proof has been constructed.
#[derive(Debug)]
pub struct BoundedLtx {
    header: Header,
    trailer: Trailer,
    pages: Vec<(u32, Vec<u8>)>,
}

impl BoundedLtx {
    pub fn header(&self) -> Header {
        self.header
    }

    pub fn trailer(&self) -> Trailer {
        self.trailer
    }

    pub fn pages(&self) -> &[(u32, Vec<u8>)] {
        &self.pages
    }

    pub fn decoded_bytes(&self) -> u64 {
        self.pages.len() as u64 * self.header.page_size as u64
    }

    /// Whether this file supplies every page it adds to a database of
    /// `before` pages. A missing page would otherwise read as zeroes.
    pub(crate) fn covers_growth(&self, before: u32) -> bool {
        let lock = lock_pgno(self.header.page_size);
        let skip = |page: u32| if page == lock { page + 1 } else { page };
        let mut next = skip(before + 1);
        for (page, _) in self.pages.iter().filter(|(page, _)| *page > before) {
            if *page != next {
                return false;
            }
            next = skip(next + 1);
        }
        next > self.header.commit
    }

    /// Combine consecutive verified deltas into the one change they make to a
    /// database of `before` pages. Each file must be valid on its own after its
    /// predecessor, so merging never hides a gap that applying them would find.
    /// Only files without page checksums can skip their intermediate images.
    pub(crate) fn merge(files: Vec<Self>, before: u32) -> Option<Self> {
        let first = files.first()?;
        let min_txid = first.header.min_txid;
        let mut previous = first.header.min_txid.0.wrapping_sub(1);
        let mut count = before;
        let mut last = (first.header, first.trailer);
        let mut pages = std::collections::BTreeMap::new();
        for file in files {
            let header = file.header;
            if header.is_snapshot()
                || !header.no_checksum()
                || header.page_size != last.0.page_size
                || previous.checked_add(1) != Some(header.min_txid.0)
                || !file.covers_growth(count)
            {
                return None;
            }
            if header.commit < count {
                // Pages cut off here return only if a later file supplies them.
                pages.split_off(&(header.commit + 1));
            }
            pages.extend(file.pages);
            previous = header.max_txid.0;
            count = header.commit;
            last = (header, file.trailer);
        }
        Some(Self {
            header: Header { min_txid, ..last.0 },
            trailer: last.1,
            pages: pages.into_iter().collect(),
        })
    }
}

/// Verify bounds before retaining pages or constructing a compressed-frame
/// decoder. Every index entry must locate exactly one contiguous physical frame;
/// page numbers are strictly increasing and snapshots cover their entire image.
/// File CRCs always apply, including HeaderFlagNoChecksum files.
pub fn decode_file_bounded(bytes: &[u8], limits: DecodeLimits) -> Result<BoundedLtx, DecodeError> {
    limits.validate()?;
    if bytes.len() > limits.max_encoded_bytes {
        return Err(DecodeError::Limit);
    }
    if bytes.len() < HEADER_SIZE + PAGE_HEADER_SIZE + 1 + 8 + TRAILER_SIZE {
        return Err(DecodeError::Format("short file"));
    }
    let header = Header::parse(&bytes[..HEADER_SIZE])?;
    header.validate()?;
    if bytes[80..HEADER_SIZE].iter().any(|b| *b != 0) {
        return Err(DecodeError::Format("reserved header bytes"));
    }
    if !is_valid_page_size(header.page_size) {
        return Err(DecodeError::Format("page size"));
    }
    let image_bytes = header.commit as u64 * header.page_size as u64;
    if image_bytes > limits.max_image_bytes {
        return Err(DecodeError::Limit);
    }
    let trailer_at = bytes.len() - TRAILER_SIZE;
    let size_at = trailer_at - 8;
    let index_size = u64::from_be_bytes(
        bytes[size_at..trailer_at]
            .try_into()
            .map_err(|_| DecodeError::Format("index size"))?,
    );
    if index_size > size_at as u64 {
        return Err(DecodeError::Format("index range"));
    }
    let index_at = size_at - index_size as usize;
    if index_at < HEADER_SIZE + PAGE_HEADER_SIZE {
        return Err(DecodeError::Format("page region"));
    }
    let terminator_at = index_at - PAGE_HEADER_SIZE;
    if bytes[terminator_at..index_at] != [0; PAGE_HEADER_SIZE] {
        return Err(DecodeError::Format("page terminator"));
    }
    let index = parse_index(&bytes[index_at..size_at], header, limits, terminator_at)?;
    let trailer = Trailer::parse(&bytes[trailer_at..])?;
    trailer.validate(header)?;
    let mut hash = Crc64::new();
    hash.update(&bytes[..HEADER_SIZE]);
    let mut rolling = CHECKSUM_FLAG;
    let mut pages = Vec::with_capacity(index.len());
    for span in index {
        let frame = &bytes[span.offset..span.end];
        let page = PageHeader::parse(&frame[..PAGE_HEADER_SIZE])?;
        page.validate()?;
        if page.pgno != span.pgno {
            return Err(DecodeError::Format("index page identity"));
        }
        hash.update(&frame[..PAGE_HEADER_SIZE]);
        let mut data = vec![0; header.page_size as usize];
        if page.flags & PAGE_HEADER_FLAG_SIZE != 0 {
            let size_bytes = frame
                .get(PAGE_HEADER_SIZE..PAGE_HEADER_SIZE + 4)
                .ok_or(DecodeError::Format("block size"))?;
            let size = u32::from_be_bytes(
                size_bytes
                    .try_into()
                    .map_err(|_| DecodeError::Format("block size"))?,
            ) as usize;
            if size == 0
                || size > crate::lz4_block::compress_bound(data.len())
                || size != frame.len() - PAGE_HEADER_SIZE - 4
            {
                return Err(DecodeError::Format("block range"));
            }
            hash.update(size_bytes);
            let decoded =
                lz4_flex::block::decompress_into(&frame[PAGE_HEADER_SIZE + 4..], &mut data)
                    .map_err(|_| DecodeError::Format("compressed block"))?;
            if decoded != data.len() {
                return Err(DecodeError::Format("decoded page length"));
            }
        } else {
            let compressed = &frame[PAGE_HEADER_SIZE..];
            decode_frame(compressed, &mut data, limits.max_frame_block_bytes)?;
        }
        hash.update(&data);
        rolling = CHECKSUM_FLAG | (rolling ^ checksum_page(page.pgno, &data));
        pages.push((page.pgno, data));
    }
    hash.update(&bytes[terminator_at..bytes.len() - 8]);
    if CHECKSUM_FLAG | hash.sum64() != trailer.file_checksum {
        return Err(DecodeError::Checksum);
    }
    if header.is_snapshot() && !header.no_checksum() && rolling != trailer.post_apply_checksum {
        return Err(DecodeError::Checksum);
    }
    Ok(BoundedLtx {
        header,
        trailer,
        pages,
    })
}

struct Span {
    pgno: u32,
    offset: usize,
    end: usize,
}

fn parse_index(
    mut bytes: &[u8],
    header: Header,
    limits: DecodeLimits,
    end: usize,
) -> Result<Vec<Span>, DecodeError> {
    let mut spans = Vec::new();
    let mut offset = HEADER_SIZE;
    let mut previous = 0_u32;
    let lock = lock_pgno(header.page_size);
    loop {
        let pgno = varint(&mut bytes)?;
        if pgno == 0 {
            break;
        }
        if spans.len() >= limits.max_pages
            || (spans.len() as u64 + 1) * header.page_size as u64 > limits.max_decoded_bytes
        {
            return Err(DecodeError::Limit);
        }
        let pgno = u32::try_from(pgno).map_err(|_| DecodeError::Format("page number overflow"))?;
        let start = varint(&mut bytes)?;
        let size = varint(&mut bytes)?;
        if pgno <= previous
            || pgno > header.commit
            || pgno == lock
            || start != offset as u64
            || size < PAGE_HEADER_SIZE as u64
            || size > end.saturating_sub(offset) as u64
        {
            return Err(DecodeError::Format("page index coverage"));
        }
        if header.is_snapshot() {
            let expected = if previous == lock - 1 {
                previous + 2
            } else {
                previous + 1
            };
            if pgno != expected {
                return Err(DecodeError::Format("snapshot page gap"));
            }
        }
        let next = offset + size as usize;
        spans.push(Span {
            pgno,
            offset,
            end: next,
        });
        offset = next;
        previous = pgno;
    }
    if !bytes.is_empty() || offset != end {
        return Err(DecodeError::Format("index terminator or page span"));
    }
    if header.is_snapshot() {
        let last = if header.commit == lock {
            lock - 1
        } else {
            header.commit
        };
        if previous != last {
            return Err(DecodeError::Format("incomplete snapshot"));
        }
    }
    Ok(spans)
}

fn varint(bytes: &mut &[u8]) -> Result<u64, DecodeError> {
    let mut value = 0_u64;
    for shift in (0..70).step_by(7) {
        let (&byte, rest) = bytes
            .split_first()
            .ok_or(DecodeError::Format("short index varint"))?;
        *bytes = rest;
        if shift == 63 && byte > 1 {
            return Err(DecodeError::Format("index varint overflow"));
        }
        value |= ((byte & 127) as u64) << shift;
        if byte & 128 == 0 {
            if shift != 0 && byte == 0 {
                return Err(DecodeError::Format("noncanonical index varint"));
            }
            return Ok(value);
        }
    }
    Err(DecodeError::Format("index varint overflow"))
}

/// Read the LZ4 frame that starts here into `frame`, for [`decode_frame`] to check.
/// A damaged length can be any number, so no block may exceed `max_length` bytes.
pub(crate) fn read_frame(
    reader: &mut impl Read,
    frame: &mut Vec<u8>,
    max_length: usize,
) -> std::io::Result<()> {
    let mut append = |frame: &mut Vec<u8>, length: usize| {
        let at = frame.len();
        frame.resize(at + length, 0);
        reader.read_exact(&mut frame[at..])
    };
    frame.clear();
    append(frame, 7)?;
    let flags = frame[4];
    if flags & 8 != 0 {
        append(frame, 8)?;
    }
    let block_checksum = if flags & 16 != 0 { 4 } else { 0 };
    loop {
        append(frame, 4)?;
        let size = frame
            .last_chunk()
            .map_or(0, |size| u32::from_le_bytes(*size));
        if size == 0 {
            break;
        }
        let length = (size & 0x7fff_ffff) as usize;
        if length > max_length {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        append(frame, length + block_checksum)?;
    }
    if flags & 4 != 0 {
        append(frame, 4)?;
    }
    Ok(())
}

/// Decode one complete LZ4 frame that holds exactly `page`, straight into it. A
/// streaming decoder makes the same checks, but first allocates and clears two
/// buffers of at least 64 KiB for each page.
pub(crate) fn decode_frame(
    bytes: &[u8],
    page: &mut [u8],
    max_block: usize,
) -> Result<(), DecodeError> {
    if bytes.len() < 7 || bytes[..4] != [4, 34, 77, 24] {
        return Err(DecodeError::Format("LZ4 frame magic"));
    }
    let flags = bytes[4];
    let descriptor = bytes[5];
    // Blocks are independent, and there is no dictionary.
    if flags & 0xc0 != 0x40 || flags & 0x23 != 0x20 || descriptor & 0x8f != 0 {
        return Err(DecodeError::Format("LZ4 frame flags"));
    }
    let max_length = match (descriptor >> 4) & 7 {
        4 => 65_536,
        5 => 262_144,
        6 => 1_048_576,
        7 => 4_194_304,
        _ => return Err(DecodeError::Format("LZ4 block size")),
    };
    if max_length > max_block {
        return Err(DecodeError::Limit);
    }
    let mut at = 6_usize;
    if flags & 8 != 0 {
        let size_bytes = bytes
            .get(at..at + 8)
            .ok_or(DecodeError::Format("LZ4 content size"))?;
        if size_bytes != (page.len() as u64).to_le_bytes() {
            return Err(DecodeError::Format("LZ4 advertised page size"));
        }
        at += 8;
    }
    let header_checksum = (XxHash32::oneshot(0, &bytes[4..at]) >> 8) as u8;
    if bytes.get(at) != Some(&header_checksum) {
        return Err(DecodeError::Format("LZ4 header checksum"));
    }
    at += 1;
    let mut filled = 0;
    loop {
        let size = little_endian(bytes, &mut at, "LZ4 block header")?;
        if size == 0 {
            break;
        }
        let stored = size & 0x8000_0000 != 0;
        let length = (size & 0x7fff_ffff) as usize;
        if length == 0 || length > max_length {
            return Err(DecodeError::Format("LZ4 block length"));
        }
        let block = bytes
            .get(at..at + length)
            .ok_or(DecodeError::Format("short LZ4 block"))?;
        at += length;
        if flags & 16 != 0
            && little_endian(bytes, &mut at, "LZ4 block checksum")? != XxHash32::oneshot(0, block)
        {
            return Err(DecodeError::Checksum);
        }
        let output = &mut page[filled..];
        let decoded = if stored {
            output
                .get_mut(..length)
                .ok_or(DecodeError::Format("decoded frame length"))?
                .copy_from_slice(block);
            length
        } else {
            lz4_flex::block::decompress_into(block, output)
                .map_err(|_| DecodeError::Format("compressed frame"))?
        };
        if decoded == 0 {
            return Err(DecodeError::Format("empty LZ4 block"));
        }
        filled += decoded;
    }
    if filled != page.len() {
        return Err(DecodeError::Format("decoded frame length"));
    }
    if flags & 4 != 0
        && little_endian(bytes, &mut at, "LZ4 content checksum")? != XxHash32::oneshot(0, page)
    {
        return Err(DecodeError::Checksum);
    }
    if at != bytes.len() {
        return Err(DecodeError::Format("LZ4 trailing bytes"));
    }
    Ok(())
}

fn little_endian(bytes: &[u8], at: &mut usize, part: &'static str) -> Result<u32, DecodeError> {
    let value = bytes
        .get(*at..)
        .and_then(|rest| rest.first_chunk())
        .ok_or(DecodeError::Format(part))?;
    *at += value.len();
    Ok(u32::from_le_bytes(*value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use lz4_flex::frame::{BlockMode, BlockSize, FrameDecoder, FrameEncoder, FrameInfo};
    use std::io::{Cursor, Read, Write};

    const BLOCK: usize = 64 * 1024;

    fn noise(length: usize) -> Vec<u8> {
        let mut state = 7_u32;
        std::iter::repeat_with(|| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        })
        .take(length)
        .collect()
    }

    /// One frame of `parts`, each in a block of its own.
    fn frame(info: FrameInfo, parts: &[&[u8]]) -> Vec<u8> {
        let mut encoder = FrameEncoder::with_frame_info(info, Vec::new());
        for part in parts {
            encoder.write_all(part).unwrap();
            encoder.flush().unwrap();
        }
        encoder.finish().unwrap()
    }

    fn infos(length: usize) -> impl Iterator<Item = FrameInfo> {
        (0..8).map(move |bits| {
            FrameInfo::new()
                .block_mode(BlockMode::Independent)
                .block_size(BlockSize::Max64KB)
                .block_checksums(bits & 1 != 0)
                .content_checksum(bits & 2 != 0)
                .content_size((bits & 4 != 0).then_some(length as u64))
        })
    }

    fn decoded(bytes: &[u8], length: usize) -> Option<Vec<u8>> {
        let mut page = vec![0xa5; length];
        decode_frame(bytes, &mut page, BLOCK).ok().map(|()| page)
    }

    /// What the library's streaming decoder reads from `bytes`, if they are one
    /// whole frame of `length` bytes. The frame appended here only decodes when
    /// the first one is complete and ends exactly where `bytes` do.
    fn streamed(bytes: &[u8], length: usize) -> Option<Vec<u8>> {
        let next = frame(FrameInfo::new(), &[b"next"]);
        let mut decoder = FrameDecoder::new(Cursor::new([bytes, &next].concat()));
        let mut page = vec![0; length];
        decoder.read_exact(&mut page).ok()?;
        let ended = decoder.read(&mut [0]).ok()? == 0;
        let consumed = decoder.get_ref().position() == bytes.len() as u64;
        let mut after = [0; 4];
        decoder.read_exact(&mut after).ok()?;
        (ended && consumed && &after == b"next").then_some(page)
    }

    /// What a reader decodes if exactly `bytes` are the frame before the next one.
    fn read(bytes: &[u8], length: usize) -> Option<Vec<u8>> {
        let next = frame(FrameInfo::new(), &[b"next"]);
        let mut found = Vec::new();
        read_frame(&mut Cursor::new([bytes, &next].concat()), &mut found, BLOCK).ok()?;
        (found == bytes).then(|| decoded(&found, length))?
    }

    #[test]
    fn whole_frames_decode_into_the_page() {
        for length in [512, 4096, 65_536] {
            let noise = noise(length);
            let text: Vec<u8> = b"a row; ".iter().copied().cycle().take(length).collect();
            let zeros = vec![0; length];
            for page in [&noise, &text, &zeros] {
                for info in infos(length) {
                    for split in [length, length / 3] {
                        let (first, rest) = page.split_at(split);
                        let bytes = frame(info.clone(), &[first, rest]);
                        assert_eq!(decoded(&bytes, length).as_ref(), Some(page));
                        assert_eq!(streamed(&bytes, length).as_ref(), Some(page));
                        assert_eq!(read(&bytes, length).as_ref(), Some(page));
                        // A page holds exactly what the frame holds.
                        assert_eq!(decoded(&bytes, length - 1), None);
                        assert_eq!(decoded(&bytes, length + 1), None);
                    }
                }
            }
        }
    }

    #[test]
    fn damaged_frames_decode_only_where_the_streaming_decoder_does() {
        const LENGTH: usize = 512;
        let mut page = noise(LENGTH);
        page[LENGTH / 4..LENGTH * 3 / 4].fill(9);
        let (mut accepted, mut refused) = (0, 0);
        for info in infos(LENGTH) {
            let whole = frame(info, &[&page[..200], &page[200..]]);
            let mut check = |bytes: &[u8]| {
                let expected = streamed(bytes, LENGTH);
                assert_eq!(decoded(bytes, LENGTH), expected);
                assert_eq!(read(bytes, LENGTH), expected);
                match expected {
                    Some(_) => accepted += 1,
                    None => refused += 1,
                }
            };
            check(&whole);
            check(&[whole.as_slice(), &[0]].concat());
            for at in 0..whole.len() {
                check(&whole[..at]);
                for mask in [1, 0x80, 0xff] {
                    let mut damaged = whole.clone();
                    damaged[at] ^= mask;
                    check(&damaged);
                }
            }
        }
        // Damage in stored bytes passes when the frame has no checksum.
        assert!(accepted > 8 && refused > 1000, "{accepted} {refused}");
    }

    #[test]
    fn only_bounded_independent_blocks_are_read() {
        let page = noise(4096);
        let info = FrameInfo::new().block_mode(BlockMode::Independent);
        let large = frame(info.clone().block_size(BlockSize::Max256KB), &[&page]);
        let mut output = vec![0; page.len()];
        assert!(matches!(
            decode_frame(&large, &mut output, BLOCK),
            Err(DecodeError::Limit)
        ));
        decode_frame(&large, &mut output, 4 * BLOCK).unwrap();
        assert_eq!(output, page);
        let linked = info
            .block_mode(BlockMode::Linked)
            .block_size(BlockSize::Max64KB);
        assert_eq!(decoded(&frame(linked, &[&page]), page.len()), None);
    }
}
