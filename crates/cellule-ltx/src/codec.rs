// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Streaming LTX v0.5.2 encoder and backward-compatible decoder.

use crate::bounded_ltx::decode_frame;
use crate::error::{Error, Result};
use crate::ltx::{
    checksum_page, lock_pgno, Crc64, Header, PageHeader, Trailer, CHECKSUM_SIZE, HEADER_SIZE,
    PAGE_HEADER_FLAG_SIZE, PAGE_HEADER_SIZE, TRAILER_SIZE,
};
use crate::CHECKSUM_FLAG;
use std::io::{Read, Write};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DecoderState {
    Header,
    Pages,
    Close,
    Closed,
}

/// The largest block that an LZ4 frame can announce. No page needs that much memory.
const LARGEST_FRAME_BLOCK: usize = 4 * 1024 * 1024;

/// How a file stores its pages. Each form keeps its working memory across
/// pages, because one page is much smaller than either needs.
enum PageCompressor {
    LegacyFrame(lz4_flex::frame::FrameEncoder<Vec<u8>>),
    SizedBlock(crate::lz4_block::Compressor),
}

pub(crate) struct Decoder<R> {
    pub(crate) reader: R,
    state: DecoderState,
    pub(crate) header: Header,
    pub(crate) trailer: Trailer,
    hash: Crc64,
    rolling_checksum: u64,
    /// The compressed bytes that were read last.
    stored: Vec<u8>,
}

impl<R: Read> Decoder<R> {
    pub(crate) fn new(reader: R) -> Self {
        Self {
            reader,
            state: DecoderState::Header,
            header: Header::default(),
            trailer: Trailer::default(),
            hash: Crc64::new(),
            rolling_checksum: 0,
            stored: Vec::new(),
        }
    }

    pub(crate) fn decode_header(&mut self) -> Result<()> {
        if self.state != DecoderState::Header {
            return Err(Error::LTXCorrupted);
        }
        let mut bytes = [0; HEADER_SIZE];
        self.reader.read_exact(&mut bytes)?;
        self.header = Header::parse(&bytes)?;
        self.header.validate()?;
        self.hash.update(&bytes);
        if !self.header.no_checksum() {
            self.rolling_checksum = CHECKSUM_FLAG;
        }
        self.state = DecoderState::Pages;
        Ok(())
    }

    pub(crate) fn decode_page(&mut self, data: &mut [u8]) -> Result<Option<PageHeader>> {
        if self.state == DecoderState::Close {
            return Ok(None);
        }
        if self.state != DecoderState::Pages || data.len() != self.header.page_size as usize {
            return Err(Error::LTXCorrupted);
        }

        let mut header_bytes = [0; PAGE_HEADER_SIZE];
        self.reader.read_exact(&mut header_bytes)?;
        let page = PageHeader::parse(&header_bytes)?;
        self.hash.update(&header_bytes);
        if page.is_zero() {
            self.state = DecoderState::Close;
            return Ok(None);
        }
        page.validate()?;

        if page.flags & PAGE_HEADER_FLAG_SIZE != 0 {
            let mut size_bytes = [0; 4];
            self.reader.read_exact(&mut size_bytes)?;
            self.hash.update(&size_bytes);
            let compressed_size = u32::from_be_bytes(size_bytes) as usize;
            if compressed_size > crate::lz4_block::compress_bound(data.len()) {
                return Err(Error::LTXCorrupted);
            }
            self.stored.resize(compressed_size, 0);
            self.reader.read_exact(&mut self.stored)?;
            let n = lz4_flex::block::decompress_into(&self.stored, data)
                .map_err(|_| Error::LTXCorrupted)?;
            if n != data.len() {
                return Err(Error::LTXCorrupted);
            }
        } else {
            decode_frame(
                &mut self.reader,
                &mut self.stored,
                data,
                LARGEST_FRAME_BLOCK,
            )
            .map_err(|_| Error::LTXCorrupted)?;
        }

        self.hash.update(data);
        if self.header.is_snapshot()
            && !self.header.no_checksum()
            && page.pgno != lock_pgno(self.header.page_size)
        {
            self.rolling_checksum =
                CHECKSUM_FLAG | (self.rolling_checksum ^ checksum_page(page.pgno, data));
        }
        Ok(Some(page))
    }

    pub(crate) fn close(&mut self) -> Result<()> {
        if self.state == DecoderState::Closed {
            return Ok(());
        }
        if self.state != DecoderState::Close {
            return Err(Error::LTXCorrupted);
        }

        let mut remaining = Vec::new();
        self.reader.read_to_end(&mut remaining)?;
        if remaining.len() < 8 + TRAILER_SIZE {
            return Err(Error::LTXCorrupted);
        }

        let trailer_offset = remaining.len() - TRAILER_SIZE;
        let size_offset = trailer_offset - 8;
        let index_size = u64::from_be_bytes(
            remaining[size_offset..trailer_offset]
                .try_into()
                .map_err(|_| Error::LTXCorrupted)?,
        ) as usize;
        if index_size != size_offset {
            return Err(Error::LTXCorrupted);
        }
        verify_page_index(&remaining[..size_offset])?;

        self.trailer = Trailer::parse(&remaining[trailer_offset..])?;
        self.trailer.validate(self.header)?;
        self.hash
            .update(&remaining[..remaining.len() - CHECKSUM_SIZE]);
        if CHECKSUM_FLAG | self.hash.sum64() != self.trailer.file_checksum {
            return Err(Error::ChecksumMismatch);
        }
        if self.header.is_snapshot()
            && !self.header.no_checksum()
            && self.rolling_checksum != self.trailer.post_apply_checksum
        {
            return Err(Error::ChecksumMismatch);
        }

        self.state = DecoderState::Closed;
        Ok(())
    }
}

pub(crate) struct Encoder<W> {
    pub(crate) writer: W,
    pub(crate) header: Header,
    pub(crate) trailer: Trailer,
    hash: Crc64,
    /// The page index as the file will hold it. Pages arrive in its order.
    index: Vec<u8>,
    compressor: PageCompressor,
    bytes_written: u64,
    previous_page_number: u32,
    header_written: bool,
    closed: bool,
}

impl<W: Write> Encoder<W> {
    pub(crate) fn new_legacy(writer: W) -> Self {
        Self::new(writer, PageCompressor::LegacyFrame(legacy_frames()))
    }

    pub(crate) fn new_block(writer: W) -> Self {
        Self::new(
            writer,
            PageCompressor::SizedBlock(crate::lz4_block::Compressor::default()),
        )
    }

    fn new(writer: W, compressor: PageCompressor) -> Self {
        Self {
            writer,
            header: Header::default(),
            trailer: Trailer::default(),
            hash: Crc64::new(),
            index: Vec::new(),
            compressor,
            bytes_written: 0,
            previous_page_number: 0,
            header_written: false,
            closed: false,
        }
    }

    pub(crate) fn encode_header(&mut self, header: Header) -> Result<()> {
        if self.header_written || self.closed {
            return Err(Error::LTXCorrupted);
        }
        header.validate()?;
        self.header = header;
        let bytes = header.marshal();
        self.write_hashed(&bytes)?;
        self.header_written = true;
        Ok(())
    }

    pub(crate) fn encode_page(&mut self, mut page: PageHeader, data: &[u8]) -> Result<()> {
        if !self.header_written
            || self.closed
            || page.pgno > self.header.commit
            || data.len() != self.header.page_size as usize
        {
            return Err(Error::LTXCorrupted);
        }
        page.validate()?;
        let lock_page = lock_pgno(self.header.page_size);
        if page.pgno == lock_page {
            return Err(Error::LTXCorrupted);
        }

        if self.header.is_snapshot() {
            if self.previous_page_number == 0 && page.pgno != 1 {
                return Err(Error::LTXCorrupted);
            }
            let expected = if self.previous_page_number == lock_page - 1 {
                self.previous_page_number + 2
            } else {
                self.previous_page_number + 1
            };
            if self.previous_page_number != 0 && page.pgno != expected {
                return Err(Error::LTXCorrupted);
            }
        } else if self.previous_page_number >= page.pgno {
            return Err(Error::LTXCorrupted);
        }

        let offset = self.bytes_written;
        match self.compressor {
            PageCompressor::LegacyFrame(_) if page.flags != 0 => return Err(Error::LTXCorrupted),
            PageCompressor::LegacyFrame(_) => {}
            PageCompressor::SizedBlock(_) => page.flags |= PAGE_HEADER_FLAG_SIZE,
        }
        self.write_hashed(&page.marshal())?;
        match &mut self.compressor {
            PageCompressor::LegacyFrame(encoder) => {
                encoder.get_mut().clear();
                encoder.write_all(data)?;
                encoder.try_finish().map_err(|_| Error::LTXCorrupted)?;
                let frame = encoder.get_ref();
                self.writer.write_all(frame)?;
                self.bytes_written += frame.len() as u64;
            }
            PageCompressor::SizedBlock(compressor) => {
                let block = compressor.compress(data);
                let size = u32::try_from(block.len()).map_err(|_| Error::LTXCorrupted)?;
                self.write_hashed(&size.to_be_bytes())?;
                self.writer.write_all(&block)?;
                self.bytes_written += block.len() as u64;
            }
        }
        self.hash.update(data);

        self.previous_page_number = page.pgno;
        write_uvarint(&mut self.index, u64::from(page.pgno));
        write_uvarint(&mut self.index, offset);
        write_uvarint(&mut self.index, self.bytes_written - offset);
        Ok(())
    }

    pub(crate) fn close(&mut self, post_apply_checksum: u64) -> Result<()> {
        if !self.header_written || self.closed {
            return Err(Error::LTXCorrupted);
        }

        self.write_hashed(&[0; PAGE_HEADER_SIZE])?;
        let index_offset = self.bytes_written;
        let mut index = std::mem::take(&mut self.index);
        write_uvarint(&mut index, 0);
        self.write_hashed(&index)?;
        self.write_hashed(&(self.bytes_written - index_offset).to_be_bytes())?;

        self.trailer.post_apply_checksum = post_apply_checksum;
        self.hash.update(&post_apply_checksum.to_be_bytes());
        self.trailer.file_checksum = CHECKSUM_FLAG | self.hash.sum64();
        self.trailer.validate(self.header)?;
        if self.header.commit == 0 && post_apply_checksum != CHECKSUM_FLAG {
            return Err(Error::LTXCorrupted);
        }
        self.writer.write_all(&self.trailer.marshal())?;
        self.bytes_written += TRAILER_SIZE as u64;
        self.closed = true;
        Ok(())
    }

    fn write_hashed(&mut self, bytes: &[u8]) -> Result<()> {
        self.writer.write_all(bytes)?;
        self.hash.update(bytes);
        self.bytes_written += bytes.len() as u64;
        Ok(())
    }
}

/// The pre-v0.5.2 Go encoder uses independent 64 KiB blocks and writes a
/// content checksum. Litestream's legacy decoder expects the resulting
/// eight-byte frame trailer (end mark + checksum).
fn legacy_frames() -> lz4_flex::frame::FrameEncoder<Vec<u8>> {
    let frame_info = lz4_flex::frame::FrameInfo::new()
        .block_size(lz4_flex::frame::BlockSize::Max64KB)
        .block_mode(lz4_flex::frame::BlockMode::Independent)
        .content_checksum(true);
    lz4_flex::frame::FrameEncoder::with_frame_info(frame_info, Vec::new())
}

fn verify_page_index(bytes: &[u8]) -> Result<()> {
    visit_page_index(bytes, |_, _, _| {})
}

/// Decodes a page index into its `(pgno, frame_offset, frame_size)` entries.
/// The index is varint triples terminated by a `pgno == 0` marker; each entry
/// locates one page's whole frame (header plus LZ4 body) at `frame_offset` in
/// the file, `frame_size` bytes long. Paged restore builds its page map from
/// these, so it can range-read one frame without the object.
pub(crate) fn decode_page_index(bytes: &[u8]) -> Result<Vec<(u32, u64, u64)>> {
    let mut entries = Vec::new();
    visit_page_index(bytes, |page_number, offset, size| {
        entries.push((page_number as u32, offset, size));
    })?;
    Ok(entries)
}

fn visit_page_index(bytes: &[u8], mut entry: impl FnMut(u64, u64, u64)) -> Result<()> {
    let mut position = 0;
    loop {
        let page_number = read_uvarint(bytes, &mut position)?;
        if page_number == 0 {
            break;
        }
        let offset = read_uvarint(bytes, &mut position)?;
        let size = read_uvarint(bytes, &mut position)?;
        entry(page_number, offset, size);
    }
    if position != bytes.len() {
        return Err(Error::LTXCorrupted);
    }
    Ok(())
}

/// Decodes one page frame — the `[header][optional 4-byte size][LZ4 body]` a
/// page-index entry locates — into `page_size` bytes, standalone from the
/// sequential [`Decoder`]. It reads the same two page encodings the decoder
/// does (a sized LZ4 block or a legacy LZ4 frame), so paged restore serves a
/// single ranged-read frame without materializing the object.
/// Decodes the frame that a page index says holds `pgno`. The frame names
/// its own page, so a wrong index entry or offset is an error, not another
/// page's bytes served as this one.
pub(crate) fn decode_page_frame_of(frame: &[u8], page_size: usize, pgno: u32) -> Result<Vec<u8>> {
    let header = frame.get(..PAGE_HEADER_SIZE).ok_or(Error::LTXCorrupted)?;
    if PageHeader::parse(header)?.pgno != pgno {
        return Err(Error::LTXCorrupted);
    }
    decode_page_frame(frame, page_size)
}

pub(crate) fn decode_page_frame(frame: &[u8], page_size: usize) -> Result<Vec<u8>> {
    let mut reader = std::io::Cursor::new(frame);
    let mut header_bytes = [0; PAGE_HEADER_SIZE];
    reader.read_exact(&mut header_bytes)?;
    let page = PageHeader::parse(&header_bytes)?;
    if page.is_zero() {
        return Err(Error::LTXCorrupted);
    }
    page.validate()?;

    let mut data = vec![0u8; page_size];
    if page.flags & PAGE_HEADER_FLAG_SIZE != 0 {
        let mut size_bytes = [0; 4];
        reader.read_exact(&mut size_bytes)?;
        let compressed_size = u32::from_be_bytes(size_bytes) as usize;
        if compressed_size > crate::lz4_block::compress_bound(page_size) {
            return Err(Error::LTXCorrupted);
        }
        let mut compressed = vec![0; compressed_size];
        reader.read_exact(&mut compressed)?;
        let n = lz4_flex::block::decompress_into(&compressed, &mut data)
            .map_err(|_| Error::LTXCorrupted)?;
        if n != page_size {
            return Err(Error::LTXCorrupted);
        }
    } else {
        let mut decoder = lz4_flex::frame::FrameDecoder::new(&mut reader);
        decoder
            .read_exact(&mut data)
            .map_err(|_| Error::LTXCorrupted)?;
    }
    Ok(data)
}

fn read_uvarint(bytes: &[u8], position: &mut usize) -> Result<u64> {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = *bytes.get(*position).ok_or(Error::LTXCorrupted)?;
        *position += 1;
        if byte < 0x80 {
            if shift >= 64 || (shift == 63 && byte > 1) {
                return Err(Error::LTXCorrupted);
            }
            return Ok(value | (u64::from(byte) << shift));
        }
        value |= u64::from(byte & 0x7f) << shift;
        shift += 7;
        if shift >= 70 {
            return Err(Error::LTXCorrupted);
        }
    }
}

fn write_uvarint(bytes: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        bytes.push(value as u8 | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ltx::{HEADER_FLAG_NO_CHECKSUM, VERSION};
    use crate::TXID;

    #[test]
    fn a_page_frame_does_not_depend_on_the_pages_before_it() {
        const PAGE: usize = 4096;
        let mut state = 1_u32;
        let noise: Vec<u8> = std::iter::repeat_with(|| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        })
        .take(PAGE)
        .collect();
        let text: Vec<u8> = b"one row of text, "
            .iter()
            .copied()
            .cycle()
            .take(PAGE)
            .collect();
        let mixed = [&noise[..PAGE / 2], &text[..PAGE / 2]].concat();
        let zeros = vec![0; PAGE];

        let mut encoder = Encoder::new_legacy(Vec::new());
        // A page seen before would match itself in a table that kept it.
        let pages = [&noise, &text, &noise, &zeros, &mixed, &text, &mixed, &zeros];
        encoder
            .encode_header(Header {
                version: VERSION,
                flags: HEADER_FLAG_NO_CHECKSUM,
                page_size: PAGE as u32,
                commit: pages.len() as u32,
                min_txid: TXID(2),
                max_txid: TXID(2),
                ..Header::default()
            })
            .unwrap();
        for (pgno, page) in (1..).zip(pages) {
            let at = encoder.writer.len() + PAGE_HEADER_SIZE;
            encoder
                .encode_page(PageHeader { pgno, flags: 0 }, page)
                .unwrap();
            let mut fresh = legacy_frames();
            fresh.write_all(page).unwrap();
            assert_eq!(encoder.writer[at..], fresh.finish().unwrap(), "page {pgno}");
        }
    }
}
