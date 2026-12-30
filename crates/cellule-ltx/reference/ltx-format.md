<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# LTX file format

Look up the bytes of an LTX version 3 file, and of the bundle that Cellule packs LTX
files into.

An LTX file holds the SQLite pages that a range of transactions changed. The format
comes from [superfly/ltx](https://github.com/superfly/ltx) v0.5.2, and
[ltx.rs](../src/ltx.rs) implements it. Integers are **big-endian** unless a table says
otherwise.

```text
 offset
      0  ┌────────────────────────┐
         │ Header                 │  100 bytes
    100  ├────────────────────────┤
         │ Page header            │  6 bytes   ┐
         │ Compressed size        │  4 bytes   ├ once per page
         │ Compressed page        │  variable  ┘
         ├────────────────────────┤
         │ Empty page header      │  6 zero bytes, ends the pages
         ├────────────────────────┤
         │ Page index             │  varints, then a u64 length
         ├────────────────────────┤
         │ Trailer                │  16 bytes
         └────────────────────────┘
```

A file is named after its first and last transaction, as 16 hexadecimal digits each:
`0000000000000001-0000000000000040.ltx`.

## Header

| Offset | Size | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | Magic | ASCII `LTX1` |
| 4 | 4 | Flags | `1 << 1` turns database checksums off. Other bits are invalid. |
| 8 | 4 | PageSize | A power of two from 512 to 65,536 |
| 12 | 4 | Commit | Database size after the transactions, in pages |
| 16 | 8 | MinTXID | First transaction, at least 1 |
| 24 | 8 | MaxTXID | Last transaction, not below MinTXID |
| 32 | 8 | Timestamp | Signed, in milliseconds since the Unix epoch |
| 40 | 8 | PreApplyChecksum | Database checksum before the file is applied |
| 48 | 8 | WALOffset | Signed. Where the captured frames start in the WAL. |
| 56 | 8 | WALSize | Signed. How many WAL bytes were captured. |
| 64 | 4 | WALSalt1 | WAL salt |
| 68 | 4 | WALSalt2 | WAL salt |
| 72 | 8 | NodeID | Set by the writer |
| 80 | 20 | Reserved | Written as zero |

- A file with `MinTXID` 1 is a **snapshot**. It holds every page, and its
  PreApplyChecksum is 0.
- Any other file needs a PreApplyChecksum, unless the flag turns checksums off. Then
  the field must be 0.
- A WAL size or salt requires a WAL offset.

## Pages

| Offset | Size | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | Pgno | SQLite page number, at least 1 |
| 4 | 2 | Flags | `1 << 0` marks the block layout. Other bits are invalid. |

| Layout | Flag | After the page header |
| --- | --- | --- |
| Block, LTX v0.5.2 | 1 | A 4-byte compressed size, then one raw LZ4 block |
| Frame, LTX v0.5.1 and older | 0 | One LZ4 frame, with no size field |

A reader must accept both layouts. The
[crate guide](../README.md#file-compatibility) says who writes which.

- Page numbers increase through the file and never exceed `Commit`.
- A snapshot starts at page 1 and skips nothing but the lock page.
- The **lock page** is never written, because SQLite reserves it. Its number is
  `0x40000000 / PageSize + 1`.

## Page index

The index lets a reader fetch one page without reading the file:

```text
uvarint(Pgno)  uvarint(offset)  uvarint(size)     once per page, in page order
uvarint(0)                                        end of the list
u64            length of everything above, without this field
```

`offset` counts from the start of the file to the page header. `size` covers the page
header, the size field if there is one, and the compressed bytes. A `uvarint` is
Go's unsigned varint: 7 bits a byte, lowest first, with the high bit set on every
byte but the last.

## Trailer

| Offset | Size | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 8 | PostApplyChecksum | Database checksum after the file is applied, or 0 with checksums off |
| 8 | 8 | FileChecksum | Always present |

An empty database, with `Commit` 0, has a PostApplyChecksum of exactly `1 << 63`.

## Checksums

Both kinds use CRC-64/GO-ISO, whose value for the ASCII text `123456789` is
`0xb90956c775a41001`. Every stored checksum also has its highest bit set, so it is
never 0.

```text
FLAG         = 1 << 63
page(n, d)   = FLAG | crc64(u32(n) ++ d)
database     = FLAG, then for each page except the lock page: FLAG | (database ^ page(n, d))
file         = FLAG | crc64(all bytes up to FileChecksum, with each page uncompressed)
```

- The file checksum reads the page data before compression, and never the compressed
  bytes. It does include the headers, size fields, index and PostApplyChecksum.
- Decoding a whole file checks its file checksum. It can check the database checksum
  only for a snapshot, because only a snapshot has every page.
- Cellule turns database checksums off when it captures and compacts. Its Raft images
  carry a separate SHA-256 digest.

## Bundles

Cellule can pack the level 0 files of many cells into one object, with one transaction
in each file. A bundle copies the files unchanged, then lists them in a footer. Its own
integers are **little-endian**:

```text
┌──────────────────────┐
│ LTX files            │  one after another, unchanged
├──────────────────────┤
│ Footer row           │  u16 name length, cell name in UTF-8,
│ …                    │  u64 epoch, u64 TXID, u64 offset, u64 length
├──────────────────────┤
│ Checksum             │  u64 CRC-64/GO-ISO, without the high bit
│ Footer length        │  u32
│ Magic                │  ASCII CLB1
└──────────────────────┘
```

The checksum covers the whole object except itself. The rows must cover the files
exactly, and each row must match its file's header. [bundle.rs](../src/bundle.rs) is
the only reader and writer. Litestream cannot read a bundle.

## Read a file

```rust
use cellule_ltx::ltx;

let file = ltx::decode_file(&bytes)?; // checks the layout and the checksums
println!("{} pages up to transaction {}", file.pgnos.len(), file.header.max_txid);
```

Use `ltx::decode_file_bounded` with `DecodeLimits` for bytes that you do not trust.
