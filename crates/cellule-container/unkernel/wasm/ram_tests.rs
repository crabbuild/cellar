// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use wasmtime::{Config, Engine, MemoryType};

fn memory() -> Result<SharedMemory> {
    let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
    Ok(SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?)
}

#[test]
fn all_alignments_and_tails_preserve_adjacent_bytes() -> Result<()> {
    let memory = memory()?;
    let bytes = Ram::from(&memory);
    // SAFETY: this test is the sole user of this allocation. All reads
    // and writes finish synchronously before the next access.
    let exclusive = unsafe { Ram::exclusive(&memory) };
    let payload: Vec<u8> = (0..8193).map(|n| (n * 31 + 57) as u8).collect();
    for ram in [bytes, exclusive] {
        for at in 4088..4096 {
            for len in (0..=40).chain([255, 256, 4095, 4096, 4097, 8193]) {
                let input = &payload[..len];
                bytes.put(at - 1, &vec![0xac; len + 2])?;
                ram.put(at, input)?;
                let mut expected = vec![0xac];
                expected.extend_from_slice(input);
                expected.push(0xac);
                assert_eq!(bytes.read(at - 1, len + 2)?, expected);
                let mut out = vec![0xac; len + 2];
                ram.read_into(at, &mut out[1..len + 1])?;
                assert_eq!(out, expected);
                assert_eq!(ram.read(at, len)?, input);
            }
        }
    }
    Ok(())
}

#[test]
fn split_packets_and_dirty_ranges_validate_before_touching_memory() -> Result<()> {
    let data = memory()?;
    let flags = memory()?;
    // SAFETY: this thread exclusively owns the memory and no VM is running.
    for ram in [Ram::from(&data), unsafe { Ram::exclusive(&data) }] {
        let end = data.data_size();
        let dirty = Ram::from(&flags);
        dirty.put(0, &[0; 16])?;
        ram.write(Some(&flags), 4095, &[1; 4098])?;
        assert_eq!(dirty.read(0, 4)?, [1, 1, 1, 0]);
        ram.put(end - 64, &[0x34; 64])?;
        let first = [0x78; 19];
        let second = [0xa3; 45];
        assert!(ram.put_pair(end - 63, &first, &second).is_err());
        assert!(ram.write(Some(&flags), end - 63, &[11; 64]).is_err());
        assert_eq!(dirty.read(15, 1)?, [0]);
        assert_eq!(ram.read(end - 64, 64)?, [0x34; 64]);
        ram.put_pair(end - 64, &first, &second)?;
        assert_eq!(ram.read(end - 64, 19)?, first);
        assert_eq!(ram.read(end - 45, 45)?, second);
        ram.put(end, &[])?;
        assert!(ram.read(end, 0)?.is_empty());
        assert!(ram.read(end, usize::MAX).is_err());
        assert!(ram.put(usize::MAX, &[]).is_err());
        let mut output = [23; 17];
        assert!(ram.read_into(end - 16, &mut output).is_err());
        assert_eq!(output, [23; 17]);
    }
    Ok(())
}

#[test]
fn shared_access_uses_only_bytes_even_for_an_aligned_page() -> Result<()> {
    let memory = memory()?;
    let ram = Ram::from(&memory);
    let page = ram.region(0, 4096)?;
    let (_, words, _) = ram.split(page);
    assert!(words.is_empty());
    // SAFETY: the allocation has no other users during this test.
    let solo = unsafe { Ram::exclusive(&memory) };
    let (prefix, words, suffix) = solo.split(solo.region(3, 4096)?);
    assert!(!words.is_empty());
    assert_eq!(
        prefix.len() + std::mem::size_of_val(words) + suffix.len(),
        4096
    );
    Ok(())
}
