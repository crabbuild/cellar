// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

const MAGIC: &[u8; 8] = b"KWSNAP1\n";
const BLOCK: usize = 65536;
const RECORD: usize = BLOCK + 4;

const SIZE: usize = 1 << 20;
const BANNER: &str = "Linux version 7.3.8+ (unkernel@unkernel) (Ubuntu clang version 22.1.8 (++20260714014902+ca7933e47d3a-1~exp1~20260714135019.80), LLD 22.1.8 (https://github.com/llvm/llvm-project.git 7e959b5dadcfdde3162f33655eb8ee05d0817873)) #bdb9ff8723eb Tue Dec  8 09:12:39 UTC 2026";

fn sample() -> Result<Checkpoint> {
    let mut ram = vec![0; SIZE];
    ram[BLOCK - 1..BLOCK + 1].copy_from_slice(&[1, 2]);
    ram[BANNER_ADDRESS..BANNER_ADDRESS + BANNER.len()].copy_from_slice(BANNER.as_bytes());
    ram[SIZE - 1] = 19;
    Ok(Checkpoint {
        memory: Memory::decode(&mut ram.as_slice(), SIZE, None)?,
        monotonic: 123456789,
        cid: 3,
        max: 4096,
        template_charge: None,
    })
}

fn read(data: &[u8]) -> Result<Checkpoint> {
    decode(data, Sha256::digest(data).into(), SIZE, None, BANNER, 1)
}

fn change(artifact: &[u8], edit: impl FnOnce(&mut serde_json::Value)) -> Result<Vec<u8>> {
    let n = u32::from_le_bytes(artifact[8..12].try_into()?) as usize;
    let mut h = serde_json::from_slice(&artifact[12..12 + n])?;
    edit(&mut h);
    let json = serde_json::to_vec(&h)?;
    let mut result = MAGIC.to_vec();
    result.extend_from_slice(&u32::try_from(json.len())?.to_le_bytes());
    result.extend_from_slice(&json);
    result.extend_from_slice(&artifact[12 + n..]);
    Ok(result)
}

#[test]
fn sparse_exchange_preserves_pages_and_normalizes_legacy_up_metadata() -> Result<()> {
    let before = sample()?;
    let bytes = encode(&before, 1, None)?;
    assert!(bytes.len() < 5 * BLOCK);
    let after = read(&bytes)?;
    assert_eq!(before.memory, after.memory);
    assert_eq!(before.monotonic, after.monotonic);
    assert_eq!(before.cid, after.cid);
    assert_eq!(before.max, after.max);
    let up = change(&bytes, |h| {
        h.as_object_mut().unwrap().remove("cpus");
        h["devices"]["vsock"]["rxMax"] = 32448.into();
    })?;
    let restored = read(&up)?;
    assert_eq!(restored.max, 32448 - 44);
    assert_eq!(read(&encode(&restored, 1, None)?)?.max, restored.max);
    Ok(())
}

#[test]
fn refuses_unrepresentable_devices_inputs_and_machine_state() -> Result<()> {
    let bytes = encode(&sample()?, 1, None)?;
    for (key, value) in [
        ("cpus", "2"),
        ("memoryBytes", "65536"),
        ("memory64", "true"),
        ("version", "2"),
        ("inputBytes", "1"),
        ("monotonicMs", "-1"),
        ("fingerprint", "\"another kernel\""),
        ("consoleSize", "1"),
        ("ttys", "[{}]"),
        ("disks", "[{}]"),
        ("chunks", "4294967295"),
        ("devices", r#"{"vsock":{"guestCid":3,"rxMax":44}}"#),
        ("devices", r#"{"vsock":{"guestCid":3,"rxMax":65537}}"#),
        (
            "devices",
            r#"{"vsock":{"guestCid":3,"rxMax":2048},"network":null}"#,
        ),
        (
            "devices",
            r#"{"vsock":{"guestCid":3,"rxMax":2048,"mounts":[]}}"#,
        ),
    ] {
        let modified = change(&bytes, |h| h[key] = serde_json::from_str(value).unwrap())?;
        assert!(read(&modified).is_err(), "accepted {key}={value}");
    }
    Ok(())
}

#[test]
fn refuses_unpinned_truncated_overlapping_and_trailing_data() -> Result<()> {
    let bytes = encode(&sample()?, 1, None)?;
    assert!(decode(&bytes, [0; 32], SIZE, None, BANNER, 1).is_err());
    for end in [0, 7, 8, 11, 12, 15, bytes.len() - 1] {
        assert!(read(&bytes[..end]).is_err());
    }
    let mut invalid = bytes.to_vec();
    invalid.push(0);
    assert!(read(&invalid).is_err());
    let first = 12 + u32::from_le_bytes(bytes[8..12].try_into()?) as usize;
    for (i, index) in [(0, u32::MAX), (1, 0), (2, 16)] {
        let mut data = bytes.to_vec();
        let offset = first + i * RECORD;
        data[offset..offset + 4].copy_from_slice(&index.to_le_bytes());
        assert!(read(&data).is_err());
    }
    let mut bad_banner = bytes.to_vec();
    bad_banner[first + 2 * RECORD + 4 + BANNER_ADDRESS % BLOCK] ^= 1;
    assert!(read(&bad_banner).is_err());
    Ok(())
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn exported_slices_retain_their_memory_charge() -> Result<()> {
    use crate::unkernel::{governor::test_account, RuntimeLimits};
    let account = test_account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
    let bytes = encode(&sample()?, 1, Some(account.clone()))?;
    let slice = bytes.slice(..8);
    drop(bytes);
    assert!(Pages::new(Some(account.clone())).grow(SIZE).is_err());
    drop(slice);
    Pages::new(Some(account)).grow(SIZE)
}

#[test]
fn zstd_templates_pin_the_frame_and_bound_decoding() -> Result<()> {
    let before = sample()?;
    let raw = encode(&before, 1, None)?;
    let frame = compress(raw.clone(), None)?;
    assert!(frame.starts_with(ZSTD) && frame.len() < raw.len());
    assert_eq!(read(&frame)?.memory, before.memory);
    assert!(decode(&frame, Sha256::digest(&raw).into(), SIZE, None, BANNER, 1).is_err());
    assert!(read(&frame[..frame.len() - 1]).is_err());
    assert!(read(&[frame.as_ref(), frame.as_ref()].concat()).is_err());
    assert!(read(&[frame.as_ref(), &[0]].concat()).is_err());
    assert!(expand(&frame, raw.len() - 1, None).is_err());
    let streamed = zstd::stream::encode_all(raw.as_ref(), 1)?;
    assert_eq!(read(&streamed)?.memory, before.memory);
    Ok(())
}

#[test]
fn smp_requires_matching_topology_and_banner() -> Result<()> {
    let mut ram = vec![0; SIZE];
    ram[0xfeec0..0xfeec0 + BANNER.len()].copy_from_slice(BANNER.as_bytes());
    let mut state = sample()?;
    state.memory = Memory::decode(&mut ram.as_slice(), SIZE, None)?;
    for cpus in [2, 8, 16] {
        let bytes = encode(&state, cpus, None)?;
        let missing = change(&bytes, |h| {
            h.as_object_mut().unwrap().remove("cpus");
        })?;
        let frame = compress(bytes.clone(), None)?;
        let restore = |data: &[u8], count| {
            decode(data, Sha256::digest(data).into(), SIZE, None, BANNER, count)
        };
        assert!(restore(&missing, cpus).is_err());
        for raw in [bytes, frame] {
            assert_eq!(restore(&raw, cpus)?.memory, state.memory);
            for other in [1, 3, 17] {
                assert!(restore(&raw, other).is_err());
            }
        }
    }
    Ok(())
}
