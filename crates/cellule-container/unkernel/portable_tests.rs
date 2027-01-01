// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn checkpoints_interoperate_with_rustcrypto() -> Result<()> {
    use aes_gcm::{aead::Aead, aead::Payload, Aes256Gcm, KeyInit};
    for sparse in [false, true] {
        let codec = || Codec {
            relative_to: None,
            account: None,
            key: [3; 32],
            binding: b"test-cell".to_vec(),
            size: 8192,
            sparse,
        };
        let snapshot = Checkpoint {
            template_charge: None,
            memory: crate::unkernel::wasm::Memory::decode(&mut &[7; 8192][..], 8192, None)?,
            monotonic: 128,
            cid: 3,
            max: 32404,
        };
        let nonce = [u8::from(sparse); 12];
        let artifact = codec().seal(&snapshot, nonce)?;
        let cipher = Aes256Gcm::new(&codec().key.into());
        let compressed = cipher
            .decrypt(
                &nonce.into(),
                Payload {
                    msg: &artifact[HEADER..],
                    aad: &codec().binding,
                },
            )
            .expect("RustCrypto must authenticate the new envelope");
        let other = [u8::from(sparse) + 2; 12];
        let mut reference = MAGIC.to_vec();
        reference.extend(other);
        reference.extend(
            cipher
                .encrypt(
                    &other.into(),
                    Payload {
                        msg: &compressed,
                        aad: &codec().binding,
                    },
                )
                .expect("seal reference envelope"),
        );
        let restored = codec().open(reference)?;
        assert_eq!(restored.memory, snapshot.memory);
        assert_eq!(restored.max, snapshot.max);
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn fragmented_checkpoint_crosses_multiple_compression_windows() -> Result<()> {
    let mut raw = vec![0u8; 4096 * 513];
    for (i, page) in raw.chunks_mut(4096).enumerate().step_by(2) {
        page.fill((i % 251) as u8 + 1);
    }
    for sparse in [true, false] {
        let codec = || Codec {
            relative_to: None,
            account: None,
            key: [6; 32],
            binding: b"fragmented".to_vec(),
            size: raw.len(),
            sparse,
        };
        let state = Checkpoint {
            template_charge: None,
            memory: crate::unkernel::wasm::Memory::decode(&mut &raw[..], raw.len(), None)?,
            monotonic: 43,
            cid: 12,
            max: 4096,
        };
        let encoded = codec().seal(&state, [u8::from(sparse); 12])?;
        assert!(encoded.starts_with(if sparse { ZSTD_MAGIC } else { MAGIC }));
        let decoded = codec().open(encoded.clone())?;
        let mut restored = Vec::new();
        decoded.memory.encode(&mut restored)?;
        assert_eq!(restored, raw);
        if sparse {
            let base = codec().open_base(encoded)?;
            restored.clear();
            base.memory.encode(&mut restored)?;
            assert_eq!(restored, raw);
        }
    }
    Ok(())
}

#[test]
fn sparse_frames_require_one_bounded_authenticated_stream() -> Result<()> {
    use aes_gcm::{aead::Aead, aead::Payload, Aes256Gcm, KeyInit};
    let codec = Codec {
        relative_to: None,
        account: None,
        key: [5; 32],
        binding: b"workspace".to_vec(),
        size: 2 << 20,
        sparse: true,
    };
    let raw = vec![13; codec.size];
    let state = Checkpoint {
        template_charge: None,
        memory: crate::unkernel::wasm::Memory::decode(&mut raw.as_slice(), raw.len(), None)?,
        monotonic: 49,
        cid: 8,
        max: 2048,
    };
    let base = Arc::new(Checkpoint {
        template_charge: None,
        memory: crate::unkernel::wasm::Memory::decode(&mut std::io::repeat(0), raw.len(), None)?,
        monotonic: 43,
        cid: 8,
        max: 2048,
    });
    let other_base = codec.clone().delta("other", &base);
    let codec = codec.delta("base", &base);
    let encoded = codec.clone().seal(&state, [10; 12])?;
    assert!(encoded.starts_with(ZSTD_MAGIC));
    assert_eq!(codec.clone().open(encoded.clone())?.memory, state.memory);
    assert!(codec.clone().open_base(encoded.clone()).is_err());
    assert!(other_base.open(encoded.clone()).is_err());
    let mut changed = encoded.clone();
    changed[..MAGIC.len()].copy_from_slice(MAGIC);
    let error = codec
        .clone()
        .open(changed)
        .err()
        .context("accepted relabelled frame")?;
    assert!(error.to_string().contains("authentication"));
    let mut other = codec.clone();
    other.sparse = false;
    assert!(other.validate(&encoded).is_err());
    let mut damaged = encoded;
    damaged[HEADER] ^= 1;
    assert!(codec.clone().open(damaged).is_err());

    // Seal malformed frames with the correct test key so failures exercise
    // the bounded reader after the authentication check.
    let frame = |window| -> Result<Vec<u8>> {
        let mut writer = zstd::stream::write::Encoder::new(Vec::new(), 1)?;
        writer.window_log(window)?;
        Ok(codec.encode(&state, writer)?.finish()?)
    };
    let data = frame(WINDOW_LOG)?;
    let mut aad = codec.binding.clone();
    aad.extend_from_slice(ZSTD_MAGIC);
    let cipher = Aes256Gcm::new(&codec.key.into());
    let artifact = |id: u8, msg: &[u8]| {
        let nonce = [id; 12];
        let mut bytes = ZSTD_MAGIC.to_vec();
        bytes.extend(nonce);
        bytes.extend(
            cipher
                .encrypt(&nonce.into(), Payload { msg, aad: &aad })
                .expect("test envelope"),
        );
        bytes
    };
    assert_eq!(
        codec.clone().open(artifact(11, &data))?.memory,
        state.memory
    );
    for (id, invalid) in [
        data[..data.len() - 1].to_vec(),
        [data.as_slice(), &[0]].concat(),
        data.repeat(2),
        frame(WINDOW_LOG + 1)?,
    ]
    .iter()
    .enumerate()
    {
        let bytes = artifact(12 + id as u8, invalid);
        assert!(codec.clone().open(bytes.clone()).is_err(), "frame {id}");
        assert!(codec.clone().open_base(bytes).is_err(), "base {id}");
    }
    Ok(())
}

#[test]
fn restored_workspace_charges_one_sparse_backing() -> Result<()> {
    use crate::unkernel::{governor::test_account, wasm::Memory, ResourceLimit, RuntimeLimits};
    let account = test_account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
    let codec = || Codec {
        relative_to: None,
        key: [3; 32],
        binding: b"restore".to_vec(),
        account: Some(account.clone()),
        size: 1 << 20,
        sparse: true,
    };
    let mut payload = vec![17; 1 << 20];
    payload[256 << 10..512 << 10].fill(0);
    let state = Checkpoint {
        memory: Memory::decode(&mut payload.as_slice(), payload.len(), None)?,
        monotonic: 128,
        cid: 3,
        max: 2048,
        template_charge: None,
    };
    let bytes = codec().seal(&state, [4; 12])?;
    let mut saved = codec().open_base(bytes.clone())?;
    saved.memory.freeze()?;
    assert_eq!(saved.memory.retained(), 768 << 10);
    let mut restored = Vec::new();
    saved.memory.encode(&mut restored)?;
    assert_eq!(restored, payload);
    let error = codec()
        .open_base(bytes.clone())
        .err()
        .expect("two bases cannot fit");
    assert_eq!(error.downcast_ref(), Some(&ResourceLimit::CheckpointMemory));
    drop(saved);
    let mut damaged = bytes.clone();
    damaged[HEADER] ^= 1;
    assert!(codec().open_base(damaged).is_err());
    let mut next = codec().open_base(bytes)?;
    next.memory.freeze()?;
    Ok(())
}

#[test]
fn sealed_state_is_bounded_and_bound_to_the_host_configuration() -> Result<()> {
    let codec = || Codec {
        relative_to: None,
        account: None,
        key: [3; 32],
        binding: b"test-cell".to_vec(),
        size: 4096,
        sparse: false,
    };
    let snapshot = Checkpoint {
        template_charge: None,
        memory: crate::unkernel::wasm::Memory::decode(&mut &[4; 4096][..], 4096, None)?,
        monotonic: 128,
        cid: 3,
        max: 2048,
    };
    let mut bytes = codec().seal(&snapshot, [9; 12])?;
    let restored = codec().open(bytes.clone())?;
    assert_eq!(restored.memory, snapshot.memory);
    assert_eq!(
        (restored.monotonic, restored.cid, restored.max),
        (128, 3, 2048)
    );
    let mut other = codec();
    other.binding.push(1);
    assert!(other.open(bytes.clone()).is_err());
    assert!(codec().open(bytes[..HEADER].to_vec()).is_err());
    bytes[HEADER] ^= 1;
    assert!(codec().open(bytes).is_err());
    let mut large = MAGIC.to_vec();
    large.resize(10000, 0);
    assert!(codec().open(large).is_err());
    Ok(())
}
