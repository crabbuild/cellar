// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;

fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = (7 + payload.len() as u32).to_le_bytes().to_vec();
    bytes.extend([kind, 9, 0]);
    bytes.extend(payload);
    bytes
}

#[test]
fn bounded_flat_names_and_stable_receipts() -> Result<()> {
    let file = |name: &str| (name.to_owned(), Bytes::from_static(b"data"));
    for name in [".", "..", "../file", "/host", "", "a\0b"] {
        assert!(Input::new([file(name)]).is_err());
    }
    assert!(Input::new([file("file"), file("file")]).is_err());
    let left = Input::new([file("one"), file("two")])?;
    let right = Input::new([file("two"), file("one")])?;
    assert_eq!(left.digest, right.digest);
    assert_ne!(left.digest, Input::new([file("other")])?.digest);
    Ok(())
}

#[test]
fn fragmented_requests_walk_read_and_reject_writes() -> Result<()> {
    let mut server = Server::new(Input::new([("x".into(), Bytes::from_static(b"abcd"))])?);
    let version = frame(100, b"\0\0\x01\0\x08\09P2000.L");
    let mut replies = Vec::new();
    server.feed(&version[..4], &mut replies)?;
    assert!(replies.is_empty());
    server.feed(&version[4..], &mut replies)?;
    assert_eq!(replies, frame(101, &version[7..]));
    replies.clear();
    let attach = frame(104, b"\x01\0\0\0\xff\xff\xff\xff\0\0\x03\0fs1\0\0\0\0");
    let walk = frame(110, b"\x01\0\0\0\x02\0\0\0\x01\0\x01\0x");
    server.feed(&[attach, walk].concat(), &mut replies)?;
    assert_eq!(replies[4], 105);
    assert_eq!(replies[24], 111);
    replies.clear();
    let read = frame(116, b"\x02\0\0\0\x01\0\0\0\0\0\0\0\x02\0\0\0");
    server.feed(&read, &mut replies)?;
    assert_eq!(replies, frame(117, b"\x02\0\0\0bc"));
    replies.clear();
    server.feed(&frame(118, &[2, 0, 0, 0]), &mut replies)?;
    assert_eq!(replies, frame(7, &READ_ONLY.to_le_bytes()));
    server.reset();
    replies.clear();
    server.feed(&read, &mut replies)?;
    assert_eq!(replies, frame(7, &NOT_FOUND.to_le_bytes()));
    assert!(server.feed(&[0; 7], &mut replies).is_err());
    Ok(())
}

#[test]
fn private_files_allow_sparse_writes_but_enforce_the_share_cap() -> Result<()> {
    let input = Input::private(vec![("x".into(), vec![1, 2])])?;
    let mut server = Server::new(input.clone());
    server.bind(2, 1).unwrap();
    let mut payload = 2u32.to_le_bytes().to_vec();
    payload.extend(4u64.to_le_bytes());
    payload.extend(2u32.to_le_bytes());
    payload.extend([7, 8]);
    let mut reply = Vec::new();
    server.feed(&frame(118, &payload), &mut reply)?;
    assert_eq!(reply, frame(119, &2u32.to_le_bytes()));
    payload[4..12].copy_from_slice(&(8u64 << 20).to_le_bytes());
    reply.clear();
    server.feed(&frame(118, &payload), &mut reply)?;
    assert_eq!(reply, frame(7, &28u32.to_le_bytes()));
    assert_eq!(
        input.contents()?,
        vec![("x".into(), vec![1, 2, 0, 0, 7, 8])]
    );
    Ok(())
}

#[cfg(unix)]
#[test]
#[allow(clippy::disallowed_methods)]
fn host_grants_pin_the_original_file_and_reject_links() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let file = directory.path().join("x");
    std::fs::write(&file, b"abc")?;
    std::os::unix::fs::symlink("x", directory.path().join("link"))?;
    let root = std::fs::File::open(directory.path())?;
    for name in ["..", "../x", "link", "."] {
        assert!(Input::live(&root, &[name.to_owned()], true).is_err());
    }
    let input = Input::live(&root, &["x".into()], true)?;
    let old = directory.path().join("old");
    std::fs::rename(&file, &old)?;
    std::fs::write(&file, b"new")?;
    super::share::change(&mut input.files.lock().unwrap(), 0, 0, Some(b"xyz"))?;
    assert_eq!(std::fs::read(old)?, b"xyz");
    assert_eq!(std::fs::read(file)?, b"new");
    Ok(())
}

#[test]
fn trees_validate_parents_and_directory_budgets() -> Result<()> {
    for name in ["a//b", "a/../b", "a/./b", "dir/", "/dir/x"] {
        assert!(Input::new([(name.into(), Bytes::new())]).is_err());
    }
    let file = |path: &str| (path.to_string(), Bytes::new());
    assert!(Input::new([file("root"), file("root/child")]).is_err());
    assert!(Input::new((0..128).map(|n| file(&format!("dir/{n}")))).is_err());
    assert!(Input::private(vec![("missing/file".to_string(), vec![])]).is_err());
    assert!(Input::private(vec![("dir/".to_string(), vec![1])]).is_err());
    let input = Input::new([file("a/b/c"), file("a/b/d")])?;
    let mut server = Server::new(input);
    server.bind(1, ROOT).unwrap();
    let mut replies = Vec::new();
    let walk = frame(110, b"\x01\0\0\0\x02\0\0\0\x03\0\x01\0a\x01\0b\x01\0d");
    server.feed(&walk, &mut replies)?;
    assert_eq!(replies[4], 111);
    assert_eq!(&replies[7..9], &[3, 0]);
    assert_eq!([replies[9], replies[22], replies[35]], [0x80, 0x80, 0]);
    assert_eq!(server.fids[&2], 2);
    Ok(())
}

#[test]
fn directory_mutations_preserve_qids_and_committed_tree() -> Result<()> {
    let input = Input::private(vec![])?;
    let mut server = Server::new(input.clone());
    server.bind(1, ROOT).unwrap();
    let mut send = |kind, body: &[u8]| -> Result<Vec<u8>> {
        let mut reply = Vec::new();
        server.feed(&frame(kind, body), &mut reply)?;
        Ok(reply)
    };
    let mkdir = send(72, b"\x01\0\0\0\x01\0a\0\0\0\0\0\0\0\0")?;
    assert_eq!(mkdir[4], 73);
    assert_eq!(mkdir[7], 0x80);
    let walk = send(110, b"\x01\0\0\0\x02\0\0\0\x01\0\x01\0a")?;
    assert_eq!(&mkdir[7..], &walk[9..]);
    let _ = send(110, b"\x02\0\0\0\x03\0\0\0\0\0")?;
    assert_eq!(
        send(14, b"\x03\0\0\0\x01\0x\0\0\0\0\0\0\0\0\0\0\0\0")?[4],
        15
    );
    assert_eq!(
        send(76, b"\x01\0\0\0\x01\0a\0\x02\0\0")?,
        frame(7, &39u32.to_le_bytes())
    );
    assert_eq!(
        send(74, b"\x01\0\0\0\x01\0a\x02\0\0\0\x01\0b")?,
        frame(7, &22u32.to_le_bytes())
    );
    assert_eq!(send(74, b"\x01\0\0\0\x01\0a\x01\0\0\0\x01\0b")?[4], 75);
    assert_eq!(
        send(118, b"\x03\0\0\0\0\0\0\0\0\0\0\0\x02\0\0\0hi")?[4],
        119
    );
    let listing = send(40, b"\x02\0\0\0\0\0\0\0\0\0\0\0\0\x01\0\0")?;
    assert_eq!(listing[4], 41);
    assert!(listing.ends_with(b"\x08\x01\0x"));
    let entries = input.contents()?;
    assert_eq!(
        entries,
        vec![("b/".into(), vec![]), ("b/x".into(), b"hi".to_vec())]
    );
    let loaded = Input::private(entries)?;
    let mut server = Server::new(loaded.clone());
    server.bind(2, 1).unwrap();
    let mut reply = Vec::new();
    server.feed(&frame(76, b"\x02\0\0\0\x01\0x\0\0\0\0"), &mut reply)?;
    assert_eq!(reply, frame(77, &[]));
    assert_eq!(loaded.contents()?, vec![("b/".into(), vec![])]);
    Ok(())
}
