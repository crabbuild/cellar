// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = (7 + payload.len() as u32).to_le_bytes().to_vec();
    bytes.extend([kind, 9, 0]);
    bytes.extend(payload);
    bytes
}

fn exchange(server: &mut Server, op: u8, payload: &[u8]) -> Result<Vec<u8>> {
    let mut reply = Vec::new();
    server.feed(&frame(op, payload), &mut reply)?;
    Ok(reply)
}

#[test]
fn links_round_trip_as_opaque_guest_text_and_keep_their_qids() -> Result<()> {
    let input = Input::private(vec![])?;
    let mut server = Server::new(input.clone());
    server.bind(1, ROOT).unwrap();
    let body = b"\x01\0\0\0\x01\0l\x04\0../t\0\0\0\0";
    let created = exchange(&mut server, 16, body)?;
    assert_eq!((created[4], created[7]), (17, QT_SYMLINK));
    assert_eq!(
        exchange(&mut server, 16, body)?,
        frame(7, &17u32.to_le_bytes())
    );
    let walk = exchange(&mut server, 110, b"\x01\0\0\0\x02\0\0\0\x01\0\x01\0l")?;
    assert_eq!(&walk[9..], &created[7..]);
    let stat = exchange(&mut server, 24, b"\x02\0\0\0\xff\xff\0\0\0\0\0\0")?;
    assert_eq!(&stat[15..28], &created[7..]);
    assert_eq!(&stat[28..32], &0o120777u32.to_le_bytes());
    assert_eq!(&stat[56..64], &4u64.to_le_bytes());
    let list = exchange(&mut server, 40, b"\x01\0\0\0\0\0\0\0\0\0\0\0\0\x01\0\0")?;
    assert!(list.ends_with(b"\x0a\x01\0l"));
    assert_eq!(
        exchange(&mut server, 12, b"\x02\0\0\0\0\0\0\0")?,
        frame(7, &40u32.to_le_bytes())
    );
    assert_eq!(
        exchange(&mut server, 74, b"\x01\0\0\0\x01\0l\x01\0\0\0\x01\0m")?,
        frame(75, &[])
    );
    let read = frame(23, b"\x04\0../t");
    assert_eq!(exchange(&mut server, 22, &2u32.to_le_bytes())?, read);
    let committed = input.contents()?;
    assert_eq!(committed, vec![("/m".into(), b"../t".to_vec())]);
    let restored = Input::private(committed)?;
    let mut next = Server::new(restored.clone());
    next.bind(1, ROOT).unwrap();
    assert_eq!(
        exchange(&mut next, 110, b"\x01\0\0\0\x02\0\0\0\x01\0\x01\0m")?[9],
        QT_SYMLINK
    );
    assert_eq!(exchange(&mut next, 22, &2u32.to_le_bytes())?, read);
    assert_eq!(
        exchange(&mut next, 76, b"\x01\0\0\0\x01\0m\0\0\0\0")?,
        frame(77, &[])
    );
    assert!(restored.contents()?.is_empty());
    Ok(())
}

#[test]
fn link_creation_obeys_grants_record_validation_and_byte_budget() -> Result<()> {
    for bad in [vec![], vec![0], vec![255], vec![b'x'; 4096]] {
        assert!(Input::private(vec![("/l".into(), bad)]).is_err());
    }
    assert!(Input::private(vec![("/l".into(), vec![b'x']), ("l".into(), vec![])]).is_err());
    assert!(Input::private(vec![("/l".into(), vec![b'x']), ("l/y".into(), vec![])]).is_err());
    let body = b"\x01\0\0\0\x01\0l\x04\0../t\0\0\0\0";
    let mut frozen = Server::new(Input::new([("file".into(), Bytes::new())])?);
    frozen.bind(1, ROOT).unwrap();
    assert_eq!(
        exchange(&mut frozen, 16, body)?,
        frame(7, &READ_ONLY.to_le_bytes())
    );
    let private = Input::private(vec![("a".into(), vec![0; share::MAX - 3])])?;
    let mut server = Server::new(private.clone());
    server.bind(1, ROOT).unwrap();
    assert_eq!(
        exchange(&mut server, 16, body)?,
        frame(7, &28u32.to_le_bytes())
    );
    assert_eq!(private.contents()?.len(), 1);
    Ok(())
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

#[test]
fn hard_links_share_io_and_survive_rename_replacement_and_unlink() -> Result<()> {
    let input = Input::private(vec![("a".into(), b"hi".to_vec())])?;
    let mut server = Server::new(input.clone());
    server.bind(1, ROOT).unwrap();
    server.bind(2, 1).unwrap();
    let mut send = |op, payload: &[u8]| exchange(&mut server, op, payload);
    let link = b"\x01\0\0\0\x02\0\0\0\x01\0b";
    assert_eq!(send(70, link)?, frame(71, &[]));
    assert_eq!(send(70, link)?, frame(7, &17u32.to_le_bytes()));
    let b = send(110, b"\x01\0\0\0\x03\0\0\0\x01\0\x01\0b")?;
    let stat = send(24, b"\x02\0\0\0\xff\xff\0\0\0\0\0\0")?;
    assert_eq!(&stat[15..28], &b[9..]);
    assert_eq!(&stat[40..48], &2u64.to_le_bytes());
    let listing = send(40, b"\x01\0\0\0\0\0\0\0\0\0\0\0\0\x01\0\0")?;
    assert_eq!(&listing[11..24], &listing[36..49]);
    assert_eq!(
        send(118, b"\x03\0\0\0\0\0\0\0\0\0\0\0\x02\0\0\0ok")?[4],
        119
    );
    let read = b"\x02\0\0\0\0\0\0\0\0\0\0\0\x02\0\0\0";
    assert_eq!(send(116, read)?, frame(117, b"\x02\0\0\0ok"));
    // Renaming onto a second name for the same inode preserves both names.
    assert_eq!(send(74, b"\x01\0\0\0\x01\0a\x01\0\0\0\x01\0b")?[4], 75);
    assert_eq!(send(76, b"\x01\0\0\0\x01\0a\0\0\0\0")?[4], 77);
    assert_eq!(send(116, read)?, frame(117, b"\x02\0\0\0ok"));
    assert_eq!(send(70, b"\x01\0\0\0\x03\0\0\0\x01\0c")?[4], 71);
    let mut saved = input.contents()?;
    saved.sort();
    assert_eq!(
        saved,
        vec![("//c//b".into(), vec![]), ("b".into(), b"ok".to_vec())]
    );
    let next = Input::private(saved)?;
    {
        let mut files = next.files.lock().unwrap();
        let owner = tree::walk(&files, ROOT, "b").unwrap();
        let alias = tree::walk(&files, ROOT, "c").unwrap();
        assert_eq!(tree::inode(&files, alias), owner);
        let d = tree::create(&mut files, ROOT, "d", File::Private(vec![1])).unwrap();
        tree::rename(&mut files, d, ROOT, "b").unwrap();
        assert_eq!(tree::links(&files, owner), 1);
    }
    let mut records = next.contents()?;
    records.sort();
    assert_eq!(
        records,
        vec![("b".into(), vec![1]), ("c".into(), b"ok".to_vec())]
    );
    Ok(())
}

#[test]
fn hard_links_cannot_escape_grants_form_cycles_or_double_charge_data() -> Result<()> {
    for record in [
        "//b//absent",
        "//b//dir",
        "//b//b",
        "//b//a//other",
        "//../b//a",
        "//a//a",
    ] {
        assert!(Input::private(vec![
            ("a".into(), vec![]),
            ("dir/".into(), vec![]),
            (record.into(), vec![])
        ])
        .is_err());
    }
    assert!(Input::private(vec![("a".into(), vec![]), ("//b//a".into(), vec![1])]).is_err());
    assert!(Input::private(vec![("//b//c".into(), vec![]), ("//c//b".into(), vec![])]).is_err());
    let mut frozen = Server::new(Input::new([("a".into(), Bytes::new())])?);
    frozen.bind(1, ROOT).unwrap();
    frozen.bind(2, 1).unwrap();
    assert_eq!(
        exchange(&mut frozen, 70, b"\x01\0\0\0\x02\0\0\0\x01\0b")?,
        frame(7, &READ_ONLY.to_le_bytes())
    );
    let input = Input::private(vec![("full".into(), vec![0; share::MAX])])?;
    {
        let mut files = input.files.lock().unwrap();
        assert!(tree::link(&mut files, ROOT, ROOT, "cycle").is_err());
        for i in 1..128 {
            tree::link(&mut files, ROOT, i, &format!("alias{i}")).unwrap();
        }
        assert_eq!(tree::link(&mut files, ROOT, 1, "extra"), Err(28));
        assert_eq!(tree::links(&files, 1), 128);
        share::change(&mut files, 0, 0, Some(b"x"))?;
        assert!(share::change(&mut files, 0, share::MAX, Some(b"x")).is_err());
    }
    let saved = input.contents()?;
    assert_eq!(
        saved.iter().map(|(_, b)| b.len()).sum::<usize>(),
        share::MAX
    );
    assert_eq!(Input::private(saved)?.contents()?.len(), 128);
    Ok(())
}

#[test]
fn detached_link_fids_cannot_resurrect_an_unlinked_file() -> Result<()> {
    let input = Input::private(vec![("/a".into(), b"../opaque".to_vec())])?;
    let mut server = Server::new(input.clone());
    server.bind(1, ROOT).unwrap();
    server.bind(2, 1).unwrap();
    let link = b"\x01\0\0\0\x02\0\0\0\x01\0b";
    assert_eq!(exchange(&mut server, 70, link)?, frame(71, &[]));
    let walk = exchange(&mut server, 110, b"\x01\0\0\0\x03\0\0\0\x01\0\x01\0b")?;
    assert_eq!(walk[9], QT_SYMLINK);
    for name in *b"ab" {
        let mut request = *b"\x01\0\0\0\x01\0a\0\0\0\0";
        request[6] = name;
        assert_eq!(exchange(&mut server, 76, &request)?, frame(77, &[]));
    }
    assert_eq!(
        exchange(&mut server, 22, &3u32.to_le_bytes())?,
        frame(23, b"\x09\0../opaque")
    );
    assert_eq!(
        exchange(&mut server, 70, link)?,
        frame(7, &NOT_FOUND.to_le_bytes())
    );
    assert!(input.contents()?.is_empty());
    Ok(())
}
