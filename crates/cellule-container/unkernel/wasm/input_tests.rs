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

fn setattr(fid: u32, mask: u32, mode: u32, size: u64) -> Vec<u8> {
    let mut payload = Vec::new();
    for word in [fid, mask, mode, 0, 0] {
        payload.extend(word.to_le_bytes());
    }
    payload.extend(size.to_le_bytes());
    payload.extend([0; 32]);
    payload
}

fn attributes(server: &mut Server, fid: u32) -> Result<(u32, u64, u64)> {
    let mut request = fid.to_le_bytes().to_vec();
    request.extend(0x7ffu64.to_le_bytes());
    let stat = exchange(server, 24, &request)?;
    assert_eq!(stat[4], 25);
    Ok((
        u32::from_le_bytes(stat[28..32].try_into()?),
        u64::from_le_bytes(stat[40..48].try_into()?),
        u64::from_le_bytes(stat[56..64].try_into()?),
    ))
}

#[test]
fn modes_follow_inodes_across_link_promotion_and_reload() -> Result<()> {
    let input = Input::private(vec![
        ("dir/".into(), vec![]),
        ("dir/file".into(), b"abc".to_vec()),
        ("//other//dir/file".into(), vec![]),
    ])?;
    let mut server = Server::new(input.clone());
    for node in 0..=3 {
        server.bind(node as u32 + 1, node).unwrap();
    }
    assert_eq!(attributes(&mut server, 1)?, (0o40700, 3, 0));
    assert_eq!(attributes(&mut server, 2)?, (0o40700, 2, 0));
    assert_eq!(attributes(&mut server, 3)?, (0o100600, 2, 3));
    assert_eq!(
        exchange(&mut server, 26, &setattr(2, 1, 0o40750, 0))?,
        frame(27, &[])
    );
    assert_eq!(
        exchange(&mut server, 26, &setattr(4, 0x49, 0o751, 2))?,
        frame(27, &[])
    );
    assert_eq!(attributes(&mut server, 3)?, (0o100751, 2, 2));
    assert_eq!(attributes(&mut server, 4)?, (0o100751, 2, 2));
    assert_eq!(
        exchange(&mut server, 122, &3u32.to_le_bytes())?,
        frame(123, &[])
    );
    let rows = input.contents()?;
    assert_eq!(
        rows,
        vec![
            ("///750/dir/".into(), vec![]),
            ("///751/other".into(), b"ab".to_vec())
        ]
    );
    let mut restored = Server::new(Input::private(rows)?);
    restored.bind(2, 1).unwrap();
    restored.bind(3, 2).unwrap();
    assert_eq!(attributes(&mut restored, 2)?, (0o40750, 2, 0));
    assert_eq!(attributes(&mut restored, 3)?, (0o100751, 1, 2));
    Ok(())
}

#[test]
fn invalid_setattr_preserves_bytes_and_permissions() -> Result<()> {
    let input = Input::private(vec![("f".into(), b"abc".to_vec()), ("d/".into(), vec![])])?;
    let mut server = Server::new(input.clone());
    server.bind(1, 1).unwrap();
    server.bind(2, 2).unwrap();
    server.bind(3, ROOT).unwrap();
    for (fid, mask, mode, size, errno) in [
        (1, 9, 0o4755, 0, INVALID),
        (1, 9, 0o40700, 0, INVALID),
        (1, 9, 0o700, share::MAX as u64 + 1, 28),
        (1, 3, 0o700, 0, UNSUPPORTED),
        (2, 9, 0o750, 0, 21),
        (3, 1, 0o750, 0, READ_ONLY),
    ] {
        assert_eq!(
            exchange(&mut server, 26, &setattr(fid, mask, mode, size))?,
            frame(7, &errno.to_le_bytes())
        );
    }
    assert_eq!(attributes(&mut server, 1)?, (0o100600, 1, 3));
    assert_eq!(attributes(&mut server, 2)?, (0o40700, 2, 0));
    assert_eq!(
        input.contents()?,
        vec![("f".into(), b"abc".to_vec()), ("d/".into(), vec![])]
    );
    let mut frozen = Server::new(Input::new([("f".into(), Bytes::new())])?);
    frozen.bind(1, 1).unwrap();
    assert_eq!(
        exchange(&mut frozen, 26, &setattr(1, 1, 0o755, 0))?,
        frame(7, &READ_ONLY.to_le_bytes())
    );
    Ok(())
}

#[test]
fn statfs_counts_payload_once_and_retains_detached_charges() -> Result<()> {
    fn stats(server: &mut Server) -> Result<[u64; 5]> {
        let response = exchange(server, 8, &1u32.to_le_bytes())?;
        assert_eq!(response[4], 9);
        assert_eq!(u32::from_le_bytes(response[11..15].try_into()?), 4096);
        let mut result = [0; 5];
        for (i, field) in result.iter_mut().enumerate() {
            let p = 15 + i * 8;
            *field = u64::from_le_bytes(response[p..p + 8].try_into()?);
        }
        Ok(result)
    }
    let input = Input::private(vec![
        ("a".into(), vec![3; 4095]),
        ("b".into(), vec![4]),
        ("//c//a".into(), vec![]),
    ])?;
    let mut server = Server::new(input.clone());
    server.bind(1, ROOT).unwrap();
    assert_eq!(stats(&mut server)?, [2048, 2047, 2047, 129, 125]);
    for id in 1..=3 {
        tree::unlink(&mut input.files.lock().unwrap(), id, false).unwrap();
    }
    assert_eq!(stats(&mut server)?, [2048, 2047, 2047, 129, 125]);
    let mut fresh = Server::new(Input::private(input.contents()?)?);
    fresh.bind(1, ROOT).unwrap();
    assert_eq!(stats(&mut fresh)?, [2048, 2048, 2048, 129, 128]);
    let mut frozen = Server::new(Input::new([("a".into(), Bytes::from_static(b"file"))])?);
    frozen.bind(1, ROOT).unwrap();
    assert_eq!(stats(&mut frozen)?, [1, 0, 0, 2, 0]);
    Ok(())
}

#[test]
fn reject_invalid_mode_records() {
    for key in [
        "///7/x",
        "///7777/x",
        "///+77/x",
        "///888/x",
        "///600/x",
        "///700/d/",
        "///777/",
        "///777/../x",
        "///777//link",
        "///777///alias//target",
    ] {
        assert!(Input::private(vec![(key.into(), vec![])]).is_err(), "{key}");
    }
    assert!(Input::private(vec![("///755/x".into(), vec![]), ("x".into(), vec![])]).is_err());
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
    let mut live = Server::new(input.clone());
    live.bind(1, 1).unwrap();
    assert_eq!(
        exchange(&mut live, 26, &setattr(1, 9, 0o755, 0))?,
        frame(7, &READ_ONLY.to_le_bytes())
    );
    assert_eq!(std::fs::read(&file)?, b"abc");
    let read = b"\x01\0\0\0\x01\0\0\0\0\0\0\0\x08\0\0\0";
    assert_eq!(exchange(&mut live, 116, read)?, frame(117, b"\x02\0\0\0bc"));
    let old = directory.path().join("old");
    std::fs::rename(&file, &old)?;
    std::fs::write(&file, b"new")?;
    super::share::change(&mut input.files.lock().unwrap(), 0, 0, Some(b"xyz"))?;
    assert_eq!(exchange(&mut live, 116, read)?, frame(117, b"\x02\0\0\0yz"));
    assert_eq!(std::fs::read(old)?, b"xyz");
    assert_eq!(std::fs::read(file)?, b"new");
    Ok(())
}

#[cfg(unix)]
#[test]
#[allow(clippy::disallowed_methods)]
fn nested_grants_export_only_pinned_leaves_and_synthetic_parents() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let nested = dir.path().join("docs/été");
    std::fs::create_dir_all(&nested)?;
    for file in ["a", "b", "unlisted"] {
        std::fs::write(nested.join(file), file)?;
    }
    let root = std::fs::File::open(dir.path())?;
    let names = ["docs/été/a".into(), "docs/été/b".into()];
    let input = Input::live(&root, &names, true)?;
    let mut files = input.files.lock().unwrap();
    assert_eq!(files.len(), 4);
    let docs = tree::walk(&files, ROOT, "docs").unwrap();
    let child = tree::walk(&files, docs, "été").unwrap();
    assert_eq!(files[child - 1].1.mode(true), 0o40555);
    assert_eq!(tree::walk(&files, child, "unlisted"), Err(NOT_FOUND));
    let a = tree::walk(&files, child, "a").unwrap();
    let b = tree::walk(&files, child, "b").unwrap();
    let old = dir.path().join("moved");
    std::fs::rename(&nested, &old)?;
    std::fs::create_dir(&nested)?;
    std::fs::write(nested.join("a"), "replacement")?;
    share::change(&mut files, a - 1, 0, Some(b"original"))?;
    let mut data = Vec::new();
    files[b - 1].1.read_into(0, 2, &mut data)?;
    assert_eq!(data, b"b");
    assert_eq!(std::fs::read(old.join("a"))?, b"original");
    assert_eq!(std::fs::read(nested.join("a"))?, b"replacement");
    Ok(())
}

#[cfg(unix)]
#[test]
#[allow(clippy::disallowed_methods)]
fn nested_grants_check_each_component_and_count_shared_parents_once() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let nested = dir.path().join("dir");
    std::fs::create_dir(&nested)?;
    let root = std::fs::File::open(dir.path())?;
    let names: Vec<_> = (0..share::MAX_ENTRIES)
        .map(|i| format!("dir/{i}"))
        .collect();
    for name in &names {
        std::fs::write(dir.path().join(name), [])?;
    }
    assert!(Input::live(&root, &names, false).is_err());
    let input = Input::live(&root, &names[1..], false)?;
    assert_eq!(input.files.lock().unwrap().len(), share::MAX_ENTRIES);
    drop(input);
    std::os::unix::fs::symlink("dir", dir.path().join("alias"))?;
    std::os::unix::fs::symlink("0", nested.join("link"))?;
    std::fs::hard_link(nested.join("1"), nested.join("hard"))?;
    for name in [
        "dir",
        "alias/0",
        "dir/link",
        "dir/1",
        "dir/hard",
        "dir/0/x",
        "dir//0",
        "/dir/0",
        "dir/./0",
        "dir/../dir/0",
        "dir/0/",
    ] {
        assert!(Input::live(&root, &[name.into()], false).is_err(), "{name}");
    }
    assert!(Input::live(&root, &["dir/0".into(), "dir/0".into()], true).is_err());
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
    assert_eq!(server.fids[&2].id, 2);
    Ok(())
}

#[test]
fn expanded_private_tree_paginates_by_stable_slot_after_a_move() -> Result<()> {
    use crate::unkernel::ShareLimits;
    assert!(ShareLimits::new(0, 1).is_err());
    assert!(ShareLimits::new(4097, 1).is_err());
    assert!(ShareLimits::new(1, 0).is_err());
    assert!(ShareLimits::new(1, 65).is_err());
    let limits = ShareLimits::new(4096, 64)?;
    let mut entries = vec![("a/".into(), vec![]), ("b/".into(), vec![])];
    for i in 0..4094 {
        entries.push((format!("a/f{i:04}"), vec![i as u8]));
    }
    assert!(Input::private(entries.clone()).is_err());
    let input = Input::private_with_limits(entries, limits)?;
    let mut server = Server::new(input.clone());
    server.bind(1, 1).unwrap();
    let page = |server: &mut Server, after: u64| -> Result<_> {
        let mut request = 1u32.to_le_bytes().to_vec();
        request.extend(after.to_le_bytes());
        request.extend(29u32.to_le_bytes());
        let result = exchange(server, 40, &request)?;
        assert_eq!(result[4], 41);
        Ok(result)
    };
    let first = page(&mut server, 0)?;
    assert!(first.ends_with(b"f0000"));
    let cookie = u64::from_le_bytes(first[24..32].try_into()?);
    {
        let mut files = input.files.lock().unwrap();
        assert_eq!(
            tree::create(&mut files, ROOT, "extra", File::Directory(0o700)),
            Err(28)
        );
        tree::unlink(&mut files, 3, false).unwrap();
        tree::rename(&mut files, 1, 2, "renamed").unwrap();
        assert_eq!(tree::walk(&files, 1, ".."), Ok(2));
        assert_eq!(tree::walk(&files, 1, "f4093"), Ok(4096));
        assert_eq!(files.links(ROOT), 3);
        assert_eq!(files.links(2), 3);
        assert_eq!(files.links(3), 0);
        assert_eq!(files.used, 4094);
    }
    assert!(page(&mut server, cookie)?.ends_with(b"f0001"));
    assert!(page(&mut server, 4095)?.ends_with(b"f4093"));
    assert_eq!(page(&mut server, 4096)?, frame(41, &[0; 4]));
    let restored = Input::private_with_limits(input.contents()?, limits)?;
    assert_eq!(restored.files.lock().unwrap().used, 4093);
    Ok(())
}

#[test]
fn larger_shares_charge_each_private_inode_once_and_require_an_explicit_grant() -> Result<()> {
    use crate::unkernel::ShareLimits;
    let limits = ShareLimits::new(8, 9)?;
    let input = Input::private_with_limits(
        vec![
            ("a".into(), vec![42; share::MAX]),
            ("b".into(), vec![]),
            ("//c//a".into(), vec![]),
        ],
        limits,
    )?;
    {
        let mut files = input.files.lock().unwrap();
        assert_eq!(files.used, share::MAX);
        assert!(share::change(&mut files, 0, share::MAX, Some(b"x")).is_err());
        share::change(&mut files, 1, 1 << 20, None)?;
        assert!(share::change(&mut files, 1, 1 << 20, Some(b"x")).is_err());
        assert_eq!(
            tree::create(&mut files, ROOT, "l", File::Symlink("a".into())),
            Err(28)
        );
        tree::unlink(&mut files, 1, false).unwrap();
        assert_eq!(files.links(1), 1);
        assert_eq!(files.used, 9 << 20);
        share::change(&mut files, 0, 0, None)?;
        assert_eq!(files.used, 1 << 20);
        tree::create(&mut files, ROOT, "l", File::Symlink("c".into())).unwrap();
        assert_eq!(files.used, (1 << 20) + 1);
    }
    assert!(Input::private_with_limits(input.contents()?, ShareLimits::new(8, 1)?).is_err());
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
        vec![
            ("///000/b/".into(), vec![]),
            ("///000/b/x".into(), b"hi".to_vec())
        ]
    );
    let loaded = Input::private(entries)?;
    let mut server = Server::new(loaded.clone());
    server.bind(2, 1).unwrap();
    let mut reply = Vec::new();
    server.feed(&frame(76, b"\x02\0\0\0\x01\0x\0\0\0\0"), &mut reply)?;
    assert_eq!(reply, frame(77, &[]));
    assert_eq!(loaded.contents()?, vec![("///000/b/".into(), vec![])]);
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
        let d = tree::create(&mut files, ROOT, "d", File::Private(vec![1], 0o600)).unwrap();
        tree::rename(&mut files, d, ROOT, "b").unwrap();
        assert_eq!(files.links(owner), 1);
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
        assert_eq!(files.links(1), 128);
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

#[test]
fn batched_reads_and_partial_walk_failures_preserve_queued_replies() -> Result<()> {
    let mut server = Server::new(Input::new([("x".into(), Bytes::from_static(b"abcd"))])?);
    server.bind(1, ROOT).unwrap();
    server.bind(2, 1).unwrap();
    let read = frame(116, b"\x02\0\0\0\x01\0\0\0\0\0\0\0\x02\0\0\0");
    // The first component emits a QID. The second is truncated.
    let mut bad = frame(110, b"\x01\0\0\0\x03\0\0\0\x02\0\x01\0x\x03\0z");
    bad[5] = 17;
    let mut error = frame(7, &INVALID.to_le_bytes());
    error[5] = 17;
    let expected = frame(117, b"\x02\0\0\0bc");
    let batch = [read.clone(), bad, read].concat();
    for cut in 0..=batch.len() {
        let mut replies = vec![1, 2, 3];
        server.feed(&batch[..cut], &mut replies)?;
        server.feed(&batch[cut..], &mut replies)?;
        assert_eq!(&replies[..3], &[1, 2, 3]);
        assert_eq!(&replies[3..], [&expected[..], &error, &expected].concat());
        assert!(!server.fids.contains_key(&3));
        assert!(server.pending.is_empty());
    }
    Ok(())
}

#[test]
fn maximum_read_fits_exactly_and_excess_replies_leave_the_queue_intact() -> Result<()> {
    let bytes = Bytes::from(vec![0xab; LIMIT]);
    let mut server = Server::new(Input::new([("x".into(), bytes)])?);
    server.bind(1, 1).unwrap();
    let read = frame(116, b"\x01\0\0\0\0\0\0\0\0\0\0\0\xff\xff\xff\xff");
    let mut replies = Vec::new();
    for _ in 0..16 {
        server.feed(&read, &mut replies)?;
    }
    assert_eq!(replies.len(), 1 << 20);
    assert!(server.feed(&read, &mut replies).is_err());
    assert_eq!(replies.len(), 1 << 20);
    let (frames, tail) = replies.as_chunks::<LIMIT>();
    assert!(tail.is_empty());
    for reply in frames {
        assert_eq!(&reply[..4], &(LIMIT as u32).to_le_bytes());
        assert_eq!(&reply[4..7], &[117, 9, 0]);
        assert_eq!(&reply[7..11], &((LIMIT - 11) as u32).to_le_bytes());
        assert!(reply[11..].iter().all(|&b| b == 0xab));
    }
    Ok(())
}

#[test]
fn a_nearly_full_reply_queue_accepts_only_fitting_messages() -> Result<()> {
    let mut server = Server::new(Input::new([("x".into(), Bytes::from_static(b"abcd"))])?);
    server.bind(1, 1).unwrap();
    let read = frame(116, b"\x01\0\0\0\0\0\0\0\0\0\0\0\x04\0\0\0");
    let mut replies = Vec::with_capacity(REPLY_LIMIT);
    replies.resize(REPLY_LIMIT - 11, 7);
    let initial = replies.capacity();
    assert!(server.feed(&read, &mut replies).is_err());
    assert_eq!(replies.capacity(), initial);
    assert_eq!(replies.len(), REPLY_LIMIT - 11);
    assert!(replies.iter().all(|b| *b == 7));
    // A read of an unknown fid produces an 11-byte error.
    server.feed(&frame(116, &2u32.to_le_bytes()), &mut replies)?;
    assert_eq!(
        &replies[REPLY_LIMIT - 11..],
        frame(7, &NOT_FOUND.to_le_bytes())
    );
    Ok(())
}

#[test]
fn truncating_large_files_releases_storage_and_preserves_link_identity() -> Result<()> {
    let input = Input::private(vec![
        ("a".into(), vec![42; 1 << 20]),
        ("//b//a".into(), vec![]),
        ("c".into(), vec![7; 1 << 20]),
    ])?;
    let mut server = Server::new(input.clone());
    for (fid, name) in [(1, "b"), (2, "c")] {
        let id = tree::walk(&input.files.lock().unwrap(), ROOT, name).unwrap();
        server.bind(fid, id).unwrap();
    }
    assert_eq!(
        exchange(&mut server, 26, &setattr(1, 8, 0, 12))?,
        frame(27, &[])
    );
    assert_eq!(
        exchange(&mut server, 26, &setattr(2, 8, 0, 0))?,
        frame(27, &[])
    );
    let entries = input.contents()?;
    let a = entries.iter().find(|(name, _)| name == "a").unwrap();
    let c = entries.iter().find(|(name, _)| name == "c").unwrap();
    assert_eq!(a.1, [42; 12]);
    assert!(a.1.capacity() <= 4096);
    assert!(c.1.is_empty() && c.1.capacity() <= 4096);
    assert!(entries.iter().any(|(name, _)| name == "//b//a"));
    Ok(())
}

#[test]
fn private_write_handles_overlap_sparse_gaps_and_rejected_growth() -> Result<()> {
    let mut files = tree::build(
        vec![("f".into(), File::Private(b"abcdef".to_vec(), 0o640))],
        false,
    )?;
    share::change(&mut files, 0, 2, Some(b"XY"))?;
    share::change(&mut files, 0, 5, Some(b"123"))?;
    share::change(&mut files, 0, 10, Some(b"!"))?;
    share::change(&mut files, 0, share::MAX, Some(&[]))?;
    assert!(share::change(&mut files, 0, share::MAX, Some(b"x")).is_err());
    assert!(share::change(&mut files, 0, usize::MAX, Some(b"x")).is_err());
    let File::Private(bytes, mode) = &files[0].1 else {
        anyhow::bail!("missing private inode")
    };
    assert_eq!(bytes, b"abXYe123\0\0!");
    assert_eq!(*mode, 0o640);
    Ok(())
}

#[cfg(unix)]
#[test]
#[allow(clippy::disallowed_methods)] // Synchronous test fixture on the test thread.
fn directory_mount_freezes_names_and_rejects_links_and_overflow() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = std::fs::File::open(tmp.path())?;
    std::fs::create_dir_all(tmp.path().join("dir/empty"))?;
    let leaf = tmp.path().join("dir/.leaf");
    std::fs::write(&leaf, b"old")?;
    let mount = Input::directory(&root, false)?;
    assert!(mount.live && !mount.writable && !mount.create);
    let moved = tmp.path().join("moved");
    std::fs::rename(&leaf, &moved)?;
    std::fs::write(&leaf, b"new")?;
    let snapshot = mount.files.lock().unwrap();
    assert_eq!(snapshot.len(), 3);
    assert_eq!(snapshot[1].0, "dir/.leaf");
    let mut bytes = Vec::new();
    snapshot[1].1.read_into(0, 3, &mut bytes)?;
    assert_eq!(bytes, b"old");
    assert_eq!(snapshot[2].0, "dir/empty");
    drop(snapshot);
    let alias = tmp.path().join("link");
    std::os::unix::fs::symlink("dir", &alias)?;
    assert!(Input::directory(&root, true).is_err());
    std::fs::remove_file(&alias)?;
    std::fs::hard_link(&leaf, &alias)?;
    assert!(Input::directory(&root, false).is_err());
    std::fs::remove_file(&alias)?;
    for i in 0..128 {
        std::fs::write(tmp.path().join(i.to_string()), [])?;
    }
    assert!(Input::directory(&root, false).is_err());
    Ok(())
}

#[test]
fn append_is_per_fid_and_tracks_eof_through_hard_links_and_truncation() -> Result<()> {
    let input = Input::private(vec![
        ("a".into(), b"abc".to_vec()),
        ("//b//a".into(), vec![]),
    ])?;
    let mut server = Server::new(input.clone());
    server.bind(1, 1).unwrap();
    server.bind(2, 2).unwrap();
    let mut open = 1u32.to_le_bytes().to_vec();
    open.extend((DOTL_APPEND | 1).to_le_bytes());
    assert_eq!(exchange(&mut server, 12, &open)?[4], 13);
    let write = |server: &mut Server, fid: u32, byte: u8| -> Result<()> {
        let mut request = fid.to_le_bytes().to_vec();
        request.extend(0u64.to_le_bytes());
        request.extend(1u32.to_le_bytes());
        request.push(byte);
        assert_eq!(
            exchange(server, 118, &request)?,
            frame(119, &1u32.to_le_bytes())
        );
        Ok(())
    };
    write(&mut server, 1, b'd')?;
    write(&mut server, 2, b'X')?;
    assert_eq!(attributes(&mut server, 1)?.2, 4);
    assert_eq!(exchange(&mut server, 26, &setattr(2, 8, 0, 2))?[4], 27);
    write(&mut server, 1, b'e')?;
    assert_eq!(exchange(&mut server, 120, &1u32.to_le_bytes())?[4], 121);
    server.bind(1, 1).unwrap();
    write(&mut server, 1, b'Y')?;
    let mut stored = input.contents()?;
    stored.sort();
    assert_eq!(
        stored,
        vec![("//b//a".into(), vec![]), ("a".into(), b"Ybe".to_vec())]
    );
    Ok(())
}

#[test]
fn directory_only_opens_fail_before_truncation_and_create_preserves_append() -> Result<()> {
    let input = Input::private(vec![("a".into(), b"abc".to_vec())])?;
    let mut server = Server::new(input.clone());
    server.bind(1, 1).unwrap();
    server.bind(2, ROOT).unwrap();
    let mut open = 1u32.to_le_bytes().to_vec();
    open.extend((DOTL_DIRECTORY | 0o1000).to_le_bytes());
    assert_eq!(
        exchange(&mut server, 12, &open)?,
        frame(7, &20u32.to_le_bytes())
    );
    let mut create = b"\x02\0\0\0\x01\0b".to_vec();
    create.extend((DOTL_APPEND | 1).to_le_bytes());
    create.extend(0o600u32.to_le_bytes());
    create.extend(0u32.to_le_bytes());
    assert_eq!(exchange(&mut server, 14, &create)?[4], 15);
    for _ in 0..2 {
        assert_eq!(
            exchange(&mut server, 118, b"\x02\0\0\0\0\0\0\0\0\0\0\0\x01\0\0\0x")?[4],
            119
        );
    }
    assert_eq!(
        input.contents()?,
        vec![("a".into(), b"abc".to_vec()), ("b".into(), b"xx".to_vec())]
    );
    Ok(())
}

#[test]
fn directory_link_counts_follow_replacement_detach_and_inferred_parents() -> Result<()> {
    let frozen = Input::new([
        ("x/y/z".into(), Bytes::new()),
        ("x/w/t".into(), Bytes::new()),
    ])?;
    let files = frozen.files.lock().unwrap();
    assert_eq!(files.links(ROOT), 3);
    assert_eq!(files.links(files.resolve("x").unwrap()), 4);
    drop(files);
    let input = Input::private(vec![("x/".into(), vec![]), ("y/".into(), vec![])])?;
    let mut files = input.files.lock().unwrap();
    let a = tree::create(&mut files, 1, "a", File::Directory(0o700)).unwrap();
    let b = tree::create(&mut files, 2, "b", File::Directory(0o700)).unwrap();
    assert_eq!((files.links(1), files.links(2)), (3, 3));
    tree::rename(&mut files, a, 2, "b").unwrap();
    assert_eq!((files.links(1), files.links(2)), (2, 3));
    assert_eq!((files.links(a), files.links(b)), (2, 0));
    tree::unlink(&mut files, a, true).unwrap();
    assert_eq!(
        (files.links(a), files.links(2), files.links(ROOT)),
        (0, 2, 4)
    );
    Ok(())
}

// Time the real wire decoder and response builder with a fixed amount of
// work per sample. Keep tree construction, validation and JSON outside the
// timer. Both size orders exercise the same warmed server and reply buffer.
#[tokio::test]
async fn private_tree_wire_performance() -> Result<()> {
    let domain = cellule::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain.run(async { measure_private_tree() }).await;
    domain.shutdown().await;
    result?
}

fn measure_private_tree() -> Result<()> {
    use crate::unkernel::ShareLimits;
    use cellule::asyncrt::instant;
    use serde_json::json;

    let mut servers = Vec::new();
    for entries in [16usize, 512, 4096] {
        let mut tree: Vec<_> = (0..entries - 1)
            .map(|i| (format!("d{i:04}/"), vec![]))
            .collect();
        tree.push(("d0000/file".into(), vec![0x35; 4096]));
        let input = Input::private_with_limits(tree, ShareLimits::new(entries, 1)?)?;
        let mut server = Server::new(input);
        server.bind(1, ROOT).unwrap();
        assert_eq!(attributes(&mut server, 1)?.1, entries as u64 + 1);
        let stat = exchange(&mut server, 8, &1u32.to_le_bytes())?;
        assert_eq!(u64::from_le_bytes(stat[23..31].try_into()?), 255);
        assert_eq!(u64::from_le_bytes(stat[47..55].try_into()?), 0);
        servers.push((entries, server));
    }

    let mut attr = 1u32.to_le_bytes().to_vec();
    attr.extend(0x7ffu64.to_le_bytes());
    let walk = frame(110, b"\x01\0\0\0\x02\0\0\0\x02\0\x05\0d0000\x04\0file");
    let range = |fid: u32, count: u32| {
        let mut bytes = fid.to_le_bytes().to_vec();
        bytes.extend(0u64.to_le_bytes());
        bytes.extend(count.to_le_bytes());
        bytes
    };
    let mut page = range(2, 4096);
    page.extend([0xa7; 4096]);
    let clunk = frame(120, &2u32.to_le_bytes());
    let metadata = [frame(24, &attr), frame(8, &1u32.to_le_bytes())].concat();
    let lookup = [walk.clone(), clunk.clone()].concat();
    let listing = frame(40, &range(1, 29 * 8));
    let transfer = [walk, frame(118, &page), frame(116, &range(2, 4096)), clunk].concat();
    let cases = [
        ("getattr_statfs", metadata, &[25, 9][..]),
        ("walk_clunk", lookup, &[111, 121][..]),
        ("readdir_8", listing, &[41][..]),
        ("walk_write_read_clunk", transfer, &[111, 119, 117, 121][..]),
    ];
    let mut samples = Vec::new();
    let iterations = if cfg!(debug_assertions) { 2 } else { 128 };
    for round in 0..20 {
        let reverse = round % 2 == 1;
        for i in 0..servers.len() {
            let index = if reverse { servers.len() - 1 - i } else { i };
            let (entries, server) = &mut servers[index];
            for (case, request, kinds) in &cases {
                let mut reply = Vec::new();
                server.feed(request, &mut reply)?;
                let mut frames = reply.as_slice();
                for &kind in *kinds {
                    assert_eq!(frames[4], kind);
                    let size = u32::from_le_bytes(frames[..4].try_into()?) as usize;
                    let (response, tail) = frames.split_at(size);
                    match kind {
                        41 => assert_eq!(response.len(), 11 + 29 * 8),
                        111 => assert_eq!(&response[7..9], &2u16.to_le_bytes()),
                        119 => assert_eq!(&response[7..], &4096u32.to_le_bytes()),
                        117 => assert_eq!(&response[11..], &[0xa7; 4096]),
                        _ => {}
                    }
                    frames = tail;
                }
                assert!(frames.is_empty());
                let expected = reply.clone();
                let start = instant();
                for _ in 0..iterations {
                    reply.clear();
                    server.feed(request, &mut reply)?;
                    std::hint::black_box(&reply);
                }
                let elapsed = start.elapsed().as_nanos();
                assert_eq!(reply, expected);
                assert_eq!(server.fids.len(), 1);
                samples.push(
                    json!({"entries":entries, "case":case, "round":round, "reverse":reverse,
                    "ns":elapsed}),
                );
            }
        }
    }
    assert_eq!(samples.len(), 240);
    let report = json!({"iterations":iterations, "samples":samples});
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("NINEP {report}"))?;
    Ok(())
}
