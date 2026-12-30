// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn names_are_bounded_relative_to_the_granted_directory() {
    let mut tree = Scratch::new(16);
    let dir = tree.create("b".into(), true).unwrap();
    tree.create("b/file".into(), false).unwrap();
    for name in [
        "",
        ".",
        "..",
        "c/../d",
        "./x",
        "/tmp/file",
        "f//x",
        "name\0",
        "a/",
    ] {
        assert_eq!(tree.path(dir, name), Err(NOTCAPABLE));
    }
    assert_eq!(tree.path(dir, "file/leaf"), Err(NOTDIR));
    assert_eq!(tree.path(dir, "missing/child"), Err(NOENT));
    assert_eq!(tree.path(dir, &"x".repeat(1025)), Err(NAMETOOLONG));
    assert_eq!(tree.create("b/file".into(), false), Err(EXIST));
    assert_eq!(tree.remove("b", true), Err(NOTEMPTY));
    assert_eq!(tree.remove("b", false), Err(ISDIR));
    assert_eq!(tree.remove("b/file", true), Err(NOTDIR));
    assert_eq!(tree.rename("b", "b/file"), Err(INVAL));
    assert_eq!(tree.path(dir, "leaf").unwrap(), "b/leaf");
}

#[test]
fn rename_replaces_the_name_but_keeps_open_files_and_charges() {
    let mut tree = Scratch::new(16);
    let old = tree.create("a".into(), false).unwrap();
    tree.retain(old);
    tree.retain(old);
    tree.resize(old, 11).unwrap();
    let new = tree.create("b".into(), false).unwrap();
    tree.resize(new, 5).unwrap();
    tree.rename("b", "a").unwrap();
    assert_eq!(tree.lookup("a"), Ok(new));
    assert_eq!(tree.lookup("b"), Err(NOENT));
    assert_eq!(tree.length(old), Some(11));
    assert_eq!(tree.stat(old)[24], 0);
    tree.release(old);
    assert_eq!(tree.resize(new, 6), Err(NOSPC));
    assert_eq!(tree.resize(new, u64::MAX), Err(NOSPC));
    tree.resize(old, 10).unwrap();
    tree.resize(new, 6).unwrap();
    tree.release(old);
    tree.resize(new, 16).unwrap();
    tree.remove("a", false).unwrap();
    assert_eq!(tree.remaining, 16);
}

#[test]
fn directory_move_keeps_descriptors_and_iteration_stable() {
    let mut tree = Scratch::new(1);
    let dir = tree.create("x".into(), true).unwrap();
    tree.retain(dir);
    let first = tree.create("x/file".into(), false).unwrap();
    let next = tree.create("x/second".into(), false).unwrap();
    let mut bytes = [0; 64];
    assert_eq!(tree.listing(dir, 0, &mut bytes[..25]), Ok(25));
    assert_eq!(bytes[24], b'f');
    assert_eq!(&bytes[..8], &first.to_le_bytes());
    tree.remove("x/file", false).unwrap();
    tree.rename("x", "moved").unwrap();
    assert_eq!(tree.path(dir, "second").unwrap(), "moved/second");
    assert_eq!(tree.lookup("moved/second"), Ok(next));
    assert_eq!(tree.listing(dir, first, &mut bytes), Ok(30));
    assert_eq!(&bytes[24..30], b"second");
    assert_eq!(tree.listing(dir, next, &mut bytes), Ok(0));
    assert_eq!(tree.listing(dir, u64::MAX, &mut bytes), Err(INVAL));
    tree.remove("moved/second", false).unwrap();
    tree.remove("moved", true).unwrap();
    tree.create("moved".into(), true).unwrap();
    assert_eq!(tree.path(dir, "lost"), Err(NOENT));
    tree.release(dir);
}

#[test]
fn entries_beyond_the_limit_wait_for_the_final_close() {
    let mut tree = Scratch::new(1);
    for i in 0..MAX_ENTRIES {
        tree.create(i.to_string(), false).unwrap();
    }
    let kept = tree.lookup("0").unwrap();
    tree.retain(kept);
    tree.remove("0", false).unwrap();
    assert_eq!(tree.create("replacement".into(), false), Err(NOSPC));
    tree.release(kept);
    tree.create("replacement".into(), false).unwrap();
}
