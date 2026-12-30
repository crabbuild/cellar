// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

fn read(rows: Vec<Entry>, limits: ShareLimits) -> Result<(Vec<Entry>, Hashes)> {
    let mut rows = rows.into_iter();
    load(limits, || Ok(rows.next()))
}

#[test]
fn sorted_chunks_preserve_modes_names_and_clean_parts() -> Result<()> {
    let mut entries = vec![
        ("///640/dir/a".into(), vec![1; CHUNK + 1]),
        ("f".into(), vec![2; 2 * CHUNK]),
        ("f2".into(), vec![3; CHUNK + 4]),
        ("f-1".into(), vec![4; CHUNK]),
    ];
    let mut rows = changes(entries.clone(), &mut Hashes::new())?;
    rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let (mut loaded, mut saved) = read(rows, ShareLimits::new(4, 6)?)?;
    entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    loaded.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(entries, loaded);
    let mut clean = saved.clone();
    assert!(changes(entries, &mut clean)?.is_empty());
    assert!(clean.is_empty());

    loaded[1].1[CHUNK] ^= 1;
    let mut old = saved.clone();
    let diff = changes(loaded.clone(), &mut old)?;
    assert_eq!(diff.len(), 2);
    assert_eq!(diff[0].0, key("f", 0));
    assert_eq!(diff[1].0, key("f", 2));
    assert!(old.is_empty());

    loaded[1].1.truncate(3);
    assert_eq!(changes(loaded, &mut saved)?, [("f".into(), vec![2; 3])]);
    assert_eq!(
        saved.into_keys().collect::<Vec<_>>(),
        [key("f", 0), key("f", 1), key("f", 2)]
    );
    Ok(())
}

#[test]
fn corrupt_incomplete_and_over_budget_rows_are_rejected() -> Result<()> {
    let rows = changes(vec![("a".into(), vec![7; CHUNK + 1])], &mut Hashes::new())?;
    assert!(read(rows.clone(), ShareLimits::new(1, 1)?).is_err());
    let rejected = |rows| assert!(read(rows, ShareLimits::default()).is_err());
    rejected(rows[1..].to_vec());
    rejected(rows[..2].to_vec());
    rejected(vec![("a".into(), vec![0; CHUNK + 1])]);
    let mut invalid = rows.clone();
    invalid.swap(1, 2);
    rejected(invalid);
    let mut invalid = rows.clone();
    invalid[1].1[0] ^= 1;
    rejected(invalid);
    let mut invalid = rows.clone();
    invalid[0].1[..4].copy_from_slice(&u32::MAX.to_le_bytes());
    rejected(invalid);
    let mut invalid = rows;
    invalid[2].1.push(0);
    rejected(invalid);
    Ok(())
}
