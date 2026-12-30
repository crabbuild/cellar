// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use cellar_pglite::wal::Lsn;
use object_store::memory::InMemory;

fn position(n: u64) -> Position {
    Position {
        flushed: Lsn(1024 + n * 8192),
        ticket: n,
    }
}

fn transaction(n: u64) -> Result<Group> {
    let inline = vec![n as u8; 8192];
    Ok(Group {
        wal: Wal {
            start: position(n - 1).flushed,
            end: position(n),
            pieces: vec![Piece::of(&inline)?],
        },
        inline,
    })
}

#[tokio::test]
async fn previous_owner_cannot_publish_after_takeover() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut first = Journal::claim(store.clone(), "prefix/", "cell", 1, true).await?;
    first.begin_snapshot()?;
    let base = first.put(vec![1, 2, 3]).await?;
    first.replace(base.clone(), position(0)).await?;
    for n in 1..=16 {
        first.append(transaction(n)?).await?;
    }
    let mut second = Journal::claim(store.clone(), "prefix/", "cell", 2, false).await?;
    assert_eq!(second.end(), Some(position(16)));
    assert!(first.append(transaction(17)?).await.is_err());
    assert!(Journal::claim(store.clone(), "prefix/", "cell", 1, false)
        .await
        .is_err());
    assert!(second.append(transaction(18)?).await.is_err());
    second.append(transaction(17)?).await?;
    let refs = second.history().await?;
    assert!(!refs.is_empty());
    let mut previous = position(0);
    for r in &refs {
        for group in second.groups(r).await? {
            group.wal.validate(previous)?;
            previous = group.wal.end;
        }
    }
    for group in second.tail() {
        group.wal.validate(previous)?;
        previous = group.wal.end;
    }
    assert_eq!(previous, position(17));
    let bad = second.path(&refs[0])?;
    store
        .put(&bad, vec![0; refs[0].bytes as usize].into())
        .await?;
    assert!(second.history().await.is_err());
    store.delete(&second.path(&base)?).await?;
    assert!(second.get(&base).await.is_err());
    Ok(())
}

#[tokio::test]
async fn missing_or_sqlite_history_cannot_be_reinitialized() -> Result<()> {
    let store = Arc::new(InMemory::new());
    assert!(Journal::claim(store.clone(), "", "cell", 2, false)
        .await
        .is_err());
    store
        .put(&Path::from("cells/cell/ltx/e1/snapshot"), vec![1].into())
        .await?;
    assert!(Journal::claim(store.clone(), "", "cell", 1, true)
        .await
        .is_err());
    let marker = crate::cell_runtime::sql_engine::key("", "legacy");
    store
        .put(&marker, Bytes::from_static(b"sqlite-1").into())
        .await?;
    assert!(Journal::claim(store.clone(), "", "legacy", 1, true)
        .await
        .is_err());
    assert_eq!(
        store.get(&marker).await?.bytes().await?.as_ref(),
        b"sqlite-1"
    );
    Ok(())
}

#[tokio::test]
async fn resume_fences_late_publication_and_never_reclaims_a_superseded_generation() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut owner = Journal::claim(store.clone(), "", "db", 1, true).await?;
    owner.begin_snapshot()?;
    let base = owner.put(vec![7]).await?;
    owner.replace(base, position(0)).await?;
    let late = owner.version.clone().unwrap();
    owner.append(transaction(1)?).await?;
    // Simulate lost proof completion after the store has accepted the write.
    owner.published = Some(position(0));
    owner.version = None;
    owner.resume().await?;
    assert_eq!(owner.end(), Some(position(1)));
    assert!(store
        .put_opts(&owner.key, vec![1].into(), PutMode::Update(late).into())
        .await
        .is_err());
    let fence = owner.version.clone().unwrap();
    owner.resume().await?;
    assert!(store
        .put_opts(&owner.key, vec![2].into(), PutMode::Update(fence).into())
        .await
        .is_err());
    let mut replacement = Journal::claim(store.clone(), "", "db", 1, false).await?;
    assert!(owner.resume().await.is_err());
    replacement.append(transaction(2)?).await?;
    assert_eq!(replacement.end(), Some(position(2)));
    Ok(())
}

#[tokio::test]
async fn takeover_folds_the_retained_peer_suffix_once_and_rejects_forks() -> Result<()> {
    use super::Record;
    let store = Arc::new(InMemory::new());
    let mut source = Journal::claim(store.clone(), "", "pg", 7, true).await?;
    source.begin_snapshot()?;
    source
        .replace(source.put(vec![7]).await?, position(0))
        .await?;
    let first = source.record(&transaction(1)?)?;
    let entry = first.entry()?;
    let decode = |bytes: &[u8]| Record::decode("pg", 7, 1, bytes);
    assert!(Record::decode("pg", 8, 1, &entry.bytes).is_err());
    assert!(Record::decode("pg", 7, 2, &entry.bytes).is_err());
    assert!(Record::decode("other", 7, 1, &entry.bytes).is_err());
    assert!(decode(b"LTX1").is_err());
    let mut damaged = first.clone();
    damaged.group.inline[0] ^= 1;
    assert!(decode(&damaged.entry()?.bytes).is_err());

    let mut recoverer = Journal::load(store.clone(), "", "pg").await?;
    let mut gap = first.clone();
    gap.previous = position(1);
    gap.group = transaction(2)?;
    assert!(recoverer.fold(gap).await.is_err());
    let mut stale = first.clone();
    stale.generation += 1;
    assert!(recoverer.fold(stale).await.is_err());
    assert!(recoverer.fold(decode(&entry.bytes)?).await?);
    assert!(!recoverer.fold(first.clone()).await?);
    damaged.group.wal.pieces[0] = Piece::of(&damaged.group.inline)?;
    assert!(recoverer.fold(damaged).await.is_err());
    // Late upload from the former owner is fenced by the recovery CAS.
    assert!(source.append(transaction(1)?).await.is_err());
    let mut successor = Journal::claim(store, "", "pg", 8, false).await?;
    assert_eq!(successor.end(), Some(position(1)));
    assert!(!successor.fold(first).await?);
    let second = recoverer.record(&transaction(2)?)?;
    assert!(successor.fold(second).await.is_err());
    Ok(())
}

#[tokio::test]
async fn ambiguous_peer_win_is_reconciled_before_reopening() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut journal = Journal::claim(store.clone(), "", "pg", 1, true).await?;
    journal.begin_snapshot()?;
    journal
        .replace(journal.put(vec![3]).await?, position(0))
        .await?;
    let record = journal.record(&transaction(1)?)?;
    journal.pending = Some(record.clone());
    journal.resume().await?;
    assert!(journal.pending.is_none());
    assert_eq!(journal.end(), Some(position(1)));
    assert_eq!(journal.tail().len(), 1);
    journal.pending = Some(record);
    journal.resume().await?;
    assert_eq!(journal.tail().len(), 1);
    assert_eq!(
        Journal::load(store, "", "pg").await?.end(),
        Some(position(1))
    );
    Ok(())
}

#[tokio::test]
async fn grouped_wal_round_trips_at_the_inline_boundary() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut owner = Journal::claim(store.clone(), "", "db", 1, true).await?;
    owner.begin_snapshot()?;
    owner
        .replace(owner.put(vec![1]).await?, position(0))
        .await?;
    let mut previous = position(0);
    for len in [INLINE_LIMIT, INLINE_LIMIT + 1] {
        let bytes = vec![42; len as usize];
        let piece = Piece::of(&bytes)?;
        let end = Position {
            ticket: previous.ticket + 4,
            flushed: Lsn(previous.flushed.0 + len),
        };
        let group = Group {
            wal: Wal {
                start: previous.flushed,
                end,
                pieces: vec![piece.clone()],
            },
            inline: bytes.clone(),
        };
        owner.append(group).await?;
        let loaded = Journal::load(store.clone(), "", "db").await?;
        let group = loaded.tail().last().unwrap();
        group.wal.validate(previous)?;
        assert_eq!(loaded.end(), Some(end));
        if len == INLINE_LIMIT {
            assert_eq!(group.inline, bytes);
            assert!(matches!(
                store.head(&loaded.path(&piece)?).await,
                Err(Error::NotFound { .. })
            ));
        } else {
            assert!(group.inline.is_empty());
            assert_eq!(loaded.get(&piece).await?, bytes);
        }
        previous = end;
    }
    Ok(())
}

#[tokio::test]
async fn rollover_and_external_payload_publish_one_contiguous_head() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut journal = Journal::claim(store.clone(), "", "rollover", 1, true).await?;
    journal.begin_snapshot()?;
    journal
        .replace(journal.put(vec![7]).await?, position(0))
        .await?;
    let mut ticket = 0;
    while journal.published_bytes < WINDOW_LIMIT {
        ticket += 1;
        journal.append(transaction(ticket)?).await?;
    }
    let older = journal.end().unwrap();
    let inline = vec![33; INLINE_LIMIT as usize + 1];
    let piece = Piece::of(&inline)?;
    let end = Position {
        flushed: Lsn(older.flushed.0 + inline.len() as u64),
        ticket: ticket + 1,
    };
    let next = Group {
        wal: Wal {
            start: older.flushed,
            end,
            pieces: vec![piece.clone()],
        },
        inline: inline.clone(),
    };
    journal.append(next).await?;
    let restored = Journal::load(store, "", "rollover").await?;
    let history = restored.history().await?;
    assert_eq!(history.len(), 1);
    assert_eq!(
        restored.groups(&history[0]).await?.last().unwrap().wal.end,
        older
    );
    assert_eq!(restored.tail().len(), 1);
    restored.tail()[0].wal.validate(older)?;
    assert!(restored.tail()[0].inline.is_empty());
    assert_eq!(restored.get(&piece).await?.as_ref(), inline);
    assert_eq!(restored.end(), Some(end));
    Ok(())
}
