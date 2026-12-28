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
