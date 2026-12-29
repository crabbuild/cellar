// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn facet_alarm_and_checkpoint_follow_the_exact_generation() -> Result<()> {
    let parent = Connection::open_in_memory()?;
    parent.execute_batch("BEGIN")?;
    let startup = FactoryStartup {
        class: "Child".into(),
        identity: vec![1, 2],
        props: vec![3, 4],
    };
    let binding = startup.digest(&[7; 32]);
    let generation = bind_factory(&parent, &["child"], &startup, &binding)?;
    let (edit, child) = begin(&parent, &["child"])?;
    child.execute_batch("CREATE TABLE data(n); INSERT INTO data VALUES(1)")?;
    stage_alarm(&child.database, Some(20))?;
    edit.finish(&parent, child.into_connection(), Some(Durability::S3))?;
    parent.execute_batch("COMMIT; BEGIN")?;
    assert_eq!(path_for_generation(&parent, generation)?, ["child"]);
    let (stored, digest) = read_startup(&parent, &["child"], generation)?;
    assert!(stored == startup && digest == binding);
    let work = native_work::due(&parent, 20)?.ok_or(CommandFailure::CorruptState)?;
    assert_eq!(work.minimum(), Durability::S3);
    assert!(native_work::claim(&parent, &work, 20)?);
    let (mut edit, child) = begin(&parent, &["child"])?;
    child.execute("UPDATE data SET n=2", [])?;
    stage_alarm(&child.database, Some(40))?;
    let checkpoint = edit.checkpoint(&child.database, Durability::S3)?;
    checkpoint.apply(&parent)?;
    native_work::complete(&parent, &work, 20 + work.lease_ms)?;
    parent.execute_batch("COMMIT; BEGIN")?;
    edit.adopt_checkpoint(&child.database, checkpoint)?;
    child.execute("UPDATE data SET n=3", [])?;
    edit.finish(&parent, child.into_connection(), Some(Durability::S3))?;
    parent.execute_batch("ROLLBACK; BEGIN")?;
    assert_eq!(
        read(&parent, &["child"], |child| child.query_row(
            "SELECT n FROM data",
            [],
            |r| r.get::<_, i64>(0)
        ))?,
        Some(2)
    );
    assert_eq!(
        native_work::due(&parent, 40)?
            .ok_or(CommandFailure::CorruptState)?
            .scheduled_ms,
        40
    );
    verify(&parent)?;
    delete(&parent, &["child"])?;
    assert!(native_work::due(&parent, 40)?.is_none());
    let replacement = bind_factory(&parent, &["child"], &startup, &binding)?;
    assert!(replacement > generation);
    assert!(!native_work::claim(&parent, &work, 40)?);
    verify(&parent)
}

#[test]
fn child_databases_and_tombstones_follow_the_parent_transaction() -> Result<()> {
    let parent = Connection::open_in_memory()?;
    parent.execute_batch("CREATE TABLE business(n); BEGIN; INSERT INTO business VALUES(1)")?;
    let root = edit(&parent, &["a"], |child| {
        child.execute_batch("CREATE TABLE business(n); INSERT INTO business VALUES(2)")?;
        assert!(child.execute_batch("BEGIN").is_err());
        assert!(child
            .execute_batch("ATTACH ':memory:' AS foreign_db")
            .is_err());
        Ok(child.generation())
    })?;
    let nested = edit(&parent, &["a", "β"], |child| {
        child.execute_batch("CREATE TABLE business(n); INSERT INTO business VALUES(3)")?;
        Ok(child.generation())
    })?;
    parent.execute_batch("COMMIT; BEGIN; UPDATE business SET n=101")?;
    assert!(nested > root);
    assert!(edit(&parent, &["missing", "child"], |_| Ok(())).is_err());
    let err: Result<()> = edit(&parent, &["a", "β"], |child| {
        child.execute("UPDATE business SET n=103", [])?;
        anyhow::bail!("refused")
    });
    assert_eq!(err.unwrap_err().to_string(), "refused");
    assert_eq!(
        read(&parent, &["a", "β"], |child| child.query_row(
            "SELECT n FROM business",
            [],
            |row| row.get::<_, u64>(0)
        ))?,
        Some(3)
    );
    assert_eq!(delete(&parent, &["a"])?, 2);
    assert!(read(&parent, &["a", "β"], |_| Ok(()))?.is_none());
    parent.execute_batch("ROLLBACK")?;
    assert_eq!(
        parent.query_row("SELECT n FROM business", [], |row| row.get::<_, u64>(0))?,
        1
    );
    assert_eq!(
        read(&parent, &["a", "β"], |child| {
            assert!(child.execute("UPDATE business SET n=9", []).is_err());
            Ok(child.generation())
        })?,
        Some(nested)
    );
    verify(&parent)?;
    parent.execute_batch("BEGIN")?;
    assert_eq!(delete(&parent, &["a"])?, 2);
    let recreated = edit(&parent, &["a"], |child| {
        assert!(child
            .query_row("SELECT n FROM business", [], |_| Ok(()))
            .is_err());
        Ok(child.generation())
    })?;
    assert!(recreated > nested);
    assert!(read(&parent, &["a", "β"], |_| Ok(()))?.is_none());
    parent.execute_batch("COMMIT")?;
    verify(&parent)
}

#[test]
fn recovery_refuses_corrupt_images_and_missing_ancestors() -> Result<()> {
    let parent = Connection::open_in_memory()?;
    parent.execute_batch("BEGIN")?;
    edit(&parent, &["a"], |_| Ok(()))?;
    edit(&parent, &["a", "b"], |_| Ok(()))?;
    verify(&parent)?;
    parent.execute_batch(
        "SAVEPOINT damage;
         UPDATE __sys_raft_facet_databases SET digest=zeroblob(32) WHERE generation=2",
    )?;
    assert!(verify(&parent).is_err());
    parent.execute_batch(
        "ROLLBACK TO damage;
         DELETE FROM __sys_raft_facet_databases WHERE generation=1",
    )?;
    assert!(verify(&parent).is_err());
    parent.execute_batch("ROLLBACK TO damage; RELEASE damage; COMMIT")?;
    verify(&parent)
}

#[test]
fn upgrade_checks_old_binding_and_keeps_generation_pages_and_alarm() -> Result<()> {
    let parent = Connection::open_in_memory()?;
    parent.execute_batch("BEGIN")?;
    let initial = FactoryStartup {
        class: "Old".into(),
        identity: vec![1],
        props: vec![2],
    };
    let path = &["large"];
    let old = ("Old", &[2u8][..], &[1u8; 32]);
    let new = ("New", &[3u8][..], &[2u8; 32]);
    let generation = bind_factory(&parent, path, &initial, &initial.digest(old.2))?;
    let (pending, child) = begin(&parent, path)?;
    child.execute_batch("CREATE TABLE data(b); INSERT INTO data VALUES(zeroblob(1200000))")?;
    stage_alarm(&child.database, Some(42))?;
    pending.finish(&parent, child.into_connection(), Some(Durability::Quorum))?;
    parent.execute_batch("COMMIT; BEGIN")?;
    assert!(upgrade(&parent, path, new, old).is_err());
    upgrade(&parent, path, old, new)?;
    assert!(upgrade(&parent, path, old, new).is_err());
    let (stored, digest) = read_startup(&parent, path, generation)?;
    assert_eq!(stored.class, "New");
    assert_eq!(stored.identity, initial.identity);
    assert_eq!(stored.props, new.1);
    assert_eq!(stored.digest(new.2), digest);
    assert_eq!(
        read(&parent, path, |db| db.query_row(
            "SELECT length(b) FROM data",
            [],
            |row| row.get::<_, u64>(0)
        ))?,
        Some(1200000)
    );
    assert!(native_work::due(&parent, 42)?.is_some());
    verify(&parent)?;
    parent.execute_batch("ROLLBACK")?;
    assert_eq!(read_startup(&parent, path, generation)?.0.class, "Old");
    verify(&parent)
}
