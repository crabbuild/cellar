// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A speculative SQL group must never escape a failed archive publication.
//! Exercise both an unapplied write and a lost reply after the head moved.
use super::*;
use cellar_pglite::{Query, Statement, Value};
use object_store::memory::InMemory;
use std::path::Path;
#[allow(dead_code)]
#[path = "../../tests/support/proof_fault_gates.rs"]
mod gates;

fn query(sql: &str, read_only: bool) -> Command {
    Command::Query(Query {
        statements: vec![Statement::new(sql)],
        read_only,
    })
}

fn request(proof: &Proof, sql: &str, read_only: bool) -> (Work, oneshot::Receiver<Result<Answer>>) {
    let (reply, receive) = oneshot::channel();
    let job = Job {
        queued_us: asyncrt::mono_us(),
        issued: false,
        permit: proof.admission.reserve(asyncrt::mono_ms()).unwrap(),
        command: query(sql, read_only),
        deadline: asyncrt::mono_ms() + 5000,
        waiting: Arc::new(AtomicBool::new(true)),
        reply,
    };
    (Work::Execute(job), receive)
}

async fn exercise(lost_ack: bool) -> Result<()> {
    let root = tempfile::tempdir()?;
    let helper = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/debug/cellar-pglite");
    let gate = Arc::new(gates::Gate::default());
    let store = Arc::new(gates::Store {
        inner: Arc::new(InMemory::new()),
        gate: gate.clone(),
    });
    let mut journal = Journal::claim(store.clone(), "", "test", 1, true).await?;
    let work = Working::open(
        helper.clone(),
        root.path().to_owned(),
        &mut journal,
        Default::default(),
        None,
        None,
    )
    .await?;
    let (work, created) = work
        .command(Command::Script {
            migration: None,
            sql: "CREATE TABLE witness(v int); INSERT INTO witness VALUES (1)".into(),
        })
        .await?;
    ensure!(
        matches!(created, Outcome::Applied { .. }),
        "failed to seed database"
    );
    let group = physical::capture_group(&journal, &work).await?;
    journal.append(group).await?;
    let initial = journal.end().unwrap();
    let proof = Arc::new(Proof {
        replication: None,
        metrics: Default::default(),
        limits: Default::default(),
        ticket: Arc::new(initial.ticket.into()),
        peer: Default::default(),
        changed: Default::default(),
        admission: Default::default(),
        stopped: AtomicBool::new(false),
    });
    let (tx, queue) = mpsc::channel(4);
    let (_stop, stop) = oneshot::channel();
    let (sync, _requests) = mpsc::channel(1);
    let mut owner = supervision::Owner {
        binary: helper.clone(),
        dir: root.path().to_owned(),
        limits: Default::default(),
        standby: None,
        journal,
        queue,
        stop,
        proof: proof.clone(),
        timeout: Duration::from_secs(10),
    };
    let mut pending = None;
    let mut delivery = delivery::Delivery::default();
    gate.hold_and_drain().await;
    let _release = gates::Release(gate.clone(), gate.clone());
    let before = gate.entered.load(Ordering::Acquire);
    let (first, mut first_reply) = request(&proof, "UPDATE witness SET v=2", false);
    // Reserve these together so a slow build host cannot turn the fixture
    // into a backlog refusal while waiting for the first publication.
    let (second, mut second_reply) = request(&proof, "UPDATE witness SET v=3", false);
    let (read, mut read_reply) = request(&proof, "SELECT v FROM witness", true);
    tx.try_send(first).unwrap();
    let deadline = asyncrt::mono_ms() + 5000;
    let mut serve = Box::pin(serve(work, &mut owner, sync, &mut pending, &mut delivery));
    while gate.entered.load(Ordering::Acquire) == before {
        assert!(futures_util::poll!(&mut serve).is_pending());
        ensure!(asyncrt::mono_ms() < deadline, "missing head publication");
        asyncrt::sleep(Duration::from_millis(1)).await;
    }
    tx.try_send(second).unwrap();
    tx.try_send(read).unwrap();
    while proof.metrics.stages.issued.load(Ordering::Acquire) < 3 {
        assert!(futures_util::poll!(&mut serve).is_pending());
        ensure!(
            asyncrt::mono_ms() < deadline,
            "speculative group did not execute"
        );
        asyncrt::sleep(Duration::from_millis(1)).await;
    }
    for reply in [&mut first_reply, &mut second_reply, &mut read_reply] {
        assert!(matches!(
            reply.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }
    assert_eq!(proof.ticket.load(Ordering::Acquire), initial.ticket);
    if lost_ack {
        gate.lose_ack()
    } else {
        gate.fail()
    }
    assert!(serve.await.is_err());
    drop(owner);
    assert!(first_reply.await.is_err());
    assert!(second_reply.await.is_err());
    assert!(read_reply.await.is_err());
    gate.open();
    let mut recovered = Journal::claim(store, "", "test", 2, false).await?;
    assert_eq!(
        recovered.end().unwrap().ticket,
        initial.ticket + u64::from(lost_ack)
    );
    let other = tempfile::tempdir()?;
    let fresh = Working::open(
        helper,
        other.path().to_owned(),
        &mut recovered,
        Default::default(),
        None,
        None,
    )
    .await?;
    let (_, result) = fresh.command(query("SELECT v FROM witness", true)).await?;
    let expected = if lost_ack { 2 } else { 1 };
    assert!(
        matches!(result,Outcome::Applied{results,..} if results[0].rows==[vec![Value::Int32(expected)]])
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires the native cellar-pglite helper"]
async fn recovery_discards_the_unpublished_group_after_a_failed_or_ambiguous_head_update(
) -> Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            exercise(false).await?;
            exercise(true).await
        })
        .await;
    domain.shutdown().await;
    result?
}
