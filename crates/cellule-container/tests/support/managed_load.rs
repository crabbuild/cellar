// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Two independently routed cells use the same sandbox name and guest path.
//! Check each acknowledged generation after injected failures and reclamation.
use super::*;

const NAME: &str = "project";

#[test]
#[ignore = "requires the pinned kernel and a three-minute fleet run"]
fn sustained_managed_isolation_and_rollback() -> Result<()> {
    with_runtimes(exercise::<3>)
}

#[test]
#[ignore = "release qualification with at least 10,000 managed operations"]
fn managed_release_isolation_and_rollback() -> Result<()> {
    // Two cells issue four requests per wave. Setup and teardown are extra.
    with_runtimes(exercise::<1250>)
}

async fn exercise<const MIN_WAVES: u64>(
    image: Arc<Image>,
    core: tokio::runtime::Handle,
) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let provider = governed(image, 2, None)?;
    let bucket = Bucket::open_dev(&directory.path().join("fleet.sqlite"))?;
    let (node, url) = start_weighted(
        &directory.path().join("host"),
        "sandbox-load",
        application(provider.clone(), None, false)?,
        bucket,
        core,
        Some((&provider, 2)),
    )
    .await?;
    let result = drive(&url, &provider, MIN_WAVES).await;
    let shutdown = close(node).await;
    let waves = result?;
    shutdown?;
    let usage = provider.resource_usage().unwrap();
    let load = provider.runtime_load().unwrap();
    ensure!(
        usage.guests == 0
            && usage.vcpus == 0
            && usage.memory_bytes == 0
            && usage.checkpoint_bytes == 0
            && usage.refusals == 0
            && usage.peak_guests == 2
            && usage.peak_vcpus == 2,
        "{usage:?}"
    );
    // Per cell: create, initial commit, four calls per wave and destroy.
    ensure!(
        load.sandbox_in_flight == 0
            && load.sandbox_finished == 2 * (3 + 4 * waves)
            && load.sandbox_nonzero == 2 * waves
            && load.sandbox_fenced == 2 * waves
            && load.sandbox_errors == 0
            && load.sandbox_dropped == 0
            && load.sandbox_elapsed_us > 0
            && load.commits == 2 * (waves + 1),
        "{load:?}"
    );
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text).line(format_args!(
        "managed_load {}",
        json!({"waves":waves, "usage": usage, "load":load})
    ))?;
    Ok(())
}

async fn drive(url: &str, provider: &Unkernel, min_waves: u64) -> Result<u64> {
    let a = Client::new(url.into())?;
    let b = Client::new(format!("{url}/other"))?;
    let (left, right) = tokio::join!(initialize(&a, "left"), initialize(&b, "right"));
    let (left, right) = (left?, right?);
    let start = std::time::Instant::now();
    let mut waves = 0;
    while waves < min_waves || start.elapsed() < Duration::from_secs(180) {
        let (x, y) = tokio::join!(
            wave(&a, "left", left, waves),
            wave(&b, "right", right, waves)
        );
        x?;
        y?;
        waves += 1;
        let usage = provider.resource_usage().unwrap();
        ensure!(
            usage.guests == 0 && usage.memory_bytes == 0 && usage.vcpus == 0,
            "{usage:?}"
        );
    }
    for (client, epoch) in [(&a, left), (&b, right)] {
        let reply = client.call(NAME, Some(epoch), Command::Destroy).await?;
        ensure!(matches!(reply.result, Outcome::Destroyed));
    }
    Ok(waves)
}

async fn initialize(client: &Client, marker: &str) -> Result<u64> {
    let created = client.call(NAME, None, Command::Create).await?;
    let script = format!("test ! -e /tmp/item; echo {marker}-0 >/tmp/item");
    let saved = client
        .call(NAME, Some(created.epoch), exec(&script))
        .await?;
    ensure!(saved.generation == 1 && saved.resident);
    Ok(created.epoch)
}

async fn wave(client: &Client, marker: &str, epoch: u64, index: u64) -> Result<()> {
    let stale = client
        .call(
            NAME,
            Some(epoch.wrapping_sub(1)),
            exec("echo stale >/tmp/item"),
        )
        .await
        .unwrap_err();
    ensure!(stale.to_string().starts_with("409"), "{stale:#}");
    let failed = client
        .call(
            NAME,
            Some(epoch),
            exec("echo abandoned >/tmp/item; exit 19"),
        )
        .await?;
    ensure!(matches!(
        failed.result,
        Outcome::Executed { exit_code: 19, .. }
    ));
    ensure!(!failed.resident && failed.generation == index as i64 + 1);
    let script = format!("cat /tmp/item; echo {marker}-{} >/tmp/item", index + 1);
    let saved = client.call(NAME, Some(epoch), exec(&script)).await?;
    let Outcome::Executed {
        exit_code,
        stdout_base64,
        ..
    } = saved.result
    else {
        anyhow::bail!("missing execution result");
    };
    ensure!(exit_code == 0 && saved.generation == index as i64 + 2);
    ensure!(STANDARD.decode(stdout_base64)? == format!("{marker}-{index}\n").as_bytes());
    let parked = client.call(NAME, Some(epoch), Command::Hibernate).await?;
    ensure!(!parked.resident && parked.generation == saved.generation);
    Ok(())
}
