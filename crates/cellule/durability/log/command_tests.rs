// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_fleet_command_minimum_survives_racing_writers_and_a_lost_reply() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let domain = crate::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let checked = domain
        .run(async {
            let store = crate::bucket::Bucket::open_dev(&directory.path().join("store.sqlite"))?;
            let (weak, strong) = futures_util::future::join(
                bind(&store, "a", "op", "input", false),
                bind(&store, "a", "op", "input", true),
            )
            .await;
            weak?;
            assert!(strong?);
            assert!(bind(&store, "a", "op", "input", false).await?);
            assert!(bind(&store, "a", "op", "another", true).await.is_err());
            assert!(!bind(&store, "b", "op", "input", false).await?);
            assert!(bind(&store, "b", "op", "input", true).await?);
            assert!(bind(&store, "b", "op", "input", false).await?);
            let identity = Sha256::digest(serde_json::to_vec(&("b", "op"))?);
            let key = format!("fleet/commands/{identity:x}.json");
            for damaged in [
                vec![0; 513],
                br#"{"version":2,"digest":"input","bucket":false}"#.to_vec(),
            ] {
                store.put(&key, damaged).await?;
                assert!(bind(&store, "b", "op", "input", false).await.is_err());
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    checked??;
    Ok(())
}
