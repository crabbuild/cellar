// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Executable Fleet example using the native_node test host. The same API
//! and ledger factories also serve the cohosted project.
use super::*;
use fleet_bindings::identity;

async fn start_ledger(
    root: &Path,
    core: &Executor,
    bucket: &Bucket,
    bindings: FleetServiceBindings,
) -> Result<Node> {
    let (config, services) = owner_inputs("provider", root, core, bucket).await?;
    let mut graph = fixture::graph("team-ledger", "", vec!["Counter".into()]);
    graph
        .primary
        .options
        .bindings
        .push(("COUNTERS".into(), "Counter".into()));
    let applications =
        CompiledApplications::default().register("team-ledger", "test", team_services::ledger)?;
    let mut node = Node::start(config, services, graph, applications).await?;
    ready(&node).await?;
    node.set_fleet_services(Some(bindings)).await?;
    Ok(node)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_ledger_survives_provider_replacement() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let root = tempfile::tempdir()?;
            let bucket = store(root.path(), false)?;
            let core = Executor::new("team-services")?;
            let ca = issuer()?;
            let caller = identity(&ca)?;
            let original = identity(&ca)?;
            let replacement = identity(&ca)?;
            let providers = [original.fingerprint(), replacement.fingerprint()];
            let caller_pin = caller.fingerprint();
            let target = FleetServiceTarget::new("team", "ledger", [1; 32])?;
            let bound = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let address = bound.local_addr()?;
            drop(bound);
            let export = |credentials| {
                FleetServiceBindings::new(credentials)
                    .listen(address, "localhost")?
                    .export(&target, "primary", "team-ledger", [caller_pin])
            };
            let ledger = start_ledger(root.path(), &core, &bucket, export(original)?).await?;

            let (config, services) = owner_inputs("api", root.path(), &core, &bucket).await?;
            let mut graph = fixture::graph("team-api", "", vec![]);
            graph.primary.services.push(target.binding("LEDGER"));
            let applications =
                CompiledApplications::default().register("team-api", "test", team_services::api)?;
            let mut api = Node::start(config, services, graph, applications).await?;
            ready(&api).await?;
            let imports = FleetServiceBindings::new(caller).import(&target, providers)?;
            api.set_fleet_services(Some(imports)).await?;

            let http = client()?;
            let path = "/counters/alpha";
            assert_eq!(
                call(&http, &api, reqwest::Method::POST, path).await?,
                r#"{"count":1}"#
            );
            let pages = bucket.list("fleet/services-v1/").await?;
            assert_eq!(pages.len(), 1);
            let key = pages[0].location.as_ref();
            let (old, _) = bucket.get(key).await?.context("original registration")?;
            let old_generation = ledger.info().lease_generation.clone();
            ledger.cancel().await?;
            let ledger = start_ledger(
                &root.path().join("fresh"),
                &core,
                &bucket,
                export(replacement)?,
            )
            .await?;
            assert_ne!(old_generation, ledger.info().lease_generation);
            let (current, _) = bucket.get(key).await?.context("replacement registration")?;
            assert_ne!(old, current);
            // Even with both leaves trusted and the socket reused, a stale
            // publication cannot dispatch to the new process.
            bucket.put(key, old).await?;
            let refused = http
                .post(format!("http://{}{path}", api.info().public_address))
                .send()
                .await?;
            assert!(!refused.status().is_success());
            bucket.put(key, current).await?;
            assert_eq!(
                call(&http, &api, reqwest::Method::GET, path).await?,
                r#"{"count":1}"#
            );
            assert_eq!(
                call(&http, &api, reqwest::Method::POST, path).await?,
                r#"{"count":2}"#
            );
            stopped(api).await?;
            stopped(ledger).await?;
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}
