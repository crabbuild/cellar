// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellule.

//! The replication streams of Durable Object facets, shared by both engines.
//!
//! A facet is a database and a replication stream of its own, as a sibling
//! file is in workerd's own server. Its stream nests under the root's
//! coordinates (`engine_api::facet_cell`), is activated on first use with the
//! restore its root's activation used, and stops with the root. A facet has
//! no ownership record and no fence of its own; the root's cover it, since a
//! facet runs only inside its root.

use anyhow::anyhow;
use anyhow::Context as _;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;

use crate::ltx_replication::Replication;

/// The backoff of a facet stop that failed after its root stopped.
const FACET_STOP_RETRY_FIRST: std::time::Duration = std::time::Duration::from_millis(50);
const FACET_STOP_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(5);

/// A resident root object's facets.
struct FacetRoot {
    epoch: u64,
    spec: Option<cellule_logic::RestoreSpec>,
    streams: BTreeSet<String>,
    /// The root began to stop. Its facets neither open nor delete until the
    /// stop fails before any facet stopped (`resume`): a facet stopped at
    /// this epoch would otherwise restart its lineage inside an epoch its
    /// eviction sealed.
    stopping: bool,
    /// The stop has listed the streams that it stops. One that joined them
    /// later would outlive the root.
    listed: bool,
    /// Serializes the root's first opens: two activations of one stream
    /// would unlink the file the first one's connection writes.
    opening: Arc<tokio::sync::Mutex<()>>,
    /// Orders the first opens and the deletions below one name of the root.
    /// A deletion can take long, so no other name waits for it.
    changing: HashMap<String, Weak<tokio::sync::Mutex<()>>>,
}

impl FacetRoot {
    fn changing(&mut self, names: &[String]) -> anyhow::Result<Arc<tokio::sync::Mutex<()>>> {
        let name = names.first().context("a facet stream needs a name")?;
        self.changing.retain(|_, change| change.strong_count() > 0);
        if let Some(change) = self.changing.get(name).and_then(Weak::upgrade) {
            return Ok(change);
        }
        let change = Arc::default();
        self.changing.insert(name.clone(), Arc::downgrade(&change));
        Ok(change)
    }
}

/// The facet streams of every resident root on this node.
#[derive(Clone, Default)]
pub(crate) struct FacetStreams(Arc<Mutex<HashMap<String, FacetRoot>>>);

/// A root that still opens and deletes facets in this epoch.
fn resident<'a>(
    roots: &'a mut HashMap<String, FacetRoot>,
    root: &str,
    epoch: u64,
) -> anyhow::Result<&'a mut FacetRoot> {
    roots
        .get_mut(root)
        .filter(|entry| entry.epoch == epoch && !entry.stopping)
        .ok_or_else(|| anyhow!("{root} epoch {epoch} is not resident"))
}

impl FacetStreams {
    /// A root's activation: its facets activate later with `spec`.
    pub(crate) fn register(&self, root: &str, spec: &cellule_logic::RestoreSpec) {
        self.0.lock().expect("facet streams poisoned").insert(
            root.to_string(),
            FacetRoot {
                epoch: spec.epoch,
                spec: Some(spec.clone()),
                streams: BTreeSet::new(),
                stopping: false,
                listed: false,
                opening: Arc::default(),
                changing: HashMap::new(),
            },
        );
    }

    /// Activate a facet's stream, once per root activation, and answer its
    /// database file and whether replication restored it from a replica.
    /// `db_path` is the engine's own placement of a cell's database.
    pub(crate) async fn open(
        &self,
        replication: Option<&Replication>,
        db_path: impl Fn(&str, u64) -> PathBuf,
        root: &str,
        epoch: u64,
        names: &[String],
        authority: Option<&crate::host_channels::FacetOpenAuthority>,
    ) -> anyhow::Result<(PathBuf, bool)> {
        if let Some(authority) = authority {
            authority.check()?;
        }
        let facet = crate::engine_api::facet_cell(root, names);
        let path = db_path(&facet, epoch);
        let (changing, opening) = {
            let mut roots = self.0.lock().expect("facet streams poisoned");
            let entry = resident(&mut roots, root, epoch)?;
            if entry.streams.contains(&facet) {
                return Ok((path, false));
            }
            (entry.changing(names)?, entry.opening.clone())
        };
        let _changing = changing.lock().await;
        let _opening = opening.lock().await;
        if let Some(authority) = authority {
            authority.check()?;
        }
        let spec = {
            let mut roots = self.0.lock().expect("facet streams poisoned");
            let entry = resident(&mut roots, root, epoch)?;
            if entry.streams.contains(&facet) {
                return Ok((path, false));
            }
            entry.spec.clone()
        };
        let restored = match (replication, spec) {
            (Some(replication), Some(mut spec)) => {
                // A clean reload resumes the files it closed. A facet that
                // was not open then has none, so it restores as any facet
                // of this epoch does.
                if spec.resume_local && crate::asyncrt::fs().metadata(&path).is_err() {
                    spec.resume_local = false;
                }
                let (restored_path, restored, _) =
                    replication.restore(&facet, &spec, false).await?;
                anyhow::ensure!(
                    restored_path == path,
                    "replication restored {} instead of {}",
                    restored_path.display(),
                    path.display()
                );
                restored
            }
            (Some(_), None) => anyhow::bail!("{root} was activated without a restore"),
            (None, _) => {
                let parent = path.parent().context("facet database has no parent")?;
                crate::asyncrt::fs()
                    .create_dir_all(parent)
                    .with_context(|| format!("create facet directory {}", parent.display()))?;
                false
            }
        };
        let mut roots = self.0.lock().expect("facet streams poisoned");
        let stopping = match roots
            .get_mut(root)
            .filter(|entry| entry.epoch == epoch && !entry.listed)
        {
            Some(entry) => {
                entry.streams.insert(facet);
                entry.stopping
            }
            None => {
                drop(roots);
                if let Some(replication) = replication {
                    replication.ltx().discard(&facet, epoch);
                }
                anyhow::bail!("{root} epoch {epoch} stopped while its facet opened");
            }
        };
        drop(roots);
        // A stop or an abort that came meanwhile refuses this call and keeps
        // the stream: the stop ends it with the others, and if the stop fails,
        // the next call finds it. After a clean reload the file is all that
        // resumes this epoch, so it must not go with the call.
        anyhow::ensure!(
            !stopping,
            "{root} epoch {epoch} began to stop while its facet opened"
        );
        if let Some(authority) = authority {
            authority.check()?;
        }
        Ok((path, restored))
    }

    /// The lock that orders the opens and deletions below one name.
    fn changing(
        &self,
        root: &str,
        epoch: u64,
        names: &[String],
    ) -> anyhow::Result<Arc<tokio::sync::Mutex<()>>> {
        let mut roots = self.0.lock().expect("facet streams poisoned");
        resident(&mut roots, root, epoch)?.changing(names)
    }

    /// Take the resident streams at and below `facet` out of their root.
    fn take(&self, root: &str, epoch: u64, facet: &str) -> anyhow::Result<Vec<String>> {
        let below = format!("{facet}/");
        let mut roots = self.0.lock().expect("facet streams poisoned");
        let entry = resident(&mut roots, root, epoch)?;
        let doomed: Vec<String> = entry
            .streams
            .iter()
            .filter(|stream| *stream == facet || stream.starts_with(&below))
            .cloned()
            .collect();
        for stream in &doomed {
            entry.streams.remove(stream);
        }
        Ok(doomed)
    }

    /// Delete a facet's stream and every stream below it, resident or not,
    /// locally and in the bucket. `local` is the facet's local directory.
    /// Only the root's resident owner deletes, and it leaves the objects of
    /// later epochs, which a new owner writes if the root moves meanwhile. An
    /// open below this name that already began finishes first, so its stream
    /// goes as well.
    pub(crate) async fn delete(
        &self,
        replication: Option<&Replication>,
        local: impl Fn(&str) -> PathBuf,
        root: &str,
        epoch: u64,
        names: &[String],
    ) -> anyhow::Result<()> {
        let changing = self.changing(root, epoch, names)?;
        let _changing = changing.lock().await;
        let facet = crate::engine_api::facet_cell(root, names);
        let doomed = self.take(root, epoch, &facet)?;
        match replication {
            Some(replication) => {
                for stream in &doomed {
                    replication.ltx().delete_local(stream, epoch);
                }
                replication.ltx().delete_streams(&facet, epoch).await
            }
            None => {
                let local = local(&facet);
                match crate::asyncrt::fs().remove_dir_all(&local) {
                    Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                        Err(error).with_context(|| format!("remove facet {}", local.display()))
                    }
                    _ => Ok(()),
                }
            }
        }
    }

    /// The source has already closed application admission and native child
    /// activations. Serialize its bounded reclamation with begun opens.
    pub(crate) async fn delete_batch(
        &self,
        replication: Option<&Replication>,
        local: impl Fn(&str) -> PathBuf,
        root: &str,
        epoch: u64,
        names: &[String],
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(
            !names.is_empty(),
            "facet cleanup cannot delete its root stream"
        );
        let changing = self.changing(root, epoch, names)?;
        let _changing = changing.lock().await;
        let facet = crate::engine_api::facet_cell(root, names);
        let doomed = self.take(root, epoch, &facet)?;
        match replication {
            Some(replication) => {
                for stream in &doomed {
                    replication.ltx().delete_local(stream, epoch);
                }
                replication.ltx().delete_streams_batch(&facet, epoch).await
            }
            None => {
                let filesystem = crate::asyncrt::fs();
                let path = local(&facet);
                Ok(
                    crate::asyncrt::try_blocking(move || filesystem.remove_dir_batch(&path, 100))?
                        .await??,
                )
            }
        }
    }

    /// The root begins to stop: see `FacetRoot::stopping`.
    pub(crate) fn begin_stop(&self, root: &str, epoch: u64) {
        let mut roots = self.0.lock().expect("facet streams poisoned");
        if let Some(entry) = roots.get_mut(root).filter(|entry| entry.epoch == epoch) {
            entry.stopping = true;
        }
    }

    /// The streams that the root's stop must stop. No open can add one now.
    pub(crate) fn stopping(&self, root: &str, epoch: u64) -> Vec<String> {
        let mut roots = self.0.lock().expect("facet streams poisoned");
        match roots.get_mut(root).filter(|entry| entry.epoch == epoch) {
            Some(entry) => {
                entry.stopping = true;
                entry.listed = true;
                entry.streams.iter().cloned().collect()
            }
            None => Vec::new(),
        }
    }

    /// Stop a root and its facets. The root's stream stops first, and only
    /// while it is resident: a retry after the root stopped goes on to the
    /// facets that remain. A root stop that fails or is abandoned leaves
    /// every facet resident and resumes them, so a root that restarts in
    /// place keeps its facets. The facets stop after the root, each
    /// forgotten once it stopped. Nothing moves the root's ownership before
    /// this returns, so every facet still stops before a new owner starts.
    ///
    /// Once the root stopped, a facet stop that fails is retried here until
    /// it succeeds instead of returning: the facet's handoff snapshot is what
    /// carries its acknowledged tail into the bucket, and a stop that failed
    /// would let the caller restart a root whose stream is gone. The actor's
    /// release loop has no overall timeout for the same reason.
    pub(crate) async fn stop_root<R, F, FF>(
        &self,
        root: &str,
        epoch: u64,
        root_resident: bool,
        stop_root: impl FnOnce() -> R,
        mut stop_facet: F,
    ) -> anyhow::Result<()>
    where
        R: std::future::Future<Output = anyhow::Result<()>>,
        F: FnMut(String) -> FF,
        FF: std::future::Future<Output = anyhow::Result<()>>,
    {
        self.begin_stop(root, epoch);
        if root_resident {
            if let Err(error) = stop_root().await {
                self.resume(root, epoch);
                return Err(error);
            }
        }
        for facet in self.stopping(root, epoch) {
            let mut delay = FACET_STOP_RETRY_FIRST;
            while let Err(error) = stop_facet(facet.clone()).await {
                tracing::warn!(
                    root,
                    epoch,
                    facet,
                    %error,
                    "a facet stop failed after its root stopped; retrying"
                );
                crate::asyncrt::sleep(delay).await;
                delay = (delay * 2).min(FACET_STOP_RETRY_MAX);
            }
            self.stopped(root, epoch, &facet);
        }
        self.forget(root, epoch);
        Ok(())
    }

    /// The root's stop failed before any facet stopped, and the root
    /// restarts in place: its facets open and delete again.
    pub(crate) fn resume(&self, root: &str, epoch: u64) {
        if let Some(entry) = self
            .0
            .lock()
            .expect("facet streams poisoned")
            .get_mut(root)
            .filter(|entry| entry.epoch == epoch)
        {
            entry.stopping = false;
            entry.listed = false;
        }
    }

    /// The facet streams of a resident root.
    pub(crate) fn resident(&self, root: &str, epoch: u64) -> Vec<String> {
        self.0
            .lock()
            .expect("facet streams poisoned")
            .get(root)
            .filter(|entry| entry.epoch == epoch)
            .map(|entry| entry.streams.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// A facet stream that stopped. The root's entry stays until the root
    /// itself stops, so a stop that fails and restarts the root in place
    /// can still open its facets.
    pub(crate) fn stopped(&self, root: &str, epoch: u64, stream: &str) {
        if let Some(entry) = self
            .0
            .lock()
            .expect("facet streams poisoned")
            .get_mut(root)
            .filter(|entry| entry.epoch == epoch)
        {
            entry.streams.remove(stream);
        }
    }

    /// The root stopped: its entry goes.
    pub(crate) fn forget(&self, root: &str, epoch: u64) {
        let mut roots = self.0.lock().expect("facet streams poisoned");
        if roots.get(root).is_some_and(|entry| entry.epoch == epoch) {
            roots.remove(root);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_channels::FacetOpenAuthority;
    use futures_util::FutureExt as _;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    const ROOT: &str = "Account:notes";

    fn names(path: &str) -> Vec<String> {
        path.split('/').map(String::from).collect()
    }

    /// Run `work` with a root in epoch one, which keeps its facets below a
    /// directory of its own.
    async fn with_root<F>(
        work: impl FnOnce(FacetStreams, Arc<dyn Fn(&str, u64) -> PathBuf + Send + Sync>) -> F,
    ) -> anyhow::Result<()>
    where
        F: std::future::Future<Output = anyhow::Result<()>>,
    {
        let directory = tempfile::tempdir()?;
        let below = directory.path().to_owned();
        let place = Arc::new(move |cell: &str, epoch: u64| {
            below.join(cell).join(format!("{epoch}/cell.sqlite"))
        });
        let streams = FacetStreams::default();
        let spec = cellule_logic::RestoreSpec {
            epoch: 1,
            fresh: true,
            took_over: false,
            resume_local: false,
            prior: None,
        };
        streams.register(ROOT, &spec);
        let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain.run(work(streams, place)).await;
        domain.shutdown().await;
        result?
    }

    /// The restore of a clean reload uses up the file it resumes. No second
    /// restore can follow in this epoch, so the stream has to stay.
    #[tokio::test]
    async fn an_abort_during_the_first_open_leaves_the_stream_for_the_next() -> anyhow::Result<()> {
        with_root(|streams, place| async move {
            let checks = AtomicUsize::new(0);
            let aborted = FacetOpenAuthority {
                validate: Arc::new(move || {
                    anyhow::ensure!(checks.fetch_add(1, Ordering::SeqCst) < 2, "aborted");
                    Ok(())
                }),
            };
            let page = names("page");
            let refused = streams
                .open(None, &*place, ROOT, 1, &page, Some(&aborted))
                .await;
            assert_eq!(refused.unwrap_err().to_string(), "aborted");
            let stream = crate::engine_api::facet_cell(ROOT, &page);
            assert_eq!(streams.stopping(ROOT, 1), [stream]);
            Ok(())
        })
        .await
    }

    /// The stop ends a stream whose open it met, or keeps it if the stop fails.
    /// Only after it listed the streams that it ends, the open has to undo its
    /// work.
    #[tokio::test]
    async fn an_open_that_meets_a_stop_leaves_its_stream_to_the_stop() -> anyhow::Result<()> {
        use crate::sdk::{ReplicaStorage, ReplicaStorageOptions, ReplicationOptions};
        use object_store::memory::InMemory;
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let directory = tempfile::tempdir()?;
        let place = |cell: &str, epoch: u64| {
            let below = format!("{cell}/ltx/e{epoch}/db.sqlite");
            directory.path().join(below)
        };
        let work = async {
            // The open waits here while the root begins to stop.
            let slow = ThrottleConfig {
                wait_list_per_call: std::time::Duration::from_millis(50),
                ..Default::default()
            };
            let replication = Replication::start(
                directory.path(),
                ReplicaStorage::new(
                    Arc::new(ThrottledStore::new(InMemory::new(), slow)),
                    ReplicaStorageOptions::default(),
                )?,
                ReplicationOptions {
                    flush_interval: std::time::Duration::ZERO,
                    compaction: None,
                    ..Default::default()
                },
            )?;
            let page = names("page");
            for listed in [false, true] {
                let root = format!("Account:{listed}");
                let stream = crate::engine_api::facet_cell(&root, &page);
                let streams = FacetStreams::default();
                let spec = cellule_logic::RestoreSpec {
                    epoch: 2,
                    fresh: false,
                    took_over: false,
                    resume_local: false,
                    prior: None,
                };
                streams.register(&root, &spec);
                let open = || streams.open(Some(&replication), place, &root, 2, &page, None);
                let mut first = Box::pin(open());
                assert!((&mut first).now_or_never().is_none());
                streams.begin_stop(&root, 2);
                if listed {
                    assert!(streams.stopping(&root, 2).is_empty());
                }
                assert!(first.await.is_err());
                assert_eq!(replication.ltx().is_resident(&stream, 2), !listed);
                assert!(open().await.is_err());
                let kept: Vec<_> = (!listed).then_some(stream).into_iter().collect();
                assert_eq!(streams.stopping(&root, 2), kept);
                streams.resume(&root, 2);
                assert_eq!(streams.resident(&root, 2), kept);
                if !listed {
                    open().await?;
                }
            }
            anyhow::Ok(())
        };
        let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain.run(work).await;
        domain.shutdown().await;
        result?
    }

    #[tokio::test]
    async fn a_deletion_holds_up_no_facet_of_another_name() -> anyhow::Result<()> {
        with_root(|streams, place| async move {
            let (page, inner, other) = (names("page"), names("page/inner"), names("other"));
            let change = streams.changing(ROOT, 1, &page)?;
            let deleting = change.lock().await;
            let mut below = Box::pin(streams.open(None, &*place, ROOT, 1, &inner, None));
            assert!((&mut below).now_or_never().is_none());
            streams.open(None, &*place, ROOT, 1, &other, None).await?;
            drop(deleting);
            below.await?;
            Ok(())
        })
        .await
    }
}
