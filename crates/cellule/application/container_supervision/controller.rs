// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::registry::Backend;
use super::{DeleteSafety, MaintenanceAction, MaintenancePreparation};
use crate::application::{
    containers::{
        BackgroundAdmission, BindingIntent, BindingJournal, BindingObservation,
        ExecutionControllerFailure, InspectionAdmission,
    },
    Context, Output,
};
use crate::storage::{container_bindings as bindings, container_maintenance as tasks};
use anyhow::{ensure, Context as _, Result};
use cellule_logic::work::{Installation, Reason};
use std::{fmt, time::Duration};

enum MaintenanceResult {
    Completed,
    Deferred,
}

#[derive(Debug)]
struct MaintenanceStage(&'static str);

impl fmt::Display for MaintenanceStage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

fn scope(context: &Context) -> Result<&str> {
    context.container_provider_authority()?.check(context)?;
    Ok(if context.raft_storage.is_some() {
        crate::storage::RAFT_STORAGE_SCOPE
    } else {
        &context.identity().unwrap().scope
    })
}

pub(crate) fn publish(context: &Context) -> Result<()> {
    let scope = scope(context)?;
    if context.raft_storage.is_some() {
        // Task changes already project the shared work ledger in the same SQL
        // transaction. No Fleet alarm or node-local callback may stand in for it.
        return Ok(());
    }
    if let Some(at) = tasks::publish(scope).filter(|at| *at >= 0) {
        crate::host_gates::spawn_arm_gate(scope, at, crate::host_io::installed_context());
    }
    Ok(())
}

/// Reattach existing obligations without granting unknown old resources a new
/// lifetime. This runs in a native turn before business construction/dispatch.
pub(crate) fn recover(context: &Context) -> Result<()> {
    let Some(registry) = context.container_supervision.as_ref() else {
        return Ok(());
    };
    let Some(_) = context.identity().filter(|_| context.facet().is_none()) else {
        return Ok(());
    };
    let scope = scope(context)?;
    for (binding, checkpoint) in bindings::list(scope)? {
        if checkpoint.record.is_retired() {
            continue;
        }
        if let Some(registration) = registry.find(&binding, &checkpoint.record) {
            tasks::recover(
                scope,
                &binding,
                &checkpoint.record,
                registration.policy,
                crate::asyncrt::wall_ms().max(0),
            )?;
        }
    }
    publish(context)
}

pub(crate) async fn maintain(context: Context, installation: Installation) -> Result<Output> {
    let db = context.storage()?;
    if db.work_installation(Reason::ResourceReconciliation)? != Some(installation) {
        return Ok(Output::Done);
    }
    let scope = scope(&context)?.to_owned();
    let now = crate::asyncrt::wall_ms().max(0);
    let Some(task) = tasks::list(&scope)?
        .into_iter()
        .find(|task| task.due_ms <= now)
    else {
        // Existing tasks may have advanced while this alarm was in flight.
        // Never consume a replacement installation or the application's alarm.
        if tasks::list(&scope)?.is_empty() {
            db.clear_work(installation)?;
        } else {
            tasks::refresh(&scope)?;
            publish(&context)?;
            db.sync().await?;
        }
        return Ok(Output::Done);
    };
    let journal = BindingJournal::open(&context, &task.binding)?;
    // A parked foreground command can still own this binding's lifecycle.
    // Shared-group maintenance has not proved its private framework work claim
    // yet: refuse without checkpointing or waiting so that the obligation is
    // retried from committed state. Foreground calls retain their cancellable
    // wait, and ordinary Fleet maintenance keeps its existing serialization.
    let (_lifecycle, inspection) = if context.raft_storage.is_some() {
        // Only healthy, unexpired inspections may yield to a foreground proof.
        // Recovery, expiry and retirement still try any free mutex. This hint
        // grants no effect: task and checkpoint validation below remain exact.
        let stable_running = task.failures == 0
            && journal.load(&context)?.is_some_and(|checkpoint| {
                checkpoint.record.intent == BindingIntent::Running
                    && checkpoint.record.observation == BindingObservation::Confirmed
                    && checkpoint.record.resource_id.is_some()
            });
        let admission = BackgroundAdmission::for_maintenance(
            stable_running,
            task.deadline()?,
            now,
            task.logical_ms,
        );
        let lifecycle = journal
            .try_lock_lifecycle(&context, admission)?
            .ok_or(crate::application::consensus::CommandFailure::Unavailable)?;
        let inspection = if admission == BackgroundAdmission::Routine {
            lifecycle.inspection_admission(task.deadline()?, task.logical_ms)
        } else {
            None
        };
        (lifecycle, inspection)
    } else {
        (journal.lock_lifecycle(&context).await?, None)
    };
    if db.work_installation(Reason::ResourceReconciliation)? != Some(installation) {
        return Ok(Output::Done);
    }
    let now = crate::asyncrt::wall_ms().max(0);
    if !tasks::list(&scope)?
        .iter()
        .any(|current| current == &task && current.due_ms <= now)
    {
        return Ok(Output::Done);
    }
    let expected = journal
        .load(&context)?
        .ok_or_else(|| anyhow::anyhow!("maintenance binding missing"))?;
    ensure!(
        expected.record.generation == task.generation,
        "maintenance generation does not match binding"
    );
    let Some(claim) = tasks::claim(&scope, &task, now)? else {
        return Ok(Output::Done);
    };
    publish(&context)?;
    // Shared-group effect admission proves this reservation together with the
    // provider fence before any controller/backend I/O. A cancellation before
    // that proof leaves the previous committed obligation discoverable. After
    // it, the reserved next attempt survives cancellation and host loss.
    if context.raft_storage.is_none() {
        db.sync().await?;
    }
    let retirement = expected.record.is_retired().then(|| expected.clone());
    let registration = context
        .container_supervision
        .as_ref()
        .and_then(|registry| registry.find(&task.binding, &expected.record))
        .cloned();
    let result = async {
        let registration = registration.context(MaintenanceStage("backend-registration"))?;
        let deleting = expected.record.intent == BindingIntent::Deleted;
        let expired = claim.deadline()? <= claim.logical_ms;
        let submitted_delete =
            deleting && expected.record.observation == BindingObservation::Pending;
        let action = if expected.record.is_retired() {
            MaintenanceAction::Inspect
        } else if (deleting || expired)
            && (!submitted_delete
                || registration.backend.delete_safety() == DeleteSafety::RevalidateExactResource)
        {
            MaintenanceAction::Delete
        } else {
            MaintenanceAction::Inspect
        };
        ensure!(
            journal.load(&context)?.as_ref() == Some(&expected),
            "maintenance checkpoint changed before dispatch"
        );
        let future: crate::application::HandlerFuture<MaintenanceResult> = match registration
            .backend
        {
            Backend::Direct(backend) => {
                context
                    .container_provider_authority()?
                    .before_effect(&context)
                    .await?;
                ensure!(
                    journal.load(&context)?.as_ref() == Some(&expected),
                    "maintenance checkpoint changed at effect admission"
                );
                let context = context.clone();
                Box::pin(async move {
                    InspectionAdmission::run(
                        inspection.as_ref(),
                        crate::asyncrt::wall_ms().max(0),
                        move || backend.maintain(context, expected, action),
                    )
                    .await
                    .map(|result| match result {
                        Some(()) => MaintenanceResult::Completed,
                        None => MaintenanceResult::Deferred,
                    })
                })
            }
            Backend::Fenced { backend, authority } => {
                let preparation = backend
                    .prepare(&expected, action)
                    .context(MaintenanceStage("prepare"))?;
                let expected = match preparation {
                    MaintenancePreparation::Unchanged => expected,
                    MaintenancePreparation::DeleteIntent => {
                        // Validate before mutating private state. A preparation
                        // decision cannot publish a result or change resources.
                        ensure!(
                            action == MaintenanceAction::Delete
                                && expected.record.intent == BindingIntent::Running
                                && expected.record.resource_id.is_some()
                                && !expected.record.is_retired(),
                            "invalid maintenance deletion preparation"
                        );
                        let mut record = expected.record;
                        record.intent = BindingIntent::Deleted;
                        record.observation = BindingObservation::Pending;
                        journal.prepare_exchange(&context, Some(expected.revision), record)?
                    }
                };
                let lifecycle = _lifecycle.retained();
                let journal = journal.clone();
                let context = context.clone();
                Box::pin(async move {
                    let grant = if expected.record.is_retired() {
                        Some(
                            journal
                                .fence_retirement(&context, lifecycle, authority)
                                .await
                                .context(MaintenanceStage("retirement-fence"))?,
                        )
                    } else if let Some(inspection) = inspection.as_ref() {
                        journal
                            .fence_inspection(&context, lifecycle, authority, inspection.clone())
                            .await
                            .context(MaintenanceStage("inspection-fence"))?
                    } else {
                        Some(
                            journal
                                .fence_execution(&context, lifecycle, authority)
                                .await
                                .context(MaintenanceStage("execution-fence"))?,
                        )
                    };
                    let Some(grant) = grant else {
                        return Ok(MaintenanceResult::Deferred);
                    };
                    ensure!(
                        grant.claim().checkpoint() == &expected,
                        "maintenance checkpoint changed during execution fencing"
                    );
                    grant
                        .before_effect(&context)
                        .await
                        .context(MaintenanceStage("effect-admission"))?;
                    // An entered fence is fully known before yielding. No
                    // unknown controller/provider future is dropped or retried.
                    InspectionAdmission::run(
                        inspection.as_ref(),
                        crate::asyncrt::wall_ms().max(0),
                        move || backend.maintain(context, expected, action, grant),
                    )
                    .await
                    .context(MaintenanceStage("provider-operation"))
                    .map(|result| match result {
                        Some(()) => MaintenanceResult::Completed,
                        None => MaintenanceResult::Deferred,
                    })
                })
            }
        };
        crate::asyncrt::timeout(
            Duration::from_millis(claim.policy.attempt_timeout_ms),
            future,
        )
        .await
        .map_err(|_| anyhow::anyhow!(MaintenanceStage("attempt-timeout")))?
    }
    .await;
    context.container_provider_authority()?.check(&context)?;
    if let Some(expected) = retirement.filter(|_| {
        matches!(&result, Ok(MaintenanceResult::Completed)) && context.raft_storage.is_some()
    }) {
        // The fenced entry proved this retired checkpoint and revoked older
        // execution. Its backend only confirmed the observation; no new Delete
        // or replayed business callback can supply this result.
        tasks::confirm_retired(&scope, &task.binding, &expected)?;
    }
    if matches!(&result, Ok(MaintenanceResult::Deferred)) {
        // Keep the exact reserved task, minimum and failure count. Refreshing
        // discovery prevents this framework turn's completion from consuming
        // its successor; deferral is no provider success or failure.
        tasks::refresh(&scope)?;
    } else {
        tasks::finish(&scope, &claim, result.is_ok())?;
    }
    publish(&context)?;
    // The shared system turn proves task settlement and its own completion in
    // one final output. No further I/O can observe this private settlement.
    if context.raft_storage.is_none() {
        db.confirm_checkpoint().await?;
    }
    if let Err(error) = result {
        // Provider exception text can contain credentials. Only report labels
        // selected by the framework and the closed controller failure enum.
        tracing::warn!(
            event = "container_maintenance_pending",
            scope = context.identity().map(|identity| identity.scope.as_str()),
            binding = task.binding,
            generation = task.generation,
            failures = task.failures,
            stage = error
                .downcast_ref::<MaintenanceStage>()
                .map_or("maintenance", |stage| stage.0),
            controller_failure = ?error.downcast_ref::<ExecutionControllerFailure>(),
            "provider maintenance remains unresolved"
        );
    }
    Ok(Output::Done)
}
