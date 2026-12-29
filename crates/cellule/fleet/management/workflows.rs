// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use futures_util::{stream, StreamExt};

impl FleetClient {
    pub async fn workflow(
        &self,
        application: &str,
        binding: &BindingView,
        instance: &str,
        command: WorkflowAction,
        expected_generation: Option<&str>,
    ) -> Result<Value> {
        ensure!(
            binding.kind == "workflow",
            unsent(anyhow!("binding is not a workflow"))
        );
        ensure!(
            !instance.is_empty() && instance.len() <= 256,
            unsent(anyhow!("invalid workflow instance ID"))
        );
        let history = matches!(
            command,
            WorkflowAction::History { .. } | WorkflowAction::HistorySearch { .. }
        );
        let scope =
            crate::engine_api::workflow_cell_scope(application, &binding.identity, instance);
        let name = format!("{}/{instance}", binding.identity);
        let mut result=self.call(
            scope.clone(),
            Some(&name),
            json!({"binding":binding.name,"instance":instance,"command":command,"expected_generation":expected_generation}),
        )
        .await?;
        if history {
            let fields = result
                .as_object_mut()
                .ok_or_else(|| anyhow::anyhow!("workflow history is not an object"))?;
            fields.insert("scope".into(), json!(scope));
            fields.insert("bindingIdentity".into(), json!(binding.identity));
        }
        Ok(result)
    }

    /// Bound each page by visited scopes, including instances of other bindings.
    /// Continuation advances over the application class even if no match is found.
    pub async fn workflow_instances(
        &self,
        application: &str,
        binding: &str,
        request: PageRequest,
    ) -> Result<Page<Value>> {
        let limit = request.limit()?.min(20);
        let class = crate::deploy::workflow_class(application);
        let ClassScopes {
            scopes,
            next,
            mut warnings,
            concurrency,
        } = self.class_scopes(&class, request.cursor, limit).await?;
        let mut items = Vec::new();
        let mut results = stream::iter(scopes.into_iter().map(|scope| async move {
            let value = self
                .call(
                    scope.clone(),
                    None,
                    json!({"binding":binding,"command":{"operation":"inspect"}}),
                )
                .await;
            (scope, value)
        }))
        .buffered(concurrency);
        while let Some((scope, result)) = results.next().await {
            match result {
                Ok(Value::Null) => {}
                Ok(mut value) => {
                    value["scope"] = json!(scope);
                    items.push(value);
                }
                Err(error) => {
                    tracing::debug!(%scope, error = format!("{error:#}"), "workflow inventory inspection failed");
                    warnings.push(format!("Could not inspect workflow cell {scope}"));
                }
            }
        }
        Ok(Page::new(items, next, warnings))
    }

    /// One page of cell scopes of `class`. Raft cell groups record cells in
    /// their replicas, not in bucket ownership records.
    pub(super) async fn class_scopes(
        &self,
        class: &str,
        cursor: Option<String>,
        limit: usize,
    ) -> Result<ClassScopes> {
        if let Some(raft) = &self.raft {
            if raft.hosts_class(class, RAFT_TIMEOUT).await? {
                let page = raft
                    .class_cells(class, cursor.as_deref(), limit as u16, RAFT_TIMEOUT)
                    .await?;
                let warnings = page
                    .unavailable
                    .iter()
                    .map(|group| format!("Could not list cells of group {group} on this server"))
                    .collect();
                // Each inspection is a command in the class's shared group,
                // which refuses overlapping commands as overload while its
                // settle estimate predicts a missed deadline.
                return Ok(ClassScopes {
                    scopes: page.scopes,
                    next: page.next,
                    warnings,
                    concurrency: 1,
                });
            }
        }
        let page = self
            .cells(PageRequest {
                prefix: Some(format!("{class}:")),
                limit: Some(limit),
                cursor,
            })
            .await?;
        Ok(ClassScopes {
            scopes: page.items.into_iter().map(|cell| cell.scope).collect(),
            next: page.next_cursor,
            warnings: page.warnings,
            concurrency: 4,
        })
    }
}

pub(super) struct ClassScopes {
    pub(super) scopes: Vec<String>,
    pub(super) next: Option<String>,
    pub(super) warnings: Vec<String>,
    /// Inspections in flight at once.
    concurrency: usize,
}

const RAFT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
