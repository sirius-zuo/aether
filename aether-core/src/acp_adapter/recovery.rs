use super::{
    registration::Adapter,
    rpc::status,
    store::{error, load_binding, load_task, write_transition, BindingState},
};
use crate::{AetherError, Part, TaskState};
use chrono::Utc;
use rusqlite::{params, OptionalExtension, Transaction};

impl Adapter {
    /// Only the registry process that owns attachments calls this on startup.
    /// Other processes can reopen the registry without invalidating live tasks.
    pub async fn recover_owner(&self) -> Result<(), AetherError> {
        self.store
            .registry
            .transaction(|tx| {
                let bindings = query_ids(
                    tx,
                    "SELECT id FROM acp_bindings
                WHERE state IN ('pending','active','retiring')",
                )?;
                for id in bindings {
                    if let Some(binding) = load_binding(tx, &id)? {
                        fail_binding(
                            tx,
                            &binding.id,
                            binding.generation,
                            "attachment owner restarted",
                        )?;
                    }
                }
                Ok(())
            })
            .await?;
        self.notify();
        Ok(())
    }

    pub(super) async fn lose_binding(
        &self,
        id: &str,
        generation: i64,
        reason: &str,
    ) -> Result<(), AetherError> {
        let id = id.to_owned();
        let reason = reason.to_owned();
        let key = id.clone();
        self.store
            .registry
            .transaction(move |tx| fail_binding(tx, &key, generation, &reason))
            .await?;
        let attachment = self.live.write().await.remove(&id);
        if let Some(live) = attachment {
            live.attachment.close().await;
        }
        self.notify();
        Ok(())
    }

    pub(crate) async fn close_retired_registration(
        &self,
        registration: &str,
    ) -> Result<(), AetherError> {
        let registration = registration.to_owned();
        let binding: Option<String> = self
            .store
            .registry
            .transaction(move |tx| {
                tx.query_row(
                    "SELECT id FROM acp_bindings WHERE registration_id=?1 AND state='retiring'",
                    [registration],
                    |row| row.get(0),
                )
                .optional()
                .map_err(error)
            })
            .await?;
        if let Some(binding) = binding {
            self.close_when_idle(&binding).await?;
        }
        Ok(())
    }

    pub(super) async fn close_when_idle(&self, id: &str) -> Result<(), AetherError> {
        let key = id.to_owned();
        let close: bool = self
            .store
            .registry
            .transaction(move |tx| {
                tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM acp_bindings WHERE id=?1 AND state='retiring')
                   AND NOT EXISTS(SELECT 1 FROM acp_tasks WHERE binding_id=?1 AND terminal=0)",
                    [&key],
                    |row| row.get(0),
                )
                .map_err(error)
            })
            .await?;
        if close {
            let live = self.live.write().await.remove(id);
            if let Some(live) = live {
                live.attachment.close().await;
            }
        }
        Ok(())
    }

    pub(super) async fn clear_hold(&self, workspace: &str) -> Result<(), AetherError> {
        if !self.has_workspace(workspace) {
            return Err(error("unknown configured workspace"));
        }
        let workspace = workspace.to_owned();
        self.store
            .registry
            .transaction(move |tx| {
                tx.execute(
                    "DELETE FROM acp_workspace_holds WHERE workspace_ref=?1",
                    [workspace],
                )
                .map_err(error)?;
                Ok(())
            })
            .await
    }
}

fn query_ids(tx: &Transaction<'_>, sql: &str) -> Result<Vec<String>, AetherError> {
    let mut query = tx.prepare(sql).map_err(error)?;
    let rows = query.query_map([], |row| row.get(0)).map_err(error)?;
    rows.collect::<Result<_, _>>().map_err(error)
}

fn fail_binding(
    tx: &Transaction<'_>,
    id: &str,
    generation: i64,
    reason: &str,
) -> Result<(), AetherError> {
    let Some(binding) = load_binding(tx, id)? else {
        return Ok(());
    };
    if binding.generation != generation || binding.state == BindingState::Unavailable {
        return Ok(());
    }
    tx.execute(
        "UPDATE acp_bindings SET state='unavailable' WHERE id=?1 AND generation=?2",
        params![id, generation],
    )
    .map_err(error)?;
    if let Some(registration) = binding.registration_id {
        tx.execute(
            "UPDATE registrations SET eligible=0,last_refresh_error=?2 WHERE registration_id=?1",
            params![registration, reason],
        )
        .map_err(error)?;
    }
    let mut query = tx
        .prepare("SELECT principal,id FROM acp_tasks WHERE binding_id=?1 AND terminal=0")
        .map_err(error)?;
    let tasks = query
        .query_map([id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(error)?;
    let mut uncertain = false;
    for (principal, task_id) in tasks {
        let stored = load_task(tx, id, &principal, &task_id)?
            .ok_or_else(|| error("task disappeared during recovery"))?;
        let mut task = stored.task;
        let diagnostic = if stored.dispatched {
            uncertain = true;
            format!("{reason}; turn outcome and workspace effects are uncertain")
        } else {
            format!("{reason}; prompt was never sent")
        };
        status(&mut task, TaskState::Failed, Some(Part::text(diagnostic)));
        write_transition(
            tx,
            id,
            &principal,
            stored.revision,
            &task,
            stored.permissions,
        )?;
    }
    if uncertain {
        tx.execute(
            "INSERT INTO acp_workspace_holds(workspace_ref,reason)
             VALUES (?1,?2) ON CONFLICT(workspace_ref) DO NOTHING",
            params![
                binding.config.workspace_ref,
                format!("{}: {reason}", Utc::now().to_rfc3339())
            ],
        )
        .map_err(error)?;
    }
    Ok(())
}
