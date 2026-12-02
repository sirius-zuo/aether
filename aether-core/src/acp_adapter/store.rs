use crate::a2a_client::{SendMessageRequest, Task, TaskState, TaskStatus};
use crate::card_registry::RegistryStore;
use crate::error::AetherError;
use chrono::Utc;
use rusqlite::{params, OptionalExtension, Transaction};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use uuid::Uuid;

pub(crate) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS acp_bindings (
    id TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    instance_key TEXT NOT NULL,
    name TEXT NOT NULL,
    generation INTEGER NOT NULL,
    state TEXT NOT NULL,
    endpoint TEXT NOT NULL UNIQUE,
    registration_id TEXT UNIQUE,
    config TEXT NOT NULL,
    UNIQUE (owner, instance_key, generation)
);
CREATE UNIQUE INDEX IF NOT EXISTS acp_live_instance ON acp_bindings(owner, instance_key)
    WHERE state IN ('pending', 'active');
CREATE UNIQUE INDEX IF NOT EXISTS acp_live_name ON acp_bindings(name)
    WHERE state IN ('pending', 'active');
CREATE UNIQUE INDEX IF NOT EXISTS acp_live_attachment
    ON acp_bindings(json_extract(config, '$.attachment_ref'))
    WHERE state IN ('pending', 'active');
CREATE TABLE IF NOT EXISTS acp_contexts (
    binding_id TEXT NOT NULL REFERENCES acp_bindings(id),
    principal TEXT NOT NULL,
    id TEXT NOT NULL,
    session_id TEXT,
    PRIMARY KEY (binding_id, principal, id),
    UNIQUE (binding_id, session_id)
);
CREATE TABLE IF NOT EXISTS acp_tasks (
    id TEXT PRIMARY KEY,
    binding_id TEXT NOT NULL,
    principal TEXT NOT NULL,
    context_id TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 0,
    dispatched INTEGER NOT NULL DEFAULT 0,
    terminal INTEGER NOT NULL DEFAULT 0,
    snapshot TEXT NOT NULL,
    permissions TEXT NOT NULL DEFAULT '[]',
    UNIQUE (binding_id, principal, id),
    FOREIGN KEY (binding_id, principal, context_id)
        REFERENCES acp_contexts(binding_id, principal, id)
);
CREATE UNIQUE INDEX IF NOT EXISTS acp_busy_context
    ON acp_tasks(binding_id, principal, context_id) WHERE terminal = 0;
CREATE TABLE IF NOT EXISTS acp_receipts (
    binding_id TEXT NOT NULL,
    principal TEXT NOT NULL,
    message_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    task_id TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (binding_id, principal, message_id),
    FOREIGN KEY (binding_id, principal, task_id)
        REFERENCES acp_tasks(binding_id, principal, id)
);
CREATE TABLE IF NOT EXISTS acp_workspace_holds (
    workspace_ref TEXT PRIMARY KEY,
    reason TEXT NOT NULL
);
";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BindingDraft {
    pub owner: String,
    pub instance_key: String,
    pub name: String,
    pub attachment_ref: String,
    pub workspace_ref: String,
    pub public_origin: String,
    pub credential_ref: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BindingState {
    Pending,
    Active,
    Unavailable,
    Retiring,
}

impl BindingState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Active => "active",
            Self::Unavailable => "unavailable",
            Self::Retiring => "retiring",
        }
    }

    fn parse(value: &str) -> Result<Self, AetherError> {
        match value {
            "pending" => Ok(Self::Pending),
            "active" => Ok(Self::Active),
            "unavailable" => Ok(Self::Unavailable),
            "retiring" => Ok(Self::Retiring),
            _ => Err(error("invalid stored binding state")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub id: String,
    pub generation: i64,
    pub state: BindingState,
    pub config: BindingDraft,
    pub endpoint: String,
    pub registration_id: Option<String>,
}

impl Binding {
    pub fn card_url(&self) -> String {
        format!(
            "{}/adapted/{}/agent-card.json",
            self.config.public_origin.trim_end_matches('/'),
            self.id
        )
    }

    pub fn with_state(&self, state: BindingState) -> Self {
        Self {
            state,
            ..self.clone()
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PermissionState {
    Open,
    Claimed,
    Answered,
    Closed,
    Uncertain,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Permission {
    pub id: String,
    pub details: serde_json::Value,
    pub state: PermissionState,
    pub decision_message_id: Option<String>,
    pub selected_option: Option<String>,
}

#[derive(Clone, Debug)]
pub struct StoredTask {
    pub task: Task,
    pub revision: i64,
    pub dispatched: bool,
    pub session_id: Option<String>,
    pub permissions: Vec<Permission>,
}

#[derive(Clone, Debug)]
pub struct Acceptance {
    pub task: StoredTask,
    pub is_new: bool,
    pub receipt_revision: i64,
}

#[derive(Clone)]
pub struct AdapterStore {
    pub(super) registry: RegistryStore,
}

impl AdapterStore {
    pub fn new(registry: RegistryStore) -> Self {
        Self { registry }
    }

    pub async fn binding(&self, id: &str) -> Result<Option<Binding>, AetherError> {
        let id = id.to_owned();
        self.registry
            .transaction(move |tx| load_binding(tx, &id))
            .await
    }

    pub async fn reserve_binding(&self, config: BindingDraft) -> Result<Binding, AetherError> {
        self.registry.transaction(move |tx| {
            let existing: Option<String> = tx.query_row(
                "SELECT id FROM acp_bindings WHERE owner=?1 AND instance_key=?2
                    AND state IN ('pending','active')",
                params![config.owner, config.instance_key],
                |row| row.get(0),
            ).optional().map_err(error)?;
            if let Some(id) = existing {
                let binding = load_binding(tx, &id)?.ok_or_else(|| error("binding missing"))?;
                return if binding.config == config {
                    Ok(binding)
                } else {
                    Err(error("conflicting live instance configuration"))
                };
            }
            let generation = tx.query_row(
                "SELECT COALESCE(MAX(generation), 0) + 1 FROM acp_bindings
                 WHERE owner=?1 AND instance_key=?2",
                params![config.owner, config.instance_key],
                |row| row.get(0),
            ).map_err(error)?;
            let id = Uuid::new_v4().to_string();
            let endpoint = format!("{}/adapted/{id}/a2a", config.public_origin.trim_end_matches('/'));
            tx.execute(
                "INSERT INTO acp_bindings(id,owner,instance_key,name,generation,state,endpoint,config)
                 VALUES (?1,?2,?3,?4,?5,'pending',?6,?7)",
                params![id, config.owner, config.instance_key, config.name, generation, endpoint, encode(&config)?],
            ).map_err(error)?;
            Ok(Binding { id, generation, config, endpoint, state: BindingState::Pending, registration_id: None })
        }).await
    }

    pub async fn set_binding_state(
        &self,
        binding: &Binding,
        next: BindingState,
    ) -> Result<bool, AetherError> {
        let binding = binding.clone();
        self.registry
            .transaction(move |tx| {
                let changed = tx.execute(
                "UPDATE acp_bindings SET state=?1 WHERE id=?2 AND generation=?3 AND state=?4",
                params![next.as_str(), binding.id, binding.generation, binding.state.as_str()],
            ).map_err(error)?;
                Ok(changed == 1)
            })
            .await
    }

    pub async fn accept_message(
        &self,
        binding: &str,
        principal: &str,
        request: &SendMessageRequest,
    ) -> Result<Acceptance, AetherError> {
        let (binding, principal, request) =
            (binding.to_owned(), principal.to_owned(), request.clone());
        self.registry
            .transaction(move |tx| {
                let message = request.message;
                let fingerprint = fingerprint(&message)?;
                if let Some(accepted) =
                    lookup_receipt(tx, &binding, &principal, &message.message_id, &fingerprint)?
                {
                    return Ok(accepted);
                }
                if message.task_id.is_some() || message.message_id.is_empty() {
                    return Err(error("expected a new message with a message ID"));
                }
                ensure_available(tx, &binding)?;
                let context_id = if let Some(context_id) = &message.context_id {
                    let exists: bool = tx
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM acp_contexts
                        WHERE binding_id=?1 AND principal=?2 AND id=?3)",
                            params![binding, principal, context_id],
                            |row| row.get(0),
                        )
                        .map_err(error)?;
                    if !exists {
                        return Err(error("unknown context"));
                    }
                    context_id.clone()
                } else {
                    let id = Uuid::new_v4().to_string();
                    tx.execute(
                        "INSERT INTO acp_contexts(binding_id,principal,id) VALUES (?1,?2,?3)",
                        params![binding, principal, id],
                    )
                    .map_err(error)?;
                    id
                };
                let message_id = message.message_id.clone();
                let task = Task {
                    id: Uuid::new_v4().to_string(),
                    context_id,
                    status: TaskStatus {
                        state: TaskState::Submitted,
                        message: None,
                        timestamp: Some(Utc::now().to_rfc3339()),
                    },
                    history: vec![message],
                    artifacts: Vec::new(),
                    metadata: None,
                };
                tx.execute(
                    "INSERT INTO acp_tasks(id,binding_id,principal,context_id,snapshot)
                 VALUES (?1,?2,?3,?4,?5)",
                    params![task.id, binding, principal, task.context_id, encode(&task)?],
                )
                .map_err(error)?;
                insert_receipt(
                    tx,
                    &binding,
                    &principal,
                    &message_id,
                    &fingerprint,
                    &task.id,
                    0,
                )?;
                let task = load_task(tx, &binding, &principal, &task.id)?
                    .ok_or_else(|| error("accepted task missing"))?;
                Ok(Acceptance {
                    task,
                    is_new: true,
                    receipt_revision: 0,
                })
            })
            .await
    }

    pub async fn get_task(
        &self,
        binding: &str,
        principal: &str,
        id: &str,
    ) -> Result<Option<StoredTask>, AetherError> {
        let (binding, principal, id) = (binding.to_owned(), principal.to_owned(), id.to_owned());
        self.registry
            .transaction(move |tx| load_task(tx, &binding, &principal, &id))
            .await
    }

    pub async fn attach_session(
        &self,
        binding: &str,
        principal: &str,
        task: &str,
        revision: i64,
        session: &str,
    ) -> Result<bool, AetherError> {
        let (binding, principal, task, session) = (
            binding.to_owned(),
            principal.to_owned(),
            task.to_owned(),
            session.to_owned(),
        );
        self.registry
            .transaction(move |tx| {
                let changed = tx
                    .execute(
                        "UPDATE acp_contexts SET session_id=?1
                 WHERE binding_id=?2 AND principal=?3
                   AND (session_id IS NULL OR session_id=?1)
                   AND EXISTS (SELECT 1 FROM acp_tasks t WHERE t.binding_id=?2
                     AND t.principal=?3 AND t.id=?4 AND t.revision=?5 AND t.terminal=0
                     AND t.dispatched=0 AND t.context_id=acp_contexts.id)",
                        params![session, binding, principal, task, revision],
                    )
                    .map_err(error)?;
                Ok(changed == 1)
            })
            .await
    }

    pub async fn claim_dispatch(
        &self,
        binding: &str,
        principal: &str,
        id: &str,
        revision: i64,
    ) -> Result<bool, AetherError> {
        let (binding, principal, id) = (binding.to_owned(), principal.to_owned(), id.to_owned());
        self.registry.transaction(move |tx| {
            let changed = tx.execute(
                "UPDATE acp_tasks SET revision=revision+1, dispatched=1
                 WHERE binding_id=?1 AND principal=?2 AND id=?3 AND revision=?4
                   AND dispatched=0 AND terminal=0
                   AND EXISTS (SELECT 1 FROM acp_bindings
                       WHERE id=?1 AND state IN ('active','retiring')
                         AND NOT EXISTS (SELECT 1 FROM acp_workspace_holds h
                            WHERE h.workspace_ref=json_extract(config,'$.workspace_ref')))
                   AND EXISTS (SELECT 1 FROM acp_contexts c WHERE c.binding_id=?1
                        AND c.principal=?2 AND c.id=acp_tasks.context_id AND c.session_id IS NOT NULL)",
                params![binding, principal, id, revision],
            ).map_err(error)?;
            Ok(changed == 1)
        }).await
    }

    pub async fn transition_task(
        &self,
        binding: &str,
        principal: &str,
        revision: i64,
        task: Task,
        permissions: Vec<Permission>,
    ) -> Result<bool, AetherError> {
        let (binding, principal) = (binding.to_owned(), principal.to_owned());
        self.registry
            .transaction(move |tx| {
                write_transition(tx, &binding, &principal, revision, &task, permissions)
            })
            .await
    }
}

pub(crate) fn write_transition(
    tx: &Transaction<'_>,
    binding: &str,
    principal: &str,
    revision: i64,
    task: &Task,
    mut permissions: Vec<Permission>,
) -> Result<bool, AetherError> {
    let terminal = is_terminal(task.status.state) || task.status.state == TaskState::AuthRequired;
    if terminal {
        for permission in &mut permissions {
            permission.state = match permission.state {
                PermissionState::Open => PermissionState::Closed,
                PermissionState::Claimed => PermissionState::Uncertain,
                state => state,
            };
        }
    }
    let changed = tx
        .execute(
            "UPDATE acp_tasks SET snapshot=?1, permissions=?2, terminal=?3, revision=revision+1
         WHERE binding_id=?4 AND principal=?5 AND id=?6 AND context_id=?7
            AND revision=?8 AND terminal=0",
            params![
                encode(task)?,
                encode(&permissions)?,
                terminal,
                binding,
                principal,
                task.id,
                task.context_id,
                revision
            ],
        )
        .map_err(error)?;
    Ok(changed == 1)
}

pub(crate) fn is_terminal(state: TaskState) -> bool {
    matches!(
        state,
        TaskState::Completed | TaskState::Failed | TaskState::Canceled | TaskState::Rejected
    )
}

pub(crate) fn load_binding(tx: &Transaction<'_>, id: &str) -> Result<Option<Binding>, AetherError> {
    tx.query_row(
        "SELECT generation,state,config,endpoint,registration_id FROM acp_bindings WHERE id=?1",
        [id],
        |r| {
            Ok((
                r.get(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get(3)?,
                r.get(4)?,
            ))
        },
    )
    .optional()
    .map_err(error)?
    .map(|(generation, state, config, endpoint, registration_id)| {
        Ok(Binding {
            id: id.to_owned(),
            generation,
            state: BindingState::parse(&state)?,
            config: decode(&config)?,
            endpoint,
            registration_id,
        })
    })
    .transpose()
}

fn ensure_available(tx: &Transaction<'_>, id: &str) -> Result<(), AetherError> {
    let binding = load_binding(tx, id)?.ok_or_else(|| error("unknown binding"))?;
    if binding.state != BindingState::Active {
        return Err(error("binding is not accepting new tasks"));
    }
    let held: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM acp_workspace_holds WHERE workspace_ref=?1)",
            [binding.config.workspace_ref],
            |r| r.get(0),
        )
        .map_err(error)?;
    if held {
        return Err(error("workspace is held pending inspection"));
    }
    Ok(())
}

pub(crate) fn load_task(
    tx: &Transaction<'_>,
    binding: &str,
    principal: &str,
    id: &str,
) -> Result<Option<StoredTask>, AetherError> {
    tx.query_row(
        "SELECT t.snapshot,t.revision,t.dispatched,c.session_id,t.permissions
         FROM acp_tasks t JOIN acp_contexts c ON
            c.binding_id=t.binding_id AND c.principal=t.principal AND c.id=t.context_id
         WHERE t.binding_id=?1 AND t.principal=?2 AND t.id=?3",
        params![binding, principal, id],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get::<_, String>(4)?,
            ))
        },
    )
    .optional()
    .map_err(error)?
    .map(
        |(snapshot, revision, dispatched, session_id, permissions)| {
            Ok(StoredTask {
                task: decode(&snapshot)?,
                revision,
                dispatched,
                session_id,
                permissions: decode(&permissions)?,
            })
        },
    )
    .transpose()
}

pub(crate) fn lookup_receipt(
    tx: &Transaction<'_>,
    binding: &str,
    principal: &str,
    id: &str,
    fingerprint: &str,
) -> Result<Option<Acceptance>, AetherError> {
    let receipt = tx
        .query_row(
            "SELECT fingerprint,task_id,revision FROM acp_receipts
         WHERE binding_id=?1 AND principal=?2 AND message_id=?3",
            params![binding, principal, id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(error)?;
    let Some((saved, task_id, receipt_revision)) = receipt else {
        return Ok(None);
    };
    if saved != fingerprint {
        return Err(error("message ID already used for different content"));
    }
    let task = load_task(tx, binding, principal, &task_id)?
        .ok_or_else(|| error("receipt task missing"))?;
    Ok(Some(Acceptance {
        task,
        is_new: false,
        receipt_revision,
    }))
}

pub(crate) fn insert_receipt(
    tx: &Transaction<'_>,
    binding: &str,
    principal: &str,
    message_id: &str,
    fingerprint: &str,
    task_id: &str,
    revision: i64,
) -> Result<(), AetherError> {
    tx.execute(
        "INSERT INTO acp_receipts(binding_id,principal,message_id,fingerprint,task_id,revision)
         VALUES (?1,?2,?3,?4,?5,?6)",
        params![
            binding,
            principal,
            message_id,
            fingerprint,
            task_id,
            revision
        ],
    )
    .map_err(error)?;
    Ok(())
}

fn encode(value: &impl Serialize) -> Result<String, AetherError> {
    serde_json::to_string(value).map_err(error)
}

fn decode<T: DeserializeOwned>(value: &str) -> Result<T, AetherError> {
    serde_json::from_str(value).map_err(error)
}

pub(crate) fn error(message: impl std::fmt::Display) -> AetherError {
    AetherError::RegistryError {
        message: message.to_string(),
    }
}

#[derive(Default)]
pub(crate) struct TaskFilter {
    pub context: Option<String>,
    pub state: Option<String>,
    pub updated_after: Option<String>,
    pub after: Option<(String, i64)>,
    pub limit: u32,
}

impl AdapterStore {
    pub(crate) async fn list_tasks(
        &self,
        binding: &str,
        principal: &str,
        filter: TaskFilter,
    ) -> Result<(Vec<Task>, Option<(String, i64)>, usize), AetherError> {
        let (binding, principal) = (binding.to_owned(), principal.to_owned());
        self.registry.transaction(move |tx| {
            let scope = "FROM acp_tasks
                WHERE binding_id=?1 AND principal=?2
                  AND (?3 IS NULL OR context_id=?3)
                  AND (?4 IS NULL OR json_extract(snapshot,'$.status.state')=?4)
                  AND (?5 IS NULL OR julianday(json_extract(snapshot,'$.status.timestamp'))>=julianday(?5))";
            let count = tx.query_row(
                &format!("SELECT COUNT(*) {scope}"),
                params![binding,principal,filter.context,filter.state,filter.updated_after],
                |row| row.get(0),
            ).map_err(error)?;
            let timestamp = "json_extract(snapshot,'$.status.timestamp')";
            let mut statement = tx.prepare(&format!(
                "SELECT rowid,snapshot,{timestamp} {scope}
                 AND (?6 IS NULL OR {timestamp} < ?6 OR ({timestamp} = ?6 AND rowid < ?7))
                 ORDER BY {timestamp} DESC, rowid DESC LIMIT ?8"
            )).map_err(error)?;
            let (after_timestamp, after_row) = filter.after.as_ref().map_or(
                (None, 0), |(timestamp, row)| (Some(timestamp.as_str()), *row)
            );
            let mut rows = statement.query(params![
                binding,principal,filter.context,filter.state,filter.updated_after,
                after_timestamp,after_row,filter.limit+1
            ]).map_err(error)?;
            let mut tasks = Vec::new();
            let mut cursor = None;
            let mut last = None;
            while let Some(row) = rows.next().map_err(error)? {
                if tasks.len() == filter.limit as usize {
                    cursor = last;
                    break;
                }
                last = Some((row.get(2).map_err(error)?, row.get(0).map_err(error)?));
                let snapshot: String = row.get(1).map_err(error)?;
                tasks.push(decode(&snapshot)?);
            }
            Ok((tasks, cursor, count))
        }).await
    }
}

pub(crate) fn fingerprint(message: &crate::Message) -> Result<String, AetherError> {
    encode(&serde_json::to_value(message).map_err(error)?)
}

impl AdapterStore {
    pub(crate) async fn receipt(
        &self,
        binding: &str,
        principal: &str,
        message: &crate::Message,
    ) -> Result<Option<Acceptance>, AetherError> {
        let (binding, principal, id) = (
            binding.to_owned(),
            principal.to_owned(),
            message.message_id.clone(),
        );
        let fingerprint = fingerprint(message)?;
        self.registry
            .transaction(move |tx| lookup_receipt(tx, &binding, &principal, &id, &fingerprint))
            .await
    }

    pub(crate) async fn commit_decision(
        &self,
        binding: &str,
        principal: &str,
        revision: i64,
        task: Task,
        permissions: Vec<Permission>,
        message: crate::Message,
    ) -> Result<Acceptance, AetherError> {
        let (binding, principal) = (binding.to_owned(), principal.to_owned());
        let fingerprint = fingerprint(&message)?;
        self.registry
            .transaction(move |tx| {
                if let Some(accepted) =
                    lookup_receipt(tx, &binding, &principal, &message.message_id, &fingerprint)?
                {
                    return Ok(accepted);
                }
                if !write_transition(tx, &binding, &principal, revision, &task, permissions)? {
                    return Err(error(
                        "task changed before the permission answer could be accepted",
                    ));
                }
                let receipt_revision = revision + 1;
                insert_receipt(
                    tx,
                    &binding,
                    &principal,
                    &message.message_id,
                    &fingerprint,
                    &task.id,
                    receipt_revision,
                )?;
                let task = load_task(tx, &binding, &principal, &task.id)?
                    .ok_or_else(|| error("task disappeared"))?;
                Ok(Acceptance {
                    task,
                    is_new: true,
                    receipt_revision,
                })
            })
            .await
    }
}
