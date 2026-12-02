use crate::a2a_client::SendMessageRequest;
use crate::card_registry::ResolvedInterface;
use crate::resume::{GateDecision, GateKey, GateRecord, GateRequest, GateState, OutboxState};
use crate::AetherError;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::Value;

type GateRow = (String, String, Option<String>, String, Option<String>);
type ExpiredGateRow = (
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
);
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, PartialEq)]
pub enum ExecutionStatus {
    Planning,
    Running,
    Suspended,
    Succeeded,
    Failed,
}

impl ExecutionStatus {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Planning => "planning",
            Self::Running => "running",
            Self::Suspended => "suspended",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
        }
    }
    pub fn parse(s: &str) -> Self {
        match s {
            "planning" => Self::Planning,
            "suspended" => Self::Suspended,
            "succeeded" => Self::Succeeded,
            "failed" => Self::Failed,
            _ => Self::Running,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum NodeStatus {
    Pending,
    Running,
    Done,
    Skipped,
    Suspended,
    Failed,
}

impl NodeStatus {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Done => "done",
            Self::Skipped => "skipped",
            Self::Suspended => "suspended",
            Self::Failed => "failed",
        }
    }
    pub fn parse(s: &str) -> Self {
        match s {
            "running" => Self::Running,
            "done" => Self::Done,
            "skipped" => Self::Skipped,
            "suspended" => Self::Suspended,
            "failed" => Self::Failed,
            _ => Self::Pending,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExecutionRecord {
    pub workflow_id: String,
    pub status: ExecutionStatus,
    pub workflow_spec: String,
    pub initial_payload: String,
    pub result: Option<String>,
    pub error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone)]
pub struct ExecutionNodeRecord {
    pub workflow_id: String,
    pub node_id: String,
    pub status: NodeStatus,
    pub output: Option<String>,
    pub session_id: Option<String>,
    pub approval_id: Option<String>,
    pub kind: Option<String>,
    pub prompt: Option<String>,
    pub gate_deadline: Option<String>,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AttemptScope {
    Planning,
    Node { node_id: String },
}

/// Scope and named driver that owns a workflow invocation attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptOwner {
    pub workflow_id: String,
    pub driver_id: String,
    pub scope: AttemptScope,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    Prepared,
    PossiblySent,
    DeliveryUnknown,
    Accepted,
    Terminal,
}

impl DeliveryState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::PossiblySent => "possibly_sent",
            Self::DeliveryUnknown => "delivery_unknown",
            Self::Accepted => "accepted",
            Self::Terminal => "terminal",
        }
    }

    fn parse(value: &str) -> Self {
        match value {
            "prepared" => Self::Prepared,
            "possibly_sent" => Self::PossiblySent,
            "delivery_unknown" => Self::DeliveryUnknown,
            "accepted" => Self::Accepted,
            "terminal" => Self::Terminal,
            // Unknown on-disk states must not be interpreted as safe to replay.
            _ => Self::DeliveryUnknown,
        }
    }
}

fn parse_gate_state(value: &str) -> GateState {
    match value {
        "open" => GateState::Open,
        "decided" => GateState::Decided,
        _ => GateState::Expired,
    }
}

fn parse_outbox_state(value: &str) -> OutboxState {
    match value {
        "pending" => OutboxState::Pending,
        "possibly_sent" => OutboxState::PossiblySent,
        "accepted" => OutboxState::Accepted,
        "obsolete" => OutboxState::Obsolete,
        _ => OutboxState::DeliveryUnknown,
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecutionAttempt {
    pub attempt_id: String,
    pub owner: AttemptOwner,
    pub target: ResolvedInterface,
    pub outbound: SendMessageRequest,
    pub delivery_state: DeliveryState,
    pub task_id: Option<String>,
    pub context_id: Option<String>,
    pub last_remote_state: Option<String>,
    pub diagnostic: Option<String>,
    pub output: Option<Value>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Clone)]
pub struct ExecutionStore {
    conn: Arc<Mutex<Connection>>,
}

struct OutputAttempt {
    workflow_id: String,
    node_id: Option<String>,
    scope: String,
    state: String,
    output: Option<String>,
    diagnostic: Option<String>,
}

fn read_attempt_for_output(
    tx: &rusqlite::Transaction<'_>,
    attempt_id: &str,
) -> Result<OutputAttempt, AetherError> {
    tx.query_row(
        "SELECT workflow_id,node_id,scope,delivery_state,output_json,diagnostic FROM execution_attempts WHERE attempt_id=?1",
        [attempt_id],
        |row| Ok(OutputAttempt {
            workflow_id: row.get(0)?,
            node_id: row.get(1)?,
            scope: row.get(2)?,
            state: row.get(3)?,
            output: row.get(4)?,
            diagnostic: row.get(5)?,
        }),
    ).map_err(store_err)
}

fn write_attempt_output(
    tx: &rusqlite::Transaction<'_>,
    attempt_id: &str,
    attempt: &OutputAttempt,
    output: &str,
    now: &str,
) -> Result<(), AetherError> {
    if let Some(node_id) = &attempt.node_id {
        let changed = tx.execute(
            "UPDATE execution_nodes SET status='done',output=?3,session_id=NULL,approval_id=NULL,kind=NULL,prompt=NULL,gate_deadline=NULL,updated_at=?4 WHERE workflow_id=?1 AND node_id=?2 AND status IN ('pending','running','suspended')",
            params![attempt.workflow_id,node_id,output,now],
        ).map_err(store_err)?;
        if changed != 1 {
            return Err(store_err("node output commit lost its state race"));
        }
    } else if attempt.scope != "planning" {
        return Err(store_err(
            "only a planner attempt can commit without a node",
        ));
    }
    tx.execute(
        "UPDATE execution_attempts SET delivery_state='terminal',output_json=?2,last_remote_state=COALESCE(last_remote_state,'completed'),updated_at=?3 WHERE attempt_id=?1",
        params![attempt_id,output,now],
    ).map_err(store_err)?;
    Ok(())
}

fn store_err(e: impl ToString) -> AetherError {
    AetherError::WorkflowError {
        message: e.to_string(),
    }
}

fn incompatible_store(message: impl Into<String>) -> AetherError {
    store_err(format!(
        "{}; create a fresh execution store",
        message.into()
    ))
}

const EXECUTION_SCHEMA_VERSION: i64 = 1;

fn lease_is_held(
    tx: &Transaction<'_>,
    workflow_id: &str,
    driver_id: &str,
    now: &str,
) -> Result<(), String> {
    let held: Option<(Option<String>, Option<String>)> = tx
        .query_row(
            "SELECT claimed_by, lease_expiry FROM executions WHERE workflow_id=?1",
            params![workflow_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    let Some((Some(owner), Some(expiry))) = held else {
        return Err(format!(
            "workflow '{workflow_id}' has no active driver lease"
        ));
    };
    let expiry = chrono::DateTime::parse_from_rfc3339(&expiry)
        .map_err(|e| format!("invalid persisted driver lease expiry: {e}"))?;
    let now = chrono::DateTime::parse_from_rfc3339(now)
        .map_err(|e| format!("invalid current timestamp: {e}"))?;
    if owner != driver_id || expiry < now {
        return Err(format!(
            "driver '{driver_id}' does not hold workflow '{workflow_id}' lease"
        ));
    }
    Ok(())
}

fn normalize_timestamp(value: &str) -> Result<String, String> {
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|time| time.to_utc().to_rfc3339())
        .map_err(|e| format!("invalid RFC3339 timestamp '{value}': {e}"))
}

fn gate_key_storage(key: &GateKey) -> Result<(String, String), String> {
    let identity = serde_json::to_string(&key.identity).map_err(|e| e.to_string())?;
    Ok((format!("{}:{identity}", key.attempt_id), identity))
}

fn parse_attempt_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ExecutionAttempt> {
    let workflow_id: String = row.get(1)?;
    let node_id: Option<String> = row.get(2)?;
    let driver_id: String = row.get(4)?;
    let scope = if let Some(node_id) = node_id {
        AttemptScope::Node { node_id }
    } else {
        AttemptScope::Planning
    };
    let target: String = row.get(5)?;
    let outbound: String = row.get(6)?;
    Ok(ExecutionAttempt {
        attempt_id: row.get(0)?,
        owner: AttemptOwner {
            workflow_id,
            driver_id,
            scope,
        },
        target: serde_json::from_str(&target).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(
                target.len(),
                rusqlite::types::Type::Text,
                Box::new(e),
            )
        })?,
        outbound: serde_json::from_str(&outbound).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(
                outbound.len(),
                rusqlite::types::Type::Text,
                Box::new(e),
            )
        })?,
        delivery_state: DeliveryState::parse(&row.get::<_, String>(7)?),
        task_id: row.get(8)?,
        context_id: row.get(9)?,
        last_remote_state: row.get(10)?,
        diagnostic: row.get(11)?,
        output: row
            .get::<_, Option<String>>(12)?
            .map(|json| serde_json::from_str(&json))
            .transpose()
            .map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    12,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })?,
        created_at: row.get(13)?,
        updated_at: row.get(14)?,
    })
}

fn load_gate_tx(tx: &Transaction<'_>, key: &GateKey) -> Result<Option<GateRecord>, String> {
    let (storage_key, _) = gate_key_storage(key)?;
    let row: Option<(String, Option<String>, Option<String>)> = tx
        .query_row(
            "SELECT request_json, decision_json, outbound_delivery_state FROM execution_gates WHERE gate_key=?1",
            params![storage_key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    row.map(|(request, decision, delivery)| {
        let request: GateRequest = serde_json::from_str(&request).map_err(|e| e.to_string())?;
        let decision = decision
            .map(|json| serde_json::from_str(&json).map_err(|e| e.to_string()))
            .transpose()?;
        let state: String = tx
            .query_row(
                "SELECT state FROM execution_gates WHERE gate_key=?1",
                params![storage_key],
                |row| row.get(0),
            )
            .map_err(|e| e.to_string())?;
        let state = parse_gate_state(&state);
        Ok(GateRecord {
            request,
            state,
            decision,
            outbox_state: delivery.map(|state| parse_outbox_state(&state)),
        })
    })
    .transpose()
}

impl ExecutionStore {
    pub fn open(path: &str) -> Result<Self, AetherError> {
        let conn = Connection::open(path).map_err(store_err)?;
        let version: i64 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(store_err)?;
        let tables = {
            let mut stmt = conn
                .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")
                .map_err(store_err)?;
            let result = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(store_err)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(store_err)?;
            result
        };
        if version == 0 && !tables.is_empty() {
            return Err(incompatible_store(
                "legacy or unrecognized execution schema",
            ));
        }
        if version != 0 && version != EXECUTION_SCHEMA_VERSION {
            return Err(incompatible_store(format!(
                "execution schema version {version} is incompatible"
            )));
        }
        if version == EXECUTION_SCHEMA_VERSION {
            for (table, required) in [
                (
                    "executions",
                    &[
                        "workflow_id",
                        "status",
                        "workflow_spec",
                        "initial_payload",
                        "result",
                        "error",
                        "claimed_by",
                        "lease_expiry",
                        "created_at",
                        "updated_at",
                    ][..],
                ),
                (
                    "execution_nodes",
                    &[
                        "workflow_id",
                        "node_id",
                        "status",
                        "output",
                        "session_id",
                        "approval_id",
                        "kind",
                        "prompt",
                        "gate_deadline",
                        "updated_at",
                    ][..],
                ),
                (
                    "execution_attempts",
                    &[
                        "attempt_id",
                        "workflow_id",
                        "node_id",
                        "scope",
                        "driver_id",
                        "target_json",
                        "outbound_json",
                        "message_id",
                        "delivery_state",
                        "task_id",
                        "context_id",
                        "last_remote_state",
                        "diagnostic",
                        "output_json",
                        "created_at",
                        "updated_at",
                    ][..],
                ),
                (
                    "execution_gates",
                    &[
                        "gate_key",
                        "attempt_id",
                        "identity_json",
                        "state",
                        "request_json",
                        "deadline",
                        "decision_json",
                        "outbound_json",
                        "outbound_message_id",
                        "created_at",
                        "updated_at",
                        "outbound_delivery_state",
                    ][..],
                ),
            ] {
                if !tables.iter().any(|found| found == table) {
                    return Err(incompatible_store(format!(
                        "execution schema is missing {table}"
                    )));
                }
                let mut stmt = conn
                    .prepare(&format!("PRAGMA table_info({table})"))
                    .map_err(store_err)?;
                let columns = stmt
                    .query_map([], |row| row.get::<_, String>(1))
                    .map_err(store_err)?
                    .collect::<Result<std::collections::HashSet<_>, _>>()
                    .map_err(store_err)?;
                if let Some(missing) = required.iter().find(|column| !columns.contains(**column)) {
                    return Err(incompatible_store(format!(
                        "execution schema table {table} is missing column {missing}"
                    )));
                }
            }
        }
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;")
            .map_err(store_err)?;
        if version == 0 {
            conn.execute_batch(
            "BEGIN IMMEDIATE;
            CREATE TABLE executions (
                workflow_id     TEXT PRIMARY KEY,
                status          TEXT NOT NULL DEFAULT 'planning',
                workflow_spec   TEXT,
                initial_payload TEXT NOT NULL,
                result          TEXT,
                error           TEXT,
                claimed_by      TEXT,
                lease_expiry    TEXT,
                created_at      TEXT NOT NULL,
                updated_at      TEXT NOT NULL
            );
            CREATE TABLE execution_nodes (
                workflow_id   TEXT NOT NULL REFERENCES executions(workflow_id) ON DELETE CASCADE,
                node_id       TEXT NOT NULL,
                status        TEXT NOT NULL DEFAULT 'pending',
                output        TEXT,
                session_id    TEXT,
                approval_id   TEXT,
                kind          TEXT,
                prompt        TEXT,
                gate_deadline TEXT,
                updated_at    TEXT NOT NULL,
                PRIMARY KEY (workflow_id, node_id)
            );
            CREATE TABLE execution_attempts (
                attempt_id TEXT PRIMARY KEY,
                workflow_id TEXT NOT NULL REFERENCES executions(workflow_id) ON DELETE CASCADE,
                node_id TEXT,
                scope TEXT NOT NULL,
                driver_id TEXT NOT NULL,
                target_json TEXT NOT NULL,
                outbound_json TEXT NOT NULL,
                message_id TEXT NOT NULL UNIQUE,
                delivery_state TEXT NOT NULL,
                task_id TEXT,
                context_id TEXT,
                last_remote_state TEXT,
                diagnostic TEXT,
                output_json TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX execution_attempts_workflow ON execution_attempts(workflow_id, created_at);
            CREATE TABLE execution_gates (
                gate_key TEXT PRIMARY KEY,
                attempt_id TEXT NOT NULL REFERENCES execution_attempts(attempt_id) ON DELETE CASCADE,
                identity_json TEXT NOT NULL,
                state TEXT NOT NULL,
                request_json TEXT NOT NULL,
                deadline TEXT,
                decision_json TEXT,
                outbound_json TEXT,
                outbound_message_id TEXT UNIQUE,
                outbound_delivery_state TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(attempt_id, identity_json)
            );
            CREATE INDEX execution_gates_open ON execution_gates(state, created_at);
            PRAGMA user_version=1;
            COMMIT;",
        )
        .map_err(store_err)?;
        }
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Test-only: open a fresh SQLite store backed by a unique temp file.
    /// Durability tests use real files (never `:memory:`) so drop+reopen can
    /// exercise a true restart.
    #[cfg(test)]
    pub(crate) fn open_temp() -> Self {
        Self::open(
            crate::temp_db_path("aether-exec")
                .to_str()
                .expect("utf8 temp path"),
        )
        .expect("open temp execution store")
    }

    /// Create a durable planning record before making the planner call. The
    /// validated DAG remains NULL until `activate_workflow` commits it with
    /// its initial node rows.
    pub async fn create_planning_execution(
        &self,
        workflow_id: &str,
        initial_payload: &str,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let workflow_id = workflow_id.to_owned();
        let payload = initial_payload.to_owned();
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            tx.execute(
                "INSERT INTO executions (workflow_id,status,workflow_spec,initial_payload,created_at,updated_at)
                 VALUES (?1,'planning',NULL,?2,?3,?3)",
                params![workflow_id, payload, now],
            )
            .map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    /// Atomically publishes a validated DAG and creates its local node state.
    pub async fn activate_workflow(
        &self,
        workflow_id: &str,
        workflow_spec: &str,
        node_ids: &[String],
        driver_id: &str,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let workflow_id = workflow_id.to_owned();
        let spec = workflow_spec.to_owned();
        let nodes = node_ids.to_vec();
        let driver = driver_id.to_owned();
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| e.to_string())?;
            lease_is_held(&tx, &workflow_id, &driver, &now)?;
            let changed = tx
                .execute(
                    "UPDATE executions SET status='running',workflow_spec=?2,updated_at=?3
                     WHERE workflow_id=?1 AND status IN ('planning','suspended') AND workflow_spec IS NULL",
                    params![workflow_id, spec, now],
                )
                .map_err(|e| e.to_string())?;
            if changed != 1 {
                return Err("workflow is missing or has already been activated".to_owned());
            }
            for node_id in nodes {
                tx.execute(
                    "INSERT INTO execution_nodes(workflow_id,node_id,status,updated_at)
                     VALUES (?1,?2,'pending',?3)",
                    params![workflow_id, node_id, now],
                )
                .map_err(|e| e.to_string())?;
            }
            tx.commit().map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    /// Persist the exact resolved endpoint and full outbound A2A message before
    /// sending it. A planning attempt is accepted only for a durable planning
    /// record; a node attempt is tied to a locally running or pending node.
    pub async fn begin_attempt(
        &self,
        owner: AttemptOwner,
        target: ResolvedInterface,
        outbound: SendMessageRequest,
    ) -> Result<ExecutionAttempt, AetherError> {
        let conn = Arc::clone(&self.conn);
        let target_json = serde_json::to_string(&target).map_err(store_err)?;
        let outbound_json = serde_json::to_string(&outbound).map_err(store_err)?;
        if outbound.message.message_id.trim().is_empty() {
            return Err(store_err(
                "outbound message must have a persisted message ID",
            ));
        }
        let message_id = outbound.message.message_id.clone();
        let attempt_id = uuid::Uuid::new_v4().to_string();
        let now = chrono::Utc::now().to_rfc3339();
        let result_id = attempt_id.clone();
        let closure_result_id = result_id.clone();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            lease_is_held(&tx, &owner.workflow_id, &owner.driver_id, &now)?;
            let status: String = tx
                .query_row(
                    "SELECT status FROM executions WHERE workflow_id=?1",
                    params![owner.workflow_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("workflow '{}' does not exist", owner.workflow_id))?;
            let (scope, node_id) = match &owner.scope {
                AttemptScope::Planning => {
                    if status != "planning" {
                        return Err("planner attempt requires a workflow in planning state".into());
                    }
                    ("planning", None)
                }
                AttemptScope::Node { node_id } => {
                    if status != "running" && status != "suspended" {
                        return Err("node attempt requires an active workflow".into());
                    }
                    let node_status: Option<String> = tx
                        .query_row(
                            "SELECT status FROM execution_nodes WHERE workflow_id=?1 AND node_id=?2",
                            params![owner.workflow_id, node_id],
                            |row| row.get(0),
                        )
                        .optional()
                        .map_err(|e| e.to_string())?;
                    match node_status.as_deref() {
                        Some("pending") | Some("running") => {}
                        Some(_) => return Err(format!("node '{node_id}' is not dispatchable")),
                        None => return Err(format!("node '{node_id}' does not exist")),
                    }
                    ("node", Some(node_id.clone()))
                }
            };
            let prior_state: Option<String> = if let Some(node_id) = &node_id {
                tx.query_row(
                    "SELECT delivery_state FROM execution_attempts WHERE workflow_id=?1 AND node_id=?2 ORDER BY rowid DESC LIMIT 1",
                    params![owner.workflow_id,node_id], |row| row.get(0)
                ).optional().map_err(|e| e.to_string())?
            } else {
                tx.query_row(
                    "SELECT delivery_state FROM execution_attempts WHERE workflow_id=?1 AND scope='planning' ORDER BY rowid DESC LIMIT 1",
                    params![owner.workflow_id], |row| row.get(0)
                ).optional().map_err(|e| e.to_string())?
            };
            if matches!(prior_state.as_deref(), Some("possibly_sent" | "delivery_unknown" | "accepted")) {
                return Err("prior attempt may still have a remote effect; reconcile or terminalize it before retry".into());
            }
            if let Some(node_id) = &node_id {
                tx.execute(
                    "UPDATE execution_nodes SET status='running',updated_at=?3 WHERE workflow_id=?1 AND node_id=?2",
                    params![owner.workflow_id, node_id, now],
                )
                .map_err(|e| e.to_string())?;
            }
            tx.execute(
                "INSERT INTO execution_attempts
                 (attempt_id,workflow_id,node_id,scope,driver_id,target_json,outbound_json,message_id,delivery_state,created_at,updated_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'prepared',?9,?9)",
                params![attempt_id, owner.workflow_id, node_id, scope, owner.driver_id, target_json, outbound_json, message_id, now],
            )
            .map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())?;
            Ok(closure_result_id)
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)?;
        self.load_attempt(&result_id)
            .await?
            .ok_or_else(|| store_err("attempt disappeared after insertion"))
    }

    pub async fn load_attempt(
        &self,
        attempt_id: &str,
    ) -> Result<Option<ExecutionAttempt>, AetherError> {
        let conn = Arc::clone(&self.conn);
        let attempt_id = attempt_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.query_row(
                "SELECT attempt_id,workflow_id,node_id,scope,driver_id,target_json,outbound_json,delivery_state,task_id,context_id,last_remote_state,diagnostic,output_json,created_at,updated_at
                 FROM execution_attempts
                 WHERE attempt_id=?1",
                params![attempt_id],
                parse_attempt_row,
            )
            .optional()
            .map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    pub async fn list_attempts(
        &self,
        workflow_id: &str,
    ) -> Result<Vec<ExecutionAttempt>, AetherError> {
        let conn = Arc::clone(&self.conn);
        let workflow_id = workflow_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let mut stmt = conn.prepare(
                "SELECT attempt_id,workflow_id,node_id,scope,driver_id,target_json,outbound_json,delivery_state,task_id,context_id,last_remote_state,diagnostic,output_json,created_at,updated_at
                 FROM execution_attempts WHERE workflow_id=?1 ORDER BY rowid",
            ).map_err(|e| e.to_string())?;
            let attempts = stmt.query_map(params![workflow_id], parse_attempt_row)
                .map_err(|e| e.to_string())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string());
            attempts
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    async fn transition_attempt(
        &self,
        attempt_id: &str,
        driver_id: &str,
        allowed: &'static str,
        next: DeliveryState,
        diagnostic: Option<&str>,
        remote_state: Option<&str>,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let attempt_id = attempt_id.to_owned();
        let driver_id = driver_id.to_owned();
        let diagnostic = diagnostic.map(str::to_owned);
        let remote_state = remote_state.map(str::to_owned);
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || -> Result<(), String> {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let (workflow_id, state): (String, String) = tx
                .query_row(
                    "SELECT workflow_id,delivery_state FROM execution_attempts WHERE attempt_id=?1",
                    params![attempt_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|e| e.to_string())?;
            lease_is_held(&tx, &workflow_id, &driver_id, &now)?;
            if state != allowed {
                return Err("attempt transition is stale or invalid".into());
            }
            let changed = tx.execute(
                "UPDATE execution_attempts SET delivery_state=?2,diagnostic=COALESCE(?3,diagnostic),last_remote_state=COALESCE(?4,last_remote_state),updated_at=?5 WHERE attempt_id=?1 AND delivery_state=?6",
                params![attempt_id,next.as_str(),diagnostic,remote_state,now,allowed],
            ).map_err(|e| e.to_string())?;
            if changed != 1 { return Err("attempt transition lost its state race".into()); }
            tx.commit().map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    /// Write the durable pre-send transition immediately before invoking the client.
    pub async fn mark_potentially_sent(
        &self,
        attempt_id: &str,
        driver_id: &str,
    ) -> Result<(), AetherError> {
        self.transition_attempt(
            attempt_id,
            driver_id,
            "prepared",
            DeliveryState::PossiblySent,
            None,
            None,
        )
        .await
    }

    pub async fn mark_delivery_unknown(
        &self,
        attempt_id: &str,
        driver_id: &str,
        diagnostic: &str,
    ) -> Result<(), AetherError> {
        self.transition_attempt(
            attempt_id,
            driver_id,
            "possibly_sent",
            DeliveryState::DeliveryUnknown,
            Some(diagnostic),
            None,
        )
        .await
    }

    /// Permit another send only when the exact saved destination opted into
    /// same-message-ID replay. The persisted body and ID are never regenerated.
    pub async fn rearm_attempt_replay(
        &self,
        attempt_id: &str,
        driver_id: &str,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let attempt_id = attempt_id.to_owned();
        let driver_id = driver_id.to_owned();
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let (workflow_id,target_json,state): (String,String,String) = tx.query_row(
                "SELECT workflow_id,target_json,delivery_state FROM execution_attempts WHERE attempt_id=?1",
                params![attempt_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))
            ).map_err(|e| e.to_string())?;
            lease_is_held(&tx,&workflow_id,&driver_id,&now)?;
            let target: ResolvedInterface = serde_json::from_str(&target_json).map_err(|e| e.to_string())?;
            if state != "delivery_unknown" || !target.replay_same_message_id {
                return Err("attempt replay is not enabled for this uncertain delivery".into());
            }
            let changed = tx.execute("UPDATE execution_attempts SET delivery_state='possibly_sent',updated_at=?2 WHERE attempt_id=?1 AND delivery_state='delivery_unknown'", params![attempt_id,now]).map_err(|e| e.to_string())?;
            if changed != 1 { return Err("attempt replay transition lost its state race".into()); }
            tx.commit().map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    pub async fn update_remote_state(
        &self,
        attempt_id: &str,
        driver_id: &str,
        remote_state: &str,
    ) -> Result<(), AetherError> {
        self.transition_attempt(
            attempt_id,
            driver_id,
            "accepted",
            DeliveryState::Accepted,
            None,
            Some(remote_state),
        )
        .await
    }

    pub async fn bind_remote(
        &self,
        attempt_id: &str,
        driver_id: &str,
        task_id: &str,
        context_id: &str,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let attempt_id = attempt_id.to_owned();
        let driver_id = driver_id.to_owned();
        let task_id = task_id.to_owned();
        let context_id = context_id.to_owned();
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || -> Result<(), String> {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let (workflow_id, existing_task, existing_context, state): (String, Option<String>, Option<String>, String) = tx.query_row(
                "SELECT workflow_id,task_id,context_id,delivery_state FROM execution_attempts WHERE attempt_id=?1",
                params![attempt_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))
            ).map_err(|e| e.to_string())?;
            lease_is_held(&tx, &workflow_id, &driver_id, &now)?;
            if !matches!(state.as_str(), "possibly_sent" | "delivery_unknown" | "accepted") {
                return Err("remote binding is stale or attempt was never possibly sent".into());
            }
            if existing_task.as_deref().is_some_and(|value| value != task_id) || existing_context.as_deref().is_some_and(|value| value != context_id) {
                return Err("remote binding conflicts with the saved task/context IDs".into());
            }
            tx.execute(
                "UPDATE execution_attempts SET task_id=?2,context_id=?3,delivery_state='accepted',updated_at=?4 WHERE attempt_id=?1",
                params![attempt_id,task_id,context_id,now],
            ).map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    /// Record a successful direct A2A message response that returned no task.
    pub async fn mark_direct_result_accepted(
        &self,
        attempt_id: &str,
        driver_id: &str,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let attempt_id = attempt_id.to_owned();
        let driver_id = driver_id.to_owned();
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let (workflow_id, task_id, context_id, state): (String, Option<String>, Option<String>, String) = tx.query_row(
                "SELECT workflow_id,task_id,context_id,delivery_state FROM execution_attempts WHERE attempt_id=?1",
                params![attempt_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))
            ).map_err(|e| e.to_string())?;
            lease_is_held(&tx, &workflow_id, &driver_id, &now)?;
            if task_id.is_some() || context_id.is_some() || !matches!(state.as_str(), "possibly_sent" | "delivery_unknown") {
                return Err("direct-message acceptance does not match this attempt state".into());
            }
            tx.execute("UPDATE execution_attempts SET delivery_state='accepted',last_remote_state='direct_message',updated_at=?2 WHERE attempt_id=?1", params![attempt_id,now]).map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    pub async fn record_terminal_failure(
        &self,
        attempt_id: &str,
        driver_id: &str,
        diagnostic: &str,
        last_remote_state: Option<&str>,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let attempt_id = attempt_id.to_owned();
        let driver_id = driver_id.to_owned();
        let diagnostic = diagnostic.to_owned();
        let remote_state = last_remote_state.map(str::to_owned);
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || -> Result<(), String> {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let (workflow_id, node_id, state, prior_diagnostic): (String, Option<String>, String, Option<String>) = tx.query_row(
                "SELECT workflow_id,node_id,delivery_state,diagnostic FROM execution_attempts WHERE attempt_id=?1",
                params![attempt_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))
            ).map_err(|e| e.to_string())?;
            lease_is_held(&tx, &workflow_id, &driver_id, &now)?;
            if state == "terminal" {
                if prior_diagnostic.as_deref() == Some(diagnostic.as_str()) {
                    if let Some(node_id) = &node_id {
                        tx.execute("UPDATE execution_nodes SET status='failed',updated_at=?3 WHERE workflow_id=?1 AND node_id=?2", params![workflow_id,node_id,now]).map_err(|e| e.to_string())?;
                    }
                    tx.execute("UPDATE executions SET status='failed',error=?2,updated_at=?3 WHERE workflow_id=?1", params![workflow_id,diagnostic,now]).map_err(|e| e.to_string())?;
                    tx.commit().map_err(|e| e.to_string())?;
                    return Ok(());
                }
                return Err("terminal attempt already has a different diagnostic".into());
            }
            tx.execute(
                "UPDATE execution_attempts SET delivery_state='terminal',diagnostic=?2,last_remote_state=COALESCE(?3,last_remote_state),updated_at=?4 WHERE attempt_id=?1",
                params![attempt_id,diagnostic,remote_state,now],
            ).map_err(|e| e.to_string())?;
            if let Some(node_id) = node_id {
                tx.execute("UPDATE execution_nodes SET status='failed',updated_at=?3 WHERE workflow_id=?1 AND node_id=?2", params![workflow_id,node_id,now]).map_err(|e| e.to_string())?;
            }
            tx.execute("UPDATE executions SET status='failed',error=?2,updated_at=?3 WHERE workflow_id=?1", params![workflow_id,diagnostic,now]).map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    /// Mark a confirmed failed/canceled attempt terminal while leaving the
    /// workflow and node runnable for an explicitly configured retry.
    pub async fn record_attempt_terminal(
        &self,
        attempt_id: &str,
        driver_id: &str,
        diagnostic: &str,
        last_remote_state: Option<&str>,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let attempt_id = attempt_id.to_owned();
        let driver_id = driver_id.to_owned();
        let diagnostic = diagnostic.to_owned();
        let remote_state = last_remote_state.map(str::to_owned);
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let workflow_id: String = tx.query_row(
                "SELECT workflow_id FROM execution_attempts WHERE attempt_id=?1",
                params![attempt_id], |row| row.get(0)
            ).map_err(|e| e.to_string())?;
            lease_is_held(&tx,&workflow_id,&driver_id,&now)?;
            let changed = tx.execute(
                "UPDATE execution_attempts SET delivery_state='terminal',diagnostic=?2,last_remote_state=COALESCE(?3,last_remote_state),updated_at=?4 WHERE attempt_id=?1 AND delivery_state IN ('prepared','possibly_sent','delivery_unknown','accepted')",
                params![attempt_id,diagnostic,remote_state,now]
            ).map_err(|e| e.to_string())?;
            if changed != 1 { return Err("attempt is already terminal or no longer transitionable".into()); }
            tx.commit().map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    pub async fn park(
        &self,
        attempt_id: &str,
        driver_id: &str,
        request: GateRequest,
    ) -> Result<GateRecord, AetherError> {
        if request.key.attempt_id != attempt_id {
            return Err(store_err("gate key attempt does not match parked attempt"));
        }
        let normalized_deadline = request
            .deadline
            .as_deref()
            .map(normalize_timestamp)
            .transpose()
            .map_err(store_err)?;
        let conn = Arc::clone(&self.conn);
        let attempt_id = attempt_id.to_owned();
        let driver_id = driver_id.to_owned();
        let key = request.key.clone();
        let request_json = serde_json::to_string(&request).map_err(store_err)?;
        let (gate_key, identity) = gate_key_storage(&key).map_err(store_err)?;
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || -> Result<GateRecord, String> {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let workflow_id: String = tx.query_row(
                "SELECT workflow_id FROM execution_attempts WHERE attempt_id=?1",
                params![attempt_id], |row| row.get(0)
            ).map_err(|e| e.to_string())?;
            lease_is_held(&tx, &workflow_id, &driver_id, &now)?;
            tx.execute(
                "INSERT INTO execution_gates(gate_key,attempt_id,identity_json,state,request_json,deadline,created_at,updated_at)
                 VALUES (?1,?2,?3,'open',?4,?5,?6,?6) ON CONFLICT(attempt_id,identity_json) DO NOTHING",
                params![gate_key,attempt_id,identity,request_json,normalized_deadline,now],
            ).map_err(|e| e.to_string())?;
            let saved: String = tx.query_row("SELECT request_json FROM execution_gates WHERE gate_key=?1", params![gate_key], |row| row.get(0)).map_err(|e| e.to_string())?;
            if saved != request_json { return Err("remote prompt identity was reused for different gate content".into()); }
            let existing_state: String = tx.query_row("SELECT state FROM execution_gates WHERE gate_key=?1", params![gate_key], |row| row.get(0)).map_err(|e| e.to_string())?;
            if existing_state != "open" {
                let record = load_gate_tx(&tx, &key)?.ok_or_else(|| "gate disappeared after lookup".to_owned())?;
                tx.commit().map_err(|e| e.to_string())?;
                return Ok(record);
            }
            tx.execute("UPDATE execution_gates SET state='expired',updated_at=?2 WHERE attempt_id=?1 AND state='open' AND gate_key<>?3", params![attempt_id,now,gate_key]).map_err(|e| e.to_string())?;
            tx.execute("UPDATE execution_attempts SET last_remote_state='input_required',updated_at=?2 WHERE attempt_id=?1", params![attempt_id,now]).map_err(|e| e.to_string())?;
            if let Some(node_id) = tx.query_row("SELECT node_id FROM execution_attempts WHERE attempt_id=?1", params![attempt_id], |row| row.get::<_,Option<String>>(0)).map_err(|e| e.to_string())? {
                tx.execute("UPDATE execution_nodes SET status='suspended',updated_at=?3 WHERE workflow_id=?1 AND node_id=?2", params![workflow_id,node_id,now]).map_err(|e| e.to_string())?;
            }
            tx.execute("UPDATE executions SET status='suspended',updated_at=?2 WHERE workflow_id=?1 AND status IN ('planning','running','suspended')", params![workflow_id,now]).map_err(|e| e.to_string())?;
            let record = load_gate_tx(&tx, &key)?.ok_or_else(|| "gate disappeared after insert".to_owned())?;
            tx.commit().map_err(|e| e.to_string())?;
            Ok(record)
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    /// Close local prompts when their remote task completes or fails without a
    /// new decision. This prevents stale dashboard requests from remaining open.
    pub async fn close_open_gates(
        &self,
        attempt_id: &str,
        driver_id: &str,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let attempt_id = attempt_id.to_owned();
        let driver_id = driver_id.to_owned();
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let workflow_id: String = tx.query_row("SELECT workflow_id FROM execution_attempts WHERE attempt_id=?1", params![attempt_id], |row| row.get(0)).map_err(|e| e.to_string())?;
            lease_is_held(&tx, &workflow_id, &driver_id, &now)?;
            tx.execute("UPDATE execution_gates SET state='expired',updated_at=?2 WHERE attempt_id=?1 AND state='open'", params![attempt_id,now]).map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())
        }).await.map_err(store_err)?.map_err(store_err)
    }

    pub async fn record_decision(
        &self,
        key: GateKey,
        decision: GateDecision,
    ) -> Result<GateRecord, AetherError> {
        let conn = Arc::clone(&self.conn);
        let (gate_key, _) = gate_key_storage(&key).map_err(store_err)?;
        let decision_json = serde_json::to_string(&decision).map_err(store_err)?;
        let outbound_json = serde_json::to_string(&decision.outbound).map_err(store_err)?;
        let outbound_id = decision.outbound.message.message_id.clone();
        if outbound_id.trim().is_empty() {
            return Err(store_err(
                "decision outbound must have a persisted message ID",
            ));
        }
        let now_dt = chrono::Utc::now();
        let now = now_dt.to_rfc3339();
        tokio::task::spawn_blocking(move || -> Result<GateRecord, String> {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let (request_json, task_id, context_id, deadline, workflow_id, node_id): (String,Option<String>,Option<String>,Option<String>,String,Option<String>) = tx.query_row(
                "SELECT g.request_json,a.task_id,a.context_id,g.deadline,a.workflow_id,a.node_id FROM execution_gates g JOIN execution_attempts a USING(attempt_id) WHERE g.gate_key=?1",
                params![gate_key], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?))
            ).map_err(|e| e.to_string())?;
            let request: GateRequest = serde_json::from_str(&request_json).map_err(|e| e.to_string())?;
            if let Some(deadline) = deadline.as_deref() {
                if deadline <= now.as_str() {
                    let changed = tx.execute("UPDATE execution_gates SET state='expired',updated_at=?2 WHERE gate_key=?1 AND state='open'", params![gate_key,now]).map_err(|e| e.to_string())?;
                    if changed == 1 {
                        tx.execute("UPDATE execution_attempts SET delivery_state='terminal',diagnostic='gate deadline expired',updated_at=?2 WHERE attempt_id=?1", params![key.attempt_id,now]).map_err(|e| e.to_string())?;
                        if let Some(node_id) = node_id {
                            tx.execute("UPDATE execution_nodes SET status='failed',updated_at=?3 WHERE workflow_id=?1 AND node_id=?2", params![workflow_id,node_id,now]).map_err(|e| e.to_string())?;
                        }
                    }
                    tx.commit().map_err(|e| e.to_string())?;
                    return Err("gate has expired".into());
                }
            }
            if let crate::resume::LocalDecision::Option { option_id, .. } = &decision.decision {
                if !request.options.iter().any(|option| option.id == *option_id) {
                    return Err("decision option was not offered by the current gate".into());
                }
            }
            if decision.outbound.message.task_id.as_deref() != task_id.as_deref()
                || decision.outbound.message.context_id.as_deref() != context_id.as_deref()
            {
                return Err("decision outbound message does not address the bound remote task/context".into());
            }
            let changed = tx.execute(
                "UPDATE execution_gates SET state='decided',decision_json=?2,outbound_json=?3,outbound_message_id=?4,outbound_delivery_state='pending',updated_at=?5
                 WHERE gate_key=?1 AND state='open' AND (deadline IS NULL OR deadline>?5)",
                params![gate_key,decision_json,outbound_json,outbound_id,now],
            ).map_err(|e| e.to_string())?;
            if changed != 1 { return Err("gate is stale or already has a decision".into()); }
            let record = load_gate_tx(&tx, &key)?.ok_or_else(|| "gate disappeared after decision".to_owned())?;
            tx.commit().map_err(|e| e.to_string())?;
            Ok(record)
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    pub async fn expire_gate(&self, key: &GateKey, now: &str) -> Result<bool, AetherError> {
        let conn = Arc::clone(&self.conn);
        let key = key.clone();
        let (gate_key, _) = gate_key_storage(&key).map_err(store_err)?;
        let now = normalize_timestamp(now).map_err(store_err)?;
        tokio::task::spawn_blocking(move || -> Result<bool, String> {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let row: Option<(String,String,Option<String>,Option<String>)> = tx.query_row(
                "SELECT g.state,a.workflow_id,a.node_id,g.deadline FROM execution_gates g JOIN execution_attempts a USING(attempt_id) WHERE g.gate_key=?1",
                params![gate_key], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))
            ).optional().map_err(|e| e.to_string())?;
            let Some((state,workflow_id,node_id,deadline)) = row else { return Ok(false) };
            if state != "open" { return Ok(false); }
            let Some(deadline) = deadline else { return Ok(false) };
            if deadline > now { return Ok(false); }
            let changed = tx.execute("UPDATE execution_gates SET state='expired',updated_at=?2 WHERE gate_key=?1 AND state='open'", params![gate_key,now]).map_err(|e| e.to_string())?;
            if changed == 1 {
                tx.execute("UPDATE execution_attempts SET delivery_state='terminal',diagnostic='gate deadline expired',updated_at=?2 WHERE attempt_id=?1", params![key.attempt_id,now]).map_err(|e| e.to_string())?;
                if let Some(node_id) = node_id {
                    tx.execute("UPDATE execution_nodes SET status='failed',updated_at=?3 WHERE workflow_id=?1 AND node_id=?2", params![workflow_id,node_id,now]).map_err(|e| e.to_string())?;
                }
            }
            tx.commit().map_err(|e| e.to_string())?;
            Ok(changed == 1)
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    pub async fn load_gate(&self, key: &GateKey) -> Result<Option<GateRecord>, AetherError> {
        let conn = Arc::clone(&self.conn);
        let key = key.clone();
        tokio::task::spawn_blocking(move || -> Result<Option<GateRecord>, String> {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let (gate_key, _) = gate_key_storage(&key)?;
            let row: Option<GateRow> = conn.query_row(
                "SELECT gate_key,request_json,decision_json,state,outbound_delivery_state FROM execution_gates WHERE gate_key=?1",
                params![gate_key], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?))
            ).optional().map_err(|e| e.to_string())?;
            row.map(|(_,request,decision,state,delivery)| {
                let request: GateRequest = serde_json::from_str(&request).map_err(|e| e.to_string())?;
                let decision = decision.map(|json| serde_json::from_str(&json).map_err(|e| e.to_string())).transpose()?;
                let state = parse_gate_state(&state);
                let outbox_state = delivery.map(|value| parse_outbox_state(&value));
                Ok(GateRecord { request, state, decision, outbox_state })
            }).transpose()
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    pub async fn list_pending_gates(
        &self,
        workflow_id: &str,
    ) -> Result<Vec<GateRecord>, AetherError> {
        let conn = Arc::clone(&self.conn);
        let workflow_id = workflow_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let mut stmt = conn.prepare("SELECT g.request_json FROM execution_gates g JOIN execution_attempts a USING(attempt_id) WHERE a.workflow_id=?1 AND g.state='open' ORDER BY g.created_at,g.gate_key").map_err(|e| e.to_string())?;
            let gates = stmt.query_map(params![workflow_id], |row| row.get::<_,String>(0))
                .map_err(|e| e.to_string())?
                .map(|row| {
                    let request: GateRequest = serde_json::from_str(&row.map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
                    Ok(GateRecord { request, state: GateState::Open, decision: None, outbox_state: None })
                })
                .collect::<Result<Vec<_>,String>>();
            gates
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    /// Recover all decision messages that still need delivery or remote
    /// reconciliation. The saved decision includes the stable message ID/body.
    pub async fn list_pending_outbox(
        &self,
        workflow_id: &str,
    ) -> Result<Vec<GateRecord>, AetherError> {
        let conn = Arc::clone(&self.conn);
        let workflow_id = workflow_id.to_owned();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let mut stmt = conn.prepare(
                "SELECT g.request_json,g.decision_json,g.state,g.outbound_delivery_state FROM execution_gates g JOIN execution_attempts a USING(attempt_id)
                 WHERE a.workflow_id=?1 AND g.state='decided' AND g.outbound_delivery_state IN ('pending','possibly_sent','delivery_unknown') ORDER BY g.updated_at,g.gate_key"
            ).map_err(|e| e.to_string())?;
            let rows = stmt.query_map(params![workflow_id], |row| {
                Ok((row.get::<_,String>(0)?,row.get::<_,Option<String>>(1)?,row.get::<_,String>(2)?,row.get::<_,Option<String>>(3)?))
            }).map_err(|e| e.to_string())?;
            rows.map(|row| {
                let (request,decision,state,delivery) = row.map_err(|e| e.to_string())?;
                let request = serde_json::from_str(&request).map_err(|e| e.to_string())?;
                let decision = decision.map(|json| serde_json::from_str(&json).map_err(|e| e.to_string())).transpose()?;
                let state = parse_gate_state(&state);
                let outbox_state = delivery.map(|value| parse_outbox_state(&value));
                Ok(GateRecord { request, state, decision, outbox_state })
            }).collect::<Result<Vec<_>,String>>()
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    async fn transition_outbox(
        &self,
        key: &GateKey,
        driver_id: &str,
        expected: &'static str,
        next: &'static str,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let (storage_key, _) = gate_key_storage(key).map_err(store_err)?;
        let driver_id = driver_id.to_owned();
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let workflow_id: String = tx.query_row(
                "SELECT a.workflow_id FROM execution_gates g JOIN execution_attempts a USING(attempt_id) WHERE g.gate_key=?1 AND g.state='decided'",
                params![storage_key], |row| row.get(0)
            ).map_err(|e| e.to_string())?;
            lease_is_held(&tx,&workflow_id,&driver_id,&now)?;
            let changed = tx.execute(
                "UPDATE execution_gates SET outbound_delivery_state=?2,updated_at=?3 WHERE gate_key=?1 AND state='decided' AND outbound_delivery_state=?4",
                params![storage_key,next,now,expected]
            ).map_err(|e| e.to_string())?;
            if changed != 1 { return Err("decision outbox transition is stale or invalid".into()); }
            tx.commit().map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    pub async fn mark_decision_potentially_sent(
        &self,
        key: &GateKey,
        driver_id: &str,
    ) -> Result<(), AetherError> {
        self.transition_outbox(key, driver_id, "pending", "possibly_sent")
            .await
    }

    pub async fn mark_decision_delivery_unknown(
        &self,
        key: &GateKey,
        driver_id: &str,
    ) -> Result<(), AetherError> {
        self.transition_outbox(key, driver_id, "possibly_sent", "delivery_unknown")
            .await
    }

    pub async fn rearm_decision_replay(
        &self,
        key: &GateKey,
        driver_id: &str,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let (storage_key, _) = gate_key_storage(key).map_err(store_err)?;
        let driver_id = driver_id.to_owned();
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let (workflow_id,target_json,state): (String,String,String) = tx.query_row(
                "SELECT a.workflow_id,a.target_json,g.outbound_delivery_state FROM execution_gates g JOIN execution_attempts a USING(attempt_id) WHERE g.gate_key=?1 AND g.state='decided'",
                params![storage_key], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))
            ).map_err(|e| e.to_string())?;
            lease_is_held(&tx,&workflow_id,&driver_id,&now)?;
            let target: ResolvedInterface = serde_json::from_str(&target_json).map_err(|e| e.to_string())?;
            if state != "delivery_unknown" || !target.replay_same_message_id {
                return Err("decision replay is not enabled for this uncertain delivery".into());
            }
            let changed = tx.execute("UPDATE execution_gates SET outbound_delivery_state='possibly_sent',updated_at=?2 WHERE gate_key=?1 AND state='decided' AND outbound_delivery_state='delivery_unknown'", params![storage_key,now]).map_err(|e| e.to_string())?;
            if changed != 1 { return Err("decision replay transition lost its state race".into()); }
            tx.commit().map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    pub async fn mark_decision_accepted(
        &self,
        key: &GateKey,
        driver_id: &str,
    ) -> Result<(), AetherError> {
        let gate = self
            .load_gate(key)
            .await?
            .ok_or_else(|| store_err("decision gate does not exist"))?;
        let expected = match gate.outbox_state {
            Some(OutboxState::PossiblySent) => "possibly_sent",
            Some(OutboxState::DeliveryUnknown) => "delivery_unknown",
            _ => return Err(store_err("decision was not possibly sent")),
        };
        self.transition_outbox(key, driver_id, expected, "accepted")
            .await
    }

    /// Reconcile a confirmed terminal task while the saved answer is still unsent.
    /// The answer remains in the audit history, and any output is committed with
    /// the obsolete outbox state so a restart can continue downstream.
    pub(crate) async fn obsolete_unsent_decision(
        &self,
        key: &GateKey,
        driver_id: &str,
        remote: &crate::Task,
        terminal: Result<Value, String>,
    ) -> Result<Result<Value, String>, AetherError> {
        let conn = Arc::clone(&self.conn);
        let (storage_key, _) = gate_key_storage(key).map_err(store_err)?;
        let attempt_id = key.attempt_id.clone();
        let driver_id = driver_id.to_owned();
        let (task_id, context_id) = (remote.id.clone(), remote.context_id.clone());
        let remote_state = if remote.status.state == crate::TaskState::Completed {
            "completed".to_owned()
        } else {
            format!("{:?}", remote.status.state)
        };
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(store_err)?;
            let now = chrono::Utc::now().to_rfc3339();
            let attempt = read_attempt_for_output(&tx, &attempt_id)?;
            lease_is_held(&tx, &attempt.workflow_id, &driver_id, &now).map_err(store_err)?;
            let matches_task: bool = tx.query_row(
                "SELECT task_id=?2 AND context_id=?3 FROM execution_attempts WHERE attempt_id=?1",
                params![attempt_id, task_id, context_id], |row| row.get(0),
            ).map_err(store_err)?;
            if !matches_task {
                return Err(store_err("terminal response does not match the pinned task and context"));
            }
            let changed = tx.execute(
                "UPDATE execution_gates SET outbound_delivery_state='obsolete',updated_at=?2
                 WHERE gate_key=?1 AND state='decided' AND outbound_delivery_state='pending'",
                params![storage_key, now],
            ).map_err(store_err)?;
            if changed == 0 {
                let state: String = tx.query_row(
                    "SELECT outbound_delivery_state FROM execution_gates WHERE gate_key=?1",
                    [storage_key], |row| row.get(0),
                ).map_err(store_err)?;
                if state == "obsolete" && attempt.state == "terminal" {
                    return if let Some(output) = attempt.output {
                        Ok(Ok(serde_json::from_str(&output).map_err(store_err)?))
                    } else {
                        Ok(Err(attempt.diagnostic.ok_or_else(|| store_err("missing terminal diagnostic"))?))
                    };
                }
                return Err(store_err("decision delivery state changed before terminal reconciliation"));
            }
            if attempt.state != "accepted" {
                return Err(store_err("attempt is not eligible for terminal reconciliation"));
            }
            tx.execute(
                "UPDATE execution_gates SET state='expired',updated_at=?2
                 WHERE attempt_id=?1 AND state='open'",
                params![attempt_id, now],
            ).map_err(store_err)?;
            tx.execute(
                "UPDATE execution_attempts SET last_remote_state=?2 WHERE attempt_id=?1",
                params![attempt_id, remote_state],
            ).map_err(store_err)?;
            match &terminal {
                Ok(value) => {
                    let json = serde_json::to_string(value).map_err(store_err)?;
                    write_attempt_output(&tx, &attempt_id, &attempt, &json, &now)?;
                }
                Err(diagnostic) => {
                    tx.execute(
                        "UPDATE execution_attempts SET delivery_state='terminal',diagnostic=?2,updated_at=?3 WHERE attempt_id=?1",
                        params![attempt_id, diagnostic, now],
                    ).map_err(store_err)?;
                    if let Some(node) = &attempt.node_id {
                        tx.execute(
                            "UPDATE execution_nodes SET status='failed',session_id=NULL,approval_id=NULL,
                             kind=NULL,prompt=NULL,gate_deadline=NULL,updated_at=?3 WHERE workflow_id=?1 AND node_id=?2",
                            params![attempt.workflow_id, node, now],
                        ).map_err(store_err)?;
                    }
                    tx.execute(
                        "UPDATE executions SET status='failed',error=?2,updated_at=?3 WHERE workflow_id=?1",
                        params![attempt.workflow_id, diagnostic, now],
                    ).map_err(store_err)?;
                }
            }
            tx.commit().map_err(store_err)?;
            Ok(terminal)
        })
        .await
        .map_err(store_err)?
    }

    /// Complete a node and its attempt in one transaction so downstream
    /// scheduling can never observe a completed node without its committed value.
    pub async fn commit_output(
        &self,
        attempt_id: &str,
        driver_id: &str,
        value: Value,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let attempt_id = attempt_id.to_owned();
        let driver_id = driver_id.to_owned();
        let output_json = serde_json::to_string(&value).map_err(store_err)?;
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(store_err)?;
            let now = chrono::Utc::now().to_rfc3339();
            let attempt = read_attempt_for_output(&tx, &attempt_id)?;
            lease_is_held(&tx, &attempt.workflow_id, &driver_id, &now).map_err(store_err)?;
            if attempt.state == "terminal" && attempt.output.as_deref() == Some(&output_json) {
                return Ok(());
            }
            if attempt.state != "accepted" {
                return Err(store_err("attempt is not eligible to commit an output"));
            }
            write_attempt_output(&tx, &attempt_id, &attempt, &output_json, &now)?;
            tx.commit().map_err(store_err)
        })
        .await
        .map_err(store_err)?
    }

    pub async fn create_execution(
        &self,
        workflow_id: &str,
        workflow_spec: &str,
        initial_payload: &str,
        node_ids: &[String],
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let wid = workflow_id.to_string();
        let spec = workflow_spec.to_string();
        let payload = initial_payload.to_string();
        let nodes = node_ids.to_vec();
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| e.to_string())?;
            tx.execute(
                "INSERT INTO executions
                 (workflow_id, status, workflow_spec, initial_payload, created_at, updated_at)
                 VALUES (?1, 'running', ?2, ?3, ?4, ?4)",
                params![wid, spec, payload, now],
            )
            .map_err(|e| e.to_string())?;
            for node_id in &nodes {
                tx.execute(
                    "INSERT INTO execution_nodes (workflow_id, node_id, status, updated_at)
                     VALUES (?1, ?2, 'pending', ?3)",
                    params![wid, node_id, now],
                )
                .map_err(|e| e.to_string())?;
            }
            tx.commit().map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    pub async fn load_execution(
        &self,
        workflow_id: &str,
    ) -> Result<Option<(ExecutionRecord, Vec<ExecutionNodeRecord>)>, AetherError> {
        let conn = Arc::clone(&self.conn);
        let wid = workflow_id.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let exec = conn
                .query_row(
                    "SELECT workflow_id, status, workflow_spec, initial_payload, result, error, created_at, updated_at
                     FROM executions WHERE workflow_id = ?1",
                    params![wid],
                    |row| {
                        Ok(ExecutionRecord {
                            workflow_id: row.get(0)?,
                            status: ExecutionStatus::parse(&row.get::<_, String>(1)?),
                            workflow_spec: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
                            initial_payload: row.get(3)?,
                            result: row.get(4)?,
                            error: row.get(5)?,
                            created_at: row.get(6)?,
                            updated_at: row.get(7)?,
                        })
                    },
                )
                .ok();
            let Some(exec) = exec else { return Ok::<_, String>(None) };
            let mut stmt = conn
                .prepare(
                    "SELECT workflow_id, node_id, status, output, session_id, approval_id, kind, prompt, gate_deadline, updated_at
                     FROM execution_nodes WHERE workflow_id = ?1",
                )
                .map_err(|e| e.to_string())?;
            let nodes = stmt
                .query_map(params![wid], |row| {
                    Ok(ExecutionNodeRecord {
                        workflow_id: row.get(0)?,
                        node_id: row.get(1)?,
                        status: NodeStatus::parse(&row.get::<_, String>(2)?),
                        output: row.get(3)?,
                        session_id: row.get(4)?,
                        approval_id: row.get(5)?,
                        kind: row.get(6)?,
                        prompt: row.get(7)?,
                        gate_deadline: row.get(8)?,
                        updated_at: row.get(9)?,
                    })
                })
                .map_err(|e| e.to_string())?
                .filter_map(|r| r.ok())
                .collect::<Vec<_>>();
            Ok(Some((exec, nodes)))
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    pub async fn list_active(&self) -> Result<Vec<ExecutionRecord>, AetherError> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let mut stmt = conn
                .prepare(
                    "SELECT workflow_id, status, workflow_spec, initial_payload, result, error, created_at, updated_at
                     FROM executions WHERE status IN ('planning','running','suspended')",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(ExecutionRecord {
                        workflow_id: row.get(0)?,
                        status: ExecutionStatus::parse(&row.get::<_, String>(1)?),
                        workflow_spec: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
                        initial_payload: row.get(3)?,
                        result: row.get(4)?,
                        error: row.get(5)?,
                        created_at: row.get(6)?,
                        updated_at: row.get(7)?,
                    })
                })
                .map_err(|e| e.to_string())?
                .filter_map(|r| r.ok())
                .collect::<Vec<_>>();
            Ok::<_, String>(rows)
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    /// List every persisted workflow, including terminal records, newest first.
    /// Dashboard and MCP views use this instead of process-local job caches.
    pub async fn list_executions(&self) -> Result<Vec<ExecutionRecord>, AetherError> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let mut stmt = conn.prepare(
                "SELECT workflow_id,status,workflow_spec,initial_payload,result,error,created_at,updated_at FROM executions ORDER BY created_at DESC,workflow_id DESC",
            ).map_err(|e| e.to_string())?;
            let rows = stmt.query_map([], |row| Ok(ExecutionRecord {
                workflow_id: row.get(0)?,
                status: ExecutionStatus::parse(&row.get::<_, String>(1)?),
                workflow_spec: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
                initial_payload: row.get(3)?, result: row.get(4)?, error: row.get(5)?,
                created_at: row.get(6)?, updated_at: row.get(7)?,
            })).map_err(|e| e.to_string())?.collect::<Result<Vec<_>, _>>().map_err(|e| e.to_string())?;
            Ok::<_, String>(rows)
        }).await.map_err(store_err)?.map_err(store_err)
    }

    async fn exec_write(
        &self,
        sql: &'static str,
        args: Vec<Option<String>>,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let params: Vec<&dyn rusqlite::ToSql> =
                args.iter().map(|a| a as &dyn rusqlite::ToSql).collect();
            conn.execute(sql, params.as_slice())
                .map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)?;
        Ok(())
    }

    async fn exec_write_count(
        &self,
        sql: &'static str,
        args: Vec<Option<String>>,
    ) -> Result<usize, AetherError> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let params: Vec<&dyn rusqlite::ToSql> =
                args.iter().map(|a| a as &dyn rusqlite::ToSql).collect();
            conn.execute(sql, params.as_slice())
                .map_err(|e| e.to_string())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    pub async fn mark_node_running(
        &self,
        workflow_id: &str,
        node_id: &str,
    ) -> Result<(), AetherError> {
        let now = chrono::Utc::now().to_rfc3339();
        self.exec_write(
            "UPDATE execution_nodes SET status='running', updated_at=?3
             WHERE workflow_id=?1 AND node_id=?2",
            vec![Some(workflow_id.into()), Some(node_id.into()), Some(now)],
        )
        .await
    }

    /// Mark a programmatic conditional branch skipped under the current driver.
    pub async fn skip_node(
        &self,
        workflow_id: &str,
        node_id: &str,
        driver_id: &str,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let workflow_id = workflow_id.to_owned();
        let node_id = node_id.to_owned();
        let driver_id = driver_id.to_owned();
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            lease_is_held(&tx, &workflow_id, &driver_id, &now)?;
            let changed = tx.execute("UPDATE execution_nodes SET status='skipped',updated_at=?3 WHERE workflow_id=?1 AND node_id=?2 AND status='pending'", params![workflow_id,node_id,now]).map_err(|e| e.to_string())?;
            if changed != 1 { return Err("conditional skip lost its node state race".into()); }
            tx.commit().map_err(|e| e.to_string())
        }).await.map_err(store_err)?.map_err(store_err)
    }

    pub async fn complete_node(
        &self,
        workflow_id: &str,
        node_id: &str,
        output_json: &str,
    ) -> Result<(), AetherError> {
        let now = chrono::Utc::now().to_rfc3339();
        self.exec_write(
            "UPDATE execution_nodes
             SET status='done', output=?3, session_id=NULL, approval_id=NULL,
                 kind=NULL, prompt=NULL, gate_deadline=NULL, updated_at=?4
             WHERE workflow_id=?1 AND node_id=?2",
            vec![
                Some(workflow_id.into()),
                Some(node_id.into()),
                Some(output_json.into()),
                Some(now),
            ],
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn park_node(
        &self,
        workflow_id: &str,
        node_id: &str,
        session_id: &str,
        approval_id: &str,
        kind: &str,
        prompt: &str,
        gate_deadline: Option<&str>,
    ) -> Result<(), AetherError> {
        let now = chrono::Utc::now().to_rfc3339();
        self.exec_write(
            "UPDATE execution_nodes
             SET status='suspended', session_id=?3, approval_id=?4, kind=?5,
                 prompt=?6, gate_deadline=?7, updated_at=?8
             WHERE workflow_id=?1 AND node_id=?2",
            vec![
                Some(workflow_id.into()),
                Some(node_id.into()),
                Some(session_id.into()),
                Some(approval_id.into()),
                Some(kind.into()),
                Some(prompt.into()),
                gate_deadline.map(|s| s.to_string()),
                Some(now),
            ],
        )
        .await
    }

    pub async fn finish_execution(
        &self,
        workflow_id: &str,
        status: ExecutionStatus,
        result: Option<&str>,
        error: Option<&str>,
    ) -> Result<(), AetherError> {
        let now = chrono::Utc::now().to_rfc3339();
        self.exec_write(
            "UPDATE executions SET status=?2, result=?3, error=?4, updated_at=?5
             WHERE workflow_id=?1",
            vec![
                Some(workflow_id.into()),
                Some(status.as_str().to_string()),
                result.map(|s| s.to_string()),
                error.map(|s| s.to_string()),
                Some(now),
            ],
        )
        .await
    }

    pub async fn finish_execution_fenced(
        &self,
        workflow_id: &str,
        driver_id: &str,
        status: ExecutionStatus,
        result: Option<&str>,
        error: Option<&str>,
    ) -> Result<(), AetherError> {
        let conn = Arc::clone(&self.conn);
        let workflow_id = workflow_id.to_owned();
        let driver_id = driver_id.to_owned();
        let status = status.as_str().to_owned();
        let result = result.map(str::to_owned);
        let error = error.map(str::to_owned);
        let now = chrono::Utc::now().to_rfc3339();
        tokio::task::spawn_blocking(move || -> Result<(), String> {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| e.to_string())?;
            lease_is_held(&tx, &workflow_id, &driver_id, &now)?;
            let changed = tx.execute(
                "UPDATE executions SET status=?3,result=?4,error=?5,updated_at=?6 WHERE workflow_id=?1 AND claimed_by=?2",
                params![workflow_id, driver_id, status, result, error, now],
            ).map_err(|e| e.to_string())?;
            if changed != 1 { return Err("workflow terminal transition lost its driver fence".into()); }
            tx.commit().map_err(|e| e.to_string())
        }).await.map_err(store_err)?.map_err(store_err)
    }

    pub async fn expire_gates(
        &self,
        now_rfc3339: &str,
    ) -> Result<Vec<(String, String)>, AetherError> {
        let conn = Arc::clone(&self.conn);
        let now = now_rfc3339.to_string();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
            let expired: Vec<ExpiredGateRow> = {
                let mut stmt = tx
                    .prepare(
                        "SELECT DISTINCT a.workflow_id, COALESCE(a.node_id,'planner'), a.node_id, g.gate_key, a.attempt_id
                         FROM execution_gates g
                         JOIN execution_attempts a ON a.attempt_id=g.attempt_id
                         WHERE g.state='open' AND g.deadline IS NOT NULL AND g.deadline < ?1
                         UNION
                         SELECT n.workflow_id,n.node_id,n.node_id,NULL,NULL FROM execution_nodes n
                         WHERE n.status='suspended' AND n.gate_deadline IS NOT NULL AND n.gate_deadline < ?1
                           AND NOT EXISTS (SELECT 1 FROM execution_gates g JOIN execution_attempts a ON a.attempt_id=g.attempt_id
                             WHERE a.workflow_id=n.workflow_id AND a.node_id=n.node_id AND g.state='open'
                               AND g.deadline IS NOT NULL AND g.deadline < ?1)",
                    )
                    .map_err(|e| e.to_string())?;
                let rows = stmt.query_map(params![&now], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?, row.get::<_, Option<String>>(3)?, row.get::<_, Option<String>>(4)?)))
                    .map_err(|e| e.to_string())?
                    .filter_map(|r| r.ok())
                    .collect();
                rows
            };
            for (wid, _nid, node_id, gate_key, attempt_id) in &expired {
                if let Some(gate_key) = gate_key {
                    tx.execute(
                    "UPDATE execution_gates SET state='expired',updated_at=?2 WHERE gate_key=?1 AND state='open'",
                    params![gate_key, &now],
                    )
                    .map_err(|e| e.to_string())?;
                }
                if let Some(attempt_id) = attempt_id {
                    tx.execute(
                    "UPDATE execution_attempts SET delivery_state='terminal',diagnostic='gate deadline expired',updated_at=?2 WHERE attempt_id=?1",
                    params![attempt_id, &now],
                    )
                    .map_err(|e| e.to_string())?;
                }
                if let Some(node_id) = node_id {
                tx.execute(
                    "UPDATE execution_nodes SET status='failed', updated_at=?3
                     WHERE workflow_id=?1 AND node_id=?2",
                    params![wid, node_id, &now],
                )
                .map_err(|e| e.to_string())?;
                }
                tx.execute(
                    "UPDATE executions SET status='failed', error='gate deadline expired', updated_at=?2
                     WHERE workflow_id=?1",
                    params![wid, &now],
                )
                .map_err(|e| e.to_string())?;
            }
            tx.commit().map_err(|e| e.to_string())?;
            Ok::<_, String>(expired
                .into_iter()
                .map(|(wid, nid, _, _, _)| (wid, nid))
                .collect())
        })
        .await
        .map_err(store_err)?
        .map_err(store_err)
    }

    /// Record the best-effort remote cancellation outcome without replacing the
    /// independently persisted remote task state or local expiry failure.
    pub async fn record_cancel_outcome(
        &self,
        attempt_id: &str,
        outcome: &str,
    ) -> Result<(), AetherError> {
        self.exec_write(
            "UPDATE execution_attempts
             SET diagnostic=CASE WHEN diagnostic IS NULL THEN ?2
                                 ELSE diagnostic || char(10) || ?2 END,
                 updated_at=?3
             WHERE attempt_id=?1",
            vec![
                Some(attempt_id.into()),
                Some(format!("remote cancel outcome: {outcome}")),
                Some(chrono::Utc::now().to_rfc3339()),
            ],
        )
        .await
    }

    /// Claim `workflow_id` for driving under `driver`, leasing until
    /// `lease_expiry_rfc3339`. Succeeds when the row is unclaimed, already held
    /// by `driver`, or its lease has expired (`lease_expiry < now`).
    /// Timestamps must be UTC-normalized RFC3339 (e.g. produced via `chrono::Utc::now().to_rfc3339()`).
    pub async fn claim_execution(
        &self,
        workflow_id: &str,
        driver: &str,
        now_rfc3339: &str,
        lease_expiry_rfc3339: &str,
    ) -> Result<bool, AetherError> {
        let n = self
            .exec_write_count(
                "UPDATE executions SET claimed_by=?2, lease_expiry=?4, updated_at=?3
                 WHERE workflow_id=?1
                   AND (claimed_by IS NULL OR claimed_by=?2 OR lease_expiry < ?3)",
                vec![
                    Some(workflow_id.into()),
                    Some(driver.into()),
                    Some(now_rfc3339.into()),
                    Some(lease_expiry_rfc3339.into()),
                ],
            )
            .await?;
        Ok(n == 1)
    }

    /// Extend `driver`'s lease on `workflow_id`. No-op if `driver` isn't the holder.
    /// Timestamps must be UTC-normalized RFC3339 (e.g. produced via `chrono::Utc::now().to_rfc3339()`).
    pub async fn renew_lease(
        &self,
        workflow_id: &str,
        driver: &str,
        lease_expiry_rfc3339: &str,
    ) -> Result<bool, AetherError> {
        let now = chrono::Utc::now().to_rfc3339();
        let changed = self
            .exec_write_count(
                "UPDATE executions SET lease_expiry=?3, updated_at=?4
             WHERE workflow_id=?1 AND claimed_by=?2",
                vec![
                    Some(workflow_id.into()),
                    Some(driver.into()),
                    Some(lease_expiry_rfc3339.into()),
                    Some(now),
                ],
            )
            .await?;
        Ok(changed == 1)
    }

    /// Release `driver`'s claim on `workflow_id`. No-op if `driver` isn't the holder.
    pub async fn release_execution(
        &self,
        workflow_id: &str,
        driver: &str,
    ) -> Result<(), AetherError> {
        let now = chrono::Utc::now().to_rfc3339();
        self.exec_write(
            "UPDATE executions SET claimed_by=NULL, lease_expiry=NULL, updated_at=?3
             WHERE workflow_id=?1 AND claimed_by=?2",
            vec![Some(workflow_id.into()), Some(driver.into()), Some(now)],
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reopen_file_preserves_execution_state() {
        let path = crate::temp_db_path("aether-exec-reopen");
        let p = path.to_str().unwrap();
        {
            let store = ExecutionStore::open(p).unwrap();
            store
                .create_execution("wf", "{}", "{}", &["a".into(), "b".into()])
                .await
                .unwrap();
            store.complete_node("wf", "a", r#"{"v":1}"#).await.unwrap();
        } // store dropped -> connection closed, simulating a restart

        let store = ExecutionStore::open(p).unwrap();
        let (exec, nodes) = store.load_execution("wf").await.unwrap().unwrap();
        assert_eq!(exec.status, ExecutionStatus::Running);
        let a = nodes.iter().find(|n| n.node_id == "a").unwrap();
        assert_eq!(a.status, NodeStatus::Done);
        assert_eq!(a.output.as_deref(), Some(r#"{"v":1}"#));
    }

    #[tokio::test]
    async fn create_then_load_execution() {
        let store = ExecutionStore::open_temp();
        store
            .create_execution(
                "wf-1",
                r#"{"entries":["a"],"edges":[{"from":"a","to":"b"}]}"#,
                r#"{"msg":"hi"}"#,
                &["a".to_string(), "b".to_string()],
            )
            .await
            .unwrap();

        let (exec, nodes) = store.load_execution("wf-1").await.unwrap().unwrap();
        assert_eq!(exec.status, ExecutionStatus::Running);
        assert_eq!(nodes.len(), 2);
        assert!(nodes.iter().all(|n| n.status == NodeStatus::Pending));
    }

    #[tokio::test]
    async fn list_active_returns_running_execution() {
        let store = ExecutionStore::open_temp();
        store
            .create_execution("wf-2", "{}", "{}", &["a".to_string()])
            .await
            .unwrap();
        let active = store.list_active().await.unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].workflow_id, "wf-2");
    }

    #[tokio::test]
    async fn load_missing_execution_returns_none() {
        let store = ExecutionStore::open_temp();
        assert!(store.load_execution("nope").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn complete_node_sets_done_and_output() {
        let store = ExecutionStore::open_temp();
        store
            .create_execution("wf", "{}", "{}", &["a".into()])
            .await
            .unwrap();
        store.mark_node_running("wf", "a").await.unwrap();
        store.complete_node("wf", "a", r#"{"x":1}"#).await.unwrap();

        let (_e, nodes) = store.load_execution("wf").await.unwrap().unwrap();
        let a = nodes.iter().find(|n| n.node_id == "a").unwrap();
        assert_eq!(a.status, NodeStatus::Done);
        assert_eq!(a.output.as_deref(), Some(r#"{"x":1}"#));
    }

    #[tokio::test]
    async fn park_node_records_correlation() {
        let store = ExecutionStore::open_temp();
        store
            .create_execution("wf", "{}", "{}", &["a".into()])
            .await
            .unwrap();
        store
            .park_node("wf", "a", "s1", "ap1", "phase_gate", "Sign off?", None)
            .await
            .unwrap();

        let (_e, nodes) = store.load_execution("wf").await.unwrap().unwrap();
        let a = nodes.iter().find(|n| n.node_id == "a").unwrap();
        assert_eq!(a.status, NodeStatus::Suspended);
        assert_eq!(a.session_id.as_deref(), Some("s1"));
        assert_eq!(a.approval_id.as_deref(), Some("ap1"));
        assert_eq!(a.prompt.as_deref(), Some("Sign off?"));
    }

    #[tokio::test]
    async fn complete_node_clears_correlation_after_resume() {
        let store = ExecutionStore::open_temp();
        store
            .create_execution("wf", "{}", "{}", &["a".into()])
            .await
            .unwrap();
        store
            .park_node(
                "wf",
                "a",
                "s1",
                "ap1",
                "tool_approval",
                "ok?",
                Some("2026-01-01T00:00:00+00:00"),
            )
            .await
            .unwrap();
        store
            .complete_node("wf", "a", r#"{"done":true}"#)
            .await
            .unwrap();

        let (_e, nodes) = store.load_execution("wf").await.unwrap().unwrap();
        let a = nodes.iter().find(|n| n.node_id == "a").unwrap();
        assert_eq!(a.status, NodeStatus::Done);
        assert!(a.session_id.is_none());
        assert!(a.approval_id.is_none());
        assert!(a.kind.is_none());
        assert!(a.prompt.is_none());
        assert!(a.gate_deadline.is_none());
    }

    #[tokio::test]
    async fn finish_execution_sets_status_and_result() {
        let store = ExecutionStore::open_temp();
        store
            .create_execution("wf", "{}", "{}", &["a".into()])
            .await
            .unwrap();
        store
            .finish_execution("wf", ExecutionStatus::Succeeded, Some(r#"{"r":1}"#), None)
            .await
            .unwrap();

        let (exec, _n) = store.load_execution("wf").await.unwrap().unwrap();
        assert_eq!(exec.status, ExecutionStatus::Succeeded);
        assert_eq!(exec.result.as_deref(), Some(r#"{"r":1}"#));
    }

    #[tokio::test]
    async fn expire_gates_fails_past_deadline_nodes() {
        let store = ExecutionStore::open_temp();
        store
            .create_execution("wf", "{}", "{}", &["a".into()])
            .await
            .unwrap();
        store
            .park_node(
                "wf",
                "a",
                "s1",
                "a1",
                "phase_gate",
                "ok?",
                Some("2000-01-01T00:00:00+00:00"),
            )
            .await
            .unwrap();

        let expired = store
            .expire_gates("2030-01-01T00:00:00+00:00")
            .await
            .unwrap();
        assert_eq!(expired, vec![("wf".to_string(), "a".to_string())]);

        let (exec, nodes) = store.load_execution("wf").await.unwrap().unwrap();
        assert_eq!(exec.status, ExecutionStatus::Failed);
        assert_eq!(nodes[0].status, NodeStatus::Failed);
    }

    #[tokio::test]
    async fn expire_gates_ignores_future_and_null_deadlines() {
        let store = ExecutionStore::open_temp();
        store
            .create_execution("wf", "{}", "{}", &["a".into(), "b".into()])
            .await
            .unwrap();
        store
            .park_node("wf", "a", "s", "x", "k", "p", None)
            .await
            .unwrap();
        store
            .park_node(
                "wf",
                "b",
                "s",
                "y",
                "k",
                "p",
                Some("2030-01-01T00:00:00+00:00"),
            )
            .await
            .unwrap();
        let expired = store
            .expire_gates("2020-01-01T00:00:00+00:00")
            .await
            .unwrap();
        assert!(expired.is_empty());
    }

    #[tokio::test]
    async fn fresh_execution_is_unclaimed_and_claimable() {
        let store = ExecutionStore::open_temp();
        store
            .create_execution("wf", "{}", "{}", &["a".into()])
            .await
            .unwrap();
        let claimed = store
            .claim_execution(
                "wf",
                "driver-1",
                "2026-01-01T00:00:00+00:00",
                "2026-01-01T00:05:00+00:00",
            )
            .await
            .unwrap();
        assert!(claimed, "a fresh execution must be claimable");
    }

    #[tokio::test]
    async fn claim_is_exclusive_until_release_or_expiry() {
        let store = ExecutionStore::open_temp();
        store
            .create_execution("wf", "{}", "{}", &["a".into()])
            .await
            .unwrap();
        let now = "2026-01-01T00:00:00+00:00";
        let soon = "2026-01-01T00:05:00+00:00";

        assert!(store.claim_execution("wf", "d1", now, soon).await.unwrap());
        // A different live driver is refused.
        assert!(!store.claim_execution("wf", "d2", now, soon).await.unwrap());
        // The holder may re-claim (re-entrant).
        assert!(store.claim_execution("wf", "d1", now, soon).await.unwrap());
        // A stale lease (now past the expiry) is reclaimable by anyone.
        let later = "2026-01-01T01:00:00+00:00";
        assert!(store
            .claim_execution("wf", "d2", later, "2026-01-01T01:05:00+00:00")
            .await
            .unwrap());
        // After release by the holder, a fresh driver can claim.
        store.release_execution("wf", "d2").await.unwrap();
        assert!(store
            .claim_execution("wf", "d3", later, "2026-01-01T01:05:00+00:00")
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn renew_extends_and_nonholder_ops_are_noops() {
        let store = ExecutionStore::open_temp();
        store
            .create_execution("wf", "{}", "{}", &["a".into()])
            .await
            .unwrap();
        let now = "2026-01-01T00:00:00+00:00";
        let soon = "2026-01-01T00:05:00+00:00";
        assert!(store.claim_execution("wf", "d1", now, soon).await.unwrap());

        // A non-holder cannot renew: after d2's failed renew, d1 still holds the
        // ORIGINAL lease, so d2 still cannot claim before expiry.
        store
            .renew_lease("wf", "d2", "2026-01-01T09:00:00+00:00")
            .await
            .unwrap();
        assert!(
            !store.claim_execution("wf", "d2", now, soon).await.unwrap(),
            "non-holder renew must not extend/steal the lease"
        );

        // The holder renews to a far-future expiry; the lease is still live at `soon`.
        store
            .renew_lease("wf", "d1", "2026-01-01T10:00:00+00:00")
            .await
            .unwrap();
        let just_after_soon = "2026-01-01T00:06:00+00:00";
        assert!(
            !store
                .claim_execution("wf", "d2", just_after_soon, "2026-01-01T00:11:00+00:00")
                .await
                .unwrap(),
            "holder's renewal must have extended the lease past the old expiry"
        );

        // A non-holder release is a no-op: d1 still holds it.
        store.release_execution("wf", "d2").await.unwrap();
        assert!(
            !store
                .claim_execution("wf", "d2", just_after_soon, "2026-01-01T00:11:00+00:00")
                .await
                .unwrap(),
            "non-holder release must not free the lease"
        );
    }
}
