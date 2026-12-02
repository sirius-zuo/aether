use crate::a2a_client::{AgentCard, AgentInterface, ResolvedAgent};
use crate::acp_adapter::store::{load_binding, Binding, BindingState};
use crate::error::AetherError;
use chrono::Utc;
use reqwest::{redirect::Policy, Client, Url};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use uuid::Uuid;

const SCHEMA_VERSION: i64 = 1;

#[derive(Clone, Debug, Default)]
pub struct RegistryPolicy {
    /// Exact HTTPS origins approved by the deployment. If empty, only explicitly
    /// enabled loopback HTTP is accepted.
    pub allowed_origins: HashSet<String>,
    /// HTTP is accepted only for loopback hosts and only when explicitly set.
    pub allow_loopback_http: bool,
    /// Destination configuration is keyed by the exact advertised interface URL.
    pub destinations: Vec<DestinationConfig>,
    /// Consecutive transport/refresh failures before an entry becomes ineligible.
    pub failure_threshold: usize,
    /// Optional bearer token for the management surface, not the A2A destination.
    pub management_token: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DestinationConfig {
    pub interface_url: String,
    pub credential_ref: Option<String>,
    pub replay_same_message_id: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Registration {
    pub registration_id: String,
    pub card_url: String,
    pub name: String,
    pub skill_ids: Vec<String>,
    pub interface: AgentInterface,
    pub credential_ref: Option<String>,
    pub replay_same_message_id: bool,
    pub eligible: bool,
    pub registered_at: String,
    pub refreshed_at: String,
    pub last_refresh_error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ResolvedInterface {
    pub registration_id: String,
    pub card_url: String,
    pub name: String,
    pub skill_ids: Vec<String>,
    pub interface: AgentInterface,
    pub credential_ref: Option<String>,
    pub replay_same_message_id: bool,
}

#[derive(Clone)]
pub struct RegistryStore {
    conn: Arc<Mutex<Connection>>,
}

impl RegistryStore {
    pub fn open(path: &str) -> Result<Self, AetherError> {
        let conn = Connection::open(path).map_err(registry_error)?;
        conn.busy_timeout(Duration::from_secs(5))
            .map_err(registry_error)?;
        let version: i64 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(registry_error)?;
        let tables: Vec<String> = {
            let mut statement = conn
                .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")
                .map_err(registry_error)?;
            let rows = statement
                .query_map([], |row| row.get(0))
                .map_err(registry_error)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(registry_error)?;
            rows
        };
        if version != 0 && version != SCHEMA_VERSION {
            return Err(registry_error(format!(
                "registry schema version {version} is incompatible; create a fresh registry store"
            )));
        }
        if version == 0 && !tables.is_empty() {
            return Err(registry_error(
                "legacy or unrecognized registry schema; create a fresh registry store",
            ));
        }
        if version == SCHEMA_VERSION {
            for table in ["registrations", "registration_skills"] {
                if !tables.iter().any(|name| name == table) {
                    return Err(registry_error(format!(
                        "registry schema is missing {table}; create a fresh registry store"
                    )));
                }
            }
            for (table, required) in [
                (
                    "registrations",
                    &[
                        "registration_order",
                        "registration_id",
                        "canonical_card_url",
                        "card_snapshot",
                        "selected_interface",
                        "name",
                        "credential_ref",
                        "replay_same_message_id",
                        "eligible",
                        "registered_at",
                        "refreshed_at",
                        "last_refresh_error",
                        "failure_count",
                    ][..],
                ),
                ("registration_skills", &["registration_id", "skill_id"][..]),
            ] {
                let mut statement = conn
                    .prepare(&format!("PRAGMA table_info({table})"))
                    .map_err(registry_error)?;
                let columns = statement
                    .query_map([], |row| row.get::<_, String>(1))
                    .map_err(registry_error)?
                    .collect::<Result<HashSet<_>, _>>()
                    .map_err(registry_error)?;
                if required.iter().any(|column| !columns.contains(*column)) {
                    return Err(registry_error(format!(
                        "registry table {table} has an incompatible schema; create a fresh registry store"
                    )));
                }
            }
        }

        // No persistent PRAGMA or DDL runs until the existing schema is accepted.
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;")
            .map_err(registry_error)?;
        if version == 0 {
            let tx = conn.unchecked_transaction().map_err(registry_error)?;
            tx.execute_batch(
                "CREATE TABLE registrations (
                    registration_order INTEGER PRIMARY KEY AUTOINCREMENT,
                    registration_id TEXT NOT NULL UNIQUE,
                    canonical_card_url TEXT NOT NULL UNIQUE,
                    card_snapshot TEXT NOT NULL,
                    selected_interface TEXT NOT NULL,
                    name TEXT NOT NULL,
                    credential_ref TEXT,
                    replay_same_message_id INTEGER NOT NULL DEFAULT 0,
                    eligible INTEGER NOT NULL DEFAULT 1,
                    registered_at TEXT NOT NULL,
                    refreshed_at TEXT NOT NULL,
                    last_refresh_error TEXT,
                    failure_count INTEGER NOT NULL DEFAULT 0
                );
                CREATE INDEX registrations_name_order ON registrations(name, registration_order);
                CREATE TABLE registration_skills (
                    registration_id TEXT NOT NULL REFERENCES registrations(registration_id) ON DELETE CASCADE,
                    skill_id TEXT NOT NULL,
                    PRIMARY KEY (registration_id, skill_id)
                );
                CREATE INDEX registration_skills_lookup ON registration_skills(skill_id, registration_id);
                PRAGMA user_version=1;",
            )
            .map_err(registry_error)?;
            tx.commit().map_err(registry_error)?;
        }
        conn.execute_batch(crate::acp_adapter::store::SCHEMA)
            .map_err(registry_error)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub(crate) async fn transaction<T, F>(&self, work: F) -> Result<T, AetherError>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T, AetherError> + Send + 'static,
    {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(registry_error)?;
            let result = work(&tx)?;
            tx.commit().map_err(registry_error)?;
            Ok(result)
        })
        .await
        .map_err(registry_error)?
    }

    pub async fn list(&self) -> Result<Vec<Registration>, AetherError> {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            let mut stmt = conn
                .prepare(
                    "SELECT registration_id, canonical_card_url, card_snapshot, selected_interface,
                        credential_ref, replay_same_message_id, eligible, registered_at,
                        refreshed_at, last_refresh_error
                 FROM registrations ORDER BY registration_order",
                )
                .map_err(registry_error)?;
            let entries = stmt
                .query_map([], row_registration)
                .map_err(registry_error)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(registry_error);
            entries
        })
        .await
        .map_err(registry_error)?
    }

    pub async fn inspect(&self, id: &str) -> Result<Option<Registration>, AetherError> {
        let conn = self.conn.clone();
        let id = id.to_owned();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.query_row(
                "SELECT registration_id, canonical_card_url, card_snapshot, selected_interface,
                        credential_ref, replay_same_message_id, eligible, registered_at,
                        refreshed_at, last_refresh_error
                 FROM registrations WHERE registration_id = ?1",
                params![id],
                row_registration,
            )
            .optional()
            .map_err(registry_error)
        })
        .await
        .map_err(registry_error)?
    }

    async fn by_url(&self, url: &str) -> Result<Option<Registration>, AetherError> {
        let conn = self.conn.clone();
        let url = url.to_owned();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.query_row(
                "SELECT registration_id, canonical_card_url, card_snapshot, selected_interface,
                        credential_ref, replay_same_message_id, eligible, registered_at,
                        refreshed_at, last_refresh_error
                 FROM registrations WHERE canonical_card_url = ?1",
                params![url],
                row_registration,
            )
            .optional()
            .map_err(registry_error)
        })
        .await
        .map_err(registry_error)?
    }

    async fn save_snapshot(
        &self,
        canonical_url: String,
        resolved: ResolvedAgent,
        mut destination: DestinationConfig,
        activating: Option<Binding>,
    ) -> Result<Registration, AetherError> {
        self.transaction(move |tx| {
            let binding_id: Option<String> = tx.query_row(
                "SELECT id FROM acp_bindings WHERE endpoint=?1 OR
                    substr(endpoint, 1, length(endpoint) - 3) || 'agent-card.json' = ?2",
                params![resolved.interface.url, canonical_url], |row| row.get(0),
            ).optional().map_err(registry_error)?;
            let owned = binding_id.as_deref().map(|id| load_binding(tx, id))
                .transpose()?.flatten();
            if let Some(binding) = &owned {
                let can_activate = activating.as_ref().is_some_and(|expected| {
                    expected.id == binding.id && expected.generation == binding.generation
                        && binding.state == BindingState::Pending
                });
                if (binding.state != BindingState::Active && !can_activate)
                    || canonical_url != binding.card_url()
                    || resolved.interface.url != binding.endpoint
                    || resolved.card.name != binding.config.name
                {
                    return Err(registry_error("generated card does not match a live binding"));
                }
                let conflict: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM registrations WHERE name=?1
                        AND canonical_card_url<>?2 AND eligible=1)",
                    params![resolved.card.name, canonical_url], |row| row.get(0),
                ).map_err(registry_error)?;
                if conflict {
                    return Err(registry_error("workflow-facing name is already registered"));
                }
                resolved.card.validate_bearer_credential(!binding.config.credential_ref.is_empty())
                    .map_err(registry_error)?;
                destination.credential_ref = Some(binding.config.credential_ref.clone());
                destination.replay_same_message_id = false;
            } else {
                if activating.is_some() {
                    return Err(registry_error("generated binding is missing"));
                }
                let conflict: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM acp_bindings WHERE name=?1 AND state='active')",
                    [&resolved.card.name], |row| row.get(0),
                ).map_err(registry_error)?;
                if conflict {
                    return Err(registry_error("workflow-facing name belongs to an ACP binding"));
                }
            }
            let now = Utc::now().to_rfc3339();
            let existing: Option<(String, String)> = tx
                .query_row(
                    "SELECT registration_id, registered_at FROM registrations WHERE canonical_card_url = ?1",
                    params![canonical_url],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .map_err(registry_error)?;
            let (registration_id, registered_at) = existing
                .unwrap_or_else(|| (Uuid::new_v4().to_string(), now.clone()));
            let snapshot = serde_json::to_string(&resolved.card).map_err(registry_error)?;
            let interface = serde_json::to_string(&resolved.interface).map_err(registry_error)?;
            let skill_ids = resolved.card.skills.iter().map(|skill| skill.id.clone()).collect::<Vec<_>>();
            tx.execute(
                "INSERT INTO registrations
                    (registration_id, canonical_card_url, card_snapshot, selected_interface, name,
                     credential_ref, replay_same_message_id, eligible, registered_at, refreshed_at,
                     last_refresh_error, failure_count)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 1, ?8, ?9, NULL, 0)
                 ON CONFLICT(canonical_card_url) DO UPDATE SET
                    card_snapshot=excluded.card_snapshot,
                    selected_interface=excluded.selected_interface,
                    name=excluded.name,
                    credential_ref=excluded.credential_ref,
                    replay_same_message_id=excluded.replay_same_message_id,
                    eligible=1,
                    refreshed_at=excluded.refreshed_at,
                    last_refresh_error=NULL,
                    failure_count=0",
                params![
                    registration_id,
                    canonical_url,
                    snapshot,
                    interface,
                    resolved.card.name,
                    destination.credential_ref,
                    destination.replay_same_message_id,
                    registered_at,
                    now,
                ],
            )
            .map_err(registry_error)?;
            let current_id: String = tx
                .query_row(
                    "SELECT registration_id FROM registrations WHERE canonical_card_url = ?1",
                    params![canonical_url],
                    |row| row.get(0),
                )
                .map_err(registry_error)?;
            tx.execute(
                "DELETE FROM registration_skills WHERE registration_id = ?1",
                params![current_id],
            )
            .map_err(registry_error)?;
            for skill_id in &skill_ids {
                tx.execute(
                    "INSERT INTO registration_skills(registration_id, skill_id) VALUES (?1, ?2)",
                    params![current_id, skill_id],
                )
                .map_err(registry_error)?;
            }
            if let Some(binding) = owned {
                tx.execute(
                    "UPDATE acp_bindings SET state='active',registration_id=?1
                     WHERE id=?2 AND generation=?3",
                    params![current_id, binding.id, binding.generation],
                ).map_err(registry_error)?;
            }
            tx.query_row(
                "SELECT registration_id, canonical_card_url, card_snapshot, selected_interface,
                        credential_ref, replay_same_message_id, eligible, registered_at,
                        refreshed_at, last_refresh_error
                 FROM registrations WHERE canonical_card_url = ?1",
                params![canonical_url],
                row_registration,
            )
            .map_err(registry_error)
        }).await
    }

    async fn record_refresh_failure(
        &self,
        id: &str,
        error: &str,
        threshold: usize,
    ) -> Result<(), AetherError> {
        self.record_failure(id, error, threshold).await
    }

    pub async fn record_transport_failure(
        &self,
        id: &str,
        error: &str,
        threshold: usize,
    ) -> Result<(), AetherError> {
        self.record_failure(id, error, threshold).await
    }

    async fn record_failure(
        &self,
        id: &str,
        error: &str,
        threshold: usize,
    ) -> Result<(), AetherError> {
        let conn = self.conn.clone();
        let id = id.to_owned();
        let error = error.to_owned();
        let threshold = threshold.max(1) as i64;
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute(
                "UPDATE registrations SET failure_count=failure_count+1, last_refresh_error=?2,
                    eligible=CASE WHEN failure_count+1 >= ?3 THEN 0 ELSE eligible END
                 WHERE registration_id=?1",
                params![id, error, threshold],
            )
            .map_err(registry_error)?;
            Ok::<(), AetherError>(())
        })
        .await
        .map_err(registry_error)??;
        Ok(())
    }

    async fn deregister(&self, id: &str) -> Result<bool, AetherError> {
        let id = id.to_owned();
        self.transaction(move |tx| {
            tx.execute(
                "UPDATE acp_bindings SET state='retiring'
                  WHERE registration_id=?1 AND state='active'",
                [&id],
            )
            .map_err(registry_error)?;
            tx.execute("DELETE FROM registrations WHERE registration_id=?1", [&id])
                .map(|changed| changed > 0)
                .map_err(registry_error)
        })
        .await
    }
}

#[derive(Clone)]
pub struct CardRegistry {
    store: RegistryStore,
    policy: RegistryPolicy,
    client: Client,
}

impl CardRegistry {
    pub fn new(store: RegistryStore, mut policy: RegistryPolicy) -> Self {
        if policy.failure_threshold == 0 {
            policy.failure_threshold = 3;
        }
        let client = Client::builder()
            .timeout(Duration::from_secs(30))
            .redirect(Policy::none())
            .build()
            .expect("registry HTTP client configuration is valid");
        Self {
            store,
            policy,
            client,
        }
    }

    pub fn policy(&self) -> &RegistryPolicy {
        &self.policy
    }

    pub async fn register_or_refresh(&self, card_url: &str) -> Result<Registration, AetherError> {
        let canonical_url = self.validate_url(card_url)?;
        let existing = self.store.by_url(&canonical_url).await?;
        self.fetch_and_save(
            canonical_url,
            existing.as_ref().map(|r| r.registration_id.as_str()),
            None,
        )
        .await
    }

    pub async fn refresh(&self, registration_id: &str) -> Result<Registration, AetherError> {
        let existing = self.store.inspect(registration_id).await?.ok_or_else(|| {
            registry_error(format!("registration {registration_id} was not found"))
        })?;
        self.fetch_and_save(existing.card_url.clone(), Some(registration_id), None)
            .await
    }

    pub(crate) fn store(&self) -> RegistryStore {
        self.store.clone()
    }

    pub(crate) fn public_origin(&self, value: &str) -> Result<String, AetherError> {
        let canonical = self.validate_url(value)?;
        let url = Url::parse(&canonical).map_err(registry_error)?;
        if url.path() != "/" || url.query().is_some() {
            return Err(registry_error(
                "adapter public address must be an HTTP(S) origin",
            ));
        }
        Ok(url.origin().ascii_serialization())
    }

    pub(crate) async fn activate_binding(
        &self,
        binding: &Binding,
    ) -> Result<Registration, AetherError> {
        self.fetch_and_save(binding.card_url(), None, Some(binding.clone()))
            .await
    }

    async fn fetch_and_save(
        &self,
        card_url: String,
        registration_id: Option<&str>,
        activating: Option<Binding>,
    ) -> Result<Registration, AetherError> {
        let result = async {
            let response = self
                .client
                .get(&card_url)
                .send()
                .await
                .map_err(registry_error)?;
            if !response.status().is_success() {
                return Err(registry_error(format!(
                    "card fetch returned {}",
                    response.status()
                )));
            }
            let mut resolved: ResolvedAgent = response
                .json::<AgentCard>()
                .await
                .map_err(registry_error)
                .and_then(|card| {
                    let interface = card
                        .supported_interfaces
                        .iter()
                        .find(|interface| {
                            interface.protocol_version.starts_with("1.")
                                && matches!(
                                    interface.protocol_binding.to_ascii_lowercase().as_str(),
                                    "jsonrpc" | "json-rpc"
                                )
                        })
                        .cloned()
                        .ok_or_else(|| {
                            registry_error(
                                "card does not advertise a compatible A2A 1.x JSON-RPC interface",
                            )
                        })?;
                    Ok(ResolvedAgent { card, interface })
                })?;
            self.validate_card(&card_url, &mut resolved)?;
            let destination = self
                .policy
                .destinations
                .iter()
                .find(|destination| destination.interface_url == resolved.interface.url)
                .cloned()
                .unwrap_or_else(|| DestinationConfig {
                    interface_url: resolved.interface.url.clone(),
                    credential_ref: None,
                    replay_same_message_id: false,
                });
            self.store
                .save_snapshot(card_url.clone(), resolved, destination, activating)
                .await
        }
        .await;
        if let (Err(error), Some(id)) = (&result, registration_id) {
            let _ = self
                .store
                .record_refresh_failure(id, &error.to_string(), self.policy.failure_threshold)
                .await;
        }
        result
    }

    pub async fn list(&self) -> Result<Vec<Registration>, AetherError> {
        self.store.list().await
    }

    pub async fn inspect(&self, id: &str) -> Result<Option<Registration>, AetherError> {
        self.store.inspect(id).await
    }

    pub async fn deregister(&self, id: &str) -> Result<bool, AetherError> {
        self.store.deregister(id).await
    }

    pub async fn resolve(
        &self,
        agent_name: Option<&str>,
        skill_id: Option<&str>,
    ) -> Result<ResolvedInterface, AetherError> {
        if agent_name.is_none() && skill_id.is_none() {
            return Err(registry_error("resolution needs an agent name or skill ID"));
        }
        let entries = self.store.list().await?;
        let selected = entries
            .into_iter()
            .find(|entry| {
                entry.eligible
                    && if let Some(name) = agent_name {
                        entry.name == name
                    } else {
                        skill_id.is_some_and(|skill| {
                            entry.skill_ids.iter().any(|candidate| candidate == skill)
                        })
                    }
            })
            .ok_or_else(|| {
                registry_error("no eligible registration matches the requested agent or skill")
            })?;
        if let (Some(name), Some(skill)) = (agent_name, skill_id) {
            if selected.name != name {
                return Err(registry_error("pinned agent does not match"));
            }
            // A pinned name wins over a capability selector, as specified.
            let _ = skill;
        }
        let interface: AgentInterface = serde_json::from_str(
            &serde_json::to_string(&selected.interface).map_err(registry_error)?,
        )
        .map_err(registry_error)?;
        Ok(ResolvedInterface {
            registration_id: selected.registration_id,
            card_url: selected.card_url,
            name: selected.name,
            skill_ids: selected.skill_ids,
            interface,
            credential_ref: selected.credential_ref,
            replay_same_message_id: selected.replay_same_message_id,
        })
    }

    pub async fn record_transport_failure(
        &self,
        id: &str,
        message: &str,
    ) -> Result<(), AetherError> {
        self.store
            .record_transport_failure(id, message, self.policy.failure_threshold)
            .await
    }

    fn validate_card(
        &self,
        card_url: &str,
        resolved: &mut ResolvedAgent,
    ) -> Result<(), AetherError> {
        if resolved.card.name.trim().is_empty() {
            return Err(registry_error("card name cannot be empty"));
        }
        let mut skills = HashSet::new();
        if resolved
            .card
            .skills
            .iter()
            .any(|skill| skill.id.trim().is_empty() || !skills.insert(skill.id.as_str()))
        {
            return Err(registry_error(
                "card skill IDs must be non-empty and unique",
            ));
        }
        let interface_url = self.validate_url(&resolved.interface.url)?;
        let card_origin = Url::parse(card_url)
            .map_err(registry_error)?
            .origin()
            .ascii_serialization();
        let interface_origin = Url::parse(&interface_url)
            .map_err(registry_error)?
            .origin()
            .ascii_serialization();
        if self.policy.allowed_origins.is_empty() && interface_origin != card_origin {
            return Err(registry_error("advertised interface origin must match card origin unless deployment policy explicitly allows it"));
        }
        resolved.interface.url = interface_url;
        Ok(())
    }

    fn validate_url(&self, value: &str) -> Result<String, AetherError> {
        let mut url = Url::parse(value).map_err(registry_error)?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(registry_error("card and interface URLs must be absolute HTTP(S) URLs without userinfo or fragments"));
        }
        let loopback = url.host_str().is_some_and(|host| {
            host.eq_ignore_ascii_case("localhost")
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
        if url.scheme() == "http" && !(self.policy.allow_loopback_http && loopback) {
            return Err(registry_error(
                "plain HTTP is allowed only for explicitly enabled loopback development",
            ));
        }
        let origin = url.origin().ascii_serialization();
        let approved = self.policy.allowed_origins.iter().any(|value| {
            Url::parse(value)
                .ok()
                .map(|allowed| allowed.origin().ascii_serialization())
                == Some(origin.clone())
        });
        if url.scheme() == "https" && !approved {
            return Err(registry_error(format!(
                "origin {origin} is not approved by deployment policy"
            )));
        }
        url.set_fragment(None);
        Ok(url.to_string())
    }
}

fn row_registration(row: &rusqlite::Row<'_>) -> rusqlite::Result<Registration> {
    let card_json: String = row.get(2)?;
    let interface_json: String = row.get(3)?;
    let card: AgentCard = serde_json::from_str(&card_json).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(2, rusqlite::types::Type::Text, Box::new(error))
    })?;
    let interface: AgentInterface = serde_json::from_str(&interface_json).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(3, rusqlite::types::Type::Text, Box::new(error))
    })?;
    let skills = card.skills.iter().map(|skill| skill.id.clone()).collect();
    Ok(Registration {
        registration_id: row.get(0)?,
        card_url: row.get(1)?,
        name: card.name,
        skill_ids: skills,
        interface,
        credential_ref: row.get(4)?,
        replay_same_message_id: row.get::<_, i64>(5)? != 0,
        eligible: row.get::<_, i64>(6)? != 0,
        registered_at: row.get(7)?,
        refreshed_at: row.get(8)?,
        last_refresh_error: row.get(9)?,
    })
}

fn registry_error(error: impl std::fmt::Display) -> AetherError {
    AetherError::RegistryError {
        message: error.to_string(),
    }
}
