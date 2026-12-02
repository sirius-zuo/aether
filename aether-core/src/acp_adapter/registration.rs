use super::{
    attachment::{Attachment, AttachmentConfig},
    rpc::Control,
    store::{error, AdapterStore, Binding, BindingDraft, BindingState},
    turn::SessionDefaults,
};
use crate::{AetherError, AgentCard, AgentInterface, AgentSkill, CardRegistry, Registration};
use axum::http::{header::AUTHORIZATION, HeaderMap};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::{watch, Mutex, RwLock};

#[derive(Clone, Deserialize)]
pub struct AdapterConfig {
    pub public_origin: String,
    pub management_principal: String,
    pub attachments: HashMap<String, AttachmentEntry>,
}

#[derive(Clone, Deserialize)]
pub struct AttachmentEntry {
    pub url: String,
    pub attachment_credential_ref: String,
    pub a2a_credential_ref: String,
    pub workspace_ref: String,
    pub defaults: SessionDefaults,
    pub permission_timeout_secs: Option<u32>,
    pub skills: Vec<AgentSkill>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RegisterInstance {
    pub instance_key: String,
    pub name: String,
    pub attachment_ref: String,
}

impl RegisterInstance {
    pub async fn send(
        &self,
        client: &reqwest::Client,
        registry_origin: &str,
        management_token: &str,
    ) -> Result<RegisteredInstance, reqwest::Error> {
        client
            .post(format!(
                "{}/registry/acp-instances",
                registry_origin.trim_end_matches('/')
            ))
            .bearer_auth(management_token)
            .json(self)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RegisteredInstance {
    pub binding_id: String,
    pub registration_id: String,
    pub card_url: String,
    pub endpoint: String,
}

#[derive(Clone)]
pub struct Adapter {
    pub(super) store: AdapterStore,
    pub(super) live: Arc<RwLock<HashMap<String, LiveBinding>>>,
    pub(super) controls: Arc<Mutex<HashMap<String, Control>>>,
    pub(super) revision: watch::Sender<u64>,
    registry: CardRegistry,
    config: AdapterConfig,
    credentials: Arc<HashMap<String, String>>,
    // Serializes attachment ownership acquisition. Card fetch and task routes
    // do not take this lock.
    registration: Arc<Mutex<()>>,
}

#[derive(Clone)]
pub(super) struct LiveBinding {
    pub(super) attachment: Attachment,
    pub(super) defaults: SessionDefaults,
    pub(super) permission_timeout_secs: Option<u32>,
    card: Value,
}

impl Adapter {
    pub fn new(
        registry: CardRegistry,
        mut config: AdapterConfig,
        credentials: HashMap<String, String>,
    ) -> Result<Self, AetherError> {
        config.public_origin = registry.public_origin(&config.public_origin)?;
        Ok(Self {
            store: AdapterStore::new(registry.store()),
            registry,
            config,
            credentials: Arc::new(credentials),
            live: Arc::default(),
            controls: Arc::default(),
            registration: Arc::default(),
            revision: watch::channel(0).0,
        })
    }

    pub fn from_env(registry: CardRegistry) -> Result<Option<Self>, AetherError> {
        let raw = match std::env::var("AETHER_ACP_ADAPTER_JSON") {
            Ok(raw) => raw,
            Err(std::env::VarError::NotPresent) => return Ok(None),
            Err(err) => return Err(error(err)),
        };
        let config =
            serde_json::from_str(&raw).map_err(|_| error("invalid AETHER_ACP_ADAPTER_JSON"))?;
        let credentials = match std::env::var("AETHER_CREDENTIALS_JSON") {
            Ok(raw) => {
                serde_json::from_str(&raw).map_err(|_| error("invalid AETHER_CREDENTIALS_JSON"))?
            }
            Err(std::env::VarError::NotPresent) => HashMap::new(),
            Err(err) => return Err(error(err)),
        };
        Self::new(registry, config, credentials).map(Some)
    }

    pub(super) fn manage(&self, headers: &HeaderMap) -> bool {
        !self.config.management_principal.trim().is_empty()
            && self
                .registry
                .policy()
                .management_token
                .as_deref()
                .is_some_and(|token| authenticates(headers, token))
    }

    pub(super) fn has_workspace(&self, workspace: &str) -> bool {
        self.config
            .attachments
            .values()
            .any(|entry| entry.workspace_ref == workspace)
    }

    pub(super) fn principal(&self, binding: &Binding, headers: &HeaderMap) -> Option<String> {
        let reference = &binding.config.credential_ref;
        self.credentials
            .get(reference)
            .filter(|token| authenticates(headers, token))
            .map(|_| reference.clone())
    }

    pub(super) async fn card(&self, id: &str) -> Result<Option<Value>, AetherError> {
        let live = self.live.read().await.get(id).cloned();
        let Some(live) = live else { return Ok(None) };
        let valid = self.store.binding(id).await?.is_some_and(|binding| {
            matches!(binding.state, BindingState::Pending | BindingState::Active)
        });
        Ok((valid && live.attachment.is_live()).then_some(live.card))
    }

    pub(super) async fn register(
        &self,
        request: RegisterInstance,
    ) -> Result<RegisteredInstance, AetherError> {
        let _registration = self.registration.lock().await;
        if request.instance_key.trim().is_empty() || request.name.trim().is_empty() {
            return Err(error("instance key and workflow-facing name are required"));
        }
        let entry = self
            .config
            .attachments
            .get(&request.attachment_ref)
            .ok_or_else(|| error("unknown ACP attachment reference"))?;
        if entry.workspace_ref.trim().is_empty() || entry.skills.is_empty() {
            return Err(error(
                "an attachment requires a stable workspace and at least one approved skill",
            ));
        }
        for skill in &entry.skills {
            if skill
                .input_modes
                .iter()
                .any(|mode| !matches!(mode.as_str(), "text/plain" | "application/json"))
                || skill.output_modes.iter().any(|mode| mode != "text/plain")
            {
                return Err(error(
                    "ACP card skills can advertise text/JSON input and text output",
                ));
            }
        }
        let task_token = self.credential(&entry.a2a_credential_ref)?;
        let attachment_token = self.credential(&entry.attachment_credential_ref)?;
        let management = self.registry.policy().management_token.as_deref();
        if task_token == attachment_token
            || management == Some(task_token)
            || management == Some(attachment_token)
        {
            return Err(error(
                "management, attachment and A2A credentials must be distinct",
            ));
        }
        let config = BindingDraft {
            owner: self.config.management_principal.clone(),
            instance_key: request.instance_key,
            name: request.name,
            attachment_ref: request.attachment_ref,
            workspace_ref: entry.workspace_ref.clone(),
            public_origin: self.config.public_origin.clone(),
            credential_ref: entry.a2a_credential_ref.clone(),
        };
        let mut binding = self.store.reserve_binding(config.clone()).await?;
        if binding.state == BindingState::Active && !self.is_live(&binding.id).await {
            self.lose_binding(
                &binding.id,
                binding.generation,
                "active attachment was lost",
            )
            .await?;
            binding = self.store.reserve_binding(config).await?;
        }
        if binding.state == BindingState::Active {
            let live = self.live.read().await.get(&binding.id).cloned();
            if !live.is_some_and(|live| live.attachment.is_live()) {
                return Err(error("active binding lost its attachment"));
            }
            let registration_id = binding
                .registration_id
                .clone()
                .ok_or_else(|| error("active binding is missing its registry snapshot"))?;
            return Ok(RegisteredInstance {
                registration_id,
                card_url: binding.card_url(),
                endpoint: binding.endpoint,
                binding_id: binding.id,
            });
        }
        let result = self
            .attach_and_activate(&binding, entry, attachment_token)
            .await;
        if result.is_err() {
            self.store
                .set_binding_state(&binding, BindingState::Unavailable)
                .await?;
            if let Some(live) = self.live.write().await.remove(&binding.id) {
                live.attachment.close().await;
            }
        }
        result
    }

    fn credential(&self, reference: &str) -> Result<&str, AetherError> {
        if reference.is_empty() {
            return Err(error("credential reference is empty"));
        }
        let token = self
            .credentials
            .get(reference)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| error("credential reference cannot be resolved"))?;
        axum::http::HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| error("configured bearer credential is invalid"))?;
        Ok(token)
    }

    async fn attach_and_activate(
        &self,
        binding: &Binding,
        entry: &AttachmentEntry,
        token: &str,
    ) -> Result<RegisteredInstance, AetherError> {
        let attachment = Attachment::connect(&AttachmentConfig {
            url: entry.url.clone(),
            bearer: token.into(),
        })
        .await
        .map_err(error)?;
        let version = attachment
            .agent_info
            .as_ref()
            .and_then(|info| info["version"].as_str())
            .filter(|version| !version.is_empty())
            .unwrap_or(env!("CARGO_PKG_VERSION"));
        let card = build_card(binding, &entry.skills, version)?;
        self.live.write().await.insert(
            binding.id.clone(),
            LiveBinding {
                attachment,
                defaults: entry.defaults.clone(),
                permission_timeout_secs: entry.permission_timeout_secs,
                card,
            },
        );
        let owner = self.clone();
        let id = binding.id.clone();
        let generation = binding.generation;
        let connection = self
            .live
            .read()
            .await
            .get(&id)
            .map(|live| live.attachment.clone())
            .ok_or_else(|| error("staged attachment was lost"))?;
        tokio::spawn(async move {
            let reason = connection.disconnected().await;
            if let Err(error) = owner
                .lose_binding(&id, generation, &reason.to_string())
                .await
            {
                tracing::error!(%error, binding = %id, "could not reconcile lost ACP attachment");
            }
        });
        let Registration {
            registration_id,
            card_url,
            ..
        } = self.registry.activate_binding(binding).await?;
        if !self.is_live(&binding.id).await {
            self.lose_binding(
                &binding.id,
                binding.generation,
                "attachment lost during activation",
            )
            .await?;
            return Err(error("attachment lost during activation"));
        }
        Ok(RegisteredInstance {
            registration_id,
            card_url,
            endpoint: binding.endpoint.clone(),
            binding_id: binding.id.clone(),
        })
    }

    pub(super) async fn is_live(&self, id: &str) -> bool {
        self.live
            .read()
            .await
            .get(id)
            .is_some_and(|live| live.attachment.is_live())
    }

    pub(super) fn notify(&self) {
        self.revision
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }
}

fn authenticates(headers: &HeaderMap, token: &str) -> bool {
    !token.is_empty()
        && headers
            .get(AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .is_some_and(|supplied| supplied == token)
}

fn build_card(
    binding: &Binding,
    skills: &[AgentSkill],
    version: &str,
) -> Result<Value, AetherError> {
    let card = AgentCard {
        name: binding.config.name.clone(),
        description: "ACP agent hosted by its registered deployment".into(),
        supported_interfaces: vec![AgentInterface {
            url: binding.endpoint.clone(),
            protocol_binding: "JSONRPC".into(),
            protocol_version: "1.0".into(),
            tenant: None,
        }],
        skills: skills.to_vec(),
        default_input_modes: vec!["text/plain".into(), "application/json".into()],
        default_output_modes: vec!["text/plain".into()],
        security_schemes: HashMap::from([(
            "bearer".into(),
            json!({"httpAuthSecurityScheme":{"scheme":"bearer"}}),
        )]),
        security_requirements: vec![json!({"schemes":{"bearer":{"list":[]}}})],
    };
    card.validate_bearer_credential(true).map_err(error)?;
    let mut card = serde_json::to_value(card).map_err(error)?;
    card["version"] = json!(version);
    card["capabilities"] = json!({});
    if let Some(skills) = card["skills"].as_array_mut() {
        for skill in skills {
            skill["tags"] = json!([]);
        }
    }
    Ok(card)
}
