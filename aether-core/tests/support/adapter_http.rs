use aether_core::acp_adapter::{
    registration::{Adapter, AdapterConfig, AttachmentEntry, RegisterInstance, RegisteredInstance},
    turn::SessionDefaults,
};
use aether_core::registry_server::make_registry_router_with_adapter;
use aether_core::{AgentSkill, CardRegistry, CardRegistryStore, RegistryPolicy};
use std::collections::HashMap;
use tokio::net::TcpListener;

pub const MANAGEMENT: &str = "fixture-management";
pub const A2A: &str = "fixture-task";
pub const ATTACHMENT: &str = "fixture-attachment";

pub struct Host {
    pub origin: String,
    pub backend: String,
    pub registry: CardRegistry,
    pub client: reqwest::Client,
    pub _db: tempfile::NamedTempFile,
    worker: tokio::task::JoinHandle<()>,
}

impl Drop for Host {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

pub async fn host(url: &str) -> Host {
    host_with_timeout(url, None).await
}

pub async fn host_with_timeout(url: &str, permission_timeout_secs: Option<u32>) -> Host {
    extended_host(url, None, permission_timeout_secs, None).await
}

pub async fn extended_host(
    url: &str,
    replacement: Option<&str>,
    permission_timeout_secs: Option<u32>,
    proxy_origin: Option<String>,
) -> Host {
    let entry = attachment_entry(url, "/agent/workspace", permission_timeout_secs);
    let mut attachments = HashMap::from([
        ("peer-a".into(), entry.clone()),
        (
            "no-credential".into(),
            AttachmentEntry {
                a2a_credential_ref: "absent".into(),
                ..entry.clone()
            },
        ),
    ]);
    if let Some(url) = replacement {
        attachments.insert(
            "peer-b".into(),
            AttachmentEntry {
                url: url.into(),
                ..entry
            },
        );
    }
    host_by_entries(attachments, proxy_origin).await
}

pub fn attachment_entry(
    url: &str,
    cwd: &str,
    permission_timeout_secs: Option<u32>,
) -> AttachmentEntry {
    AttachmentEntry {
        url: url.into(),
        attachment_credential_ref: "peer".into(),
        a2a_credential_ref: "workflow".into(),
        workspace_ref: "test-workspace".into(),
        defaults: SessionDefaults {
            cwd: cwd.into(),
            mcp_servers: vec![],
        },
        permission_timeout_secs,
        skills: vec![AgentSkill {
            id: "review".into(),
            name: "Review".into(),
            description: "Review a change".into(),
            input_modes: vec![],
            output_modes: vec![],
        }],
    }
}

pub async fn host_by_entries(
    attachments: HashMap<String, AttachmentEntry>,
    proxy_origin: Option<String>,
) -> Host {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend = format!("http://{}", listener.local_addr().unwrap());
    let origin = proxy_origin.unwrap_or_else(|| backend.clone());
    let db = tempfile::NamedTempFile::new().unwrap();
    let store = CardRegistryStore::open(db.path().to_str().unwrap()).unwrap();
    let registry = CardRegistry::new(
        store,
        RegistryPolicy {
            management_token: Some(MANAGEMENT.into()),
            allow_loopback_http: true,
            ..RegistryPolicy::default()
        },
    );
    let adapter = Adapter::new(
        registry.clone(),
        AdapterConfig {
            public_origin: origin.clone(),
            management_principal: "owner".into(),
            attachments,
        },
        HashMap::from([
            ("peer".into(), ATTACHMENT.into()),
            ("workflow".into(), A2A.into()),
        ]),
    )
    .unwrap();
    let app = make_registry_router_with_adapter(registry.clone(), adapter);
    let worker = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Host {
        origin,
        backend,
        registry,
        client: reqwest::Client::new(),
        _db: db,
        worker,
    }
}

impl Host {
    pub async fn register(&self) -> RegisteredInstance {
        RegisterInstance {
            instance_key: "review-a".into(),
            name: "ACP review".into(),
            attachment_ref: "peer-a".into(),
        }
        .send(&self.client, &self.origin, MANAGEMENT)
        .await
        .unwrap()
    }
}
