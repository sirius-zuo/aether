use aether_core::acp_adapter::store::{
    AdapterStore, BindingDraft, BindingState, Permission, PermissionState,
};
use aether_core::{CardRegistryStore, Message, Part, SendMessageRequest, TaskState};

fn draft() -> BindingDraft {
    BindingDraft {
        owner: "deployer".into(),
        instance_key: "instance-a".into(),
        name: "Review A".into(),
        attachment_ref: "host-a".into(),
        workspace_ref: "workspace-a".into(),
        public_origin: "https://adapter.example".into(),
        credential_ref: "tasks-a".into(),
    }
}

fn request() -> SendMessageRequest {
    let mut message = Message::user(vec![Part::text("Review this")]);
    message.message_id = "review-1".into();
    SendMessageRequest::new(message)
}

#[tokio::test]
async fn concurrent_binding_reservations_reuse_the_same_identity() {
    let db = tempfile::NamedTempFile::new().unwrap();
    let path = db.path().to_str().unwrap();
    let a = AdapterStore::new(CardRegistryStore::open(path).unwrap());
    let b = AdapterStore::new(CardRegistryStore::open(path).unwrap());
    let (first, second) = tokio::join!(a.reserve_binding(draft()), b.reserve_binding(draft()));
    let first = first.unwrap();
    assert_eq!(first, second.unwrap());
    assert_eq!(first.state, BindingState::Pending);
    assert_eq!(first.generation, 1);
    let mut conflict = draft();
    conflict.attachment_ref = "host-b".into();
    assert!(a.reserve_binding(conflict).await.is_err());
    let mut conflict = draft();
    conflict.instance_key = "instance-b".into();
    assert!(a.reserve_binding(conflict).await.is_err());
}

#[tokio::test]
async fn receipts_claims_sessions_and_decision_survive_a_reopen() {
    let db = tempfile::NamedTempFile::new().unwrap();
    let path = db.path().to_str().unwrap();
    let a = AdapterStore::new(CardRegistryStore::open(path).unwrap());
    let b = AdapterStore::new(CardRegistryStore::open(path).unwrap());
    let binding = a.reserve_binding(draft()).await.unwrap();
    a.set_binding_state(&binding, BindingState::Active)
        .await
        .unwrap();
    let request = request();
    let (first, second) = tokio::join!(
        a.accept_message(&binding.id, "caller-a", &request),
        b.accept_message(&binding.id, "caller-a", &request)
    );
    let (first, second) = (first.unwrap(), second.unwrap());
    assert_ne!(first.is_new, second.is_new);
    assert_eq!(first.task.task.id, second.task.task.id);
    let task = first.task;
    let id = &task.task.id;
    let context = &task.task.context_id;
    let mut altered = request.clone();
    altered.message.parts = vec![Part::text("Different payload")];
    assert!(a
        .accept_message(&binding.id, "caller-a", &altered)
        .await
        .is_err());
    let mut follow_on = SendMessageRequest::new(Message::user(vec![Part::text("Continue")]));
    follow_on.message.message_id = "review-2".into();
    follow_on.message.context_id = Some(context.clone());
    assert!(a
        .accept_message(&binding.id, "caller-b", &follow_on)
        .await
        .is_err());
    assert!(a
        .accept_message(&binding.id, "caller-a", &follow_on)
        .await
        .is_err());
    assert!(a
        .get_task(&binding.id, "caller-b", id)
        .await
        .unwrap()
        .is_none());
    assert!(a
        .attach_session(&binding.id, "caller-a", id, task.revision, "peer-session")
        .await
        .unwrap());
    let (left, right) = tokio::join!(
        a.claim_dispatch(&binding.id, "caller-a", id, task.revision),
        b.claim_dispatch(&binding.id, "caller-a", id, task.revision)
    );
    assert_ne!(left.unwrap(), right.unwrap());
    let saved = a
        .get_task(&binding.id, "caller-a", id)
        .await
        .unwrap()
        .unwrap();
    let mut snapshot = saved.task;
    snapshot.status.state = TaskState::InputRequired;
    let permission = Permission {
        id: "question-1".into(),
        details: serde_json::json!({"summary":"Edit a file"}),
        state: PermissionState::Claimed,
        decision_message_id: Some("answer-1".into()),
        selected_option: Some("allow-once".into()),
    };
    assert!(a
        .transition_task(
            &binding.id,
            "caller-a",
            saved.revision,
            snapshot,
            vec![permission.clone()]
        )
        .await
        .unwrap());
    drop(a);
    drop(b);

    let reopened = AdapterStore::new(CardRegistryStore::open(path).unwrap());
    let saved = reopened
        .get_task(&binding.id, "caller-a", id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.session_id.as_deref(), Some("peer-session"));
    assert_eq!(saved.permissions, vec![permission]);
    reopened
        .set_binding_state(
            &binding.with_state(BindingState::Active),
            BindingState::Retiring,
        )
        .await
        .unwrap();
    assert!(reopened
        .accept_message(&binding.id, "caller-a", &follow_on)
        .await
        .is_err());
    let repeated = reopened
        .accept_message(&binding.id, "caller-a", &request)
        .await
        .unwrap();
    assert!(!repeated.is_new);
    assert_eq!(repeated.task.task.id, *id);
    assert_eq!(repeated.task.task.status.state, TaskState::InputRequired);
}

#[tokio::test]
async fn opens_populated_phase_one_registry() {
    let db = tempfile::NamedTempFile::new().unwrap();
    let path = db.path().to_str().unwrap();
    // A Phase 1 registry has user_version 1 and no adapter tables.
    drop(CardRegistryStore::open(path).unwrap());
    {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute_batch(
            r#"DROP TABLE IF EXISTS acp_receipts;
             DROP TABLE IF EXISTS acp_tasks;
             DROP TABLE IF EXISTS acp_contexts;
             DROP TABLE IF EXISTS acp_bindings;
             DROP TABLE IF EXISTS acp_workspace_holds;
             INSERT INTO registrations(registration_id,canonical_card_url,card_snapshot,selected_interface,
                 name,credential_ref,registered_at,refreshed_at)
             VALUES ('native','https://native.example/card','{"name":"native-agent"}',
                 '{"url":"https://native.example/rpc","protocolBinding":"JSONRPC","protocolVersion":"1.0"}',
                 'native-agent','native-bearer','2026-12-01','2026-12-01');"#,
        ).unwrap();
    }
    let registry = CardRegistryStore::open(path).unwrap();
    let native = registry.inspect("native").await.unwrap().unwrap();
    assert_eq!(native.name, "native-agent");
    assert_eq!(native.credential_ref.as_deref(), Some("native-bearer"));
    AdapterStore::new(registry)
        .reserve_binding(draft())
        .await
        .unwrap();
}
