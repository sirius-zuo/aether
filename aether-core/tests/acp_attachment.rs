#[allow(dead_code)]
#[path = "support/acp_peer.rs"]
mod acp_peer;

use acp_peer::{peer, stop, update};
use aether_core::acp_adapter::{
    attachment::{Attachment, AttachmentConfig, TurnEvent},
    turn::{prompt_parts, SessionDefaults, TurnOutput},
};
use aether_core::{Part, TaskState};
use serde_json::json;

#[tokio::test]
async fn keeps_prompts_and_session_ids_on_the_selected_peer() {
    let mut a = peer("a").await;
    let mut b = peer("b").await;
    let connect = |url| AttachmentConfig {
        url,
        bearer: "fixture-attachment".into(),
    };
    let attachment = Attachment::connect(&connect(a.url.clone())).await.unwrap();
    let _other = Attachment::connect(&connect(b.url.clone())).await.unwrap();
    let a_initialize = a.requests.recv().await.unwrap();
    assert_eq!(a_initialize["params"]["protocolVersion"], 1);
    assert_eq!(a_initialize["params"]["clientCapabilities"], json!({}));
    assert_eq!(b.requests.recv().await.unwrap()["method"], "initialize");

    let defaults = SessionDefaults {
        cwd: "/agent/workspace".into(),
        mcp_servers: vec![],
    };
    let first = attachment.new_session(&defaults).await.unwrap();
    let second = attachment.new_session(&defaults).await.unwrap();
    assert_eq!((first.as_str(), second.as_str()), ("a-1", "a-2"));
    for _ in 0..2 {
        let new = a.requests.recv().await.unwrap();
        assert_eq!(new["method"], "session/new");
        assert_eq!(new["params"]["cwd"], "/agent/workspace");
        assert_eq!(new["params"]["mcpServers"], json!([]));
    }

    let parts = prompt_parts(&[
        Part::text("review"),
        Part::data(json!({"issue":17})),
        Part::text("then summarize"),
    ])
    .unwrap();
    assert!(prompt_parts(&[Part::file_url("https://example.invalid/file", None, None)]).is_err());
    let mut output = TurnOutput::default();
    let mut first_turn = attachment.prompt(&first, parts.clone()).await.unwrap();
    let first_prompt = a.requests.recv().await.unwrap();
    assert_eq!(
        first_prompt["params"]["prompt"],
        json!([
            {"type":"text","text":"review"},
            {"type":"text","text":"{\"issue\":17}"},
            {"type":"text","text":"then summarize"}
        ])
    );
    assert!(attachment.prompt(&first, parts.clone()).await.is_err());
    let mut second_turn = attachment.prompt(&second, parts.clone()).await.unwrap();
    let second_prompt = a.requests.recv().await.unwrap();
    assert_eq!(second_prompt["params"]["sessionId"], "a-2");
    a.send.send(update(&first, json!({"sessionUpdate":"tool_call","toolCallId":"tool-1","status":"failed","title":"Check"}))).unwrap();
    a.send
        .send(update(
            &first,
            json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"done"}}),
        ))
        .unwrap();
    a.send.send(stop(&first_prompt, "end_turn")).unwrap();
    a.send.send(stop(&second_prompt, "end_turn")).unwrap();

    let TurnEvent::Update(progress) = first_turn.next().await.unwrap() else {
        panic!("missing tool update")
    };
    assert_eq!(output.update(progress).unwrap()["status"], "failed");
    let TurnEvent::Update(chunk) = first_turn.next().await.unwrap() else {
        panic!("missing agent text")
    };
    assert!(output.update(chunk).is_none());
    let TurnEvent::Finished(reason) = first_turn.next().await.unwrap() else {
        panic!("missing stop reason")
    };
    let (state, _, artifacts) = output.finish(reason);
    assert_eq!(state, TaskState::Completed);
    assert_eq!(artifacts[0].parts[0].text.as_deref(), Some("done"));
    assert!(matches!(
        second_turn.next().await.unwrap(),
        TurnEvent::Finished(_)
    ));

    let mut later = attachment.prompt(&first, parts).await.unwrap();
    let later_prompt = a.requests.recv().await.unwrap();
    assert_eq!(later_prompt["method"], "session/prompt");
    assert_eq!(later_prompt["params"]["sessionId"], "a-1");
    assert!(first_turn.cancel().await.is_err());
    a.send.send(update(&first, json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"partial"}}))).unwrap();
    a.send.send(stop(&later_prompt, "max_tokens")).unwrap();
    let mut output = TurnOutput::default();
    let TurnEvent::Update(chunk) = later.next().await.unwrap() else {
        panic!("missing partial text")
    };
    output.update(chunk);
    let TurnEvent::Finished(reason) = later.next().await.unwrap() else {
        panic!("missing stop reason")
    };
    let (state, diagnostic, artifacts) = output.finish(reason);
    assert_eq!(state, TaskState::Failed);
    assert!(diagnostic.unwrap().contains("max_tokens"));
    assert_eq!(artifacts[0].parts[0].text.as_deref(), Some("partial"));
    assert!(b.requests.try_recv().is_err());
}

#[tokio::test]
async fn multiplexes_permission_and_rejects_unadvertised_client_methods() {
    let mut peer = peer("permissions").await;
    let attachment = Attachment::connect(&AttachmentConfig {
        url: peer.url.clone(),
        bearer: "fixture-attachment".into(),
    })
    .await
    .unwrap();
    peer.requests.recv().await.unwrap();
    let defaults = SessionDefaults {
        cwd: "/agent/workspace".into(),
        mcp_servers: vec![],
    };
    let session = attachment.new_session(&defaults).await.unwrap();
    peer.requests.recv().await.unwrap();
    let mut turn = attachment
        .prompt(&session, prompt_parts(&[Part::text("Review")]).unwrap())
        .await
        .unwrap();
    let prompt = peer.requests.recv().await.unwrap();
    peer.send
        .send(
            json!({"jsonrpc":"2.0","id":"file","method":"fs/read_text_file",
        "params":{"sessionId":session,"path":"/agent/workspace/a"}}),
        )
        .unwrap();
    let unsupported = peer.requests.recv().await.unwrap();
    assert_eq!(unsupported["id"], "file");
    assert_eq!(unsupported["error"]["code"], -32601);

    peer.send
        .send(
            json!({"jsonrpc":"2.0","id":7,"method":"session/request_permission",
        "params":{"sessionId":session,"toolCall":{"toolCallId":"tool","title":"Edit"},
            "options":[{"optionId":"allow","name":"Allow this edit","kind":"allow_once"}]}}),
        )
        .unwrap();
    let TurnEvent::Permission(permission) = turn.next().await.unwrap() else {
        panic!("missing permission callback");
    };
    assert_eq!(permission.tool_call["title"], "Edit");
    assert_eq!(permission.options[0].option_id, "allow");
    attachment
        .load_session("older-session", &defaults)
        .await
        .unwrap();
    assert_eq!(
        peer.requests.recv().await.unwrap()["method"],
        "session/load"
    );
    permission
        .callback
        .respond(&attachment, Some("allow"))
        .await
        .unwrap();
    let reply = peer.requests.recv().await.unwrap();
    assert_eq!(
        reply,
        json!({"jsonrpc":"2.0","id":7,
        "result":{"outcome":{"outcome":"selected","optionId":"allow"}}})
    );
    assert!(permission
        .callback
        .respond(&attachment, None)
        .await
        .is_err());
    turn.cancel().await.unwrap();
    let cancel = peer.requests.recv().await.unwrap();
    assert_eq!(cancel["method"], "session/cancel");
    assert_eq!(cancel["params"]["sessionId"], session);
    peer.send.send(stop(&prompt, "cancelled")).unwrap();
    let TurnEvent::Finished(outcome) = turn.next().await.unwrap() else {
        panic!("missing cancellation result");
    };
    assert_eq!(TurnOutput::default().finish(outcome).0, TaskState::Canceled);
}

#[tokio::test]
async fn already_completed_prompt_preserves_queued_output_when_a_callback_loses_the_race() {
    let mut peer = peer("race").await;
    let attachment = Attachment::connect(&AttachmentConfig {
        url: peer.url.clone(),
        bearer: "fixture-attachment".into(),
    })
    .await
    .unwrap();
    peer.requests.recv().await.unwrap();
    let defaults = SessionDefaults {
        cwd: "/agent/workspace".into(),
        mcp_servers: vec![],
    };
    let id = attachment.new_session(&defaults).await.unwrap();
    peer.requests.recv().await.unwrap();
    let mut turn = attachment
        .prompt(&id, prompt_parts(&[Part::text("Review")]).unwrap())
        .await
        .unwrap();
    let prompt = peer.requests.recv().await.unwrap();
    peer.send
        .send(
            json!({"jsonrpc":"2.0","id":9,"method":"session/request_permission",
        "params":{"sessionId":id,"toolCall":{"toolCallId":"tool","title":"Edit"},
            "options":[{"optionId":"allow","name":"Allow once","kind":"allow_once"}]}}),
        )
        .unwrap();
    let TurnEvent::Permission(permission) = turn.next().await.unwrap() else {
        panic!("missing permission")
    };
    peer.send
        .send(update(
            &id,
            json!({"sessionUpdate":"agent_message_chunk",
        "content":{"type":"text","text":"Preserve this result"}}),
        ))
        .unwrap();
    peer.send.send(stop(&prompt, "end_turn")).unwrap();
    // This response proves the owner consumed the earlier stop frame.
    peer.send
        .send(json!({"jsonrpc":"2.0","id":"barrier","method":"unsupported","params":{}}))
        .unwrap();
    assert_eq!(peer.requests.recv().await.unwrap()["id"], "barrier");
    let TurnEvent::Update(chunk) = turn.next().await.unwrap() else {
        panic!("missing final text")
    };
    assert_eq!(
        permission
            .callback
            .respond(&attachment, Some("allow"))
            .await
            .unwrap(),
        aether_core::acp_adapter::attachment::PermissionDelivery::TurnFinished,
    );
    let TurnEvent::Finished(result) = turn.next().await.unwrap() else {
        panic!("missing terminal result")
    };
    let mut output = TurnOutput::default();
    output.update(chunk);
    let (state, _, artifacts) = output.finish(result);
    assert_eq!(state, TaskState::Completed);
    assert_eq!(
        artifacts[0].parts[0].text.as_deref(),
        Some("Preserve this result")
    );
    assert!(peer.requests.try_recv().is_err());
}
