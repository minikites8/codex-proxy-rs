//! 本地 HTTP 验证 BPS 冷流、原始错误、失败用量和 Messages 转换
use futures::StreamExt;
use gateway_core::{
    account::{
        CredentialRevision, NewProviderAccount, PlaintextCredential, ProviderAccount,
        ProviderAccountId, ProviderAccountStore,
        scope::{ClientRoutingScope, FrozenAccountScope, RuntimeAccount, RuntimeAccountDirectory},
    },
    engine::{
        AccountAttemptContext, AttemptContext, ModelRequestId, RequestAttemptContext,
        provider::{ProviderRequest, ProviderStream},
    },
    lifecycle::CancellationToken,
    operation::{GenerateRequest, Operation, OperationKind, ProtocolPayload},
    policy::ClientApiKeyId,
    routing::{
        ConfigRevision, ModelCapabilities, ProviderKind, ProviderModel, PublicModelId,
        RoutingContext, RuntimeSnapshot, UpstreamModelId,
    },
};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    sync::Arc,
    time::{Duration, SystemTime},
};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

pub(crate) async fn stream(server: &MockServer, protocol: &str) -> ProviderStream {
    stream_with_pricing(server, protocol, BTreeMap::new()).await
}

async fn stream_with_pricing(
    server: &MockServer,
    protocol: &str,
    pricing: gateway_core::metering::PricingOverrides,
) -> ProviderStream {
    let accounts = Arc::new(crate::support::MemoryProviderAccountStore::default());
    let kind = ProviderKind::new("bps").unwrap();
    let account = ProviderAccount::new(
        ProviderAccountId::new("acct_bps_stream").unwrap(),
        kind.clone(),
        "test".into(),
        Some("user-test".into()),
        "oauth".into(),
        CredentialRevision::new(1).unwrap(),
        None,
    )
    .with_profile(None, Some("workspace-test".into()), None)
    .with_account_facts(
        true,
        gateway_core::account::CredentialState::Ready,
        gateway_core::account::QuotaState::unknown(),
        None,
        None,
    );
    accounts.create_account(NewProviderAccount{account:account.clone(),model_access:None,credential:PlaintextCredential::new(json!({"client_id":"app_fnr0pYvVwwFDocDumLG3H2Bp","access_token":crate::credential::token("app_fnr0pYvVwwFDocDumLG3H2Bp")}).as_object().unwrap().clone())}).await.unwrap();
    stream_with_ports(
        server,
        protocol,
        pricing,
        crate::support::ports_with(accounts),
        account,
    )
    .await
}

pub(crate) async fn stream_with_ports(
    server: &MockServer,
    protocol: &str,
    pricing: gateway_core::metering::PricingOverrides,
    ports: gateway_core::provider_ports::ProviderStorePorts,
    account: ProviderAccount,
) -> ProviderStream {
    let source = if protocol == "anthropic" {
        json!({"model":"model","max_tokens":20,"messages":[{"role":"user","content":"hello"}]})
    } else {
        json!({"model":"model","input":"hello"})
    };
    stream_with_source(
        server,
        protocol,
        ports,
        account,
        source,
        RequestAttemptContext::new(
            ModelRequestId::new("req_bps_stream").unwrap(),
            ClientApiKeyId::new("key_bps_stream").unwrap(),
        )
        .with_pricing(Arc::new(pricing)),
        CancellationToken::new(),
    )
    .await
    .unwrap()
}

pub(crate) async fn stream_with_source(
    server: &MockServer,
    protocol: &str,
    ports: gateway_core::provider_ports::ProviderStorePorts,
    account: ProviderAccount,
    source: serde_json::Value,
    request_context: RequestAttemptContext,
    cancellation: CancellationToken,
) -> Result<ProviderStream, gateway_core::error::ProviderError> {
    stream_with_config(
        provider_bps::BpsConfig {
            base_url: server.uri(),
            auth_base_url: server.uri(),
            quota_base_url: server.uri(),
            upstream_transport: provider_bps::BpsUpstreamTransport::Sse,
            ..Default::default()
        },
        protocol,
        ports,
        account,
        source,
        request_context,
        cancellation,
    )
    .await
}

pub(crate) async fn stream_with_config(
    config: provider_bps::BpsConfig,
    protocol: &str,
    ports: gateway_core::provider_ports::ProviderStorePorts,
    account: ProviderAccount,
    source: serde_json::Value,
    request_context: RequestAttemptContext,
    cancellation: CancellationToken,
) -> Result<ProviderStream, gateway_core::error::ProviderError> {
    let provider = provider_bps::initialize(config, ports).unwrap().core;
    execute_on_provider(
        &provider,
        protocol,
        &account,
        source,
        request_context,
        cancellation,
    )
    .await
}

async fn execute_on_provider(
    provider: &Arc<dyn gateway_core::engine::provider::Provider>,
    protocol: &str,
    account: &ProviderAccount,
    source: serde_json::Value,
    request_context: RequestAttemptContext,
    cancellation: CancellationToken,
) -> Result<ProviderStream, gateway_core::error::ProviderError> {
    let kind = account.provider().clone();
    let model = source
        .get("model")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("model");
    let operation = Operation::Generate(GenerateRequest::from_protocol_payload(
        ProtocolPayload::json_object(protocol, source.as_object().unwrap().clone()).unwrap(),
    ));
    let scope = Arc::new(FrozenAccountScope::new(
        Arc::new(RuntimeAccountDirectory::new(BTreeMap::from([(
            account.id().clone(),
            RuntimeAccount::new(kind.clone(), BTreeSet::new()),
        )]))),
        ClientRoutingScope::all_accounts(),
    ));
    let snapshot = RuntimeSnapshot::new(
        ConfigRevision::new(1).unwrap(),
        gateway_core::settings::SettingsValues::new(2, "smart", Default::default(), None, None),
        vec![kind.clone()],
        vec![ProviderModel::new(
            kind,
            UpstreamModelId::new(model).unwrap(),
            ModelCapabilities::new(BTreeSet::from([OperationKind::Generate]), None)
                .with_feature(
                    gateway_core::operation::Feature::Tools,
                    gateway_core::routing::SupportLevel::Emulated,
                )
                .with_feature(
                    gateway_core::operation::Feature::Reasoning,
                    gateway_core::routing::SupportLevel::Native,
                )
                .with_feature(
                    gateway_core::operation::Feature::Vision,
                    gateway_core::routing::SupportLevel::Native,
                ),
        )],
        vec![],
    )
    .unwrap();
    let plan = snapshot
        .plan(
            &PublicModelId::new(model).unwrap(),
            &operation,
            scope.clone(),
            &RoutingContext::default(),
        )
        .unwrap();
    let context = AttemptContext::new(
        request_context,
        NonZeroU32::new(1).unwrap(),
        SystemTime::now() + Duration::from_secs(30),
        plan.account_selection_policy(),
        if account.enabled() {
            AccountAttemptContext::new(BTreeSet::new(), None, None).with_account_scope(scope)
        } else {
            AccountAttemptContext::diagnostic(
                BTreeSet::new(),
                gateway_core::engine::probe::AccountProbeTarget::ConnectionTest(
                    account.id().clone(),
                ),
                None,
            )
            .with_account_scope(scope)
        },
        None,
        cancellation,
    );
    Arc::clone(provider)
        .execute(
            ProviderRequest::new(operation, plan.candidates()[0].clone()),
            context,
        )
        .await
}

pub(crate) async fn server(response: ResponseTemplate) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/basispoints/api/responses/access"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"allowed":true,"model_catalog":{"models":[{"id":"model"}]}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/basispoints/api/responses"))
        .respond_with(response)
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn preserves_http_upstream_error_body_and_status() {
    let raw = r#"{"error":{"code":"denied","message":"original rejection"},"usage":{"input_tokens":7,"output_tokens":0}}"#;
    let server = server(ResponseTemplate::new(403).set_body_raw(raw, "application/json")).await;
    let mut stream = stream(&server, "openai").await;
    let mut error = stream.next().await.unwrap().unwrap_err();
    assert_eq!(error.upstream_status(), Some(403));
    assert_eq!(
        error
            .client_visible_upstream_response()
            .unwrap()
            .body()
            .as_ref(),
        raw.as_bytes()
    );
    assert!(error.take_atomic_client_events().iter().any(|event|event.canonical_facts().iter().any(|fact|matches!(fact,gateway_core::event::GatewayEvent::Usage(usage) if usage.input_tokens==Some(7)))));
}

#[tokio::test]
async fn truncated_sse_fails_after_preserving_text() {
    let body = format!(
        "data: {}\n\ndata: {}\n\n",
        json!({"type":"response.created","response":{"id":"resp_a"}}),
        json!({"type":"response.output_text.delta","delta":"partial","output_index":0,"content_index":0})
    );
    let server = server(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")).await;
    let mut stream = stream(&server, "openai").await;
    let mut text = false;
    let mut stream_error = None;
    let mut timings = gateway_core::event::ProviderResponseTimings::default();
    while let Some(event) = stream.next().await {
        match event {
            Ok(event) => {
                timings = event.response_observation().unwrap().timings();
                text |= event
                    .wire_event()
                    .is_some_and(|event| event.data()["delta"] == "partial")
            }
            Err(error) => stream_error = Some(error),
        }
    }
    let error = stream_error.expect("truncated SSE must fail");
    assert!(text);
    let gateway = gateway_core::error::GatewayError::from_provider(&error);
    assert_eq!(gateway.client_message(), "Upstream service is unavailable.");
    assert!(error.client_visible_upstream_error().is_none());
    assert_eq!(
        gateway.diagnostic().unwrap().code(),
        Some("basispoints_stream_truncated")
    );
    assert!(timings.first_event_ms.is_some());
    assert!(timings.first_token_ms.is_some());
    assert!(timings.first_text_ms.is_some());
    assert_eq!(timings.first_reasoning_ms, None);
}

#[tokio::test]
async fn failed_terminal_retains_usage_and_original_event() {
    let failed = json!({"type":"response.failed","response":{"id":"resp_failed","status":"failed","error":{"code":"rate_limit_exceeded","message":"precise upstream failure"},"usage":{"input_tokens":12,"output_tokens":3,"total_tokens":15}}});
    let server = server(
        ResponseTemplate::new(200).set_body_raw(format!("data: {failed}\n\n"), "text/event-stream"),
    )
    .await;
    let mut stream = stream(&server, "openai").await;
    let mut error = stream.next().await.unwrap().unwrap_err();
    assert_eq!(
        error.kind(),
        gateway_core::error::ProviderErrorKind::RateLimited
    );
    let events = error.take_atomic_client_events();
    assert_eq!(events[0].wire_event().unwrap().data(), &failed);
    assert!(events[0].canonical_facts().iter().any(|fact|matches!(fact,gateway_core::event::GatewayEvent::Usage(usage) if usage.input_tokens==Some(12)&&usage.output_tokens==Some(3))));
    assert!(
        !events[0]
            .canonical_facts()
            .iter()
            .any(|fact| matches!(fact, gateway_core::event::GatewayEvent::Completed(_)))
    );
}

#[tokio::test]
async fn messages_source_uses_shared_native_response_conversion() {
    let events = [
        json!({"type":"response.created","response":{"id":"resp_messages","model":"model","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"id":"msg_1","type":"message","role":"assistant","content":[]}}),
        json!({"type":"response.content_part.added","output_index":0,"content_index":0,"part":{"type":"output_text","text":""}}),
        json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"hello"}),
        json!({"type":"response.output_text.done","output_index":0,"content_index":0,"text":"hello"}),
        json!({"type":"response.completed","response":{"id":"resp_messages","model":"model","status":"completed","output":[{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"output_text","text":"hello"}]}],"usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3}}}),
    ];
    let body = events
        .iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect::<String>();
    let server = server(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")).await;
    let mut stream = stream(&server, "anthropic").await;
    // execute 已准备账号，模型 POST 仍由首次 poll 驱动
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.method.as_str() != "POST")
    );
    let mut translated = Vec::new();
    while let Some(event) = stream.next().await {
        let event = event.unwrap();
        let terminal = event
            .canonical_facts()
            .iter()
            .any(|fact| matches!(fact, gateway_core::event::GatewayEvent::Completed(_)));
        translated.extend(stream.translate_native_response(event, terminal).unwrap());
    }
    assert!(translated.iter().any(
        |event| event.wire_event().is_some_and(
            |wire| wire.protocol() == "anthropic" && wire.data()["type"] == "message_stop"
        )
    ));
    assert!(translated.iter().any(|event| {
        event
            .wire_event()
            .is_some_and(|wire| wire.data().pointer("/delta/text") == Some(&json!("hello")))
    }));
    let requests = server.received_requests().await.unwrap();
    let posted = requests
        .iter()
        .find(|request| request.method.as_str() == "POST")
        .unwrap();
    let payload: serde_json::Value = serde_json::from_slice(&posted.body).unwrap();
    assert_eq!(payload["model"], "model");
    assert!(payload.get("messages").is_none());
}

#[tokio::test]
async fn rejected_native_tool_batch_retains_usage_without_exposing_calls() {
    let terminal = json!({"type":"response.completed","response":{"id":"resp_rejected","status":"completed","output":[{"type":"function_call","call_id":"call_wrong","name":"run_officejs","arguments":"{\"code\":\"{\\\"name\\\":\\\"undeclared\\\",\\\"arguments\\\":{\\\"secret\\\":\\\"PRIVATE_SECRET_ARGS\\\"}}\"}"}],"usage":{"input_tokens":8,"output_tokens":4}}});
    let server = server(
        ResponseTemplate::new(200)
            .set_body_raw(format!("data: {terminal}\n\n"), "text/event-stream"),
    )
    .await;
    let mut stream = stream(&server, "openai").await;
    let mut error = stream.next().await.unwrap().unwrap_err();
    let gateway = gateway_core::error::GatewayError::from_provider(&error);
    // 客户端仅收到统一脱敏提示，CPRS 管理端诊断显示具体工具拒绝原因且不含私有参数
    assert_eq!(gateway.client_message(), "Upstream service is unavailable.");
    assert!(gateway.client_error_code().is_none());
    assert!(error.client_visible_upstream_error().is_none());
    let diagnostic = gateway.diagnostic().unwrap();
    assert_eq!(diagnostic.stage(), Some("bps_response_bridge"));
    assert_eq!(diagnostic.code(), Some("basispoints_response_invalid"));
    assert_eq!(
        diagnostic.as_str(),
        "BPS 响应转换拒绝：Basispoints returned an undeclared client tool 'undeclared'."
    );
    assert!(!diagnostic.as_str().contains("PRIVATE_SECRET_ARGS"));
    assert!(
        !error
            .error_details()
            .unwrap()
            .contains("PRIVATE_SECRET_ARGS")
    );
    let facts = error.take_atomic_client_events();
    assert_eq!(facts.len(), 1);
    assert!(facts[0].wire_event().is_none());
    assert!(
        matches!(&facts[0].canonical_facts()[0],gateway_core::event::GatewayEvent::Usage(usage) if usage.input_tokens==Some(8)&&usage.output_tokens==Some(4))
    );
}

#[tokio::test]
async fn complete_terminal_usage_uses_only_frozen_bps_model_price() {
    let terminal = json!({"type":"response.completed","response":{"id":"resp_cost","status":"completed","output":[],"usage":{"input_tokens":10,"output_tokens":2,"input_tokens_details":{"cached_tokens":4}}}});
    let body = format!("data: {terminal}");
    let server =
        server(ResponseTemplate::new(200).set_body_raw(body.as_str(), "text/event-stream")).await;
    let prices = serde_json::from_value(json!({"bps":{"model":{"multiplierBps":10000,"bands":{"standard":{"input":"1","output":"2","cacheRead":"0.5","cacheWrite":"1"}}}}})).unwrap();
    let mut priced = stream_with_pricing(&server, "openai", prices).await;
    let event = priced.next().await.unwrap().unwrap();
    assert!(event.canonical_facts().iter().any(|fact| {
        matches!(
            fact,
            gateway_core::event::GatewayEvent::CalculatedCost(cost)
                if cost.total().amount().canonical() == "0.000012"
        )
    }));
    let mut unpriced = stream(&server, "openai").await;
    let event = unpriced.next().await.unwrap().unwrap();
    assert!(
        !event
            .canonical_facts()
            .iter()
            .any(|fact| matches!(fact, gateway_core::event::GatewayEvent::CalculatedCost(_)))
    );

    let builtin_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/basispoints/api/responses/access"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"allowed":true,"model_catalog":{"models":[{"id":"gpt-6.2-sol"}]}}),
        ))
        .mount(&builtin_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/basispoints/api/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body.as_str(), "text/event-stream"))
        .mount(&builtin_server)
        .await;
    let accounts = Arc::new(crate::support::MemoryProviderAccountStore::default());
    let kind = ProviderKind::new("bps").unwrap();
    let account = ProviderAccount::new(
        ProviderAccountId::new("acct_bps_builtin").unwrap(),
        kind,
        "test".into(),
        Some("user-test".into()),
        "oauth".into(),
        CredentialRevision::new(1).unwrap(),
        None,
    )
    .with_profile(None, Some("workspace-test".into()), None)
    .with_account_facts(
        true,
        gateway_core::account::CredentialState::Ready,
        gateway_core::account::QuotaState::unknown(),
        None,
        None,
    );
    accounts
        .create_account(NewProviderAccount {
            account: account.clone(),
            model_access: None,
            credential: PlaintextCredential::new(
                json!({
                    "client_id": "app_fnr0pYvVwwFDocDumLG3H2Bp",
                    "access_token": crate::credential::token("app_fnr0pYvVwwFDocDumLG3H2Bp")
                })
                .as_object()
                .unwrap()
                .clone(),
            ),
        })
        .await
        .unwrap();
    let mut builtin = stream_with_source(
        &builtin_server,
        "openai",
        crate::support::ports_with(accounts),
        account,
        json!({"model":"gpt-6.2-sol","input":"hello"}),
        RequestAttemptContext::new(
            ModelRequestId::new("req_bps_builtin").unwrap(),
            ClientApiKeyId::new("key_bps_builtin").unwrap(),
        ),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let event = builtin.next().await.unwrap().unwrap();
    assert!(event.canonical_facts().iter().any(|fact| {
        matches!(
            fact,
            gateway_core::event::GatewayEvent::CalculatedCost(cost)
                if cost.total().amount().canonical() == "0.0000324"
        )
    }));
}

#[tokio::test]
async fn cancelled_response_remains_a_messages_error() {
    let terminal = json!({"type":"response.cancelled","response":{"id":"resp_cancelled","status":"cancelled","error":{"code":"cancelled","message":"upstream cancelled the generation"},"usage":{"output_tokens":1}}});
    let server = server(
        ResponseTemplate::new(200)
            .set_body_raw(format!("data: {terminal}\n\n"), "text/event-stream"),
    )
    .await;
    let mut stream = stream(&server, "anthropic").await;
    let mut error = stream.next().await.unwrap().unwrap_err();
    let facts = error.take_atomic_client_events();
    let translated = stream
        .translate_native_response(facts.into_iter().next().unwrap(), true)
        .unwrap();
    assert!(translated.iter().any(|event| {
        event.wire_event().is_some_and(|wire| {
            wire.data()["type"] == "error"
                && wire.data()["error"]["message"] == "upstream cancelled the generation"
        })
    }));
    assert!(!translated.iter().any(|event| {
        event
            .canonical_facts()
            .iter()
            .any(|fact| matches!(fact, gateway_core::event::GatewayEvent::Completed(_)))
    }));
}

#[tokio::test]
async fn completed_event_with_failed_status_does_not_report_success() {
    let terminal = json!({"type":"response.completed","response":{"id":"resp_failed_status","status":"failed","error":{"code":"server_error","message":"actual failed status"},"usage":{"input_tokens":1},"output":[]}});
    let server = server(
        ResponseTemplate::new(200)
            .set_body_raw(format!("data: {terminal}\n\n"), "text/event-stream"),
    )
    .await;
    let mut stream = stream(&server, "openai").await;
    let mut error = stream.next().await.unwrap().unwrap_err();
    let facts = error.take_atomic_client_events();
    assert_eq!(facts[0].wire_event().unwrap().data(), &terminal);
    assert!(!facts.iter().any(|event| {
        event
            .canonical_facts()
            .iter()
            .any(|fact| matches!(fact, gateway_core::event::GatewayEvent::Completed(_)))
    }));
}

#[tokio::test]
async fn cut_off_after_finished_output_item_recovers_completed_and_turn_id_stays_stable() {
    let events = [
        json!({"type": "response.created", "response": {"id": "resp_cut_ok", "model": "model", "status": "in_progress", "output": []}}),
        json!({"type": "response.output_item.added", "output_index": 0, "item": {"id": "msg_1", "type": "message", "role": "assistant", "phase": "final_answer", "content": []}}),
        json!({"type": "response.output_text.delta", "output_index": 0, "content_index": 0, "delta": "Recovered answer"}),
        json!({"type": "response.output_item.done", "output_index": 0, "item": {"id": "msg_1", "type": "message", "role": "assistant", "phase": "final_answer", "status": "completed", "content": [{"type": "output_text", "text": "Recovered answer"}]}}),
    ];
    let body = events
        .iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect::<String>();
    let server = server(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream")).await;

    let accounts = Arc::new(crate::support::MemoryProviderAccountStore::default());
    let kind = ProviderKind::new("bps").unwrap();
    let account = ProviderAccount::new(
        ProviderAccountId::new("acct_bps_cutoff").unwrap(),
        kind,
        "test".into(),
        Some("user-test".into()),
        "oauth".into(),
        CredentialRevision::new(1).unwrap(),
        None,
    )
    .with_profile(None, Some("workspace-test".into()), None)
    .with_account_facts(
        true,
        gateway_core::account::CredentialState::Ready,
        gateway_core::account::QuotaState::unknown(),
        None,
        None,
    );
    accounts
        .create_account(NewProviderAccount {
            account: account.clone(),
            model_access: None,
            credential: PlaintextCredential::new(
                json!({
                    "client_id": "app_fnr0pYvVwwFDocDumLG3H2Bp",
                    "access_token": crate::credential::token("app_fnr0pYvVwwFDocDumLG3H2Bp")
                })
                .as_object()
                .unwrap()
                .clone(),
            ),
        })
        .await
        .unwrap();
    let ports = crate::support::ports_with(accounts);
    let mut first = stream_with_source(
        &server,
        "openai",
        ports.clone(),
        account.clone(),
        json!({
            "model": "model",
            "client_metadata": {"session_id": "sess_stable"},
            "tools": [{"type": "function", "name": "shell", "parameters": {"type": "object"}}],
            "input": [{"role": "user", "content": "run ls", "internal_chat_message_metadata_passthrough": {"turn_id": "t1"}}]
        }),
        RequestAttemptContext::new(
            ModelRequestId::new("req_turn_1").unwrap(),
            ClientApiKeyId::new("key_bps_stream").unwrap(),
        ),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let mut saw_completed = false;
    while let Some(event) = first.next().await {
        let event = event.unwrap();
        saw_completed |= event
            .canonical_facts()
            .iter()
            .any(|fact| matches!(fact, gateway_core::event::GatewayEvent::Completed(_)));
    }
    assert!(saw_completed);

    let mut second = stream_with_source(
        &server,
        "openai",
        ports,
        account,
        json!({
            "model": "model",
            "client_metadata": {"session_id": "sess_stable"},
            "tools": [{"type": "function", "name": "shell", "parameters": {"type": "object"}}],
            "input": [
                {"role": "user", "content": "run ls", "internal_chat_message_metadata_passthrough": {"turn_id": "t2"}},
                {"type": "function_call", "call_id": "call_1", "name": "shell", "arguments": "{}"},
                {"type": "function_call_output", "call_id": "call_1", "output": ""}
            ]
        }),
        RequestAttemptContext::new(
            ModelRequestId::new("req_turn_2").unwrap(),
            ClientApiKeyId::new("key_bps_stream").unwrap(),
        ),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    while let Some(event) = second.next().await {
        event.unwrap();
    }
    let posted: Vec<serde_json::Value> = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| request.method.as_str() == "POST")
        .map(|request| serde_json::from_slice(&request.body).unwrap())
        .collect();
    assert_eq!(posted.len(), 2);
    assert_eq!(
        posted[0]["metadata"]["turn_id"],
        posted[1]["metadata"]["turn_id"]
    );
    assert_eq!(posted[0]["metadata"]["agent_iteration"], "1");
    assert_eq!(posted[1]["metadata"]["agent_iteration"], "2");
    assert!(posted[0]["prompt_cache_key"].as_str().is_some());
    assert_eq!(posted[0]["prompt_cache_key"], posted[1]["prompt_cache_key"]);
}

async fn test_account(
    id: &str,
) -> (
    gateway_core::provider_ports::ProviderStorePorts,
    ProviderAccount,
) {
    let accounts = Arc::new(crate::support::MemoryProviderAccountStore::default());
    let account = ProviderAccount::new(
        ProviderAccountId::new(id).unwrap(),
        ProviderKind::new("bps").unwrap(),
        "test".into(),
        Some("user-test".into()),
        "oauth".into(),
        CredentialRevision::new(1).unwrap(),
        None,
    )
    .with_profile(None, Some("workspace-test".into()), None)
    .with_account_facts(
        true,
        gateway_core::account::CredentialState::Ready,
        gateway_core::account::QuotaState::unknown(),
        None,
        None,
    );
    accounts
        .create_account(NewProviderAccount {
            account: account.clone(),
            model_access: None,
            credential: PlaintextCredential::new(
                json!({
                    "client_id": "app_fnr0pYvVwwFDocDumLG3H2Bp",
                    "access_token": crate::credential::token("app_fnr0pYvVwwFDocDumLG3H2Bp")
                })
                .as_object()
                .unwrap()
                .clone(),
            ),
        })
        .await
        .unwrap();
    (crate::support::ports_with(accounts), account)
}

#[tokio::test]
async fn different_conversations_sharing_developer_prefix_get_distinct_task_ids() {
    let completed = json!({"type":"response.completed","response":{"id":"resp_root","status":"completed","output":[]}});
    let server = server(
        ResponseTemplate::new(200)
            .set_body_raw(format!("data: {completed}\n\n"), "text/event-stream"),
    )
    .await;
    let (ports, account) = test_account("acct_bps_root").await;
    for (req_id, user_prompt) in [("req_root_a", "question A"), ("req_root_b", "question B")] {
        let mut stream = stream_with_source(
            &server,
            "openai",
            ports.clone(),
            account.clone(),
            json!({
                "model": "model",
                "input": [
                    {"type": "additional_tools", "role": "developer", "tools": []},
                    {"role": "developer", "content": "shared system instructions"},
                    {"role": "user", "content": user_prompt}
                ]
            }),
            RequestAttemptContext::new(
                ModelRequestId::new(req_id).unwrap(),
                ClientApiKeyId::new("key_shared_sub2api").unwrap(),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        while let Some(event) = stream.next().await {
            event.unwrap();
        }
    }
    let posted: Vec<serde_json::Value> = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| request.method.as_str() == "POST")
        .map(|request| serde_json::from_slice(&request.body).unwrap())
        .collect();
    assert_eq!(posted.len(), 2);
    assert_ne!(
        posted[0]["metadata"]["task_id"],
        posted[1]["metadata"]["task_id"]
    );
}

#[tokio::test]
async fn concurrent_turns_in_same_session_allocate_distinct_task_ids_and_release_on_drop() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (release_first_tx, release_first_rx) = tokio::sync::oneshot::channel::<()>();
    let release_first_rx = Arc::new(tokio::sync::Mutex::new(Some(release_first_rx)));
    let recorded = Arc::new(tokio::sync::Mutex::new(Vec::<serde_json::Value>::new()));
    let recorded_server = Arc::clone(&recorded);
    let server_task = tokio::spawn(async move {
        let mut post_count = 0usize;
        while post_count < 3 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            let header_end = loop {
                let n = socket.read(&mut chunk).await.unwrap();
                assert!(n > 0);
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|window| window == b"\r\n\r\n") {
                    break pos + 4;
                }
            };
            let headers = String::from_utf8_lossy(&buf[..header_end]).into_owned();
            if headers.starts_with("GET /basispoints/api/responses/access") {
                let body =
                    json!({"allowed":true,"model_catalog":{"models":[{"id":"model"}]}}).to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                socket.write_all(resp.as_bytes()).await.unwrap();
                let _ = socket.shutdown().await;
                continue;
            }
            let release_rx = Arc::clone(&release_first_rx);
            let recorded_conn = Arc::clone(&recorded_server);
            post_count += 1;
            let seq = post_count;
            tokio::spawn(async move {
                let content_len = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                while buf.len() < header_end + content_len {
                    let n = socket.read(&mut chunk).await.unwrap();
                    assert!(n > 0);
                    buf.extend_from_slice(&chunk[..n]);
                }
                let body: serde_json::Value =
                    serde_json::from_slice(&buf[header_end..header_end + content_len]).unwrap();
                recorded_conn.lock().await.push(body);
                let created = json!({"type":"response.created","response":{"id":format!("resp_{seq}"),"model":"model","status":"in_progress","output":[]}});
                let completed = json!({"type":"response.completed","response":{"id":format!("resp_{seq}"),"model":"model","status":"completed","output":[]}});
                let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
                socket.write_all(head.as_bytes()).await.unwrap();
                socket
                    .write_all(format!("data: {created}\n\n").as_bytes())
                    .await
                    .unwrap();
                socket.flush().await.unwrap();
                if seq == 1
                    && let Some(rx) = release_rx.lock().await.take()
                {
                    let _ = rx.await;
                }
                socket
                    .write_all(format!("data: {completed}\n\n").as_bytes())
                    .await
                    .unwrap();
                let _ = socket.shutdown().await;
            });
        }
    });

    let (ports, account) = test_account("acct_bps_active_tasks").await;
    let provider = provider_bps::initialize(
        provider_bps::BpsConfig {
            base_url: format!("http://{addr}/"),
            auth_base_url: format!("http://{addr}/"),
            quota_base_url: format!("http://{addr}/"),
            upstream_transport: provider_bps::BpsUpstreamTransport::Sse,
            ..Default::default()
        },
        ports,
    )
    .unwrap()
    .core;
    let source = json!({
        "model": "model",
        "prompt_cache_key": "sess_shared",
        "input": [{"role": "user", "content": "parallel work"}]
    });

    let mut first = execute_on_provider(
        &provider,
        "openai",
        &account,
        source.clone(),
        RequestAttemptContext::new(
            ModelRequestId::new("req_conc_1").unwrap(),
            ClientApiKeyId::new("key_bps_stream").unwrap(),
        ),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    // 拉取首事件，确保请求 1 已持有 (account, scope) 在途锁
    first.next().await.unwrap().unwrap();

    let mut second = execute_on_provider(
        &provider,
        "openai",
        &account,
        source.clone(),
        RequestAttemptContext::new(
            ModelRequestId::new("req_conc_2").unwrap(),
            ClientApiKeyId::new("key_bps_stream").unwrap(),
        ),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    while let Some(event) = second.next().await {
        event.unwrap();
    }

    let _ = release_first_tx.send(());
    while let Some(event) = first.next().await {
        event.unwrap();
    }
    drop(first);

    let mut third = execute_on_provider(
        &provider,
        "openai",
        &account,
        source,
        RequestAttemptContext::new(
            ModelRequestId::new("req_conc_3").unwrap(),
            ClientApiKeyId::new("key_bps_stream").unwrap(),
        ),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    while let Some(event) = third.next().await {
        event.unwrap();
    }
    server_task.await.unwrap();

    let bodies = recorded.lock().await;
    assert_eq!(bodies.len(), 3);
    assert_ne!(
        bodies[0]["metadata"]["task_id"],
        bodies[1]["metadata"]["task_id"]
    );
    assert!(
        bodies[1]["metadata"]["task_id"]
            .as_str()
            .unwrap()
            .starts_with("bps-task-")
    );
    assert_eq!(bodies[0]["prompt_cache_key"], bodies[1]["prompt_cache_key"]);
    // 请求 1 释放后，串行的请求 3 重新复用稳定 task_id
    assert_eq!(
        bodies[0]["metadata"]["task_id"],
        bodies[2]["metadata"]["task_id"]
    );
}

#[tokio::test]
async fn concurrent_turn_error_retries_once_before_delivery_only() {
    // 场景 1：流首帧返回 basispoints_concurrent_turn，交付前透明换 task_id 重试一次并透传 web_search_call
    let stream_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/basispoints/api/responses/access"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"allowed":true,"model_catalog":{"models":[{"id":"model"}]}})),
        )
        .mount(&stream_server)
        .await;
    let concurrent_err = json!({
        "type": "error",
        "error": {
            "code": "basispoints_concurrent_turn",
            "message": "Another turn is already running for this task."
        }
    });
    let ok_stream = [
        json!({"type":"response.created","response":{"id":"resp_retry_ok","model":"model","status":"in_progress","output":[]}}),
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"web_search_call","id":"ws_ok","status":"in_progress"}}),
        json!({"type":"response.output_item.done","output_index":0,"item":{"type":"web_search_call","id":"ws_ok","status":"completed","action":{"type":"search","query":"bps"}}}),
        json!({"type":"response.completed","response":{"id":"resp_retry_ok","model":"model","status":"completed","output":[{"type":"web_search_call","id":"ws_ok","status":"completed"}]}}),
    ]
    .iter()
    .map(|event| format!("data: {event}\n\n"))
    .collect::<String>();
    Mock::given(method("POST"))
        .and(path("/basispoints/api/responses"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(format!("data: {concurrent_err}\n\n"), "text/event-stream"),
        )
        .up_to_n_times(1)
        .mount(&stream_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/basispoints/api/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(ok_stream, "text/event-stream"))
        .mount(&stream_server)
        .await;

    let (ports, account) = test_account("acct_bps_retry_stream").await;
    let mut s = stream_with_source(
        &stream_server,
        "openai",
        ports.clone(),
        account.clone(),
        json!({"model":"model","prompt_cache_key":"sess_retry","input":"hello"}),
        RequestAttemptContext::new(
            ModelRequestId::new("req_retry_stream").unwrap(),
            ClientApiKeyId::new("key_bps_stream").unwrap(),
        ),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let mut saw_completed = false;
    while let Some(event) = s.next().await {
        let event = event.unwrap();
        saw_completed |= event
            .canonical_facts()
            .iter()
            .any(|fact| matches!(fact, gateway_core::event::GatewayEvent::Completed(_)));
    }
    assert!(saw_completed);
    let posted: Vec<serde_json::Value> = stream_server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| request.method.as_str() == "POST")
        .map(|request| serde_json::from_slice(&request.body).unwrap())
        .collect();
    assert_eq!(posted.len(), 2);
    assert_ne!(
        posted[0]["metadata"]["task_id"],
        posted[1]["metadata"]["task_id"]
    );
    assert_eq!(posted[0]["prompt_cache_key"], posted[1]["prompt_cache_key"]);

    // 场景 2：HTTP 409 返回 basispoints_concurrent_turn，交付前透明重试一次
    let http_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/basispoints/api/responses/access"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"allowed":true,"model_catalog":{"models":[{"id":"model"}]}})),
        )
        .mount(&http_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/basispoints/api/responses"))
        .respond_with(ResponseTemplate::new(409).set_body_json(json!({
            "error": {
                "code": "basispoints_concurrent_turn",
                "message": "Another turn is already running for this task."
            }
        })))
        .up_to_n_times(1)
        .mount(&http_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/basispoints/api/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!(
                "data: {}\n\n",
                json!({"type":"response.completed","response":{"id":"resp_http_retry","model":"model","status":"completed","output":[]}})
            ),
            "text/event-stream",
        ))
        .mount(&http_server)
        .await;
    let mut s = stream_with_source(
        &http_server,
        "openai",
        ports.clone(),
        account.clone(),
        json!({"model":"model","input":"hello"}),
        RequestAttemptContext::new(
            ModelRequestId::new("req_retry_http").unwrap(),
            ClientApiKeyId::new("key_bps_stream").unwrap(),
        ),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    while let Some(event) = s.next().await {
        event.unwrap();
    }
    let http_posts = http_server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| request.method.as_str() == "POST")
        .count();
    assert_eq!(http_posts, 2);

    // 场景 3：已向下游交付 response.created 后的失败不再重试，避免重复 response.created
    let post_delivery_body = format!(
        "data: {}\n\ndata: {}\n\n",
        json!({"type":"response.created","response":{"id":"resp_started","model":"model","status":"in_progress","output":[]}}),
        json!({"type":"response.failed","response":{"id":"resp_started","status":"failed","error":{"code":"basispoints_concurrent_turn","message":"Another turn is already running for this task."}}})
    );
    let post_server =
        server(ResponseTemplate::new(200).set_body_raw(post_delivery_body, "text/event-stream"))
            .await;
    let mut s = stream_with_source(
        &post_server,
        "openai",
        ports,
        account,
        json!({"model":"model","input":"hello"}),
        RequestAttemptContext::new(
            ModelRequestId::new("req_no_retry_after_delivery").unwrap(),
            ClientApiKeyId::new("key_bps_stream").unwrap(),
        ),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(s.next().await.unwrap().is_ok());
    assert!(s.next().await.unwrap().is_err());
    let post_count = post_server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| request.method.as_str() == "POST")
        .count();
    assert_eq!(post_count, 1);
}
