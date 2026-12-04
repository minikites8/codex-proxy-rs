//! BPS 请求保留模型、历史与显式能力约束

use gateway_protocol::bps::{BpsRequest, RequestIdentity};
use serde_json::json;

#[test]
fn translates_text_and_reasoning_without_changing_model() {
    let request = BpsRequest::prepare(
        &json!({
            "model": "requested-model", "input": "hello", "instructions": "Help with code",
            "reasoning": {"effort": "xhigh"}
        }),
        "requested-model",
        RequestIdentity {
            task_id: "task".into(),
            turn_id: "turn".into(),
            prompt_cache_key: None,
        },
        &[],
    )
    .unwrap();
    assert_eq!(request.body()["model"], "requested-model");
    assert_eq!(request.body()["reasoning_effort"], "xhigh");
    assert_eq!(
        request.body()["input"][0]["content"][0]["text"],
        "Help with code"
    );
    assert_eq!(
        request.body()["input"].as_array().unwrap().last().unwrap()["content"][0]["text"],
        "hello"
    );
}

#[test]
fn service_tiers_use_the_default_bps_request() {
    let prepare = |source: &serde_json::Value| {
        BpsRequest::prepare(
            source,
            "model",
            RequestIdentity {
                task_id: "task".into(),
                turn_id: "turn".into(),
                prompt_cache_key: None,
            },
            &[],
        )
    };
    let source = json!({"input":"hello", "reasoning":{"effort":"high"}});
    let default = prepare(&source).unwrap();
    assert!(default.body().get("service_tier").is_none());
    for tier in [
        json!(null),
        json!("auto"),
        json!("default"),
        json!("priority"),
        json!("flex"),
        json!("ultrafast"),
        json!("future-tier"),
    ] {
        let mut source = source.clone();
        source["service_tier"] = tier.clone();
        let request = prepare(&source).unwrap_or_else(|error| panic!("tier {tier}: {error}"));
        assert_eq!(request.body(), default.body(), "tier {tier}");
    }
}

#[test]
fn rejects_capabilities_that_cannot_be_preserved() {
    for patch in [
        json!({"previous_response_id":"resp_other"}),
        json!({"tool_choice":"required"}),
        json!({"text":{"format":{"type":"json_schema","schema":{"type":"object"}}}}),
        json!({"tools":[{"type":"image_generation"}]}),
        json!({"input":[{"role":"user","content":[{"type":"encrypted_content","encrypted_content":"secret"}]}]}),
    ] {
        let mut source = json!({"input":"hello"});
        source
            .as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        let result = BpsRequest::prepare(
            &source,
            "model",
            RequestIdentity {
                task_id: "t".into(),
                turn_id: "r".into(),
                prompt_cache_key: None,
            },
            &[],
        );
        let error = result.expect_err("unsupported input must fail before sending");
        assert!(!error.to_string().contains("secret"));
    }
}

#[test]
fn unsupported_history_controls_report_the_specific_capability_without_dropping_it() {
    let result = BpsRequest::prepare(
        &json!({"input":[{"role":"user","content":"PRIVATE_TASK"},{"type":"item_reference","id":"rs_1"}]}),
        "model",
        RequestIdentity {
            task_id: "t".into(),
            turn_id: "r".into(),
            prompt_cache_key: None,
        },
        &[],
    );
    let error = result.unwrap_err();
    assert!(error.message().contains("item_reference"));
    assert!(!error.message().contains("PRIVATE_TASK"));
}

#[test]
fn configuration_update_applies_latest_reasoning_effort_and_strips_control_items() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    let request = BpsRequest::prepare(
        &json!({
            "reasoning": {"effort": "medium"},
            "input": [
                {"role": "user", "content": "turn 1"},
                {"type": "configuration_update", "reasoning": {"effort": "low"}},
                {"type": "configuration_update", "reasoning": {"effort": "xhigh"}},
                {"role": "user", "content": "turn 2"}
            ]
        }),
        "model",
        identity(),
        &[],
    )
    .unwrap();
    assert_eq!(request.body()["reasoning_effort"], "xhigh");
    assert!(
        request.body()["input"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item.get("type").and_then(serde_json::Value::as_str)
                != Some("configuration_update"))
    );

    // configuration_update 中不合法的 reasoning.mode 或空 input 仍应拒绝
    assert!(
        BpsRequest::prepare(
            &json!({"input": [{"type": "configuration_update", "reasoning": {"effort": "high"}}]}),
            "model",
            identity(),
            &[],
        )
        .is_err()
    );
    assert!(
        BpsRequest::prepare(
            &json!({"input": [{"role": "user", "content": "hi"}, {"type": "configuration_update", "reasoning": {"mode": "unsupported"}}]}),
            "model",
            identity(),
            &[],
        )
        .is_err()
    );
}

#[test]
fn compaction_trigger_stays_final_and_preserves_context_management() {
    let management = json!([{"type": "compaction", "compact_threshold": 475_000}]);
    let request = BpsRequest::prepare(
        &json!({
            "instructions": "System guidance",
            "context_management": management,
            "tools": [{"type": "function", "name": "shell", "parameters": {"type": "object"}}],
            "input": [
                {"role": "user", "content": "summarize our session"},
                {"type": "compaction_trigger"}
            ]
        }),
        "model",
        RequestIdentity {
            task_id: "t".into(),
            turn_id: "r".into(),
            prompt_cache_key: None,
        },
        &[],
    )
    .unwrap();
    assert_eq!(
        request.body()["input"].as_array().unwrap().last(),
        Some(&json!({"type": "compaction_trigger"}))
    );
    assert_eq!(request.body()["context_management"], management);
}

#[test]
fn unsupported_history_reports_only_a_bounded_safe_item_type() {
    let max_type = "x".repeat(64);
    let oversized_type = "x".repeat(65);
    for (kind, shown) in [
        ("file_search_call", "file_search_call"),
        ("image_generation_call", "image_generation_call"),
        ("future.item-v2", "future.item-v2"),
        (max_type.as_str(), max_type.as_str()),
        (oversized_type.as_str(), "<invalid>"),
        ("", "<invalid>"),
        ("bad\nPRIVATE_TYPE", "<invalid>"),
        ("'PRIVATE_TYPE'", "<invalid>"),
        ("未知类型", "<invalid>"),
    ] {
        let error = BpsRequest::prepare(
            &json!({"input":[{"type":kind,"content":"PRIVATE_HISTORY","encrypted_content":"PRIVATE_CIPHERTEXT","arguments":"PRIVATE_ARGUMENTS"}]}),
            "model",
            RequestIdentity {
                task_id: "t".into(),
                turn_id: "r".into(),
                prompt_cache_key: None,
            },
            &[],
        )
        .unwrap_err();
        assert_eq!(
            error.message(),
            format!("Unsupported Basispoints history item type '{shown}'."),
            "type {kind:?}"
        );
        assert!(!error.to_string().contains("PRIVATE"));
    }
}

#[test]
fn native_web_search_call_history_passes_through_by_default() {
    let search_item = json!({
        "type": "web_search_call",
        "id": "ws_native",
        "status": "completed",
        "action": {"type": "search", "query": "rust 1.99"}
    });
    let request = BpsRequest::prepare(
        &json!({
            "input": [
                {"role": "user", "content": "search rust"},
                search_item,
                {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "found it"}]},
                {"role": "user", "content": "tell me more"}
            ]
        }),
        "model",
        RequestIdentity {
            task_id: "t".into(),
            turn_id: "r".into(),
            prompt_cache_key: None,
        },
        &[],
    )
    .unwrap();
    assert!(
        request.body()["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item == &search_item)
    );
}

#[test]
fn lenient_request_fields_accept_null_parallel_and_parameters_and_auto_effort() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    let req = BpsRequest::prepare(
        &json!({
            "input": "hello",
            "parallel_tool_calls": null,
            "reasoning": {"effort": " AUTO "},
            "tools": [{"type": "function", "name": "ping", "parameters": null}]
        }),
        "model",
        identity(),
        &[],
    )
    .unwrap();
    assert_eq!(req.body()["reasoning_effort"], "medium");

    let high = BpsRequest::prepare(
        &json!({"input": "hello", "reasoning": {"effort": "HIGH"}}),
        "model",
        identity(),
        &[],
    )
    .unwrap();
    assert_eq!(high.body()["reasoning_effort"], "high");

    // Messages -> Responses: budget_tokens=-1 生成 effort="auto"，经 BPS 归并到 medium；
    // omit_unsupported_hosted_tools=true 时允许带 max_uses 的 web_search_* 交给后续策略剔除
    let messages_req = json!({
        "model": "claude-opus",
        "max_tokens": 1024,
        "thinking": {"type": "enabled", "budget_tokens": -1},
        "tools": [
            {"type": "web_search_20250305", "name": "web_search", "max_uses": 3},
            {"name": "shell", "input_schema": {"type": "object"}}
        ],
        "messages": [{"role": "user", "content": "hi"}]
    });
    let map = messages_req.as_object().unwrap();
    assert!(
        gateway_protocol::bps::messages::messages_to_responses_request_with_policy(map, false)
            .is_err()
    );
    let converted =
        gateway_protocol::bps::messages::messages_to_responses_request_with_policy(map, true)
            .unwrap();
    let prepared = BpsRequest::prepare_with_policy(
        &serde_json::Value::Object(converted),
        "model",
        identity(),
        &[],
        gateway_protocol::bps::BpsRequestPolicy {
            omit_unsupported_hosted_tools: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(prepared.body()["reasoning_effort"], "medium");
}
