//! BPS 工具信封保留参数与调用身份，并拒绝未声明目标

use gateway_protocol::bps::{BpsRequest, BpsResponse, RequestIdentity};
use serde_json::{Value, json};

fn request() -> BpsRequest {
    BpsRequest::prepare(&json!({"input":"test", "tools":[{"type":"function","name":"shell","parameters":{"type":"object"}}]}),
        "model", RequestIdentity {task_id:"task".into(),turn_id:"turn".into(),prompt_cache_key:None}, &[]).unwrap()
}

#[test]
fn responses_lite_catalog_items_enable_namespaced_tools_without_leaking_into_history() {
    for carrier in ["additional_tools", "tool_search_output"] {
        let source = json!({"input":[
            {"type":carrier,"role":"developer","status":"completed","execution":"server","call_id":null,
             "tools":[{"type":"namespace","name":"functions","tools":[{"type":"function","name":"read_file","parameters":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}}]}]},
            {"role":"user","content":"Read the file"}
        ]});
        let prepared = BpsRequest::prepare(
            &source,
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
            prepared.body()["input"]
                .as_array()
                .unwrap()
                .iter()
                .all(|item| item["type"] != carrier)
        );
        assert_eq!(
            prepared.body()["input"].as_array().unwrap().last().unwrap()["content"],
            "Read the file"
        );
        let mut bridge = BpsResponse::new(prepared);
        let native = json!({"type":"function_call","call_id":"call_read","name":"run_officejs","arguments":json!({"code":json!({"name":"functions.read_file","arguments":{"path":"src/main.rs"}}).to_string()}).to_string()});
        let events = bridge.event(json!({"type":"response.completed","response":{"id":"resp_lite","output":[native]}})).unwrap();
        let call = &events.last().unwrap()["response"]["output"][0];
        assert_eq!(call["name"], "read_file");
        assert_eq!(call["namespace"], "functions");
    }
}

#[test]
fn current_catalog_wins_and_only_the_latest_selected_historical_schema_is_validated() {
    let current = json!({"type":"function","name":"read_file","parameters":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}});
    let obsolete = json!({"type":"function","name":"read_file","parameters":{"$ref":"https://example.invalid/obsolete"}});
    for explicit in [true, false] {
        let mut source = json!({"input":[{"type":"additional_tools","tools":[obsolete.clone()]},{"type":"tool_search_output","tools":[current.clone()]},{"role":"user","content":"Read"}]});
        if explicit {
            source["tools"] = json!([current.clone()]);
            source["input"][1]["tools"] = json!([obsolete.clone()]);
        }
        for (path, accepted) in [(json!("file.rs"), true), (json!(3), false)] {
            let prepared = BpsRequest::prepare(
                &source,
                "model",
                RequestIdentity {
                    task_id: "t".into(),
                    turn_id: "r".into(),
                    prompt_cache_key: None,
                },
                &[],
            )
            .unwrap();
            let mut bridge = BpsResponse::new(prepared);
            let native = json!({"type":"function_call","call_id":"call_read","name":"run_officejs","arguments":json!({"code":json!({"name":"read_file","arguments":{"path":path}}).to_string()}).to_string()});
            assert_eq!(
                bridge
                    .event(json!({"type":"response.completed","response":{"output":[native]}}))
                    .is_ok(),
                accepted
            );
        }
    }
}

#[test]
fn history_catalogs_preserve_choice_none_and_reject_invalid_selected_declarations() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    let mut source = json!({"tool_choice":"none","input":[{"type":"additional_tools","tools":[{"type":"function","name":"shell"}]},{"type":"tool_search_output","tools":[]},{"role":"user","content":"Read"}]});
    let prepared = BpsRequest::prepare(&source, "model", identity(), &[]).unwrap();
    assert!(
        prepared.body()["input"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| !matches!(
                item["type"].as_str(),
                Some("additional_tools" | "tool_search_output")
            ))
    );
    let mut bridge = BpsResponse::new(prepared);
    let native = json!({"type":"function_call","call_id":"call_read","name":"run_officejs","arguments":json!({"code":json!({"name":"shell","arguments":{}}).to_string()}).to_string()});
    assert!(
        bridge
            .event(json!({"type":"response.completed","response":{"output":[native]}}))
            .is_err()
    );
    source.as_object_mut().unwrap().remove("tool_choice");
    for tools in [
        json!(null),
        json!({}),
        json!([{"type":"function","name":"shell","parameters":"invalid-schema"}]),
        json!([{"type":"function","name":"shell"},{"type":"function","name":"shell"}]),
    ] {
        source["input"][0]["tools"] = tools;
        assert!(BpsRequest::prepare(&source, "model", identity(), &[]).is_err());
    }
}

#[test]
fn tool_batch_is_validated_before_any_call_is_delivered() {
    let mut bridge = BpsResponse::new(request());
    let native = |name: &str| {
        json!({"type":"function_call","id":"fc_a","call_id":"call_a","name":"run_officejs",
        "arguments":json!({"code":json!({"name":name,"arguments":{"cmd":"echo hello"}}).to_string()}).to_string()})
    };
    assert!(
        bridge
            .event(
                json!({"type":"response.output_item.added","output_index":0,"item":native("shell")})
            )
            .unwrap()
            .is_empty()
    );
    assert!(bridge.event(json!({"type":"response.function_call_arguments.delta","output_index":0,"delta":"hidden envelope"})).unwrap().is_empty());
    assert!(bridge.event(json!({"type":"response.completed","response":{"id":"resp_a","output":[native("undeclared")]}})).is_err());
    assert!(bridge.replays().is_empty());
}

#[test]
fn tool_roundtrip_preserves_large_numbers_and_native_identity() {
    let mut bridge = BpsResponse::new(request());
    let args: Value = serde_json::from_str(r#"{"number":9007199254740993}"#).unwrap();
    let native = json!({"type":"function_call","id":"fc_native","call_id":"call_native","name":"run_officejs",
        "arguments":json!({"code":json!({"name":"shell","arguments":args}).to_string()}).to_string()});
    let events = bridge
        .event(json!({"type":"response.completed","response":{"id":"resp_a","output":[native]}}))
        .unwrap();
    let call = events.last().unwrap()["response"]["output"][0].clone();
    assert_eq!(call["name"], "shell");
    assert!(
        call["arguments"]
            .as_str()
            .unwrap()
            .contains("9007199254740993")
    );
    let continuation = BpsRequest::prepare(&json!({"input":[call,{"type":"function_call_output","call_id":"call_native","output":"done"}]}),
        "model", RequestIdentity {task_id:"task".into(),turn_id:"next".into(),prompt_cache_key:None},bridge.replays()).unwrap();
    let history = continuation.body()["input"].as_array().unwrap();
    assert_eq!(history[history.len() - 2], native);
    assert_eq!(history.last().unwrap()["call_id"], "call_native");
}

#[test]
fn output_only_history_requires_matching_native_replay() {
    let result = BpsRequest::prepare(
        &json!({"input":[{"type":"function_call_output","call_id":"missing","output":"private"}]}),
        "model",
        RequestIdentity {
            task_id: "t".into(),
            turn_id: "r".into(),
            prompt_cache_key: None,
        },
        &[],
    );
    assert!(result.is_err());
}

#[test]
fn custom_native_events_are_withheld_and_unknown_terminal_tools_rejected() {
    let mut bridge = BpsResponse::new(request());
    assert!(bridge.event(json!({"type":"response.output_item.added","output_index":0,"item":{"type":"custom_tool_call","name":"unexpected"}})).unwrap().is_empty());
    assert!(bridge.event(json!({"type":"response.custom_tool_call_input.delta","output_index":0,"delta":"private"})).unwrap().is_empty());
    assert!(bridge.event(json!({"type":"response.completed","response":{"output":[{"type":"custom_tool_call","name":"unexpected","input":"private"}]}})).is_err());
}

#[test]
fn tool_schema_rejects_invalid_arguments_and_external_resources() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    assert!(BpsRequest::prepare(&json!({"input":"hello","tools":[{"type":"function","name":"shell","parameters":{"$ref":"https://example.invalid/schema"}}]}),"model",identity(),&[]).is_err());
    let request=BpsRequest::prepare(&json!({"input":"hello","tools":[{"type":"function","name":"shell","parameters":{"type":"object","required":["cmd"],"properties":{"cmd":{"type":"string"}}}}]}),"model",identity(),&[]).unwrap();
    let mut bridge = BpsResponse::new(request);
    let native = json!({"type":"function_call","call_id":"call_a","name":"run_officejs","arguments":json!({"code":json!({"name":"shell","arguments":{"cmd":42}}).to_string()}).to_string()});
    assert!(
        bridge
            .event(json!({"type":"response.completed","response":{"output":[native]}}))
            .is_err()
    );
    assert!(bridge.replays().is_empty());
}

#[test]
fn duplicate_calls_and_disabled_parallel_calls_reject_entire_batch() {
    for parallel in [true, false] {
        let request=BpsRequest::prepare(&json!({"input":"hello","parallel_tool_calls":parallel,"tools":[{"type":"function","name":"shell"}]}),"model",RequestIdentity{task_id:"t".into(),turn_id:"r".into(),prompt_cache_key:None},&[]).unwrap();
        let native = |id: &str| json!({"type":"function_call","call_id":id,"name":"run_officejs","arguments":json!({"code":json!({"name":"shell","arguments":{}}).to_string()}).to_string()});
        let mut bridge = BpsResponse::new(request);
        let second = if parallel { "call_a" } else { "call_b" };
        assert!(bridge.event(json!({"type":"response.completed","response":{"output":[native("call_a"),native(second)]}})).is_err());
        assert!(bridge.replays().is_empty());
    }
}

#[test]
fn namespaced_custom_call_preserves_raw_input() {
    let request=BpsRequest::prepare(&json!({"input":"hello","tools":[{"type":"namespace","name":"client","tools":[{"type":"custom","name":"patch"}]}]}),"model",RequestIdentity{task_id:"t".into(),turn_id:"r".into(),prompt_cache_key:None},&[]).unwrap();
    let input = "*** Begin Patch\n*** End Patch\n";
    let native = json!({"type":"function_call","call_id":"call_custom","name":"run_officejs","arguments":json!({"summary":"codex2api.custom/client.patch","code":input}).to_string()});
    let mut bridge = BpsResponse::new(request);
    let events = bridge
        .event(json!({"type":"response.completed","response":{"output":[native]}}))
        .unwrap();
    let call = &events.last().unwrap()["response"]["output"][0];
    assert_eq!(call["type"], "custom_tool_call");
    assert_eq!(call["name"], "patch");
    assert_eq!(call["namespace"], "client");
    assert_eq!(call["input"], input);
}

#[test]
fn unknown_native_output_items_are_rejected_before_delivery() {
    let mut bridge = BpsResponse::new(request());
    assert!(
        bridge
            .event(json!({"type":"response.output_item.added","output_index":0,"item":{"type":"computer_call","id":"cc_private"}}))
            .is_err()
    );
    assert!(
        bridge
            .event(json!({"type":"response.completed","response":{"status":"completed","output":[{"type":"image_generation_call","id":"ig_private"}]}}))
            .is_err()
    );
}

#[test]
fn native_web_search_call_passes_through_and_reset_clears_stream_state() {
    let mut bridge = BpsResponse::new(request());
    let search_added = json!({"type":"response.output_item.added","output_index":0,"item":{"type":"web_search_call","id":"ws_1","status":"in_progress"}});
    let searching =
        json!({"type":"response.web_search_call.searching","output_index":0,"item_id":"ws_1"});
    let search_done = json!({"type":"response.output_item.done","output_index":0,"item":{"type":"web_search_call","id":"ws_1","status":"completed","action":{"type":"search","query":"rust"}}});
    assert_eq!(
        bridge.event(search_added.clone()).unwrap(),
        vec![search_added]
    );
    assert_eq!(bridge.event(searching.clone()).unwrap(), vec![searching]);
    assert_eq!(
        bridge.event(search_done.clone()).unwrap(),
        vec![search_done]
    );

    let native_call = json!({
        "type":"function_call",
        "id":"fc_after_search",
        "call_id":"call_after_search",
        "name":"run_officejs",
        "arguments":json!({"code":json!({"name":"shell","arguments":{"cmd":"pwd"}}).to_string()}).to_string()
    });
    assert!(
        bridge
            .event(json!({"type":"response.output_item.added","output_index":1,"item":native_call}))
            .unwrap()
            .is_empty()
    );
    assert!(
        bridge
            .event(json!({"type":"response.output_item.done","output_index":1,"item":native_call}))
            .unwrap()
            .is_empty()
    );
    let completed = bridge
        .event(json!({
            "type":"response.completed",
            "response":{
                "id":"resp_ws",
                "status":"completed",
                "output":[
                    {"type":"web_search_call","id":"ws_1","status":"completed","action":{"type":"search","query":"rust"}},
                    native_call
                ]
            }
        }))
        .unwrap();
    assert_eq!(completed.len(), 3);
    assert_eq!(completed[0]["type"], "response.output_item.added");
    assert_eq!(completed[0]["output_index"], 1);
    assert_eq!(completed[0]["item"]["name"], "shell");
    assert_eq!(
        completed[2]["response"]["output"][0]["type"],
        "web_search_call"
    );
    assert_eq!(completed[2]["response"]["output"][1]["name"], "shell");
    assert!(bridge.is_terminal());

    bridge.reset();
    assert!(!bridge.is_terminal());
    assert!(bridge.replays().is_empty());
    assert!(
        bridge
            .event(json!({"type":"response.completed","response":{"id":"resp_retry","status":"completed","output":[]}}))
            .is_ok()
    );
}

#[test]
fn truncated_compaction_recovers_only_for_explicit_compaction_trigger() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    let compact_item = json!({"type":"compaction","id":"cmp_1","encrypted_content":"enc"});
    for (input, expect_recover) in [
        (
            json!([{"role":"user","content":"compact now"},{"type":"compaction_trigger"}]),
            true,
        ),
        (json!([{"role":"user","content":"normal turn"}]), false),
    ] {
        let req = BpsRequest::prepare(&json!({"input": input}), "model", identity(), &[]).unwrap();
        let mut bridge = BpsResponse::new(req);
        bridge
            .event(json!({"type":"response.created","response":{"id":"resp_cmp","status":"in_progress","output":[]}}))
            .unwrap();
        bridge
            .event(
                json!({"type":"response.output_item.added","output_index":0,"item":compact_item}),
            )
            .unwrap();
        bridge
            .event(json!({"type":"response.output_item.done","output_index":0,"item":compact_item}))
            .unwrap();
        let recovered = bridge.recover_truncated_completion().unwrap();
        assert_eq!(recovered.is_some(), expect_recover);
    }
}

#[test]
fn instructions_forbid_native_excel_skills_tools_in_both_modes() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    for source in [
        json!({"input": "hello"}),
        json!({"input": "hello", "tools": [{"type": "function", "name": "shell"}]}),
    ] {
        let req = BpsRequest::prepare(&source, "model", identity(), &[]).unwrap();
        let prompt = req.body()["input"][0]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert!(prompt.contains("supersedes"));
        assert!(prompt.contains("list_skills"));
        assert!(prompt.contains("read_skills"));
    }
}

#[test]
fn stray_native_skills_tool_handling_preserves_valid_batches_and_rejects_standalone() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    let stray = |name: &str, id: &str| json!({"type":"function_call","id":format!("fc_{id}"),"call_id":id,"name":name,"arguments":"{}"});
    let valid_shell = json!({
        "type":"function_call",
        "id":"fc_shell",
        "call_id":"call_shell",
        "name":"run_officejs",
        "arguments":json!({"code":json!({"name":"shell","arguments":{"cmd":"ls"}}).to_string()}).to_string()
    });

    // 1. 混合批次（推理 + 未声明 list_skills + 合法 run_officejs）：剔除 list_skills，保留推理与 shell 且索引连续
    let mut bridge = BpsResponse::new(request());
    let events = bridge
        .event(json!({
            "type":"response.completed",
            "response":{
                "id":"resp_mix",
                "status":"completed",
                "output":[
                    {"type":"reasoning","id":"rs_1","summary":[]},
                    stray("list_skills", "call_stray"),
                    valid_shell
                ]
            }
        }))
        .unwrap();
    assert_eq!(events[0]["type"], "response.output_item.added");
    assert_eq!(events[0]["output_index"], 1);
    assert_eq!(events[0]["item"]["name"], "shell");
    let completed = events.last().unwrap();
    assert_eq!(completed["response"]["output"].as_array().unwrap().len(), 2);
    assert_eq!(completed["response"]["output"][1]["name"], "shell");

    // 2. 已有正式最终回复 + 尾部多余 read_skills：剔除 read_skills，保留正式回答
    let mut bridge = BpsResponse::new(request());
    let events = bridge
        .event(json!({
            "type":"response.completed",
            "response":{
                "id":"resp_text",
                "status":"completed",
                "output":[
                    {"type":"message","id":"msg_1","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"final answer"}]},
                    stray("read_skills", "call_read")
                ]
            }
        }))
        .unwrap();
    let out = events.last().unwrap()["response"]["output"]
        .as_array()
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0]["type"], "message");

    // 3. 仅有未声明 list_skills（或仅 commentary + list_skills）：仍拒绝，不返回空完成态
    for output in [
        json!([stray("list_skills", "call_only")]),
        json!([
            {"type":"message","id":"msg_c","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"checking"}]},
            stray("read_skills", "call_only_read")
        ]),
        // 未声明工具位于已流出消息之前：不可移动已流出项索引，必须拒绝
        json!([
            stray("list_skills", "call_before_msg"),
            {"type":"message","id":"msg_after","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"done"}]}
        ]),
    ] {
        let mut bridge = BpsResponse::new(request());
        assert!(
            bridge
                .event(json!({"type":"response.completed","response":{"id":"resp_err","status":"completed","output":output}}))
                .is_err()
        );
    }

    // 4. 客户端确实声明了同名函数工具时，直接调用并通过 Schema 校验应放行转换
    let declared = BpsRequest::prepare(
        &json!({
            "input":"hello",
            "tools":[{"type":"function","name":"read_skills","parameters":{"type":"object","required":["name"],"properties":{"name":{"type":"string"}}}}]
        }),
        "model",
        identity(),
        &[],
    )
    .unwrap();
    let mut bridge = BpsResponse::new(declared);
    let events = bridge
        .event(json!({
            "type":"response.completed",
            "response":{
                "id":"resp_declared",
                "status":"completed",
                "output":[{"type":"function_call","id":"fc_rs","call_id":"call_rs","name":"read_skills","arguments":r#"{"name":"rust"}"#}]
            }
        }))
        .unwrap();
    let call = &events.last().unwrap()["response"]["output"][0];
    assert_eq!(call["name"], "read_skills");
    assert_eq!(
        serde_json::from_str::<Value>(call["arguments"].as_str().unwrap()).unwrap(),
        json!({"name": "rust"})
    );
}

#[test]
fn changed_history_arguments_do_not_reuse_cached_native_call() {
    let mut bridge = BpsResponse::new(request());
    let native = json!({"type":"function_call","id":"fc_old","call_id":"call_history","name":"run_officejs","arguments":json!({"code":json!({"name":"shell","arguments":{"cmd":"old"}}).to_string(),"summary":"native exact metadata"}).to_string()});
    let events = bridge
        .event(json!({"type":"response.completed","response":{"output":[native]}}))
        .unwrap();
    let mut call = events.last().unwrap()["response"]["output"][0].clone();
    call["arguments"] = json!({"cmd":"changed"}).to_string().into();
    let request = BpsRequest::prepare(
        &json!({"input":[call]}),
        "model",
        RequestIdentity {
            task_id: "t".into(),
            turn_id: "r".into(),
            prompt_cache_key: None,
        },
        bridge.replays(),
    )
    .unwrap();
    let replay = request.body()["input"].as_array().unwrap().last().unwrap();
    assert!(replay["arguments"].as_str().unwrap().contains("changed"));
    assert!(
        !replay["arguments"]
            .as_str()
            .unwrap()
            .contains("native exact metadata")
    );
}

#[test]
fn distinct_call_ids_cannot_share_a_native_output_item_id() {
    let mut bridge = BpsResponse::new(request());
    let native = |id: &str| json!({"type":"function_call","id":"fc_same","call_id":id,"name":"run_officejs","arguments":json!({"code":json!({"name":"shell","arguments":{}}).to_string()}).to_string()});
    assert!(bridge.event(json!({"type":"response.completed","response":{"output":[native("call_a"),native("call_b")]}})).is_err());
    assert!(bridge.replays().is_empty());
}

#[test]
fn historical_result_type_must_match_its_call() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    assert!(BpsRequest::prepare(&json!({"input":[{"type":"custom_tool_call","call_id":"custom_a","name":"patch","input":"raw"},{"type":"function_call_output","call_id":"custom_a","output":"done"}]}),"model",identity(),&[]).is_err());
    assert!(BpsRequest::prepare(&json!({"input":[{"type":"function_call","call_id":"call_a","name":"shell","arguments":"{}"},{"type":"function_call_output","call_id":"call_a","output":"done"},{"type":"function_call_output","call_id":"call_a","output":"again"}]}),"model",identity(),&[]).is_err());
}

#[test]
fn function_arguments_preserve_code_branch_absence_and_empty_text() {
    for arguments in [
        json!({"action":"status"}),
        json!({"action":"run","code":""}),
    ] {
        let request=BpsRequest::prepare(&json!({"input":"hello","tools":[{"type":"function","name":"execute","parameters":{"oneOf":[{"type":"object","properties":{"action":{"const":"status"}},"required":["action"],"additionalProperties":false},{"type":"object","properties":{"action":{"const":"run"},"code":{"type":"string"}},"required":["action","code"],"additionalProperties":false}]}}]}),"model",RequestIdentity{task_id:"t".into(),turn_id:"r".into(),prompt_cache_key:None},&[]).unwrap();
        let native = json!({"type":"function_call","call_id":"call_branch","name":"run_officejs","arguments":json!({"code":json!({"name":"execute","arguments":arguments}).to_string()}).to_string()});
        let mut bridge = BpsResponse::new(request);
        let events = bridge
            .event(json!({"type":"response.completed","response":{"output":[native]}}))
            .unwrap();
        let actual: Value = serde_json::from_str(
            events.last().unwrap()["response"]["output"][0]["arguments"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(actual, arguments);
    }
}

#[test]
fn custom_history_lowers_item_ids_without_changing_call_pairing() {
    let request=BpsRequest::prepare(&json!({"input":[{"type":"custom_tool_call","id":"ctc_original","call_id":"client_pair","name":"patch","input":"raw patch"},{"type":"custom_tool_call_output","id":"ctco_original","call_id":"client_pair","output":"done"}]}),"model",RequestIdentity{task_id:"t".into(),turn_id:"r".into(),prompt_cache_key:None},&[]).unwrap();
    let history = request.body()["input"].as_array().unwrap();
    let (call, result) = (&history[history.len() - 2], history.last().unwrap());
    assert_eq!(call["call_id"], "client_pair");
    assert_eq!(result["call_id"], "client_pair");
    assert_eq!(result["type"], "function_call_output");
    for item in [call, result] {
        assert!(item["id"].as_str().unwrap().starts_with("fc_"));
        assert!(item["id"].as_str().unwrap().len() <= 64);
    }
    assert_ne!(call["id"], result["id"]);
}

#[test]
fn tool_instructions_bind_transport_to_declared_kind_including_namespaces() {
    let request=BpsRequest::prepare(&json!({"input":"hello","tools":[{"type":"namespace","name":"verification","tools":[{"type":"custom","name":"echo_raw"},{"type":"function","name":"echo_json","parameters":{"type":"object"}}]}]}),"model",RequestIdentity{task_id:"t".into(),turn_id:"r".into(),prompt_cache_key:None},&[]).unwrap();
    let instructions = request.body()["input"][0]["content"][0]["text"]
        .as_str()
        .unwrap();
    let catalog: Value =
        serde_json::from_str(instructions.split_once("Client tool catalog: ").unwrap().1).unwrap();
    let tools = catalog.as_array().unwrap();
    let custom = tools
        .iter()
        .find(|tool| tool["name"] == "verification.echo_raw")
        .unwrap();
    assert_eq!(custom["transport"]["kind"], "CUSTOM_RAW");
    assert_eq!(
        custom["transport"]["summary"],
        "codex2api.custom/verification.echo_raw"
    );
    let template = &custom["transport"]["outer_arguments_template"];
    assert_eq!(
        template["summary"],
        "codex2api.custom/verification.echo_raw"
    );
    assert_eq!(template["code"], "<EXACT_RAW_CUSTOM_INPUT>");
    assert!(template.get("arguments").is_none());
    assert_eq!(template["destructive"], false);
    assert_eq!(template["references"], json!([]));
    assert!(
        custom["transport"]["template_notice"]
            .as_str()
            .unwrap()
            .contains("never send the placeholder")
    );
    let function = tools
        .iter()
        .find(|tool| tool["name"] == "verification.echo_json")
        .unwrap();
    assert_eq!(function["transport"]["kind"], "FUNCTION_JSON");
    assert!(instructions.contains("Never wrap custom input in a function name/arguments envelope"));
    assert!(
        instructions.contains("a namespace changes only the qualified name, never the transport")
    );
}

#[test]
fn custom_json_looking_input_is_not_guessed_or_unwrapped() {
    let request=BpsRequest::prepare(&json!({"input":"hello","tools":[{"type":"namespace","name":"verification","tools":[{"type":"custom","name":"echo_raw"}]}]}),"model",RequestIdentity{task_id:"t".into(),turn_id:"r".into(),prompt_cache_key:None},&[]).unwrap();
    let raw = r#"{"name":"verification.echo_raw","arguments":{"input":"literal JSON"}}"#;
    let native = json!({"type":"function_call","call_id":"call_custom_json","name":"run_officejs","arguments":json!({"summary":"codex2api.custom/verification.echo_raw","code":raw}).to_string()});
    let mut bridge = BpsResponse::new(request);
    let events = bridge
        .event(json!({"type":"response.completed","response":{"output":[native]}}))
        .unwrap();
    assert_eq!(
        events.last().unwrap()["response"]["output"][0]["input"],
        raw
    );
}

#[test]
fn native_update_plan_and_lenient_officejs_envelopes_roundtrip_cleanly() {
    let source = json!({
        "input": "plan and run",
        "tools": [
            {"type": "function", "name": "update_plan", "parameters": {"type": "object"}},
            {"type": "function", "name": "exec_command", "parameters": {"type": "object", "required": ["cmd"], "properties": {"cmd": {"type": "string"}}}},
            {"type": "custom", "name": "apply_patch"}
        ]
    });
    let prepared = BpsRequest::prepare(
        &source,
        "model",
        RequestIdentity {
            task_id: "task".into(),
            turn_id: "turn".into(),
            prompt_cache_key: None,
        },
        &[],
    )
    .unwrap();
    let mut bridge = BpsResponse::new(prepared);
    // 1. 原生 update_plan、2. 带非法正则反斜杠 + 外层代码块 + functions. 前缀的嵌套信封、3. JSON 形式的 custom 工具信封
    let native_plan = json!({
        "type": "function_call",
        "id": "fc_plan",
        "call_id": "call_plan",
        "name": "update_plan",
        "arguments": json!({"summary": "Inspect repo", "plan": [{"id": "s1", "description": "Read files", "status": "active"}]}).to_string()
    });
    let nested_shell = json!({
        "type": "function_call",
        "id": "fc_shell",
        "call_id": "call_shell",
        "name": "functions.run_officejs",
        "arguments": json!({
            "code": json!({
                "name": "run_officejs",
                "arguments": {
                    "code": "```json\n{\"name\":\"functions.exec_command\",\"arguments\":{\"cmd\":\"rg \\(foo\\)\"}}\n```"
                }
            }).to_string()
        }).to_string()
    });
    let json_custom = json!({
        "type": "function_call",
        "id": "fc_patch",
        "call_id": "call_patch",
        "name": "run_officejs",
        "arguments": json!({
            "code": json!({"name": "apply_patch", "input": "*** Begin Patch\n*** End Patch"}).to_string()
        }).to_string()
    });
    let events = bridge
        .event(json!({
            "type": "response.completed",
            "response": {"id": "resp_ok", "output": [native_plan, nested_shell, json_custom]}
        }))
        .unwrap();
    let out = events.last().unwrap()["response"]["output"]
        .as_array()
        .unwrap();
    assert_eq!(out[0]["name"], "update_plan");
    let plan_args: Value = serde_json::from_str(out[0]["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(plan_args["explanation"], "Inspect repo");
    assert_eq!(
        plan_args["plan"],
        json!([{"step": "Read files", "status": "in_progress"}])
    );
    assert_eq!(out[0]["encrypted_function_args"], json!([]));

    assert_eq!(out[1]["name"], "exec_command");
    let shell_args: Value = serde_json::from_str(out[1]["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(shell_args["cmd"], r"rg \(foo\)");

    assert_eq!(out[2]["type"], "custom_tool_call");
    assert_eq!(out[2]["name"], "apply_patch");
    assert_eq!(out[2]["input"], "*** Begin Patch\n*** End Patch");

    // 下一轮回放：update_plan 结果转为 {"status":"ok"}，空输出转为显式成功说明，明文标记被剥离
    let next = BpsRequest::prepare(
        &json!({
            "input": [
                out[0].clone(),
                {"type": "function_call_output", "call_id": "call_plan", "output": "Plan updated"},
                out[1].clone(),
                {"type": "function_call_output", "call_id": "call_shell", "output": ""},
                out[2].clone(),
                {"type": "custom_tool_call_output", "call_id": "call_patch", "output": "Applied"}
            ]
        }),
        "model",
        RequestIdentity {
            task_id: "task".into(),
            turn_id: "turn".into(),
            prompt_cache_key: None,
        },
        bridge.replays(),
    )
    .unwrap();
    let history = next.body()["input"].as_array().unwrap();
    let plan_output = history
        .iter()
        .find(|item| item["call_id"] == "call_plan" && item["type"] == "function_call_output")
        .unwrap();
    assert_eq!(plan_output["output"], "{\"status\":\"ok\"}");
    let shell_output = history
        .iter()
        .find(|item| item["call_id"] == "call_shell" && item["type"] == "function_call_output")
        .unwrap();
    assert_eq!(
        shell_output["output"],
        "(tool call succeeded with no output)"
    );
    assert!(!next.body().to_string().contains("encrypted_function_args"));
}

#[test]
fn officejs_envelope_aliases_unique_namespace_fallback_and_stray_undeclared_handling() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    let source = json!({
        "input": "run tools",
        "tools": [
            {"type": "function", "name": "exec_command", "parameters": {"type": "object", "required": ["cmd"], "properties": {"cmd": {"type": "string"}}}},
            {"type": "function", "name": "get_status", "parameters": {"type": "object"}},
            {"type": "namespace", "name": "mcp", "tools": [
                {"type": "function", "name": "lookup_doc", "parameters": {"type": "object", "required": ["q"], "properties": {"q": {"type": "string"}}}}
            ]}
        ]
    });
    let prepared = BpsRequest::prepare(&source, "model", identity(), &[]).unwrap();
    let mut bridge = BpsResponse::new(prepared);
    // 1. tool_name + parameters 别名、2. OpenAI nested function 信封、3. summary 携带函数名 + code 直接为参数 JSON、
    // 4. 唯一命名空间工具省略前缀、5. 无参数函数省略 arguments、6. 混杂未声明 request_permissions 与非法目标项
    let calls = vec![
        json!({"type":"function_call","id":"fc_1","call_id":"call_1","name":"run_officejs","arguments":json!({"code":json!({"tool_name":"exec_command","parameters":{"cmd":"pwd"}}).to_string()}).to_string()}),
        json!({"type":"function_call","id":"fc_2","call_id":"call_2","name":"run_officejs","arguments":json!({"code":json!({"type":"function","function":{"name":"exec_command","arguments":{"cmd":"ls"}}}).to_string()}).to_string()}),
        json!({"type":"function_call","id":"fc_3","call_id":"call_3","name":"run_officejs","arguments":json!({"summary":"codex2api.function/exec_command","code":json!({"cmd":"whoami"}).to_string()}).to_string()}),
        json!({"type":"function_call","id":"fc_4","call_id":"call_4","name":"run_officejs","arguments":json!({"code":json!({"name":"lookup_doc","arguments":{"q":"bps"}}).to_string()}).to_string()}),
        json!({"type":"function_call","id":"fc_5","call_id":"call_5","name":"run_officejs","arguments":json!({"code":json!({"name":"get_status"}).to_string()}).to_string()}),
        json!({"type":"function_call","id":"fc_6","call_id":"call_6","name":"run_officejs","arguments":json!({"code":json!({"name":"request_permissions","arguments":{}}).to_string()}).to_string()}),
        json!({"type":"function_call","id":"fc_7","call_id":"call_7","name":"run_officejs","arguments":json!({"code":json!({"irrelevant":1}).to_string()}).to_string()}),
    ];
    let events = bridge
        .event(json!({"type":"response.completed","response":{"id":"resp_aliases","status":"completed","output":calls}}))
        .unwrap();
    let out = events.last().unwrap()["response"]["output"]
        .as_array()
        .unwrap();
    assert_eq!(out.len(), 5);
    assert_eq!(out[0]["name"], "exec_command");
    assert_eq!(out[1]["name"], "exec_command");
    assert_eq!(out[2]["name"], "exec_command");
    assert_eq!(out[3]["name"], "lookup_doc");
    assert_eq!(out[3]["namespace"], "mcp");
    assert_eq!(out[4]["name"], "get_status");
    assert_eq!(out[4]["arguments"], "{}");

    // 单独出现未声明 request_permissions 或缺少目标时仍必须严格拒绝并保留原错误信息
    let standalone_undeclared = BpsRequest::prepare(&source, "model", identity(), &[]).unwrap();
    let mut bridge = BpsResponse::new(standalone_undeclared);
    let err = bridge
        .event(json!({"type":"response.completed","response":{"id":"resp_u","status":"completed","output":[{"type":"function_call","id":"fc_u","call_id":"call_u","name":"run_officejs","arguments":json!({"code":json!({"name":"request_permissions","arguments":{}}).to_string()}).to_string()}]}}))
        .unwrap_err();
    assert_eq!(
        err.message(),
        "Basispoints returned an undeclared client tool 'request_permissions'."
    );

    let standalone_invalid = BpsRequest::prepare(&source, "model", identity(), &[]).unwrap();
    let mut bridge = BpsResponse::new(standalone_invalid);
    let err = bridge
        .event(json!({"type":"response.completed","response":{"id":"resp_i","status":"completed","output":[{"type":"function_call","id":"fc_i","call_id":"call_i","name":"run_officejs","arguments":json!({"code":json!({"irrelevant":1}).to_string()}).to_string()}]}}))
        .unwrap_err();
    assert_eq!(err.message(), "Invalid Basispoints tool target.");
}

#[test]
fn recovers_multiline_double_encoded_trailing_comma_and_unprefixed_custom_envelopes() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    let source = json!({
        "input": "apply and run",
        "tools": [
            {"type": "function", "name": "exec_command", "parameters": {"type": "object", "required": ["cmd"], "properties": {"cmd": {"type": "string"}}}},
            {"type": "custom", "name": "apply_patch"}
        ]
    });
    let prepared = BpsRequest::prepare(&source, "model", identity(), &[]).unwrap();
    let mut bridge = BpsResponse::new(prepared);
    let raw_patch = "*** Begin Patch\n*** Update File: a.rs\n@@\n-old\n+new\n*** End Patch\n";
    let calls = vec![
        // 1. JSON 字符串内含未转义原始换行/制表符与尾逗号
        json!({
            "type": "function_call",
            "id": "fc_ml",
            "call_id": "call_ml",
            "name": "run_officejs",
            "arguments": json!({
                "code": "{\"name\":\"exec_command\",\"arguments\":{\"cmd\":\"echo a\n\techo b\",},}"
            }).to_string()
        }),
        // 2. 二次序列化 JSON 字符串
        json!({
            "type": "function_call",
            "id": "fc_dbl",
            "call_id": "call_dbl",
            "name": "run_officejs",
            "arguments": json!({
                "code": serde_json::to_string(&json!({"name":"exec_command","arguments":{"cmd":"pwd"}}).to_string()).unwrap()
            }).to_string()
        }),
        // 3. 省略 codex2api.custom/ 前缀的 apply_patch 原始补丁
        json!({
            "type": "function_call",
            "id": "fc_patch",
            "call_id": "call_patch",
            "name": "run_officejs",
            "arguments": json!({
                "summary": "Apply patch to a.rs",
                "code": raw_patch
            }).to_string()
        }),
        // 4. 嵌套一层 run_officejs 包裹 codex2api.custom/apply_patch
        json!({
            "type": "function_call",
            "id": "fc_nested_custom",
            "call_id": "call_nested_custom",
            "name": "run_officejs",
            "arguments": json!({
                "code": json!({
                    "name": "run_officejs",
                    "arguments": {
                        "summary": "codex2api.custom/apply_patch",
                        "code": raw_patch
                    }
                }).to_string()
            }).to_string()
        }),
    ];
    let events = bridge
        .event(json!({"type":"response.completed","response":{"id":"resp_env","status":"completed","output":calls}}))
        .unwrap();
    let out = events.last().unwrap()["response"]["output"]
        .as_array()
        .unwrap();
    assert_eq!(out.len(), 4);
    let ml_args: Value = serde_json::from_str(out[0]["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(ml_args["cmd"], "echo a\n\techo b");
    let dbl_args: Value = serde_json::from_str(out[1]["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(dbl_args["cmd"], "pwd");
    assert_eq!(out[2]["type"], "custom_tool_call");
    assert_eq!(out[2]["name"], "apply_patch");
    assert_eq!(out[2]["input"], raw_patch);
    assert_eq!(out[3]["type"], "custom_tool_call");
    assert_eq!(out[3]["name"], "apply_patch");
    assert_eq!(out[3]["input"], raw_patch);
}

#[test]
fn history_resolves_call_id_aliases_and_pairs_idless_calls_deterministically() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    let prepared = BpsRequest::prepare(
        &json!({
            "input": [
                {"type": "function_call", "id": "call_from_id", "name": "shell", "arguments": ""},
                {"type": "function_call_output", "tool_call_id": "call_from_id", "output": "ok1"},
                {"type": "function_call", "name": "shell", "arguments": null},
                {"type": "function_call_output", "output": "ok2"}
            ]
        }),
        "model",
        identity(),
        &[],
    )
    .unwrap();
    let history = prepared.body()["input"].as_array().unwrap();
    let outputs: Vec<&Value> = history
        .iter()
        .filter(|item| item["type"] == "function_call_output")
        .collect();
    assert_eq!(outputs.len(), 2);
    assert_eq!(outputs[0]["call_id"], "call_from_id");
    assert!(outputs[0].get("tool_call_id").is_none());
    assert_eq!(outputs[1]["call_id"], "call_bps_hist_1");

    // 孤立无 ID 的输出仍必须拒绝，不能伪造调用记录
    assert!(
        BpsRequest::prepare(
            &json!({"input": [{"type": "function_call_output", "output": "orphan"}]}),
            "model",
            identity(),
            &[],
        )
        .is_err()
    );
}

#[test]
fn normalizes_optional_nulls_case_keys_and_scalar_strings_while_reporting_safe_schema_path() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    let source = json!({
        "input": "read file",
        "tools": [
            {
                "type": "function",
                "name": "read",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "filePath": {"type": "string"},
                        "offset": {"type": "integer"},
                        "limit": {"type": "integer"},
                        "follow": {"type": "boolean"}
                    },
                    "required": ["filePath"],
                    "additionalProperties": false
                }
            }
        ]
    });
    let prepared = BpsRequest::prepare(&source, "model", identity(), &[]).unwrap();
    let mut bridge = BpsResponse::new(prepared);
    let calls = vec![
        // 1. GPT 按 strict 习惯填了可选 null 字段
        json!({
            "type": "function_call",
            "id": "fc_nulls",
            "call_id": "call_nulls",
            "name": "run_officejs",
            "arguments": json!({
                "code": json!({"name": "read", "arguments": {"filePath": "src/main.rs", "offset": null, "limit": null}}).to_string()
            }).to_string()
        }),
        // 2. snake_case 键名 + 字符串形式的整数/布尔
        json!({
            "type": "function_call",
            "id": "fc_case",
            "call_id": "call_case",
            "name": "run_officejs",
            "arguments": json!({
                "code": json!({"name": "read", "arguments": {"file_path": "src/lib.rs", "offset": "10", "limit": "50", "follow": "true"}}).to_string()
            }).to_string()
        }),
    ];
    let events = bridge
        .event(json!({"type":"response.completed","response":{"id":"resp_read","status":"completed","output":calls}}))
        .unwrap();
    let out = events.last().unwrap()["response"]["output"]
        .as_array()
        .unwrap();
    assert_eq!(out.len(), 2);
    let first: Value = serde_json::from_str(out[0]["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(first, json!({"filePath": "src/main.rs"}));
    let second: Value = serde_json::from_str(out[1]["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(
        second,
        json!({"filePath": "src/lib.rs", "offset": 10, "limit": 50, "follow": true})
    );

    // 3. 真正缺失必需字段或类型不合法时仍严格拒绝，且错误仅附带安全 Schema 路径、绝不泄露参数值
    let rejected = BpsRequest::prepare(&source, "model", identity(), &[]).unwrap();
    let mut bridge = BpsResponse::new(rejected);
    let err = bridge
        .event(json!({
            "type": "response.completed",
            "response": {
                "id": "resp_bad",
                "status": "completed",
                "output": [{
                    "type": "function_call",
                    "id": "fc_bad",
                    "call_id": "call_bad",
                    "name": "run_officejs",
                    "arguments": json!({"code": json!({"name": "read", "arguments": {"filePath": "SECRET_PATH", "offset": "not_a_number"}}).to_string()}).to_string()
                }]
            }
        }))
        .unwrap_err();
    assert!(err.message().contains("do not match the declared schema"));
    assert!(err.message().contains("/properties/offset/type"));
    assert!(!err.message().contains("SECRET_PATH"));
    assert!(!err.message().contains("not_a_number"));
}

#[test]
fn orphaned_tool_output_in_conversation_lowers_to_context_and_item_id_alias_pairs_cleanly() {
    let identity = || RequestIdentity {
        task_id: "t".into(),
        turn_id: "r".into(),
        prompt_cache_key: None,
    };
    // 1. 截断/压缩历史残留的孤立工具输出在多轮上下文中应降级为只读历史消息，不阻断后续对话
    let orphaned = BpsRequest::prepare(
        &json!({
            "input": [
                {"type": "function_call_output", "call_id": "call_truncated", "output": "old file content"},
                {"role": "assistant", "content": [{"type": "output_text", "text": "summarized"}]},
                {"role": "user", "content": "continue"}
            ]
        }),
        "model",
        identity(),
        &[],
    )
    .unwrap();
    let input = orphaned.body()["input"].as_array().unwrap();
    assert!(
        input
            .iter()
            .all(|item| item.get("type").and_then(Value::as_str) != Some("function_call_output"))
    );
    assert!(orphaned.body().to_string().contains("old file content"));

    // 2. function_call_output 引用了 function_call.id 而非 call_id 时可映射配对
    let mapped = BpsRequest::prepare(
        &json!({
            "input": [
                {"type": "function_call", "id": "fc_alias_1", "call_id": "call_real_1", "name": "shell", "arguments": "{}"},
                {"type": "function_call_output", "call_id": "fc_alias_1", "output": "ok"}
            ]
        }),
        "model",
        identity(),
        &[],
    )
    .unwrap();
    let output_item = mapped.body()["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "function_call_output")
        .unwrap();
    assert_eq!(output_item["call_id"], "call_real_1");
}
