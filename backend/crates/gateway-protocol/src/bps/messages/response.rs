//! Responses 结果在 BPS Messages 流中的内容、终态和用量字段

use serde_json::{Value, json};

use super::content;

pub(super) fn responses_stop_reason(response: &Value, has_tool: bool) -> &'static str {
    if response.get("status").and_then(Value::as_str) == Some("incomplete") {
        match response
            .pointer("/incomplete_details/reason")
            .and_then(Value::as_str)
        {
            Some("content_filter") => "refusal",
            _ => "max_tokens",
        }
    } else if response.get("end_turn").and_then(Value::as_bool) == Some(false) {
        "pause_turn"
    } else if has_tool {
        "tool_use"
    } else {
        "end_turn"
    }
}

pub(super) fn responses_error_to_messages(error: &Value) -> Value {
    let source = error
        .get("type")
        .or_else(|| error.get("code"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let kind = match source {
        "invalid_request_error" | "invalid_prompt" => "invalid_request_error",
        "authentication_error" => "authentication_error",
        "permission_error" => "permission_error",
        "not_found_error" => "not_found_error",
        "rate_limit_error" | "rate_limit_exceeded" => "rate_limit_error",
        "overloaded_error" => "overloaded_error",
        _ => "api_error",
    };
    json!({"type":kind,"message":error.get("message").and_then(Value::as_str).unwrap_or("The upstream response failed.")})
}

pub(super) fn responses_item_to_messages(item: &Value) -> Vec<Value> {
    match item.get("type").and_then(Value::as_str).unwrap_or_default() {
        "message" => item
            .get("content")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(content::to_messages_content)
            .collect(),
        "function_call" => vec![
            json!({"type":"tool_use","id":item.get("call_id").or_else(||item.get("id")),"name":item.get("name"),"input":item.get("arguments").and_then(Value::as_str).and_then(|v|serde_json::from_str::<Value>(v).ok()).filter(Value::is_object).unwrap_or_else(||json!({}))}),
        ],
        "custom_tool_call" => vec![
            json!({"type":"tool_use","id":item.get("call_id").or_else(||item.get("id")),"name":item.get("name"),"input":{"input":item.get("input").and_then(Value::as_str).unwrap_or_default()}}),
        ],
        "reasoning" => vec![
            json!({"type":"thinking","thinking":content::reasoning_text(item),"signature":content::openai_carrier(item)}),
        ],
        _ => Vec::new(),
    }
}

pub(super) fn responses_usage(value: &Value) -> Value {
    let input = value
        .get("input_tokens")
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let cached = value
        .pointer("/input_tokens_details/cached_tokens")
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let written = value
        .pointer("/input_tokens_details/cache_write_tokens")
        .and_then(Value::as_u64)
        .unwrap_or_default();
    json!({"input_tokens": input.saturating_sub(cached).saturating_sub(written), "output_tokens": value.get("output_tokens").and_then(Value::as_u64).unwrap_or_default(), "cache_read_input_tokens": cached, "cache_creation_input_tokens": written})
}
