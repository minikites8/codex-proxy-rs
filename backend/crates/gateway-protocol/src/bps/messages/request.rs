//! BPS 生成使用的 Messages 请求到 Responses 转换

use serde_json::{Map, Value, json};

use crate::anthropic::{MessageError, messages_request_effort, validate_request};

use super::content;

/// Messages 请求转换为 Responses，外来 thinking 仅通过明确来源载荷恢复
pub fn messages_to_responses_request(
    request: &Map<String, Value>,
) -> Result<Map<String, Value>, MessageError> {
    messages_to_responses_request_with_policy(request, false)
}

/// 按 BPS 托管工具策略转换 Messages 请求；开启省略托管工具时不再因 web_search 的 max_uses 提前拒绝
pub fn messages_to_responses_request_with_policy(
    request: &Map<String, Value>,
    omit_unsupported_hosted_tools: bool,
) -> Result<Map<String, Value>, MessageError> {
    validate_request(request)?;
    if !omit_unsupported_hosted_tools
        && request
            .get("tools")
            .and_then(Value::as_array)
            .is_some_and(|tools| {
                tools.iter().any(|tool| {
                    tool["type"]
                        .as_str()
                        .is_some_and(|kind| kind.starts_with("web_search_"))
                        && !tool["max_uses"].is_null()
                })
            })
    {
        return Err(MessageError::InvalidRequest(
            "The Responses upstream cannot enforce the web search usage limit.",
        ));
    }
    messages_to_responses_body(request)
}

fn messages_to_responses_body(
    request: &Map<String, Value>,
) -> Result<Map<String, Value>, MessageError> {
    let mut result = Map::new();
    copy_fields(
        request,
        &mut result,
        &["model", "stream", "temperature", "top_p"],
    );
    // speed 与服务档位不是同一概念，按 CPA 映射显式 fast，其余使用目标协议的档位
    if request.get("speed").and_then(Value::as_str) == Some("fast") {
        result.insert("service_tier".into(), json!("priority"));
    } else if let Some(tier) = request.get("service_tier").and_then(Value::as_str) {
        match tier {
            "auto" => {
                result.insert("service_tier".into(), json!("auto"));
            }
            "standard_only" => {
                result.insert("service_tier".into(), json!("default"));
            }
            _ => {}
        }
    }
    if let Some(max_tokens) = request.get("max_tokens") {
        result.insert("max_output_tokens".into(), max_tokens.clone());
    }
    let mut input = Vec::new();
    let system = content::blocks(request.get("system"))
        .iter()
        .filter_map(|block| content::to_responses_content(block, false))
        .collect::<Vec<_>>();
    if !system.is_empty() {
        input.push(json!({"type":"message","role":"developer","content":system}));
    }
    for message in request
        .get("messages")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let role = message
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or("user");
        let mut parts = Vec::new();
        for block in content::blocks(message.get("content")) {
            match block
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default()
            {
                "tool_use" => {
                    flush_responses(&mut input, role, &mut parts);
                    let call_id = ["id", "call_id", "tool_use_id", "tool_call_id"]
                        .into_iter()
                        .find_map(|field| {
                            block
                                .get(field)
                                .and_then(Value::as_str)
                                .filter(|id| !id.trim().is_empty())
                        });
                    input.push(json!({"type":"function_call","call_id":call_id,"name":block.get("name"),"arguments":block.get("input").cloned().unwrap_or_else(||json!({})).to_string()}));
                }
                "tool_result" => {
                    flush_responses(&mut input, role, &mut parts);
                    let output = tool_output_to_responses(block.get("content"));
                    let call_id = ["tool_use_id", "call_id", "tool_call_id", "id"]
                        .into_iter()
                        .find_map(|field| {
                            block
                                .get(field)
                                .and_then(Value::as_str)
                                .filter(|id| !id.trim().is_empty())
                        });
                    input.push(
                        json!({"type":"function_call_output","call_id":call_id,"output":output}),
                    );
                }
                "thinking" | "redacted_thinking" => {
                    flush_responses(&mut input, role, &mut parts);
                    if let Some(item) = content::restore_openai(&block) {
                        input.push(item);
                    }
                }
                _ => {
                    if let Some(part) = content::to_responses_content(&block, role == "assistant") {
                        parts.push(part);
                    }
                }
            }
        }
        flush_responses(&mut input, role, &mut parts);
    }
    result.insert("input".into(), Value::Array(input));
    if let Some(tools) = request.get("tools").and_then(Value::as_array) {
        result.insert("tools".into(), Value::Array(messages_tools(tools)));
    }
    if let Some(choice) = request.get("tool_choice") {
        let choice = match choice.get("type").and_then(Value::as_str).unwrap_or("auto") {
            "any" => json!("required"),
            "none" => json!("none"),
            "tool" => json!({"type":"function","name":choice.get("name")}),
            _ => json!("auto"),
        };
        result.insert("tool_choice".into(), choice);
    }
    if let Some(disabled) = request
        .get("tool_choice")
        .and_then(|v| v.get("disable_parallel_tool_use"))
        .and_then(Value::as_bool)
    {
        result.insert("parallel_tool_calls".into(), json!(!disabled));
    }
    result.insert("reasoning".into(), reasoning_to_responses(request));
    result.insert("include".into(), json!(["reasoning.encrypted_content"]));
    if let Some(format) = request.get("output_config").and_then(|v| v.get("format")) {
        let mut format = format.clone();
        if format.get("type").and_then(Value::as_str) == Some("json_schema") {
            format["name"] = json!("response");
        }
        result.insert("text".into(), json!({"format":format}));
    }
    Ok(result)
}

fn copy_fields(source: &Map<String, Value>, target: &mut Map<String, Value>, fields: &[&str]) {
    for field in fields {
        if let Some(value) = source.get(*field) {
            target.insert((*field).into(), value.clone());
        }
    }
}

fn flush_responses(input: &mut Vec<Value>, role: &str, parts: &mut Vec<Value>) {
    if !parts.is_empty() {
        input.push(json!({"type":"message","role":role,"content":std::mem::take(parts)}));
    }
}

fn tool_output_to_responses(value: Option<&Value>) -> Value {
    match value {
        Some(Value::String(text)) => json!(text),
        Some(Value::Array(blocks)) => Value::Array(
            blocks
                .iter()
                .filter_map(|block| content::to_responses_content(block, false))
                .collect(),
        ),
        Some(value) => json!(value.to_string()),
        None => json!(""),
    }
}

fn reasoning_to_responses(request: &Map<String, Value>) -> Value {
    let configured = messages_request_effort(request).map(str::to_ascii_lowercase);
    let thinking = request.get("thinking");
    let effort = match thinking
        .and_then(|value| value.get("type"))
        .and_then(Value::as_str)
    {
        Some("disabled") => "none".to_owned(),
        Some("enabled") => {
            let budget = thinking
                .and_then(|value| value.get("budget_tokens"))
                .and_then(Value::as_i64);
            match budget {
                Some(-1) => "auto",
                Some(0) => "none",
                Some(1..=512) => "minimal",
                Some(513..=1024) => "low",
                Some(1025..=8192) => "medium",
                Some(8193..=24576) => "high",
                Some(24577..) => "xhigh",
                _ => "medium",
            }
            .to_owned()
        }
        Some("adaptive" | "auto") => configured.unwrap_or_else(|| "xhigh".to_owned()),
        _ => configured.unwrap_or_else(|| "medium".to_owned()),
    };
    json!({"effort":effort})
}

fn messages_tools(tools: &[Value]) -> Vec<Value> {
    tools.iter().map(|tool| {
        let kind = tool.get("type").and_then(Value::as_str).unwrap_or_default();
        if kind.starts_with("web_search_") {
            let mut search = json!({"type":"web_search"});
            for field in ["allowed_domains", "blocked_domains"] {
                if let Some(v) = tool.get(field) { search["filters"][field] = v.clone(); }
            }
            if let Some(v) = tool.get("user_location") { search["user_location"] = v.clone(); }
            return search;
        }
        let mut result = json!({"type":"function","name":tool.get("name").and_then(Value::as_str).unwrap_or_default(),"parameters":tool.get("input_schema").cloned().unwrap_or_else(||json!({"type":"object","properties":{}}))});
        for field in ["description", "strict"] {
            if let Some(value) = tool.get(field) { result[field] = value.clone(); }
        }
        result
    }).collect()
}
