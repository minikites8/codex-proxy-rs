//! BPS 生成冷流、调用回放与规范化用量观测

use super::{BpsProvider, images::ImagePlan, observation, selection::ReplayEntry};
use crate::{
    BpsError, BpsUpstreamTransport,
    credential::Credential,
    transport::{self, network},
};
use futures::StreamExt;
use gateway_core::{
    account::{AccountHistorySnapshot, ProviderAccount},
    engine::{
        AttemptContext,
        provider::{NativeResponseTranslator, ProviderCallMetadata, ProviderStream},
    },
    error::{
        ClientVisibleUpstreamResponse, ProviderDiagnostic, ProviderError, ProviderErrorKind,
        RawUpstreamError,
    },
    event::{
        ContentItem, ContentKind, GatewayEvent, ProtocolWireEvent, ProviderEvent, ReasoningDelta,
        ResponseMeta, TextDelta, ToolCallDelta,
    },
    metering::{ModelPriceOverride, Usage},
    operation::Operation,
    provider_ports::ProviderLeaseGuard,
    routing::UpstreamModelId,
    upstream::{UpstreamSendState, UpstreamTransport},
};
use gateway_protocol::{
    bps::{BpsRequest, BpsResponse, RequestIdentity, ToolReplay},
    openai::OPENAI_PROTOCOL,
};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

impl BpsProvider {
    pub(crate) async fn open_stream(
        self: Arc<Self>,
        operation: Operation,
        model: UpstreamModelId,
        account: ProviderAccount,
        lease: Box<dyn ProviderLeaseGuard>,
        context: AttemptContext,
        (headers, selection): (
            Vec<gateway_core::engine::middleware::MiddlewareHeader>,
            gateway_core::engine::provider::ProviderSelectionObservation,
        ),
    ) -> Result<ProviderStream, ProviderError> {
        let not_sent = |error: BpsError| error.execution(UpstreamSendState::NotSent);
        let Operation::Generate(generate) = operation else {
            return Err(ProviderError::new(
                ProviderErrorKind::Unsupported,
                UpstreamSendState::NotSent,
            ));
        };
        let original = generate.protocol_payload().body();
        let translator = if generate.protocol_payload().protocol()
            == gateway_protocol::anthropic::ANTHROPIC_PROTOCOL
        {
            Some(MessagesTranslator(
                gateway_protocol::bps::messages::ResponsesToMessagesStream::new(original),
            ))
        } else if generate.protocol_payload().protocol() == OPENAI_PROTOCOL {
            None
        } else {
            return Err(ProviderError::new(
                ProviderErrorKind::Unsupported,
                UpstreamSendState::NotSent,
            ));
        };
        let loaded = self
            .ports
            .accounts()
            .load_credential(account.id(), account.revision())
            .await
            .map_err(|_| not_sent(BpsError::Unavailable))?;
        let credential =
            Credential::parse(loaded.credential.expose_to_provider()).map_err(not_sent)?;
        let transport = credential.transport(self.config.upstream_transport);
        let policy = credential.request_policy(&self.config);
        let source = Value::Object(if translator.is_some() {
            gateway_protocol::bps::messages::messages_to_responses_request_with_policy(
                original,
                policy.omit_unsupported_hosted_tools,
            )
            .map_err(|error| {
                BpsError::Protocol
                    .execution(UpstreamSendState::NotSent)
                    .with_diagnostic(
                        ProviderDiagnostic::new(format!("BPS Messages 请求转换失败：{error}"))
                            .with_classification(
                                "bps_request_prepare",
                                "basispoints_messages_request_invalid",
                            ),
                    )
                    .with_source(error)
                    .with_retry_prohibited()
            })?
        } else {
            original.clone()
        });
        let input = source.get("input").unwrap_or(&Value::Null);
        let root = conversation_root(input);
        let session_cache_key = source
            .get("prompt_cache_key")
            .or_else(|| source.pointer("/client_metadata/session_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let conversation = session_cache_key
            .map(Value::from)
            .unwrap_or_else(|| root.clone());
        let scope = hash(&json!([
            account.id().as_str(),
            context.client_api_key_ref().as_str(),
            conversation
        ]));
        // 同一用户轮次的多轮工具回放保持固定 turn_id，仅推进 agent_iteration
        let turn_prefix = turn_identity_prefix(input);
        let identity = RequestIdentity {
            task_id: scope.clone(),
            turn_id: hash(&json!([scope, &turn_prefix])),
            prompt_cache_key: session_cache_key.map(|_| format!("bps-{scope}")),
        };
        let replays = self.replays(&scope);
        let image_plan = if policy.images == gateway_protocol::bps::BpsImagePolicy::Enabled {
            Some(ImagePlan::prepare(source.clone()).map_err(not_sent)?)
        } else {
            None
        };
        let prepared = BpsRequest::prepare_with_policy(
            image_plan.as_ref().map_or(&source, ImagePlan::source),
            model.as_str(),
            identity.clone(),
            &replays,
            policy,
        )
        .map_err(BpsError::from)
        .map_err(not_sent)?;
        let client = network::client(account.outbound_proxy()).map_err(not_sent)?;
        let url = self
            .config
            .endpoint("basispoints/api/responses")
            .map_err(not_sent)?;
        let metadata = ProviderCallMetadata::new(
            self.kind.clone(),
            model.clone(),
            account.id().clone(),
            UpstreamTransport::new(match transport {
                BpsUpstreamTransport::Ws => "websocket",
                BpsUpstreamTransport::Sse => "http_sse",
            })
            .expect("static transport name"),
        )
        .with_selection_observation(selection)
        .with_credential_revision(account.revision())
        .with_account_snapshot(Some(AccountHistorySnapshot::from_account(&account)));
        let stats = self.ports.account_feedback();
        let pricing = context
            .pricing()
            .get(self.kind.as_str())
            .and_then(|models| models.get(model.as_str()))
            .cloned();
        let response_transport = metadata.transport().clone();
        let stream = async_stream::try_stream! {
            // execute 只准备账号与租约，实际发送发生在首次 poll 之后
            let prepared = if let Some(plan) = image_plan.filter(ImagePlan::has_uploads) {
                let uploaded = plan.upload(&self, &account, &context, &model).await?;
                BpsRequest::prepare_with_policy(
                    &uploaded,
                    model.as_str(),
                    identity,
                    &replays,
                    policy,
                )
                .map_err(|error| {
                    BpsError::from(error)
                        .execution(UpstreamSendState::NotSent)
                        .with_retry_prohibited()
                })?
            } else {
                prepared
            };
            let mut body = prepared.body().clone();
            let mut bridge = BpsResponse::new(prepared);
            let mut emitted_any = false;
            let mut retried_concurrent_turn = false;
            let mut force_fresh_task_id = false;
            'attempt: loop {
                let (task_id, task_guard) = if force_fresh_task_id {
                    self.acquire_fresh_task_id(account.id().as_str())
                } else {
                    self.acquire_task_id(account.id().as_str(), &scope)
                };
                if body.pointer("/metadata/task_id").and_then(Value::as_str)
                    != Some(task_id.as_str())
                    && let Some(meta) = body.get_mut("metadata").and_then(Value::as_object_mut)
                {
                    meta.insert("task_id".into(), Value::String(task_id.clone()));
                    meta.insert(
                        "turn_id".into(),
                        Value::String(hash(&json!([task_id, &turn_prefix]))),
                    );
                }
                let request = transport::GenerationRequest {
                    client: &client,
                    url: url.clone(),
                    transport,
                    body: body.clone(),
                    headers: &headers,
                    credential: &credential,
                    context: &context,
                    provider: &self.kind,
                    model: &model,
                    account: &account,
                };
                let transport::Opening { response, payload } = request.open().await?;
                let status = response.status();
                let mut observation = observation::Observation::new(
                    context.timing_started_at(),
                    response_transport.clone(),
                    status.as_u16(),
                );
                let quota_observed_at = SystemTime::now();
                // 额度头在流消费前落库，正文失败也不能丢失已经收到的明确额度事实
                if context
                    .account_eligibility()
                    .allows_account_state_mutation(account.enabled())
                {
                    match tokio::time::timeout(
                        Duration::from_secs(2),
                        self.observe_quota_headers(&account, response.headers(), quota_observed_at),
                    )
                    .await
                    {
                        Ok(Ok(())) => {}
                        _ => tracing::warn!(
                            provider = "bps",
                            stage = "quota_observation",
                            "BPS quota observation could not be persisted"
                        ),
                    }
                }
                let response = if !status.is_success()
                    && !(payload.is_some() && status == reqwest::StatusCode::SWITCHING_PROTOCOLS)
                {
                    let retry_after = response
                        .headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|value| value.to_str().ok())
                        .and_then(gateway_protocol::http::parse_retry_after_seconds)
                        .map(Duration::from_secs);
                    let content_type = response
                        .headers()
                        .get(reqwest::header::CONTENT_TYPE)
                        .map(|value| value.as_bytes().to_vec());
                    let state = if payload.is_some() {
                        UpstreamSendState::NotSent
                    } else {
                        UpstreamSendState::Sent
                    };
                    let error_body = read_error_body(response, state).await?;
                    let parsed = serde_json::from_slice::<Value>(&error_body).ok();
                    if !emitted_any
                        && !retried_concurrent_turn
                        && !context.cancellation().is_cancelled()
                        && parsed.as_ref().is_some_and(is_concurrent_turn_error)
                    {
                        tracing::info!(
                            provider = "bps",
                            stage = "concurrent_turn_retry",
                            "BPS HTTP response reported concurrent turn before delivery; retrying with fresh task_id"
                        );
                        retried_concurrent_turn = true;
                        force_fresh_task_id = true;
                        bridge.reset();
                        drop(task_guard);
                        continue 'attempt;
                    }
                    let retry_after = retry_after.or_else(|| {
                        (status == reqwest::StatusCode::TOO_MANY_REQUESTS)
                            .then(|| parsed.as_ref().and_then(extract_try_again_delay))
                            .flatten()
                    });
                    let usage = parsed.as_ref().and_then(response_usage);
                    let diagnostic = http_error_diagnostic(status.as_u16(), parsed.as_ref());
                    let raw = (!error_body.is_empty()).then(|| {
                        RawUpstreamError::new(
                            String::from_utf8_lossy(&error_body[..error_body.len().min(16 * 1024)])
                                .into_owned(),
                        )
                    });
                    let mut error = BpsError::Upstream(status.as_u16())
                        .execution(state)
                        .with_diagnostic(diagnostic)
                        .with_client_visible_upstream_response(ClientVisibleUpstreamResponse::new(
                            status.as_u16(),
                            content_type,
                            error_body,
                        ));
                    if let Some(raw) = raw {
                        error = error.with_raw_upstream_error(raw);
                    }
                    let mut facts = ProviderEvent::observation(observation.snapshot());
                    if let Some(usage) = usage {
                        facts = ProviderEvent::canonical(GatewayEvent::Usage(usage));
                        facts.attach_observation(observation.snapshot());
                    }
                    error = error.with_atomic_client_events(vec![facts]);
                    if let Some(delay) = retry_after {
                        error = error.with_retry_after(delay);
                    }
                    self.record_failure(&account, &context, error.kind(), retry_after)
                        .await;
                    Err::<reqwest::Response, _>(error)?
                } else {
                    response
                };
                let mut upstream = transport::events(response, payload, context.clone()).await?;
                let mut canonical = Canonical::new(model.as_str().into(), pricing.clone());
                let mut terminal = false;
                while let Some(next_item) = upstream.next().await {
                    let value = match next_item {
                        Ok(value) => value,
                        Err(error) => {
                            if !terminal
                                && is_recoverable_stream_cutoff(&error)
                                && let Ok(Some(recovered)) = bridge.recover_truncated_completion()
                            {
                                self.remember(&scope, bridge.replays());
                                terminal = true;
                                for event in recovered {
                                    let mut event = canonical.event(event)?;
                                    event.attach_observation(observation.snapshot());
                                    yield event;
                                }
                                break;
                            }
                            Err(error)?
                        }
                    };
                    let timing_changed = observation.observe(&value);
                    let failed = matches!(
                        value.get("type").and_then(Value::as_str),
                        Some("error" | "response.failed" | "response.cancelled")
                    ) || (value.get("type").and_then(Value::as_str)
                        == Some("response.completed")
                        && (matches!(
                            value.pointer("/response/status").and_then(Value::as_str),
                            Some("failed" | "cancelled")
                        ) || value
                            .pointer("/response/error")
                            .is_some_and(|error| !error.is_null())));
                    let events = if failed {
                        if !emitted_any
                            && !retried_concurrent_turn
                            && !context.cancellation().is_cancelled()
                            && is_concurrent_turn_error(&value)
                        {
                            tracing::info!(
                                provider = "bps",
                                stage = "concurrent_turn_retry",
                                "BPS stream reported concurrent turn before delivery; retrying with fresh task_id"
                            );
                            retried_concurrent_turn = true;
                            force_fresh_task_id = true;
                            bridge.reset();
                            drop(task_guard);
                            continue 'attempt;
                        }
                        let (kind, status) = stream_failure(&value);
                        let retry_after = value
                            .pointer("/response/error/headers/retry-after")
                            .or_else(|| value.pointer("/error/headers/retry-after"))
                            .and_then(Value::as_str)
                            .and_then(gateway_protocol::http::parse_retry_after_seconds)
                            .map(Duration::from_secs)
                            .or_else(|| {
                                (kind == ProviderErrorKind::RateLimited)
                                    .then(|| extract_try_again_delay(&value))
                                    .flatten()
                            });
                        self.record_failure(&account, &context, kind, retry_after)
                            .await;
                        let (diagnostic, raw) = stream_failure_diagnostic(&value, status);
                        let value = bridge
                            .event(value)
                            .map_err(|error| {
                                BpsError::Protocol
                                    .execution(UpstreamSendState::Sent)
                                    .with_diagnostic(
                                        ProviderDiagnostic::new(format!(
                                            "BPS 失败终态事件转换拒绝：{}",
                                            error.message()
                                        ))
                                        .with_classification(
                                            "bps_response_bridge",
                                            "basispoints_response_invalid",
                                        ),
                                    )
                                    .with_source(error)
                                    .with_retry_prohibited()
                            })?
                            .pop()
                            .ok_or_else(|| BpsError::Protocol.execution(UpstreamSendState::Sent))?;
                        let mut facts = canonical.event(value)?;
                        facts.attach_observation(observation.snapshot());
                        let mut error = ProviderError::new(kind, UpstreamSendState::Sent)
                            .with_diagnostic(diagnostic)
                            .with_raw_upstream_error(raw)
                            .with_atomic_client_events(vec![facts])
                            .with_retry_prohibited();
                        if let Some(status) = status {
                            error = error.with_status(status);
                        }
                        if let Some(delay) = retry_after {
                            error = error.with_retry_after(delay);
                        }
                        Err::<Vec<Value>, _>(error)?
                    } else {
                        let usage = response_usage(&value);
                        bridge.event(value).map_err(|error| {
                            // 仅写入管理端诊断与日志，不设置 client_visible_upstream_error 以免暴露给客户端
                            tracing::warn!(
                                provider = "bps",
                                stage = "bridge_protocol_conversion",
                                reason = %error,
                                "BPS response conversion rejected"
                            );
                            let diagnostic = ProviderDiagnostic::new(format!(
                                "BPS 响应转换拒绝：{}",
                                error.message()
                            ))
                            .with_classification(
                                "bps_response_bridge",
                                "basispoints_response_invalid",
                            );
                            let error = ProviderError::new(
                                ProviderErrorKind::Protocol,
                                UpstreamSendState::Sent,
                            )
                            .with_diagnostic(diagnostic)
                            .with_source(error)
                            .with_retry_prohibited();
                            let mut facts = ProviderEvent::observation(observation.snapshot());
                            if let Some(usage) = usage {
                                facts = ProviderEvent::canonical(GatewayEvent::Usage(usage));
                                facts.attach_observation(observation.snapshot());
                            }
                            error.with_atomic_client_events(vec![facts])
                        })?
                    };
                    if bridge.is_terminal() {
                        self.remember(&scope, bridge.replays());
                        terminal = true;
                    }
                    if events.is_empty() && timing_changed {
                        emitted_any = true;
                        yield ProviderEvent::observation(observation.snapshot());
                    }
                    for event in events {
                        let mut event = canonical.event(event)?;
                        event.attach_observation(observation.snapshot());
                        emitted_any = true;
                        yield event;
                    }
                    if terminal {
                        break;
                    }
                }
                if !terminal {
                    if let Some(recovered) =
                        bridge.recover_truncated_completion().map_err(|error| {
                            ProviderError::new(
                                ProviderErrorKind::Protocol,
                                UpstreamSendState::Sent,
                            )
                            .with_diagnostic(
                                ProviderDiagnostic::new(format!(
                                    "BPS 响应转换拒绝：{}",
                                    error.message()
                                ))
                                .with_classification(
                                    "bps_response_bridge",
                                    "basispoints_response_invalid",
                                ),
                            )
                            .with_source(error)
                            .with_retry_prohibited()
                        })?
                    {
                        self.remember(&scope, bridge.replays());
                        for event in recovered {
                            let mut event = canonical.event(event)?;
                            event.attach_observation(observation.snapshot());
                            yield event;
                        }
                    } else {
                        Err(BpsError::Protocol
                            .execution(UpstreamSendState::Sent)
                            .with_diagnostic(
                                ProviderDiagnostic::new("BPS 响应流在收到终态事件前提前结束")
                                    .with_classification(
                                        "bps_sse_read",
                                        "basispoints_stream_truncated",
                                    ),
                            )
                            .with_retry_prohibited())?;
                    }
                }
                drop(task_guard);
                break 'attempt;
            }
            drop(context);
        };
        let stream = ProviderStream::new(metadata, stream, lease)
            .with_filtered_account_feedback(stats, score_upstream_failure);
        Ok(match translator {
            Some(translator) => stream.with_native_response_translator(translator),
            None => stream,
        })
    }

    fn replays(&self, scope: &str) -> Vec<ToolReplay> {
        let mut entries = self.replay.lock().expect("BPS replay lock poisoned");
        entries.retain(|entry| entry.used.elapsed() < Duration::from_secs(2 * 60 * 60));
        entries
            .iter_mut()
            .filter(|entry| entry.scope == scope)
            .map(|entry| {
                entry.used = Instant::now();
                entry.replay.clone()
            })
            .collect()
    }

    fn remember(&self, scope: &str, replays: &[ToolReplay]) {
        // 与参考适配器相同的回放预算，完整历史在缓存失效后仍可重建
        const MAX_BYTES: usize = 16 * 1024 * 1024;
        const MAX_ENTRY_BYTES: usize = 1024 * 1024;
        const MAX_ENTRIES: usize = 1024;
        let mut entries = self.replay.lock().expect("BPS replay lock poisoned");
        entries.retain(|entry| entry.used.elapsed() < Duration::from_secs(2 * 60 * 60));
        for replay in replays {
            entries.retain(|entry| {
                entry.scope != scope
                    || entry.replay.native.get("call_id") != replay.native.get("call_id")
            });
            let bytes =
                replay.native.to_string().len() + replay.client.to_string().len() + scope.len();
            if bytes > MAX_ENTRY_BYTES {
                continue;
            }
            entries.push(ReplayEntry {
                scope: scope.into(),
                replay: replay.clone(),
                used: Instant::now(),
                bytes,
            });
        }
        entries.sort_by_key(|entry| entry.used);
        let mut bytes: usize = entries.iter().map(|entry| entry.bytes).sum();
        while entries.len() > MAX_ENTRIES || bytes > MAX_BYTES {
            bytes -= entries.remove(0).bytes;
        }
    }

    fn acquire_task_id(
        self: &Arc<Self>,
        account_id: &str,
        preferred: &str,
    ) -> (String, ActiveTaskGuard) {
        let mut active = self
            .active_tasks
            .lock()
            .expect("BPS active_tasks lock poisoned");
        let preferred_key = format!("{account_id}:{preferred}");
        if active.insert(preferred_key.clone()) {
            return (
                preferred.to_owned(),
                ActiveTaskGuard {
                    provider: Arc::clone(self),
                    key: preferred_key,
                },
            );
        }
        // 同账号同会话已有在途 turn 时为并发请求分配独立 task_id，避免触发 basispoints_concurrent_turn
        let fallback = format!("bps-task-{}", uuid::Uuid::new_v4().simple());
        let fallback_key = format!("{account_id}:{fallback}");
        active.insert(fallback_key.clone());
        (
            fallback,
            ActiveTaskGuard {
                provider: Arc::clone(self),
                key: fallback_key,
            },
        )
    }

    fn acquire_fresh_task_id(self: &Arc<Self>, account_id: &str) -> (String, ActiveTaskGuard) {
        let mut active = self
            .active_tasks
            .lock()
            .expect("BPS active_tasks lock poisoned");
        let fresh = format!("bps-task-{}", uuid::Uuid::new_v4().simple());
        let key = format!("{account_id}:{fresh}");
        active.insert(key.clone());
        (
            fresh,
            ActiveTaskGuard {
                provider: Arc::clone(self),
                key,
            },
        )
    }
}

struct ActiveTaskGuard {
    provider: Arc<BpsProvider>,
    key: String,
}

impl Drop for ActiveTaskGuard {
    fn drop(&mut self) {
        if let Ok(mut active) = self.provider.active_tasks.lock() {
            active.remove(&self.key);
        }
    }
}

// 跳过工具目录和系统/开发者公共前缀，优先取首条 user 消息作为对话指纹，避免无 cache key 的不同会话撞成同一 task_id
fn conversation_root(input: &Value) -> Value {
    let Some(items) = input.as_array() else {
        return sanitize_identity_value(input);
    };
    let candidate = items
        .iter()
        .find(|item| item.get("role").and_then(Value::as_str) == Some("user"))
        .or_else(|| {
            items.iter().find(|item| {
                !matches!(
                    item.get("type").and_then(Value::as_str),
                    Some("additional_tools" | "tool_search_output")
                ) && !matches!(
                    item.get("role").and_then(Value::as_str),
                    Some("developer" | "system")
                )
            })
        })
        .or_else(|| items.first());
    candidate.map_or_else(|| sanitize_identity_value(input), sanitize_identity_value)
}

fn is_concurrent_turn_error(value: &Value) -> bool {
    let detail = value
        .pointer("/response/error")
        .or_else(|| value.get("error"))
        .unwrap_or(value);
    let code = detail
        .get("code")
        .or_else(|| detail.get("type"))
        .or_else(|| value.get("code"))
        .and_then(Value::as_str);
    if code == Some("basispoints_concurrent_turn") {
        return true;
    }
    detail
        .get("message")
        .or_else(|| value.get("message"))
        .and_then(Value::as_str)
        .is_some_and(|message| {
            message
                .to_ascii_lowercase()
                .contains("another turn is already running for this task")
        })
}

fn hash(value: &Value) -> String {
    Sha256::digest(value.to_string().as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

struct Canonical {
    model: String,
    response_id: Option<String>,
    content: BTreeSet<u32>,
    pricing: Option<ModelPriceOverride>,
}

impl Canonical {
    fn new(model: String, pricing: Option<ModelPriceOverride>) -> Self {
        Self {
            model,
            response_id: None,
            content: BTreeSet::new(),
            pricing,
        }
    }
    fn event(&mut self, event: Value) -> Result<ProviderEvent, ProviderError> {
        let protocol = || {
            BpsError::Protocol
                .execution(UpstreamSendState::Sent)
                .with_diagnostic(
                    ProviderDiagnostic::new("BPS 响应事件关键字段缺失或格式无效")
                        .with_classification("bps_response_canonical", "basispoints_event_invalid"),
                )
                .with_retry_prohibited()
        };
        let kind = event
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(protocol)?;
        let response = event.get("response");
        let mut facts = Vec::new();
        if self.response_id.is_none()
            && let Some(id) = response
                .and_then(|response| response.get("id"))
                .and_then(Value::as_str)
        {
            self.response_id = Some(id.to_owned());
            facts.push(GatewayEvent::Started(ResponseMeta::new(id, &self.model)));
        }
        let index = event
            .get("output_index")
            .and_then(Value::as_u64)
            .unwrap_or_default()
            .checked_mul(1024)
            .and_then(|value| {
                value.checked_add(
                    event
                        .get("content_index")
                        .and_then(Value::as_u64)
                        .unwrap_or_default(),
                )
            })
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(protocol)?;
        if let Some(usage) = response_usage(&event) {
            if matches!(
                kind,
                "response.completed"
                    | "response.incomplete"
                    | "response.failed"
                    | "response.cancelled"
                    | "error"
            ) && let Some(billable) = billable_response_usage(&event)
                && let Some(cost) =
                    crate::billing::calculate(&self.model, &billable, self.pricing.as_ref())
            {
                facts.push(GatewayEvent::CalculatedCost(cost.calculated_cost()));
            }
            facts.push(GatewayEvent::Usage(usage));
        }
        if self.response_id.is_some() {
            match kind {
                "response.output_text.delta"
                | "response.reasoning_summary_text.delta"
                | "response.reasoning_text.delta" => {
                    let text = event
                        .get("delta")
                        .and_then(Value::as_str)
                        .ok_or_else(protocol)?
                        .to_owned();
                    let reasoning = matches!(
                        kind,
                        "response.reasoning_summary_text.delta" | "response.reasoning_text.delta"
                    );
                    if self.content.insert(index) {
                        facts.push(GatewayEvent::ContentAdded(ContentItem::new(
                            index,
                            if reasoning {
                                ContentKind::Reasoning
                            } else {
                                ContentKind::Text
                            },
                        )));
                    }
                    facts.push(if reasoning {
                        GatewayEvent::ReasoningDelta(ReasoningDelta {
                            content_index: index,
                            text,
                        })
                    } else {
                        GatewayEvent::TextDelta(TextDelta {
                            content_index: index,
                            text,
                        })
                    });
                }
                "response.output_item.done"
                    if matches!(
                        event.pointer("/item/type").and_then(Value::as_str),
                        Some("function_call" | "custom_tool_call")
                    ) =>
                {
                    let item = &event["item"];
                    if self.content.insert(index) {
                        facts.push(GatewayEvent::ContentAdded(ContentItem::new(
                            index,
                            ContentKind::ToolCall,
                        )));
                    }
                    facts.push(GatewayEvent::ToolCallDelta(ToolCallDelta {
                        content_index: index,
                        call_id: item["call_id"].as_str().ok_or_else(protocol)?.into(),
                        name: item["name"].as_str().map(str::to_owned),
                        arguments_delta: item
                            .get("arguments")
                            .or_else(|| item.get("input"))
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .into(),
                    }));
                }
                _ => {}
            }
            if matches!(kind, "response.completed" | "response.incomplete")
                && !response
                    .and_then(|value| value.get("status"))
                    .and_then(Value::as_str)
                    .is_some_and(|status| matches!(status, "failed" | "cancelled"))
                && !response
                    .and_then(|value| value.get("error"))
                    .is_some_and(|error| !error.is_null())
            {
                facts.push(GatewayEvent::Completed(ResponseMeta::new(
                    self.response_id
                        .as_deref()
                        .expect("response identity checked"),
                    &self.model,
                )));
            }
        }
        let wire = ProtocolWireEvent::json(OPENAI_PROTOCOL, Some(kind.into()), event)
            .map_err(|_| protocol())?;
        Ok(ProviderEvent::canonical_with_wire(facts, wire))
    }
}

// 转换状态由单条响应独占，账号与结算事实仍保留 Responses 原始观测
struct MessagesTranslator(gateway_protocol::bps::messages::ResponsesToMessagesStream);
impl NativeResponseTranslator for MessagesTranslator {
    fn source_protocol(&self) -> &str {
        OPENAI_PROTOCOL
    }
    fn target_protocol(&self) -> &str {
        gateway_protocol::anthropic::ANTHROPIC_PROTOCOL
    }
    fn translate(
        &mut self,
        event: &ProtocolWireEvent,
    ) -> Result<Vec<ProtocolWireEvent>, ProviderError> {
        let error = || {
            BpsError::Protocol
                .execution(UpstreamSendState::Sent)
                .with_diagnostic(
                    ProviderDiagnostic::new("BPS 响应事件转换为 Messages 协议失败")
                        .with_classification(
                            "bps_messages_translate",
                            "basispoints_messages_response_invalid",
                        ),
                )
                .with_retry_prohibited()
        };
        let mut cancelled;
        let source =
            if event.data().get("type").and_then(Value::as_str) == Some("response.cancelled") {
                // Messages 没有 cancelled 终态，以其原生错误事件表达上游中止
                cancelled = event.data().clone();
                cancelled["type"] = "response.failed".into();
                &cancelled
            } else {
                event.data()
            };
        let values = self.0.push(source).map_err(|_| error())?;
        if matches!(
            event.data().get("type").and_then(Value::as_str),
            Some("response.completed" | "response.incomplete")
        ) {
            self.0.finish().map_err(|_| error())?;
        }
        values
            .into_iter()
            .map(|value| {
                ProtocolWireEvent::json(
                    gateway_protocol::anthropic::ANTHROPIC_PROTOCOL,
                    value.get("type").and_then(Value::as_str).map(str::to_owned),
                    value,
                )
                .map_err(|_| error())
            })
            .collect()
    }
}

async fn read_error_body(
    mut response: reqwest::Response,
    state: UpstreamSendState,
) -> Result<bytes::Bytes, ProviderError> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| BpsError::Protocol.execution(state))?
    {
        if body.len().saturating_add(chunk.len()) > 16 * 1024 * 1024 {
            return Err(BpsError::Protocol.execution(state));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body.into())
}

// 用量是独立的结算事实，失败终态缺少响应 ID 时也必须保留
fn response_usage(event: &Value) -> Option<Usage> {
    if let Some(usage) = billable_response_usage(event) {
        return Some(usage);
    }
    let raw = event
        .pointer("/response/usage")
        .or_else(|| event.get("usage"))?
        .as_object()?;
    Some(Usage {
        input_tokens: raw.get("input_tokens").and_then(Value::as_u64),
        output_tokens: raw.get("output_tokens").and_then(Value::as_u64),
        cached_input_tokens: raw
            .get("input_tokens_details")
            .and_then(|details| details.get("cached_tokens"))
            .and_then(Value::as_u64),
        cache_write_input_tokens: raw
            .get("input_tokens_details")
            .and_then(|details| details.get("cache_write_tokens"))
            .or_else(|| raw.get("cache_write_tokens"))
            .and_then(Value::as_u64),
        reasoning_output_tokens: raw
            .get("output_tokens_details")
            .and_then(|details| details.get("reasoning_tokens"))
            .and_then(Value::as_u64),
        total_tokens: raw.get("total_tokens").and_then(Value::as_u64),
        ..Usage::new()
    })
}

fn billable_response_usage(event: &Value) -> Option<Usage> {
    let target = event.get("response").unwrap_or(event);
    let usage = gateway_protocol::openai::events::extract_usage(target)?;
    if !gateway_protocol::openai::events::billable_usage_is_complete(target, usage) {
        return None;
    }
    Some(Usage {
        input_tokens: Some(usage.input_tokens),
        output_tokens: Some(usage.output_tokens),
        cached_input_tokens: Some(usage.cached_input_tokens),
        cache_write_input_tokens: Some(usage.cache_write_input_tokens),
        reasoning_output_tokens: Some(usage.reasoning_output_tokens),
        image_input_tokens: Some(usage.image_input_tokens),
        image_output_tokens: Some(usage.image_output_tokens),
        total_tokens: Some(usage.total_tokens),
    })
}

// 转换、请求和能力错误由本地边界负责，不应损伤账号成功率
fn score_upstream_failure(error: &ProviderError) -> bool {
    matches!(
        error.kind(),
        ProviderErrorKind::Unauthorized
            | ProviderErrorKind::RateLimited
            | ProviderErrorKind::QuotaExhausted
            | ProviderErrorKind::PermissionDenied
            | ProviderErrorKind::Unavailable
            | ProviderErrorKind::Transport
    )
}

// 只使用明确错误标识或错误对象的状态，不把消息文本推断成认证失效
fn stream_failure(event: &Value) -> (ProviderErrorKind, Option<u16>) {
    let detail = event
        .pointer("/response/error")
        .or_else(|| event.get("error"))
        .unwrap_or(event);
    let status = detail
        .get("status")
        .or_else(|| event.get("status"))
        .and_then(Value::as_u64)
        .and_then(|status| u16::try_from(status).ok());
    let identifier = detail
        .get("code")
        .or_else(|| detail.get("type"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let kind = if status == Some(403) {
        ProviderErrorKind::PermissionDenied
    } else {
        match identifier {
            "rate_limit_exceeded" | "rate_limit_error" | "slow_down" => {
                ProviderErrorKind::RateLimited
            }
            "usage_limit_reached" | "insufficient_quota" => ProviderErrorKind::QuotaExhausted,
            "unauthorized" | "invalid_api_key" | "authentication_error" => {
                ProviderErrorKind::Unauthorized
            }
            // 实测同账号的 HTTP 403 在 BPS WS 中以 request_rejected 返回
            "permission_error" | "permission_denied" | "request_rejected" => {
                ProviderErrorKind::PermissionDenied
            }
            _ => match status {
                Some(401) => ProviderErrorKind::Unauthorized,
                Some(429) => ProviderErrorKind::RateLimited,
                _ => ProviderErrorKind::Unavailable,
            },
        }
    };
    (kind, status)
}

fn http_error_diagnostic(status: u16, parsed: Option<&Value>) -> ProviderDiagnostic {
    let detail = parsed.and_then(|value| value.get("error").or(Some(value)));
    let code = detail
        .and_then(|value| value.get("code").or_else(|| value.get("type")))
        .and_then(Value::as_str)
        .map(bounded_text);
    let message = detail
        .and_then(|value| value.get("message"))
        .and_then(Value::as_str)
        .map(bounded_text);
    let summary = match (code.as_deref(), message.as_deref()) {
        (Some(code), Some(message)) => {
            format!("BPS 上游拒绝请求 (HTTP {status}, {code}): {message}")
        }
        (Some(code), None) => format!("BPS 上游拒绝请求 (HTTP {status}, {code})"),
        (None, Some(message)) => format!("BPS 上游拒绝请求 (HTTP {status}): {message}"),
        (None, None) => format!("BPS 上游拒绝请求 (HTTP {status})"),
    };
    ProviderDiagnostic::new(summary)
        .with_classification("bps_upstream_http", "basispoints_http_error")
}

fn stream_failure_diagnostic(
    event: &Value,
    status: Option<u16>,
) -> (ProviderDiagnostic, RawUpstreamError) {
    let event_type = event
        .get("type")
        .and_then(Value::as_str)
        .map(bounded_text)
        .unwrap_or_else(|| "unknown".into());
    let detail = event
        .pointer("/response/error")
        .or_else(|| event.get("error"));
    let code = detail
        .and_then(|value| value.get("code").or_else(|| value.get("type")))
        .or_else(|| event.get("code"))
        .and_then(Value::as_str)
        .map(bounded_text);
    let message = detail
        .and_then(|value| value.get("message"))
        .or_else(|| event.get("message"))
        .and_then(Value::as_str)
        .map(bounded_text);
    let prefix = match status {
        Some(status) => format!("BPS 上游流返回失败 ({event_type}, HTTP {status}"),
        None => format!("BPS 上游流返回失败 ({event_type}"),
    };
    let summary = match (code.as_deref(), message.as_deref()) {
        (Some(code), Some(message)) => format!("{prefix}, {code}): {message}"),
        (Some(code), None) => format!("{prefix}, {code})"),
        (None, Some(message)) => format!("{prefix}): {message}"),
        (None, None) => format!("{prefix})"),
    };
    // 仅保留错误对象与状态摘要，不把模型已生成的 output 正文写入错误详情
    let raw = json!({
        "type": event.get("type"),
        "status": status.or_else(|| event.pointer("/response/status").and_then(Value::as_u64).and_then(|s| u16::try_from(s).ok())),
        "response_status": event.pointer("/response/status"),
        "error": detail,
    });
    (
        ProviderDiagnostic::new(summary)
            .with_classification("bps_upstream_stream", "basispoints_upstream_stream_error"),
        RawUpstreamError::new(raw.to_string()),
    )
}

fn bounded_text(raw: &str) -> String {
    raw.chars()
        .filter(|ch| !ch.is_control())
        .take(256)
        .collect::<String>()
        .trim()
        .to_owned()
}

fn sanitize_identity_value(value: &Value) -> Value {
    let Some(object) = value.as_object() else {
        return value.clone();
    };
    let mut cleaned = object.clone();
    cleaned.remove("internal_chat_message_metadata_passthrough");
    if cleaned
        .get("encrypted_function_args")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty)
    {
        cleaned.remove("encrypted_function_args");
    }
    Value::Object(cleaned)
}

fn turn_identity_prefix(input: &Value) -> Value {
    let Some(items) = input.as_array() else {
        return sanitize_identity_value(input);
    };
    let end = items
        .iter()
        .rposition(|item| item.get("role").and_then(Value::as_str) == Some("user"))
        .map_or_else(|| items.len().min(1), |index| index + 1);
    Value::Array(items[..end].iter().map(sanitize_identity_value).collect())
}

fn is_recoverable_stream_cutoff(error: &ProviderError) -> bool {
    matches!(
        error.diagnostic().and_then(ProviderDiagnostic::code),
        Some(
            "basispoints_ws_eof"
                | "basispoints_ws_closed_early"
                | "basispoints_ws_read_failed"
                | "basispoints_sse_read_failed"
                | "basispoints_server_draining"
        )
    )
}

fn extract_try_again_delay(value: &Value) -> Option<Duration> {
    let detail = value
        .pointer("/response/error")
        .or_else(|| value.get("error"))
        .unwrap_or(value);
    detail
        .get("message")
        .or_else(|| value.get("message"))
        .and_then(Value::as_str)
        .and_then(parse_try_again_duration)
}

fn parse_try_again_duration(message: &str) -> Option<Duration> {
    let lower = message.to_ascii_lowercase();
    let rest = lower.split("try again in").nth(1)?.trim_start();
    let num_len = rest
        .bytes()
        .take_while(|byte| byte.is_ascii_digit() || *byte == b'.')
        .count();
    if num_len == 0 {
        return None;
    }
    let amount: f64 = rest[..num_len].parse().ok()?;
    if !amount.is_finite() || amount <= 0.0 {
        return None;
    }
    let unit = rest[num_len..].trim_start();
    let seconds = if unit.starts_with("ms") || unit.starts_with("millisecond") {
        amount / 1000.0
    } else if unit.starts_with("second") || unit.starts_with("sec") || unit.starts_with('s') {
        amount
    } else {
        return None;
    };
    if !(0.0..=3600.0).contains(&seconds) {
        return None;
    }
    let millis = (seconds * 1000.0).ceil() as u64;
    Some(Duration::from_millis(millis.max(1_000)))
}
