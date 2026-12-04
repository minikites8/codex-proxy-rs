//! 图片只上传到固定 BPS 附件端点；外部 HTTPS 引用交由 BPS 读取，不携带账号认证下载

use crate::{
    BpsError,
    credential::Credential,
    provider::{BpsProvider, selection::ImageUploadEntry},
    transport::network,
};
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
};
use gateway_core::{
    account::ProviderAccount,
    engine::AttemptContext,
    error::{ProviderError, ProviderErrorKind},
    upstream::UpstreamSendState,
};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{
    io::Cursor,
    time::{Duration, Instant},
};

const MAX_IMAGE_BYTES: usize = 20 * 1024 * 1024;
const MAX_TOTAL_BYTES: usize = 64 * 1024 * 1024;
const MAX_IMAGES: usize = 64;
const IMAGE_CACHE_TTL: Duration = Duration::from_secs(30 * 60);
const IMAGE_CACHE_MAX_ENTRIES: usize = 256;

struct Attachment {
    pointer: String,
    mime: &'static str,
    bytes: Vec<u8>,
    digest: String,
}

/// 先用占位附件验证完整协议，再上传并在原始规范请求相同位置替换真实附件 ID
pub(crate) struct ImagePlan {
    source: Value,
    attachments: Vec<Attachment>,
}

impl ImagePlan {
    pub(crate) fn prepare(mut source: Value) -> Result<Self, BpsError> {
        let mut attachments = Vec::new();
        let mut count = 0;
        let mut total = 0usize;
        if let Some(items) = source.get_mut("input").and_then(Value::as_array_mut) {
            for (index, item) in items.iter_mut().enumerate() {
                let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
                let field = match kind {
                    "" | "message" | "agent_message" => "content",
                    "function_call_output" | "custom_tool_call_output" => "output",
                    _ => continue,
                };
                let Some(parts) = item.get_mut(field).and_then(Value::as_array_mut) else {
                    continue;
                };
                for (part_index, part) in parts.iter_mut().enumerate() {
                    if part.get("type").and_then(Value::as_str) != Some("input_image") {
                        continue;
                    }
                    count += 1;
                    if count > MAX_IMAGES {
                        return Err(BpsError::InvalidImage("image_count_exceeded"));
                    }
                    let part = part
                        .as_object_mut()
                        .ok_or(BpsError::InvalidImage("invalid_image_part"))?;
                    // 清理 SDK 序列化产生的显式 null 字段，避免误判成同时提供 file_id 与 image_url
                    if part.get("file_id").is_some_and(Value::is_null) {
                        part.remove("file_id");
                    }
                    if part.get("image_url").is_some_and(Value::is_null) {
                        part.remove("image_url");
                    }
                    // 兼容 Chat Completions / 客户端转换层常见的 {"url": "...", "detail"?: "..."} 对象形态
                    if let Some(obj) = part.get("image_url").and_then(Value::as_object).cloned() {
                        let url = obj
                            .get("url")
                            .and_then(Value::as_str)
                            .ok_or(BpsError::InvalidImage("missing_image_source"))?;
                        part.insert("image_url".into(), Value::String(url.to_owned()));
                        if part.get("detail").is_none_or(Value::is_null)
                            && let Some(detail) = obj.get("detail").filter(|v| !v.is_null())
                        {
                            part.insert("detail".into(), detail.clone());
                        }
                    }
                    if let Some(id) = part.get("file_id") {
                        if part.contains_key("image_url") {
                            return Err(BpsError::InvalidImage(
                                "conflicting_file_id_and_image_url",
                            ));
                        }
                        if !id.as_str().is_some_and(valid_id) {
                            return Err(BpsError::InvalidImage("invalid_file_id"));
                        }
                        continue;
                    }
                    let raw = part
                        .get("image_url")
                        .and_then(Value::as_str)
                        .ok_or(BpsError::InvalidImage("missing_image_source"))?;
                    if raw
                        .get(..5)
                        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("data:"))
                    {
                        let (mime, bytes) = inline_image(raw)?;
                        total = total
                            .checked_add(bytes.len())
                            .ok_or(BpsError::InvalidImage("total_image_bytes_exceeded"))?;
                        if total > MAX_TOTAL_BYTES {
                            return Err(BpsError::InvalidImage("total_image_bytes_exceeded"));
                        }
                        if field == "content" {
                            let digest = sha256_hex(&bytes);
                            attachments.push(Attachment {
                                pointer: format!("/input/{index}/{field}/{part_index}"),
                                mime,
                                bytes,
                                digest,
                            });
                            part.remove("image_url");
                            part.insert("file_id".into(), "file-preflight".into());
                        } else {
                            // 规范化工具结果中的内联图片 data URL，确保 MIME 与实际图片格式一致且无空白换行
                            part.insert(
                                "image_url".into(),
                                Value::String(format!(
                                    "data:{mime};base64,{}",
                                    STANDARD.encode(&bytes)
                                )),
                            );
                        }
                    } else {
                        if raw.trim() != raw {
                            return Err(BpsError::InvalidImage("unsafe_image_url"));
                        }
                        let url = url::Url::parse(raw)
                            .map_err(|_| BpsError::InvalidImage("invalid_image_url"))?;
                        if url.scheme() != "https" {
                            return Err(BpsError::InvalidImage("non_https_image_url"));
                        }
                        if url.host_str().is_none()
                            || !url.username().is_empty()
                            || url.password().is_some()
                            || url.fragment().is_some()
                        {
                            return Err(BpsError::InvalidImage("unsafe_image_url"));
                        }
                    }
                }
            }
        }
        Ok(Self {
            source,
            attachments,
        })
    }

    pub(crate) fn source(&self) -> &Value {
        &self.source
    }

    pub(crate) fn has_uploads(&self) -> bool {
        !self.attachments.is_empty()
    }

    pub(crate) async fn upload(
        mut self,
        provider: &BpsProvider,
        account: &ProviderAccount,
        context: &AttemptContext,
        model: &gateway_core::routing::UpstreamModelId,
    ) -> Result<Value, ProviderError> {
        if self.attachments.is_empty() {
            return Ok(self.source);
        }
        let operation = async {
            let local = |error: BpsError| error.execution(UpstreamSendState::NotSent);
            let loaded = provider
                .ports
                .accounts()
                .load_credential(account.id(), account.revision())
                .await
                .map_err(|_| local(BpsError::Unavailable))?;
            let credential =
                Credential::parse(loaded.credential.expose_to_provider()).map_err(local)?;
            let client = network::client(account.outbound_proxy()).map_err(local)?;
            let endpoint = provider
                .config
                .endpoint("basispoints/api/attachments")
                .map_err(local)?;
            for attachment in self.attachments {
                let cache_key = format!(
                    "{}:{}:{}",
                    account.id().as_str(),
                    account.revision().get(),
                    attachment.digest
                );
                let id = if let Some(cached) = cached_file_id(provider, &cache_key) {
                    cached
                } else {
                    let boundary = format!("bps-{}", uuid::Uuid::new_v4());
                    let extension = match attachment.mime {
                        "image/jpeg" => "jpg",
                        "image/gif" => "gif",
                        "image/webp" => "webp",
                        _ => "png",
                    };
                    let mut body = format!("--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"image.{extension}\"\r\nContent-Type: {}\r\n\r\n", attachment.mime).into_bytes();
                    body.extend_from_slice(&attachment.bytes);
                    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
                    let request = network::authenticate(client.post(endpoint.clone()), &credential)
                        .header(
                            "content-type",
                            format!("multipart/form-data; boundary={boundary}"),
                        )
                        .header("accept", "application/json")
                        .timeout(Duration::from_secs(60))
                        .body(body)
                        .build()
                        .map_err(|_| local(BpsError::Protocol))?;
                    let request = network::prepare_outbound_request(
                        &client,
                        request,
                        context,
                        &provider.kind,
                        model,
                        account,
                    )
                    .await?;
                    let response = client
                        .execute(request)
                        .await
                        .map_err(|_| local(BpsError::Unavailable))?;
                    if !response.status().is_success() {
                        let status = response.status().as_u16();
                        let retry_after = response
                            .headers()
                            .get("retry-after")
                            .and_then(|value| value.to_str().ok())
                            .and_then(gateway_protocol::http::parse_retry_after_seconds)
                            .map(Duration::from_secs);
                        let error =
                            BpsError::Upstream(status).execution(UpstreamSendState::NotSent);
                        provider
                            .record_failure(account, context, error.kind(), retry_after)
                            .await;
                        return Err(match retry_after {
                            Some(delay) => error.with_retry_after(delay),
                            None => error,
                        });
                    }
                    let mut response = response;
                    let mut raw = Vec::new();
                    while let Some(chunk) = response
                        .chunk()
                        .await
                        .map_err(|_| local(BpsError::Unavailable))?
                    {
                        if raw.len().saturating_add(chunk.len()) > 64 * 1024 {
                            return Err(local(BpsError::Protocol));
                        }
                        raw.extend_from_slice(&chunk);
                    }
                    let result: Value =
                        serde_json::from_slice(&raw).map_err(|_| local(BpsError::Protocol))?;
                    let uploaded_id = result
                        .get("openai_file_id")
                        .and_then(Value::as_str)
                        .filter(|id| valid_id(id))
                        .ok_or_else(|| local(BpsError::Protocol))?
                        .to_owned();
                    remember_file_id(provider, cache_key, uploaded_id.clone());
                    uploaded_id
                };
                let part = self
                    .source
                    .pointer_mut(&attachment.pointer)
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| local(BpsError::Protocol))?;
                part.insert("file_id".into(), id.into());
            }
            Ok(self.source)
        };
        tokio::select! {
            biased;
            () = context.cancellation().cancelled() => Err(ProviderError::new(ProviderErrorKind::Cancelled, UpstreamSendState::NotSent).with_retry_prohibited()),
            () = context.deadline().wait() => Err(ProviderError::new(ProviderErrorKind::Timeout, UpstreamSendState::NotSent).with_retry_prohibited()),
            result = operation => result.map_err(ProviderError::with_retry_prohibited),
        }
    }
}

fn cached_file_id(provider: &BpsProvider, key: &str) -> Option<String> {
    let mut entries = provider
        .image_uploads
        .lock()
        .expect("BPS image_uploads lock poisoned");
    entries.retain(|entry| entry.used.elapsed() < IMAGE_CACHE_TTL);
    entries
        .iter_mut()
        .find(|entry| entry.key == key)
        .map(|entry| {
            entry.used = Instant::now();
            entry.file_id.clone()
        })
}

fn remember_file_id(provider: &BpsProvider, key: String, file_id: String) {
    let mut entries = provider
        .image_uploads
        .lock()
        .expect("BPS image_uploads lock poisoned");
    entries.retain(|entry| entry.used.elapsed() < IMAGE_CACHE_TTL && entry.key != key);
    entries.push(ImageUploadEntry {
        key,
        file_id,
        used: Instant::now(),
    });
    if entries.len() > IMAGE_CACHE_MAX_ENTRIES {
        entries.sort_by_key(|entry| entry.used);
        let overflow = entries.len() - IMAGE_CACHE_MAX_ENTRIES;
        entries.drain(..overflow);
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn valid_id(id: &str) -> bool {
    id.starts_with("file-")
        && (6..=256).contains(&id.len())
        && id[5..]
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn inline_image(raw: &str) -> Result<(&'static str, Vec<u8>), BpsError> {
    let (header, payload) = raw
        .split_once(',')
        .ok_or(BpsError::InvalidImage("unsupported_data_url_header"))?;
    let meta = header
        .get(5..)
        .ok_or(BpsError::InvalidImage("unsupported_data_url_header"))?;
    let mut parts = meta.split(';');
    let media_type = parts.next().unwrap_or_default().trim().to_ascii_lowercase();
    let is_base64 = parts.any(|param| param.trim().eq_ignore_ascii_case("base64"));
    let allowed_media_type = media_type.is_empty()
        || media_type == "application/octet-stream"
        || (media_type.starts_with("image/") && media_type != "image/svg+xml");
    if !is_base64 || !allowed_media_type {
        return Err(BpsError::InvalidImage("unsupported_data_url_header"));
    }
    let clean: std::borrow::Cow<'_, str> = if payload.bytes().any(|byte| byte.is_ascii_whitespace())
    {
        std::borrow::Cow::Owned(
            payload
                .chars()
                .filter(|ch| !ch.is_ascii_whitespace())
                .collect(),
        )
    } else {
        std::borrow::Cow::Borrowed(payload)
    };
    if clean.len() > MAX_IMAGE_BYTES.div_ceil(3) * 4 + 4 {
        return Err(BpsError::InvalidImage("single_image_bytes_exceeded"));
    }
    let bytes = STANDARD
        .decode(clean.as_ref())
        .or_else(|_| STANDARD_NO_PAD.decode(clean.trim_end_matches('=')))
        .map_err(|_| BpsError::InvalidImage("invalid_base64_payload"))?;
    if bytes.is_empty() {
        return Err(BpsError::InvalidImage("empty_image_payload"));
    }
    if bytes.len() > MAX_IMAGE_BYTES {
        return Err(BpsError::InvalidImage("single_image_bytes_exceeded"));
    }
    // 按真实图片魔数识别格式与 MIME，避免客户端标错扩展名（如 PNG 头配 JPEG 字节或 image/jpg）被误杀
    let (mime, format) = match image::guess_format(&bytes) {
        Ok(image::ImageFormat::Png) => ("image/png", image::ImageFormat::Png),
        Ok(image::ImageFormat::Jpeg) => ("image/jpeg", image::ImageFormat::Jpeg),
        Ok(image::ImageFormat::Gif) => ("image/gif", image::ImageFormat::Gif),
        Ok(image::ImageFormat::WebP) => ("image/webp", image::ImageFormat::WebP),
        _ => return Err(BpsError::InvalidImage("unsupported_image_format")),
    };
    let (width, height) = image::ImageReader::with_format(Cursor::new(&bytes), format)
        .into_dimensions()
        .map_err(|_| BpsError::InvalidImage("invalid_image_dimensions"))?;
    if width == 0 || height == 0 {
        return Err(BpsError::InvalidImage("invalid_image_dimensions"));
    }
    if u64::from(width) * u64::from(height) > 64_000_000 {
        return Err(BpsError::InvalidImage("image_pixels_exceeded"));
    }
    Ok((mime, bytes))
}
