//! BPS 安全错误文案，仅允许固定文本和有界的历史项类型名

use std::borrow::Cow;

/// 可安全返回客户端的协议失败，不携带输入正文或工具参数
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct BpsProtocolError(Cow<'static, str>);

// 类型名与工具标识仅用于诊断，不限制请求正文或工具参数的长度
const MAX_DIAGNOSTIC_IDENTIFIER_BYTES: usize = 64;

impl BpsProtocolError {
    pub(super) const fn new(message: &'static str) -> Self {
        Self(Cow::Borrowed(message))
    }

    pub(super) fn unsupported_history_type(kind: &str) -> Self {
        let kind = safe_identifier(kind);
        Self(Cow::Owned(format!(
            "Unsupported Basispoints history item type '{kind}'."
        )))
    }

    pub(super) fn unsupported_native_stream_item(kind: &str) -> Self {
        let kind = safe_identifier(kind);
        Self(Cow::Owned(format!(
            "Basispoints emitted an unsupported native output item '{kind}'."
        )))
    }

    pub(super) fn unsupported_native_output_item(kind: &str) -> Self {
        let kind = safe_identifier(kind);
        Self(Cow::Owned(format!(
            "Basispoints returned an unsupported native output item '{kind}'."
        )))
    }

    pub(super) fn unsupported_native_tool(name: &str) -> Self {
        let name = safe_identifier(name);
        Self(Cow::Owned(format!(
            "Basispoints returned an unsupported native tool '{name}'."
        )))
    }

    pub(super) fn undeclared_client_tool(name: &str) -> Self {
        let name = safe_identifier(name);
        Self(Cow::Owned(format!(
            "Basispoints returned an undeclared client tool '{name}'."
        )))
    }

    pub(super) fn schema_mismatch(name: &str, schema_path: Option<&str>) -> Self {
        let name = safe_identifier(name);
        if let Some(path) = schema_path.and_then(safe_schema_path) {
            Self(Cow::Owned(format!(
                "Basispoints function arguments for '{name}' do not match the declared schema ({path})."
            )))
        } else {
            Self(Cow::Owned(format!(
                "Basispoints function arguments for '{name}' do not match the declared schema."
            )))
        }
    }

    /// 返回仅含固定文本或经过校验的类型名的诊断提示
    #[must_use]
    pub fn message(&self) -> &str {
        self.0.as_ref()
    }
}

fn safe_identifier(value: &str) -> &str {
    // 拒绝回显异常标识值，避免控制字符和过长内容进入错误文本
    if !value.is_empty()
        && value.len() <= MAX_DIAGNOSTIC_IDENTIFIER_BYTES
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        value
    } else {
        "<invalid>"
    }
}

fn safe_schema_path(value: &str) -> Option<&str> {
    // 仅允许来自客户端 Schema 的有界 JSON Pointer 路径，绝不包含参数值
    if !value.is_empty()
        && value.starts_with('/')
        && value.len() <= MAX_DIAGNOSTIC_IDENTIFIER_BYTES
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b'/'))
    {
        Some(value)
    } else {
        None
    }
}
