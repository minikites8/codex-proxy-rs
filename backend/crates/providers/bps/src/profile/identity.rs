//! Excel OAuth 注册与 BPS Provider 标识

use gateway_core::routing::ProviderKind;

pub(crate) const PROVIDER: &str = "bps";
pub(crate) const CLIENT_ID: &str = "app_fnr0pYvVwwFDocDumLG3H2Bp";
pub(crate) const REDIRECT_URI: &str = "https://bps.openai.com/basispoints/extension/360590d7-f8f9-4d88-bf75-0edfe0a4b9f3/auth/callback";

pub(crate) fn kind() -> ProviderKind {
    ProviderKind::new(PROVIDER).expect("BPS provider slug is valid")
}
