//! 上游认证、临时封禁与限流失败通过已有端口回灌账号事实

use crate::provider::BpsProvider;
use gateway_core::{
    account::{AccountErrorReason, AccountStateChange, CredentialState, ProviderAccount},
    engine::AttemptContext,
    error::ProviderErrorKind,
    provider_ports::ProviderCooldown,
};
use std::time::{Duration, SystemTime};

// BPS 生成权限拒绝按账号暂时封禁处理，冷却期间保留凭据
const FORBIDDEN_COOLDOWN: Duration = Duration::from_secs(6 * 60 * 60);

impl BpsProvider {
    pub(crate) async fn record_failure(
        &self,
        account: &ProviderAccount,
        context: &AttemptContext,
        kind: ProviderErrorKind,
        retry_after: Option<Duration>,
    ) {
        if !context
            .account_eligibility()
            .allows_account_state_mutation(account.enabled())
        {
            return;
        }
        let now = SystemTime::now();
        let result = match kind {
            ProviderErrorKind::Unauthorized => self
                .ports
                .accounts()
                .apply_state_change(AccountStateChange {
                    account_id: account.id().clone(),
                    expected_revision: account.revision(),
                    credential_state: CredentialState::Expired,
                    observed_at: now,
                    error_reason: Some(AccountErrorReason::AccessTokenExpired),
                    message: None,
                })
                .await
                .map_err(|_| ()),
            ProviderErrorKind::RateLimited
            | ProviderErrorKind::QuotaExhausted
            | ProviderErrorKind::PermissionDenied => {
                let delay = match kind {
                    ProviderErrorKind::PermissionDenied => FORBIDDEN_COOLDOWN,
                    // 流内明确报告额度耗尽时至少冷却 5 分钟（与后台 WHAM 额度刷新对齐），若上游给出更长退避则遵从上游
                    ProviderErrorKind::QuotaExhausted => retry_after
                        .unwrap_or(Duration::from_secs(300))
                        .max(Duration::from_secs(300)),
                    // 429 不足以证明额度耗尽或凭据失效，沿用已有短暂退避
                    _ => retry_after.unwrap_or(Duration::from_secs(120)),
                };
                let Some(until) = now.checked_add(delay) else {
                    return;
                };
                self.ports
                    .cooldowns()
                    .put_if_later(ProviderCooldown::new(
                        account.id().clone(),
                        account.revision(),
                        until,
                    ))
                    .await
                    .map(|_| ())
                    .map_err(|_| ())
            }
            _ => return,
        };
        if result.is_err() {
            // 反馈写入不能覆盖原始上游错误，也不能输出原始账号或凭据材料
            tracing::warn!(provider = "bps", "BPS account failure feedback unavailable");
        }
    }
}
