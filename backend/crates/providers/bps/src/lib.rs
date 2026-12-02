//! Basispoints 独立 Provider，持有 Excel OAuth、账号目录和上游传输

mod admin;
mod billing;
mod config;
mod credential;
mod error;
mod profile;
mod provider;
mod transport;

pub use config::{BpsConfig, BpsUpstreamTransport};
pub use error::BpsError;

use gateway_admin::ports::provider::ProviderBundle;
use gateway_core::provider_ports::ProviderStorePorts;
use std::sync::Arc;

/// 组装 Provider；账号事实仍由调用方提供的 Store 端口持有
///
/// # Errors
/// 配置或后台任务注册失败时返回安全分类
pub fn initialize(
    config: BpsConfig,
    ports: ProviderStorePorts,
) -> Result<ProviderBundle, BpsError> {
    config.validate()?;
    let provider = Arc::new(provider::BpsProvider::new(config, ports));
    let workers = provider::contributions(provider.clone())?;
    Ok(ProviderBundle {
        core: provider.clone(),
        admin: provider,
        workers,
    })
}
