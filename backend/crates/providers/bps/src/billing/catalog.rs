//! BPS 对齐 OpenAI 文本模型的内置参考价与外部来源映射

use gateway_admin::{model::pricing::ProviderPricingCatalog, ports::pricing::PricingSourceModel};
use gateway_core::metering::{Decimal, ModelPriceOverride, TokenPrice, TokenPriceOverride};
use std::collections::BTreeMap;

/// BPS 仅支持默认服务档位，管理端允许覆盖标准与长上下文两档
pub(crate) const SUPPORTED_PRICING_BANDS: &[&str] = &["standard", "long_standard"];

pub(super) const LONG_CONTEXT_THRESHOLD: u64 = 272_000;

#[derive(Clone, Copy)]
pub(super) struct TokenRates {
    pub(super) explicit_cache: bool,
    pub(super) cache_write_ticks: Option<u128>,
    pub(super) input_ticks: u128,
    pub(super) output_ticks: u128,
    pub(super) cache_read_ticks: u128,
}

impl TokenRates {
    const ZERO: Self = Self::new(0, 0, 0);

    /// 参数单位为 USD / 1M Token 的万分之一，数值也恰好等于单 Token 的 USD ticks
    pub(super) const fn new(input_ticks: u128, output_ticks: u128, cache_read_ticks: u128) -> Self {
        Self {
            input_ticks,
            output_ticks,
            cache_read_ticks,
            explicit_cache: false,
            cache_write_ticks: None,
        }
    }

    pub(super) const fn is_configured(self) -> bool {
        self.explicit_cache
            || self.input_ticks > 0
            || self.output_ticks > 0
            || self.cache_read_ticks > 0
    }
}

#[derive(Clone, Copy)]
pub(super) struct ModelPricing {
    standard: TokenRates,
    pub(super) long_standard: TokenRates,
    pub(super) cache_write_percent: u32,
    pub(super) unpriced_long_context: bool,
}

impl ModelPricing {
    const fn new(input: u128, output: u128, cache_read: u128) -> Self {
        Self {
            standard: TokenRates::new(input, output, cache_read),
            long_standard: TokenRates::ZERO,
            cache_write_percent: 0,
            unpriced_long_context: false,
        }
    }

    const fn with_long(mut self, input: u128, output: u128, cache_read: u128) -> Self {
        self.long_standard = TokenRates::new(input, output, cache_read);
        self
    }

    const fn with_cache_write(mut self, percent: u32) -> Self {
        self.cache_write_percent = percent;
        self
    }

    const fn with_unpriced_long_context(mut self) -> Self {
        self.unpriced_long_context = true;
        self
    }

    pub(super) fn rates(self, long_context: bool) -> Option<TokenRates> {
        if long_context && self.unpriced_long_context {
            return None;
        }
        let rates = if long_context && self.long_standard.is_configured() {
            self.long_standard
        } else {
            self.standard
        };
        rates.is_configured().then_some(rates)
    }
}

#[derive(Clone, Copy)]
struct PricingRule {
    model: &'static str,
    pricing: ModelPricing,
}

// 与 OpenAI 文本内置参考价保持一致：https://developers.openai.com/api/docs/pricing
const PRICING_RULES: &[PricingRule] = &[
    PricingRule {
        model: "gpt-6.2-astra",
        pricing: ModelPricing::new(80_000, 400_000, 4_000)
            .with_cache_write(125)
            .with_long(160_000, 600_000, 8_000),
    },
    PricingRule {
        model: "gpt-6.2-sol",
        pricing: ModelPricing::new(20_000, 100_000, 1_000)
            .with_cache_write(125)
            .with_long(40_000, 150_000, 2_000),
    },
    PricingRule {
        model: "gpt-6-astra",
        pricing: ModelPricing::new(100_000, 500_000, 10_000)
            .with_cache_write(125)
            .with_long(200_000, 750_000, 20_000),
    },
    PricingRule {
        model: "gpt-6.1-sol",
        pricing: ModelPricing::new(20_000, 100_000, 1_000)
            .with_cache_write(125)
            .with_long(40_000, 150_000, 2_000),
    },
    PricingRule {
        model: "gpt-6.1-terra",
        pricing: ModelPricing::new(10_000, 50_000, 500)
            .with_cache_write(125)
            .with_long(20_000, 75_000, 1_000),
    },
    PricingRule {
        model: "gpt-6-sol",
        pricing: ModelPricing::new(20_000, 100_000, 2_000)
            .with_cache_write(125)
            .with_long(40_000, 150_000, 4_000),
    },
    PricingRule {
        model: "gpt-6-luna",
        pricing: ModelPricing::new(1_000, 5_000, 100)
            .with_cache_write(125)
            .with_long(2_000, 7_500, 200),
    },
    PricingRule {
        model: "gpt-5.6-sol",
        pricing: ModelPricing::new(50_000, 300_000, 5_000)
            .with_cache_write(125)
            .with_long(100_000, 450_000, 10_000),
    },
    PricingRule {
        model: "gpt-5.6-terra",
        pricing: ModelPricing::new(20_000, 120_000, 2_000)
            .with_cache_write(125)
            .with_long(40_000, 180_000, 4_000),
    },
    PricingRule {
        model: "gpt-5.6-luna",
        pricing: ModelPricing::new(2_000, 12_000, 200)
            .with_cache_write(125)
            .with_long(4_000, 18_000, 400),
    },
    PricingRule {
        model: "gpt-5.6",
        pricing: ModelPricing::new(50_000, 300_000, 5_000)
            .with_cache_write(125)
            .with_long(100_000, 450_000, 10_000),
    },
    PricingRule {
        model: "gpt-5.5-pro",
        pricing: ModelPricing::new(300_000, 1_800_000, 0).with_long(600_000, 2_700_000, 0),
    },
    PricingRule {
        model: "gpt-5.5",
        pricing: ModelPricing::new(50_000, 300_000, 5_000).with_long(100_000, 450_000, 10_000),
    },
    PricingRule {
        model: "gpt-5.4-mini",
        pricing: ModelPricing::new(7_500, 45_000, 750),
    },
    PricingRule {
        model: "gpt-5.4-nano",
        pricing: ModelPricing::new(2_000, 12_500, 200),
    },
    PricingRule {
        model: "gpt-5.4-pro",
        pricing: ModelPricing::new(300_000, 1_800_000, 0).with_long(600_000, 2_700_000, 0),
    },
    PricingRule {
        model: "gpt-5.4",
        pricing: ModelPricing::new(25_000, 150_000, 2_500).with_long(50_000, 225_000, 5_000),
    },
    PricingRule {
        model: "gpt-5.3-codex",
        pricing: ModelPricing::new(17_500, 140_000, 1_750),
    },
    PricingRule {
        model: "gpt-5.2-pro",
        pricing: ModelPricing::new(210_000, 1_680_000, 0),
    },
    PricingRule {
        model: "gpt-5.2",
        pricing: ModelPricing::new(17_500, 140_000, 1_750),
    },
    PricingRule {
        model: "gpt-5.1",
        pricing: ModelPricing::new(12_500, 100_000, 1_250),
    },
    PricingRule {
        model: "gpt-5-mini",
        pricing: ModelPricing::new(2_500, 20_000, 250),
    },
    PricingRule {
        model: "gpt-5-nano",
        pricing: ModelPricing::new(500, 4_000, 50),
    },
    PricingRule {
        model: "gpt-5-pro",
        pricing: ModelPricing::new(150_000, 1_200_000, 0),
    },
    PricingRule {
        model: "gpt-5",
        pricing: ModelPricing::new(12_500, 100_000, 1_250),
    },
    PricingRule {
        model: "gpt-4.1-mini",
        pricing: ModelPricing::new(4_000, 16_000, 1_000),
    },
    PricingRule {
        model: "gpt-4.1-nano",
        pricing: ModelPricing::new(1_000, 4_000, 250),
    },
    PricingRule {
        model: "gpt-4.1",
        pricing: ModelPricing::new(20_000, 80_000, 5_000),
    },
    PricingRule {
        model: "gpt-4o-2024-05-13",
        pricing: ModelPricing::new(50_000, 150_000, 0),
    },
    PricingRule {
        model: "gpt-4o-mini",
        pricing: ModelPricing::new(1_500, 6_000, 750),
    },
    PricingRule {
        model: "gpt-4o",
        pricing: ModelPricing::new(25_000, 100_000, 12_500),
    },
    PricingRule {
        model: "o1-pro",
        pricing: ModelPricing::new(1_500_000, 6_000_000, 0),
    },
    PricingRule {
        model: "o1",
        pricing: ModelPricing::new(150_000, 600_000, 75_000),
    },
    PricingRule {
        model: "o3-pro",
        pricing: ModelPricing::new(200_000, 800_000, 0),
    },
    PricingRule {
        model: "o3-mini",
        pricing: ModelPricing::new(11_000, 44_000, 5_500),
    },
    PricingRule {
        model: "o3",
        pricing: ModelPricing::new(20_000, 80_000, 5_000),
    },
    PricingRule {
        model: "o4-mini",
        pricing: ModelPricing::new(11_000, 44_000, 2_750),
    },
    PricingRule {
        model: "gpt-4-turbo",
        pricing: ModelPricing::new(100_000, 300_000, 0),
    },
    PricingRule {
        model: "gpt-4",
        pricing: ModelPricing::new(300_000, 600_000, 0),
    },
    PricingRule {
        model: "gpt-3.5-turbo-instruct",
        pricing: ModelPricing::new(15_000, 20_000, 0),
    },
    PricingRule {
        model: "gpt-3.5-turbo-1106",
        pricing: ModelPricing::new(10_000, 20_000, 0),
    },
    PricingRule {
        model: "gpt-3.5-turbo",
        pricing: ModelPricing::new(5_000, 15_000, 0),
    },
    PricingRule {
        model: "gpt-5.6-cyber",
        pricing: ModelPricing::new(125_000, 750_000, 12_500)
            .with_cache_write(125)
            .with_unpriced_long_context(),
    },
    PricingRule {
        model: "gpt-5.5-cyber",
        pricing: ModelPricing::new(125_000, 750_000, 12_500).with_unpriced_long_context(),
    },
    PricingRule {
        model: "chat-latest",
        pricing: ModelPricing::new(50_000, 300_000, 5_000),
    },
];

pub(super) fn model_pricing(model: &str) -> Option<ModelPricing> {
    let normalized = normalize_model_name(model);
    let model = pricing_model_name(&normalized);
    PRICING_RULES
        .iter()
        .find(|rule| model == rule.model)
        .map(|rule| rule.pricing)
}

fn normalize_model_name(model: &str) -> String {
    model
        .trim()
        .trim_start_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase()
}

fn pricing_model_name(model: &str) -> &str {
    match model {
        "gpt-3.5-turbo-0125" => "gpt-3.5-turbo",
        "gpt-4-0613" => "gpt-4",
        "gpt-4-turbo-2024-04-09" => "gpt-4-turbo",
        "gpt-4.1-2025-04-14" => "gpt-4.1",
        "gpt-4.1-mini-2025-04-14" => "gpt-4.1-mini",
        "gpt-4.1-nano-2025-04-14" => "gpt-4.1-nano",
        "gpt-4o-2024-08-06" => "gpt-4o",
        "gpt-4o-2024-11-20" => "gpt-4o",
        "gpt-4o-mini-2024-07-18" => "gpt-4o-mini",
        "gpt-5-2025-08-07" => "gpt-5",
        "gpt-5-mini-2025-08-07" => "gpt-5-mini",
        "gpt-5-nano-2025-08-07" => "gpt-5-nano",
        "gpt-5-pro-2025-10-06" => "gpt-5-pro",
        "gpt-5.1-2025-11-13" => "gpt-5.1",
        "gpt-5.2-2025-12-11" => "gpt-5.2",
        "gpt-5.2-pro-2025-12-11" => "gpt-5.2-pro",
        "gpt-5.4-2026-03-05" => "gpt-5.4",
        "gpt-5.4-mini-2026-03-17" => "gpt-5.4-mini",
        "gpt-5.4-nano-2026-03-17" => "gpt-5.4-nano",
        "gpt-5.4-pro-2026-03-05" => "gpt-5.4-pro",
        "gpt-5.5-2026-04-23" => "gpt-5.5",
        "gpt-5.5-pro-2026-04-23" => "gpt-5.5-pro",
        "gpt-daybreak-blue-latest" => "gpt-5.6-sol",
        "gpt-daybreak-red-latest" => "gpt-5.6-cyber",
        "o1-2024-12-17" => "o1",
        "o1-pro-2025-03-19" => "o1-pro",
        "o3-2025-04-16" => "o3",
        "o3-mini-2025-01-31" => "o3-mini",
        "o3-pro-2025-06-10" => "o3-pro",
        "o4-mini-2025-04-16" => "o4-mini",
        _ => model,
    }
}

pub(super) fn cache_write_rate(rates: TokenRates, percent: u32) -> Option<u128> {
    if let Some(ticks) = rates.cache_write_ticks {
        return Some(ticks);
    }
    if percent == 0 {
        return Some(0);
    }
    rates
        .input_ticks
        .checked_mul(u128::from(percent))?
        .checked_add(50)
        .map(|scaled| scaled / 100)
}

pub(crate) fn pricing_catalog() -> ProviderPricingCatalog {
    let price = |ticks: u128| -> Option<TokenPrice> {
        Decimal::from_scaled(ticks.checked_mul(1_000_000)?)
            .ok()?
            .canonical()
            .try_into()
            .ok()
    };
    PRICING_RULES
        .iter()
        .map(|rule| {
            let pricing = rule.pricing;
            let bands = [
                ("standard", pricing.standard),
                ("long_standard", pricing.long_standard),
            ]
            .into_iter()
            .filter(|(_, rates)| rates.is_configured())
            .filter_map(|(name, rates)| {
                Some((
                    name.to_owned(),
                    TokenPriceOverride {
                        input: price(rates.input_ticks)?,
                        output: price(rates.output_ticks)?,
                        cache_read: price(if rates.cache_read_ticks == 0 {
                            rates.input_ticks
                        } else {
                            rates.cache_read_ticks
                        })?,
                        // 内置表没有独立缓存写入费时，这部分 Token 原本按输入计费
                        cache_write: price(if pricing.cache_write_percent == 0 {
                            rates.input_ticks
                        } else {
                            cache_write_rate(rates, pricing.cache_write_percent)?
                        })?,
                    },
                ))
            })
            .collect();
            (
                rule.model.to_owned(),
                ModelPriceOverride {
                    multiplier_bps: 10_000,
                    bands,
                },
            )
        })
        .collect()
}

pub(crate) fn source_models() -> BTreeMap<String, PricingSourceModel> {
    PRICING_RULES
        .iter()
        .map(|rule| {
            (
                rule.model.to_owned(),
                PricingSourceModel {
                    provider: "openai".to_owned(),
                    model: rule.model.to_owned(),
                },
            )
        })
        .collect()
}
