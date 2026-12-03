//! 验证 BPS 内置参考价、显式覆盖、长上下文与缺失缓存字段的计费边界

use gateway_admin::{
    model::observability::{CurrencyCost, ProviderBillingInput},
    ports::{pricing::PricingCatalogSource, provider::ProviderUsagePricingInput},
};
use gateway_core::metering::{ModelPriceOverride, Usage};
use serde_json::json;

#[test]
fn builtin_catalog_and_source_align_with_openai_text_models() {
    let provider = provider_bps::initialize(Default::default(), crate::support::ports())
        .unwrap()
        .admin;
    assert_eq!(
        provider.supported_pricing_bands(),
        &["standard", "long_standard"]
    );
    let catalog = provider.pricing_catalog();
    assert!(catalog.contains_key("gpt-6.2-sol"));
    assert!(catalog.contains_key("gpt-6.2-astra"));
    assert!(catalog["gpt-6.2-sol"].bands.contains_key("standard"));
    assert!(catalog["gpt-6.2-sol"].bands.contains_key("long_standard"));

    let PricingCatalogSource::References(references) = provider.pricing_source() else {
        panic!("BPS pricing source must reference OpenAI models");
    };
    assert_eq!(references["gpt-6.2-sol"].provider, "openai");
    assert_eq!(references["gpt-6.2-sol"].model, "gpt-6.2-sol");
}

#[test]
fn builtin_prices_handle_missing_cache_fields_long_context_and_historical_billing() {
    let provider = provider_bps::initialize(Default::default(), crate::support::ports())
        .unwrap()
        .admin;
    // 标准区间且响应省略 cache_write_tokens
    let standard = ProviderUsagePricingInput {
        upstream_model_id: "gpt-6.2-sol".into(),
        service_tier: None,
        usage: Usage {
            input_tokens: Some(200_000),
            output_tokens: Some(10_000),
            cached_input_tokens: Some(100_000),
            cache_write_input_tokens: None,
            ..Usage::new()
        },
    };
    let cost = provider
        .evaluate_usage_pricing(&standard, None)
        .unwrap()
        .unwrap();
    // 100k uncached * $2/M = $0.2, 100k cached * $0.1/M = $0.01, 10k output * $10/M = $0.1
    assert_eq!(cost.total_amount().amount().canonical(), "0.31");
    assert!(!cost.long_context_billing_applied());

    // 超过 272k 输入切换到长上下文档位（且省略缓存读取与写入字段）
    let long = ProviderUsagePricingInput {
        upstream_model_id: "gpt-6.2-sol".into(),
        service_tier: None,
        usage: Usage {
            input_tokens: Some(300_000),
            output_tokens: Some(10_000),
            cached_input_tokens: None,
            cache_write_input_tokens: None,
            ..Usage::new()
        },
    };
    let long_cost = provider
        .evaluate_usage_pricing(&long, None)
        .unwrap()
        .unwrap();
    // 300k * $4/M = $1.2, 10k * $15/M = $0.15
    assert_eq!(long_cost.total_amount().amount().canonical(), "1.35");
    assert!(long_cost.long_context_billing_applied());

    // 历史计费拆分核对总额一致时返回明细，不一致或非默认档位返回 None
    let historical = provider
        .calculated_billing(&ProviderBillingInput {
            upstream_model_id: "gpt-6.2-sol".into(),
            service_tier: None,
            input_tokens: Some(200_000),
            output_tokens: Some(10_000),
            cached_input_tokens: Some(100_000),
            cache_write_input_tokens: None,
            total: CurrencyCost {
                currency: "USD".into(),
                amount: "0.31".parse().unwrap(),
            },
        })
        .unwrap()
        .unwrap();
    assert_eq!(historical.input_amount.amount.as_str(), "0.2");
    assert_eq!(historical.cache_read_amount.amount.as_str(), "0.01");
    assert_eq!(historical.output_amount.amount.as_str(), "0.1");

    let unsupported_tier = ProviderUsagePricingInput {
        service_tier: Some("fast".into()),
        ..standard
    };
    assert!(
        provider
            .evaluate_usage_pricing(&unsupported_tier, None)
            .unwrap()
            .is_none()
    );
}

#[test]
fn explicit_prices_preserve_cache_costs_and_reject_invalid_usage() {
    let provider = provider_bps::initialize(Default::default(), crate::support::ports())
        .unwrap()
        .admin;
    let mut input = ProviderUsagePricingInput {
        upstream_model_id: "gpt-test".into(),
        service_tier: None,
        usage: Usage {
            input_tokens: Some(1_000_000),
            output_tokens: Some(100_000),
            cached_input_tokens: Some(200_000),
            cache_write_input_tokens: Some(100_000),
            ..Usage::new()
        },
    };
    let pricing: ModelPriceOverride = serde_json::from_value(json!({
        "multiplierBps": 15000,
        "bands": {"standard": {"input":"2", "output":"10", "cacheRead":"0.5", "cacheWrite":"3"}}
    }))
    .unwrap();
    assert!(
        provider
            .evaluate_usage_pricing(&input, None)
            .unwrap()
            .is_none()
    );
    let cost = provider
        .evaluate_usage_pricing(&input, Some(&pricing))
        .unwrap()
        .unwrap();
    assert_eq!(cost.total_amount().amount().canonical(), "4.2");
    assert_eq!(cost.input_amount().amount().canonical(), "2.1");
    assert_eq!(cost.cache_read_amount().amount().canonical(), "0.15");
    assert_eq!(cost.custom_multiplier_bps(), 15000);

    input.usage.cached_input_tokens = Some(1_000_001);
    assert!(
        provider
            .evaluate_usage_pricing(&input, Some(&pricing))
            .unwrap()
            .is_none()
    );
    input.usage.cached_input_tokens = Some(0);
    input.usage.image_input_tokens = Some(1);
    assert!(
        provider
            .evaluate_usage_pricing(&input, Some(&pricing))
            .unwrap()
            .is_none()
    );
    input.usage.image_input_tokens = None;
    input.usage.input_tokens = None;
    assert!(
        provider
            .evaluate_usage_pricing(&input, Some(&pricing))
            .unwrap()
            .is_none()
    );
}
