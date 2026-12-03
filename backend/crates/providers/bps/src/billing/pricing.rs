//! BPS Token、缓存与长上下文费用计算，优先使用冻结的显式单价覆盖并回退内置参考价

use super::catalog::{self, TokenRates};
use gateway_core::metering::{
    CalculatedCostAmounts, CalculatedCostBreakdown, CalculatedCostRates, CurrencyCode, Decimal,
    ModelPriceOverride, Money, Usage,
};

pub(crate) fn calculate(
    model: &str,
    usage: &Usage,
    pricing: Option<&ModelPriceOverride>,
) -> Option<CalculatedCostBreakdown> {
    if let Some(pricing) = pricing {
        pricing.validate().ok()?;
    }
    // 缺失主计量不能当作免费；图片单独计价的语义尚未接入
    if usage.image_input_tokens.is_some_and(|value| value > 0)
        || usage.image_output_tokens.is_some_and(|value| value > 0)
    {
        return None;
    }
    let input_tokens = usage.input_tokens?;
    let output_tokens = usage.output_tokens?;
    let cached_input_tokens = usage.cached_input_tokens.unwrap_or_default();
    let cache_write_input_tokens = usage.cache_write_input_tokens.unwrap_or_default();
    if cached_input_tokens.checked_add(cache_write_input_tokens)? > input_tokens {
        return None;
    }

    let default = catalog::model_pricing(model);
    let long_context = input_tokens > catalog::LONG_CONTEXT_THRESHOLD;
    let uses_long = long_context
        && (default.is_some_and(|p| p.long_standard.is_configured() || p.unpriced_long_context)
            || pricing.is_some_and(|p| p.bands.contains_key("long_standard")));
    let band = if uses_long {
        "long_standard"
    } else {
        "standard"
    };
    let (rates, long_context_billing_applied) =
        if let Some(custom) = pricing.and_then(|p| p.bands.get(band)) {
            (
                TokenRates {
                    input_ticks: custom.input.ticks_per_token(),
                    output_ticks: custom.output.ticks_per_token(),
                    cache_read_ticks: custom.cache_read.ticks_per_token(),
                    cache_write_ticks: Some(custom.cache_write.ticks_per_token()),
                    explicit_cache: true,
                },
                uses_long,
            )
        } else {
            let default = default?;
            (
                default.rates(long_context)?,
                long_context && default.long_standard.is_configured(),
            )
        };

    let cache_write_percent = default.map_or(0, |pricing| pricing.cache_write_percent);
    let billed_cache_read = if rates.explicit_cache || rates.cache_read_ticks > 0 {
        cached_input_tokens
    } else {
        0
    };
    let cache_write_rate = catalog::cache_write_rate(rates, cache_write_percent)?;
    let billed_cache_write = if rates.explicit_cache || cache_write_rate > 0 {
        cache_write_input_tokens
    } else {
        0
    };
    let uncached_input = input_tokens
        .checked_sub(billed_cache_read)?
        .checked_sub(billed_cache_write)?;
    let input_ticks = u128::from(uncached_input).checked_mul(rates.input_ticks)?;
    let output_ticks = u128::from(output_tokens).checked_mul(rates.output_ticks)?;
    let cached_ticks = u128::from(billed_cache_read).checked_mul(rates.cache_read_ticks)?;
    let written_ticks = u128::from(billed_cache_write).checked_mul(cache_write_rate)?;
    let total = input_ticks
        .checked_add(output_ticks)?
        .checked_add(cached_ticks)?
        .checked_add(written_ticks)?;
    CalculatedCostBreakdown::new(
        CalculatedCostAmounts::new(
            usd(input_ticks)?,
            usd(output_ticks)?,
            usd(cached_ticks)?,
            usd(written_ticks)?,
            usd(total)?,
            usd(total)?,
        ),
        CalculatedCostRates::new(
            usd(rates.input_ticks.checked_mul(1_000_000)?)?,
            usd(rates.output_ticks.checked_mul(1_000_000)?)?,
            usd(rates.cache_read_ticks.checked_mul(1_000_000)?)?,
            usd(cache_write_rate.checked_mul(1_000_000)?)?,
        ),
        None,
        100,
    )
    .with_long_context_billing(long_context_billing_applied)
    .with_custom_multiplier(pricing.map_or(10_000, |p| p.multiplier_bps))
}

fn usd(ticks: u128) -> Option<Money> {
    Some(Money::new(
        Decimal::from_scaled(ticks).ok()?,
        CurrencyCode::new("USD").ok()?,
    ))
}
