//! BPS 管理能力复用宿主账号事务、导入与连接测试合同

use crate::{
    BpsError,
    credential::{Credential, import_documents},
    provider::BpsProvider,
};
use async_trait::async_trait;
use chrono::Utc;
use gateway_admin::{
    model::{
        accounts::{AccountRecord, ProviderAccountCapabilities},
        observability::{
            CalculatedBillingBreakdown, CurrencyCost, DashboardWireProfile, DecimalAmount,
            ProviderBillingInput,
        },
        provider_credentials::{
            AuthorizationStarted, CompleteAuthorization, PendingAuthorizationMutation,
            PrepareCredentialImport, PrepareCredentialRefresh, PrepareCredentialRotation,
            PreparedAuthorizationCommit, PreparedCredentialImport, PreparedCredentialRotation,
            ProviderDocument, ProviderExport, ProviderExportCredentialInput, ProviderModel,
            ProviderModels, ProviderQuota, ProviderQuotaReadRequest, ProviderQuotaRequest,
        },
    },
    ports::provider::{ProviderAdmin, ProviderAdminError},
};
use gateway_core::{
    account::{OpaqueProviderData, ProviderAccountId},
    operation::{GenerateRequest, Operation, ProtocolPayload},
    routing::{ProviderKind, UpstreamModelId},
};
use serde_json::{Value, json};

#[async_trait]
impl ProviderAdmin for BpsProvider {
    fn provider_kind(&self) -> &ProviderKind {
        &self.kind
    }
    fn is_direct_account(&self, authentication_kind: &str) -> bool {
        authentication_kind == "oauth"
    }
    fn account_capabilities(
        &self,
        _account_id: &ProviderAccountId,
        authentication_kind: &str,
    ) -> ProviderAccountCapabilities {
        let oauth = authentication_kind == "oauth";
        ProviderAccountCapabilities {
            quota: oauth,
            quota_refresh: oauth,
            ..ProviderAccountCapabilities::default()
        }
    }
    fn peer_model_eligible(&self, _account: &AccountRecord, _model: &str) -> Option<bool> {
        None
    }
    async fn account_unavailable(&self, id: &ProviderAccountId) {
        self.catalogs
            .write()
            .expect("BPS catalog lock poisoned")
            .remove(id);
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    async fn account_facts_changed(&self, ids: &[ProviderAccountId]) {
        let mut catalogs = self.catalogs.write().expect("BPS catalog lock poisoned");
        for id in ids {
            catalogs.remove(id);
        }
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    async fn connection_test_operation(
        &self,
        model: &UpstreamModelId,
        input: &str,
    ) -> Result<Operation, ProviderAdminError> {
        let body = json!({"model":model.as_str(),"input":input,"stream":true});
        let payload = ProtocolPayload::json_object(
            gateway_protocol::openai::OPENAI_PROTOCOL,
            body.as_object().expect("JSON object").clone(),
        )
        .map_err(|_| BpsError::Protocol.admin())?;
        Ok(Operation::Generate(GenerateRequest::from_protocol_payload(
            payload,
        )))
    }
    fn dashboard_wire_profile(&self) -> Option<DashboardWireProfile> {
        None
    }
    fn supported_pricing_bands(&self) -> &'static [&'static str] {
        crate::billing::SUPPORTED_PRICING_BANDS
    }
    fn pricing_catalog(&self) -> gateway_admin::model::pricing::ProviderPricingCatalog {
        crate::billing::pricing_catalog()
    }
    fn pricing_source(&self) -> gateway_admin::ports::pricing::PricingCatalogSource {
        gateway_admin::ports::pricing::PricingCatalogSource::References(
            crate::billing::source_models(),
        )
    }
    fn calculated_billing(
        &self,
        input: &ProviderBillingInput,
    ) -> Result<Option<CalculatedBillingBreakdown>, ProviderAdminError> {
        if !is_default_service_tier(input.service_tier.as_deref()) {
            return Ok(None);
        }
        let (Some(input_tokens), Some(output_tokens)) = (input.input_tokens, input.output_tokens)
        else {
            return Ok(None);
        };
        let usage = gateway_core::metering::Usage {
            input_tokens: Some(input_tokens),
            output_tokens: Some(output_tokens),
            cached_input_tokens: Some(input.cached_input_tokens.unwrap_or_default()),
            cache_write_input_tokens: Some(input.cache_write_input_tokens.unwrap_or_default()),
            ..gateway_core::metering::Usage::new()
        };
        let Some(breakdown) = crate::billing::calculate(&input.upstream_model_id, &usage, None)
        else {
            return Ok(None);
        };
        let total_amount = currency_cost(breakdown.total_amount())?;
        if total_amount != input.total {
            return Ok(None);
        }
        Ok(Some(CalculatedBillingBreakdown {
            // 历史总额只能核对费用拆分，不能证明当时保存过长上下文标记
            long_context_billing_applied: false,
            image: None,
            custom_multiplier_bps: breakdown.custom_multiplier_bps(),
            input_amount: currency_cost(breakdown.input_amount())?,
            output_amount: currency_cost(breakdown.output_amount())?,
            cache_read_amount: currency_cost(breakdown.cache_read_amount())?,
            cache_write_amount: currency_cost(breakdown.cache_write_amount())?,
            standard_amount: currency_cost(breakdown.standard_amount())?,
            total_amount,
            input_price_per_million: currency_cost(breakdown.input_price_per_million())?,
            output_price_per_million: currency_cost(breakdown.output_price_per_million())?,
            cache_read_price_per_million: currency_cost(breakdown.cache_read_price_per_million())?,
            cache_write_price_per_million: currency_cost(
                breakdown.cache_write_price_per_million(),
            )?,
            service_tier: breakdown.service_tier().map(str::to_owned),
            multiplier_percent: breakdown.multiplier_percent(),
        }))
    }
    fn evaluate_usage_pricing(
        &self,
        input: &gateway_admin::ports::provider::ProviderUsagePricingInput,
        pricing: Option<&gateway_core::metering::ModelPriceOverride>,
    ) -> Result<Option<gateway_core::metering::CalculatedCostBreakdown>, ProviderAdminError> {
        if !is_default_service_tier(input.service_tier.as_deref()) {
            return Ok(None);
        }
        Ok(crate::billing::calculate(
            &input.upstream_model_id,
            &input.usage,
            pricing,
        ))
    }
    async fn prepare_import(
        &self,
        command: PrepareCredentialImport,
    ) -> Result<PreparedCredentialImport, ProviderAdminError> {
        let document = command.document.expose_to_provider().expose_to_provider();
        let mut credentials = Vec::new();
        let documents = import_documents(document).map_err(BpsError::admin)?;
        for item in documents {
            let credential = Credential::parse(item).map_err(BpsError::admin)?;
            if credential
                .expires_at()
                .is_some_and(|expires| expires <= Utc::now())
            {
                return Err(BpsError::CredentialExpired.admin());
            }
            self.fetch_catalog(&credential, command.default_outbound_proxy.as_ref())
                .await
                .map_err(BpsError::admin)?;
            let name = item.get("name").and_then(Value::as_str).unwrap_or_default();
            let mut prepared = credential.prepare(name).map_err(BpsError::admin)?;
            prepared.outbound_proxy = command.default_outbound_proxy.clone();
            credentials.push(prepared);
        }
        Ok(PreparedCredentialImport {
            provider_kind: self.kind.clone(),
            credentials,
        })
    }
    async fn start_authorization(
        &self,
        pending: PendingAuthorizationMutation,
    ) -> Result<AuthorizationStarted, ProviderAdminError> {
        self.start_oauth(pending).await.map_err(BpsError::admin)
    }
    async fn complete_authorization(
        &self,
        command: CompleteAuthorization,
    ) -> Result<PreparedAuthorizationCommit, ProviderAdminError> {
        self.complete_oauth(command).await.map_err(BpsError::admin)
    }
    async fn prepare_rotation(
        &self,
        command: PrepareCredentialRotation,
    ) -> Result<PreparedCredentialRotation, ProviderAdminError> {
        let material = command
            .provider_material
            .expose_to_provider()
            .expose_to_provider();
        if material.contains_key("transport") {
            return self
                .prepare_connection_update(&command.account, material)
                .await
                .map_err(BpsError::admin);
        }
        let credential = Credential::parse(
            command
                .provider_material
                .expose_to_provider()
                .expose_to_provider(),
        )
        .map_err(BpsError::admin)?;
        self.fetch_catalog(&credential, command.account.effective_outbound_proxy())
            .await
            .map_err(BpsError::admin)?;
        self.prepare_replacement(&command.account, &credential, false)
            .await
            .map_err(BpsError::admin)
    }
    async fn prepare_refresh(
        &self,
        command: PrepareCredentialRefresh,
    ) -> Result<PreparedCredentialRotation, ProviderAdminError> {
        self.refresh_for_admin(&command.account)
            .await
            .map_err(BpsError::admin)
    }
    async fn account_configuration(
        &self,
        account_id: &ProviderAccountId,
    ) -> Result<Option<ProviderDocument>, ProviderAdminError> {
        let loaded = self
            .ports
            .accounts()
            .load_current_credential(account_id)
            .await
            .map_err(|_| BpsError::Unavailable.admin())?;
        if loaded.account.provider() != &self.kind
            || loaded.account.authentication_kind() != "oauth"
        {
            return Err(BpsError::Credential.admin());
        }
        let credential =
            Credential::parse(loaded.credential.expose_to_provider()).map_err(BpsError::admin)?;
        Ok(Some(credential.configuration(&self.config)))
    }
    async fn quota(
        &self,
        request: ProviderQuotaRequest,
    ) -> Result<ProviderQuota, ProviderAdminError> {
        let account = self
            .ports
            .accounts()
            .get_account(&request.account_id)
            .await
            .map_err(|_| BpsError::Unavailable.admin())?
            .filter(|account| account.provider() == &self.kind)
            .ok_or_else(|| BpsError::Credential.admin())?;
        let quota = if request.refresh {
            self.refresh_quota(&account).await
        } else {
            self.read_quota(&account).await
        }
        .map_err(BpsError::admin)?;
        Ok(quota)
    }
    async fn read_quotas(
        &self,
        requests: &[ProviderQuotaReadRequest<'_>],
    ) -> Vec<Result<ProviderQuota, ProviderAdminError>> {
        self.read_account_quotas(requests).await
    }
    async fn models(
        &self,
        id: &ProviderAccountId,
        refresh: bool,
    ) -> Result<ProviderModels, ProviderAdminError> {
        let account = self
            .ports
            .accounts()
            .get_account(id)
            .await
            .map_err(|_| BpsError::Unavailable.admin())?
            .filter(|account| account.provider() == &self.kind)
            .ok_or_else(|| BpsError::Credential.admin())?;
        let catalog = self
            .account_catalog(&account, refresh)
            .await
            .map_err(BpsError::admin)?;
        let models = catalog
            .models
            .into_iter()
            .map(|(id, name, _)| {
                Ok(ProviderModel {
                    id: UpstreamModelId::new(id).map_err(|_| BpsError::Protocol.admin())?,
                    name,
                })
            })
            .collect::<Result<Vec<_>, ProviderAdminError>>()?;
        Ok(ProviderModels {
            models,
            observed_at: Some(Utc::now()),
        })
    }
    async fn export_credentials(
        &self,
        credentials: Vec<ProviderExportCredentialInput>,
    ) -> Result<ProviderExport, ProviderAdminError> {
        let mut ids = Vec::new();
        let mut accounts = Vec::new();
        for entry in credentials {
            if entry.account.provider_kind != self.kind {
                return Err(BpsError::Credential.admin());
            }
            let credential = Credential::parse(
                entry
                    .provider_material
                    .expose_to_provider()
                    .expose_to_provider(),
            )
            .map_err(BpsError::admin)?;
            ids.push(
                ProviderAccountId::new(entry.account.id)
                    .map_err(|_| BpsError::Credential.admin())?,
            );
            accounts.push(json!({"name":entry.account.name,"provider":"bps","credentials":credential.material()}));
        }
        let document = json!({"provider":"bps","accounts":accounts})
            .as_object()
            .expect("JSON object")
            .clone();
        Ok(ProviderExport {
            provider_kind: self.kind.clone(),
            account_ids: ids,
            document: ProviderDocument::new(OpaqueProviderData::new(document)),
        })
    }
}

fn is_default_service_tier(service_tier: Option<&str>) -> bool {
    matches!(
        service_tier.map(str::trim),
        None | Some("" | "default" | "standard")
    )
}

fn currency_cost(money: gateway_core::metering::Money) -> Result<CurrencyCost, ProviderAdminError> {
    Ok(CurrencyCost {
        currency: money.currency().as_str().to_owned(),
        amount: money
            .amount()
            .to_string()
            .parse::<DecimalAmount>()
            .map_err(|_| BpsError::Protocol.admin())?,
    })
}
