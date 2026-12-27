use std::sync::{Arc, Mutex};
use std::time::Instant;

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, Provider, ProviderFuture, Request, Usage,
};

#[derive(Clone, Copy)]
pub struct BudgetAllowance {
    pub tokens: u64,
    /// Trillionths of the ledger's currency unit.
    pub cost_pico: u128,
}

/// Prices in millionths of the ledger's currency unit per million tokens.
#[derive(Clone, Copy)]
pub struct TokenPrices {
    pub currency: [u8; 3],
    pub input: u64,
    pub output: u64,
}

impl TokenPrices {
    pub(crate) fn charge(self, usage: Usage) -> BudgetAllowance {
        BudgetAllowance {
            tokens: u64::from(usage.input_tokens) + u64::from(usage.output_tokens),
            cost_pico: u128::from(usage.input_tokens) * u128::from(self.input)
                + u128::from(usage.output_tokens) * u128::from(self.output),
        }
    }
}

/// In-memory allowance that a host may share across provider registrations.
pub struct ProviderBudget {
    currency: [u8; 3],
    // Unknown or excessive usage can never restore spending capacity.
    remaining: Mutex<Option<BudgetAllowance>>,
}

impl ProviderBudget {
    pub fn new(currency: [u8; 3], allowance: BudgetAllowance) -> Result<Self, ErrorCode> {
        if !currency.iter().all(u8::is_ascii_uppercase) {
            return Err(ErrorCode::SecurityViolation);
        }
        Ok(Self {
            currency,
            remaining: Mutex::new(Some(allowance)),
        })
    }

    pub fn currency(&self) -> [u8; 3] {
        self.currency
    }

    fn reserve(&self, charge: BudgetAllowance, deadline: Instant) -> Result<(), ErrorCode> {
        let mut state = self
            .remaining
            .lock()
            .map_err(|_| ErrorCode::BudgetExceeded)?;
        if Instant::now() >= deadline {
            return Err(ErrorCode::Timeout);
        }
        let remaining = state.as_mut().ok_or(ErrorCode::BudgetExceeded)?;
        if charge.tokens > remaining.tokens || charge.cost_pico > remaining.cost_pico {
            return Err(ErrorCode::BudgetExceeded);
        }
        remaining.tokens -= charge.tokens;
        remaining.cost_pico -= charge.cost_pico;
        Ok(())
    }

    fn settle(
        &self,
        reserved: BudgetAllowance,
        actual: Option<BudgetAllowance>,
    ) -> Result<(), ErrorCode> {
        let mut state = self
            .remaining
            .lock()
            .map_err(|_| ErrorCode::BudgetExceeded)?;
        let remaining = state.as_mut().ok_or(ErrorCode::BudgetExceeded)?;
        let Some(actual) = actual else {
            *state = None;
            return Err(ErrorCode::BudgetExceeded);
        };
        remaining.tokens += reserved.tokens - actual.tokens;
        remaining.cost_pico += reserved.cost_pico - actual.cost_pico;
        Ok(())
    }
}

/// Reserve a conservative upper bound for each invocation of a trusted adapter.
/// The adapter must enforce both per-attempt token ceilings and report all billable usage.
pub struct BudgetedProvider<P> {
    upstream: P,
    budget: Arc<ProviderBudget>,
    prices: TokenPrices,
    token_ceiling: Usage,
}

impl<P: Provider> BudgetedProvider<P> {
    pub fn new(
        upstream: P,
        budget: Arc<ProviderBudget>,
        prices: TokenPrices,
        token_ceiling: Usage,
    ) -> Result<Self, ErrorCode> {
        if prices.currency != budget.currency() {
            return Err(ErrorCode::SecurityViolation);
        }
        Ok(Self {
            upstream,
            budget,
            prices,
            token_ceiling,
        })
    }
}

impl<P: Provider> Provider for BudgetedProvider<P> {
    fn capabilities(&self) -> &Capabilities {
        self.upstream.capabilities()
    }

    fn invoke<'a>(
        &'a self,
        request: &'a Request,
        limits: Limits,
        deadline: Instant,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            let reserved = self.prices.charge(self.token_ceiling);
            self.budget.reserve(reserved, deadline)?;
            // Debiting before awaiting keeps the reservation charged if the future is dropped.
            let response = self.upstream.invoke(request, limits, deadline).await?;
            response.validate_for(request, limits)?;
            if let Some(usage) = response.usage {
                let within_ceiling = usage.input_tokens <= self.token_ceiling.input_tokens
                    && usage.output_tokens <= self.token_ceiling.output_tokens;
                self.budget
                    .settle(reserved, within_ceiling.then(|| self.prices.charge(usage)))?;
            }
            Ok(response)
        })
    }
}
