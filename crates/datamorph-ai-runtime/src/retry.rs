use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use datamorph_ai_contract::{Capabilities, ErrorCode, Limits, Provider, ProviderFuture, Request};
use futures_timer::Delay;

#[derive(Clone, Copy)]
pub struct RetryPolicy {
    /// Total number of attempts, including the initial call.
    pub max_attempts: NonZeroU32,
    /// Initial jitter ceiling, bounded by the maximum.
    pub initial_backoff_ms: NonZeroU32,
    pub max_backoff_ms: NonZeroU32,
}

/// Opt-in retry for a provider whose batch-level rate limit proves rejection before execution.
pub struct RetryProvider<P> {
    upstream: P,
    policy: RetryPolicy,
    telemetry: Option<std::sync::Arc<crate::Observability>>,
}

impl<P: Provider> RetryProvider<P> {
    pub fn new(upstream: P, policy: RetryPolicy) -> Self {
        Self {
            upstream,
            policy,
            telemetry: None,
        }
    }

    pub fn with_observability(mut self, telemetry: std::sync::Arc<crate::Observability>) -> Self {
        self.telemetry = Some(telemetry);
        self
    }
}

impl<P: Provider> Provider for RetryProvider<P> {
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
            let maximum = self.policy.max_backoff_ms.get();
            let mut ceiling = self.policy.initial_backoff_ms.get().min(maximum);
            let mut attempts_left = self.policy.max_attempts.get();
            let mut retry = false;
            loop {
                if Instant::now() >= deadline {
                    return Err(ErrorCode::Timeout);
                }
                if retry && let Some(telemetry) = &self.telemetry {
                    telemetry.retry();
                }
                let result = self.upstream.invoke(request, limits, deadline).await;
                let now = Instant::now();
                if now >= deadline {
                    return Err(ErrorCode::Timeout);
                }
                if !matches!(result, Err(ErrorCode::RateLimit)) {
                    return result;
                }
                attempts_left -= 1;
                if attempts_left == 0 {
                    return Err(ErrorCode::RetryExhausted);
                }
                let random = getrandom::u64().map_err(|_| ErrorCode::RateLimit)?;
                let floor = ceiling.div_ceil(2);
                let delay = Duration::from_millis(
                    u64::from(floor) + random % u64::from(ceiling - floor + 1),
                );
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(ErrorCode::Timeout);
                }
                if delay >= remaining {
                    return Err(ErrorCode::RetryExhausted);
                }
                Delay::new(delay).await;
                retry = true;
                ceiling = ceiling.saturating_mul(2).min(maximum);
            }
        })
    }
}
