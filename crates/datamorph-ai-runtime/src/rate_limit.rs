use std::collections::VecDeque;
use std::num::NonZeroU32;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use datamorph_ai_contract::{Capabilities, ErrorCode, Limits, Provider, ProviderFuture, Request};

#[derive(Clone, Copy)]
pub struct RateLimitPolicy {
    pub max_requests: NonZeroU32,
    pub window_ms: NonZeroU32,
}

impl RateLimitPolicy {
    fn record_start(self, starts: &mut VecDeque<Instant>, now: Instant) -> Result<(), ErrorCode> {
        let window = Duration::from_millis(u64::from(self.window_ms.get()));
        while starts
            .front()
            .is_some_and(|start| now.duration_since(*start) >= window)
        {
            starts.pop_front();
        }
        if starts.len() >= self.max_requests.get() as usize {
            return Err(ErrorCode::RateLimit);
        }
        starts.push_back(now);
        Ok(())
    }
}

/// Limit invocation starts in a rolling window for this provider registration.
pub struct RateLimitedProvider<P> {
    upstream: P,
    policy: RateLimitPolicy,
    starts: Mutex<VecDeque<Instant>>,
}

impl<P: Provider> RateLimitedProvider<P> {
    pub fn new(upstream: P, policy: RateLimitPolicy) -> Self {
        Self {
            upstream,
            policy,
            starts: Mutex::new(VecDeque::new()),
        }
    }

    fn admit(&self, deadline: Instant) -> Result<(), ErrorCode> {
        let mut starts = self
            .starts
            .lock()
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        let now = Instant::now();
        if now >= deadline {
            return Err(ErrorCode::Timeout);
        }
        self.policy.record_start(&mut starts, now)
    }
}

impl<P: Provider> Provider for RateLimitedProvider<P> {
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
            self.admit(deadline)?;
            self.upstream.invoke(request, limits, deadline).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_start_expires_at_its_own_rolling_window_boundary() {
        let policy = RateLimitPolicy {
            max_requests: NonZeroU32::new(2).unwrap(),
            window_ms: NonZeroU32::new(100).unwrap(),
        };
        let epoch = Instant::now();
        let mut starts = VecDeque::new();
        for (elapsed_ms, expected) in [
            (0, Ok(())),
            (50, Ok(())),
            (99, Err(ErrorCode::RateLimit)),
            (100, Ok(())),
            (149, Err(ErrorCode::RateLimit)),
            (150, Ok(())),
        ] {
            assert_eq!(
                policy.record_start(&mut starts, epoch + Duration::from_millis(elapsed_ms)),
                expected,
                "{elapsed_ms} ms"
            );
        }
    }
}
