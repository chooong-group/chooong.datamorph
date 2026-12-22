use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use datamorph_ai_contract::{Capabilities, ErrorCode, Limits, Provider, ProviderFuture, Request};

#[derive(Clone, Copy)]
pub struct CircuitBreakerPolicy {
    pub failure_threshold: NonZeroU32,
    pub cooldown_ms: NonZeroU32,
}

/// An opt-in circuit breaker shared by calls through this provider registration.
pub struct CircuitBreakerProvider<P> {
    upstream: P,
    policy: CircuitBreakerPolicy,
    state: Mutex<State>,
}

enum State {
    // A recovered circuit gets a new identity so late calls cannot affect it.
    Closed { generation: Arc<()>, failures: u32 },
    Open { since: Instant },
    HalfOpen,
}

impl State {
    fn closed() -> Self {
        Self::Closed {
            generation: Arc::new(()),
            failures: 0,
        }
    }
}

enum Admission {
    Closed(Arc<()>),
    Probe,
}

enum Health {
    Responsive,
    Unavailable,
    Unknown,
}

struct Attempt<'a> {
    state: &'a Mutex<State>,
    threshold: NonZeroU32,
    deadline: Instant,
    admission: Option<Admission>,
}

impl Attempt<'_> {
    fn record(&mut self, health: Health) {
        let Some(admission) = self.admission.take() else {
            return;
        };
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        match (&mut *state, admission) {
            (
                State::Closed {
                    generation,
                    failures,
                },
                Admission::Closed(previous),
            ) if Arc::ptr_eq(generation, &previous) => match health {
                Health::Responsive => *failures = 0,
                Health::Unavailable => {
                    *failures += 1;
                    if *failures >= self.threshold.get() {
                        *state = State::Open {
                            since: Instant::now(),
                        };
                    }
                }
                Health::Unknown => {}
            },
            (State::HalfOpen, Admission::Probe) => {
                *state = match health {
                    Health::Responsive => State::closed(),
                    Health::Unavailable | Health::Unknown => State::Open {
                        since: Instant::now(),
                    },
                };
            }
            _ => {}
        }
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        // The gate can time out by dropping us instead of receiving an upstream error.
        self.record(if Instant::now() >= self.deadline {
            Health::Unavailable
        } else {
            Health::Unknown
        });
    }
}

impl<P: Provider> CircuitBreakerProvider<P> {
    pub fn new(upstream: P, policy: CircuitBreakerPolicy) -> Self {
        Self {
            upstream,
            policy,
            state: Mutex::new(State::closed()),
        }
    }

    fn admit(&self, deadline: Instant) -> Result<Attempt<'_>, ErrorCode> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        let now = Instant::now();
        if now >= deadline {
            return Err(ErrorCode::Timeout);
        }
        let cooldown = Duration::from_millis(u64::from(self.policy.cooldown_ms.get()));
        let admission = match &*state {
            State::Closed { generation, .. } => Admission::Closed(generation.clone()),
            State::Open { since } if now.duration_since(*since) >= cooldown => {
                *state = State::HalfOpen;
                Admission::Probe
            }
            State::Open { .. } | State::HalfOpen => return Err(ErrorCode::ProviderUnavailable),
        };
        Ok(Attempt {
            state: &self.state,
            threshold: self.policy.failure_threshold,
            deadline,
            admission: Some(admission),
        })
    }
}

impl<P: Provider> Provider for CircuitBreakerProvider<P> {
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
            let mut attempt = self.admit(deadline)?;
            let result = self.upstream.invoke(request, limits, deadline).await;
            if Instant::now() >= deadline {
                attempt.record(Health::Unavailable);
                return Err(ErrorCode::Timeout);
            }
            attempt.record(match &result {
                Ok(_) => Health::Responsive,
                Err(ErrorCode::ProviderUnavailable | ErrorCode::Timeout) => Health::Unavailable,
                Err(_) => Health::Unknown,
            });
            result
        })
    }
}
