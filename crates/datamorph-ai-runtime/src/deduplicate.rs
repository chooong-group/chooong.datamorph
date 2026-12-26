use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::num::NonZeroU32;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;
use std::time::Instant;

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, Provider, ProviderFuture, Request, Response, Usage,
};
use futures_timer::Delay;
use futures_util::future::{BoxFuture, FutureExt, Shared};

use crate::response_reuse::{normalize, rebind, request_key};

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    request: Vec<u8>,
    max_records: NonZeroU32,
    max_request_bytes: NonZeroU32,
    max_response_bytes: NonZeroU32,
}

struct Completion {
    response: Response,
    usage_claimed: AtomicBool,
}

type SharedCall = Shared<BoxFuture<'static, Result<Arc<Completion>, ErrorCode>>>;
type Flights = Mutex<BTreeMap<Arc<Key>, Weak<Flight>>>;

struct Flight {
    key: Arc<Key>,
    flights: Arc<Flights>,
    call: SharedCall,
}

impl Flight {
    fn unregister(&self) {
        if let Ok(mut flights) = self.flights.lock()
            && flights
                .get(&self.key)
                .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self))
        {
            flights.remove(&self.key);
        }
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        self.unregister();
    }
}

/// Share concurrent equivalent calls within one tenant and provider registration.
pub struct DeduplicatingProvider<P> {
    upstream: Arc<P>,
    max_in_flight: NonZeroU32,
    flights: Arc<Flights>,
}

impl<P: Provider + 'static> DeduplicatingProvider<P> {
    pub fn new(upstream: P, max_in_flight: NonZeroU32) -> Self {
        Self {
            upstream: Arc::new(upstream),
            max_in_flight,
            flights: Arc::default(),
        }
    }

    fn join(
        &self,
        key: Key,
        request: &Request,
        limits: Limits,
        deadline: Instant,
    ) -> Result<Arc<Flight>, ErrorCode> {
        let mut flights = self
            .flights
            .lock()
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        if let Some(flight) = flights.get(&key).and_then(Weak::upgrade) {
            return Ok(flight);
        }
        // A last waiter may be waiting to acquire this lock in Drop.
        flights.retain(|_, flight| flight.strong_count() != 0);
        if flights.len() >= self.max_in_flight.get() as usize {
            return Err(ErrorCode::BudgetExceeded);
        }
        let key = Arc::new(key);
        let upstream = self.upstream.clone();
        let request = request.clone();
        let call = async move {
            let mut response =
                before_deadline(upstream.invoke(&request, limits, deadline), deadline).await?;
            response.validate_for(&request, limits)?;
            normalize(&mut response, &request);
            Ok(Arc::new(Completion {
                response,
                usage_claimed: AtomicBool::new(false),
            }))
        }
        .boxed()
        .shared();
        let flight = Arc::new(Flight {
            key: key.clone(),
            flights: self.flights.clone(),
            call,
        });
        flights.insert(key, Arc::downgrade(&flight));
        Ok(flight)
    }
}

impl<P: Provider + 'static> Provider for DeduplicatingProvider<P> {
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
            request.validate(limits)?;
            let key = Key {
                request: request_key(request)?,
                max_records: limits.max_records,
                max_request_bytes: limits.max_request_bytes,
                max_response_bytes: limits.max_response_bytes,
            };
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            let flight = self.join(key, request, limits, deadline)?;
            let completed = before_deadline(flight.call.clone(), deadline).await;
            if flight.call.peek().is_some() {
                flight.unregister();
            }
            let completed = completed?;
            let mut response = completed.response.clone();
            rebind(&mut response, request)?;
            response.validate_for(request, limits)?;
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            if completed.usage_claimed.swap(true, Ordering::Relaxed) {
                response.usage = Some(Usage {
                    input_tokens: 0,
                    output_tokens: 0,
                });
            }
            Ok(response)
        })
    }
}

async fn before_deadline<T>(
    work: impl Future<Output = Result<T, ErrorCode>>,
    deadline: Instant,
) -> Result<T, ErrorCode> {
    let mut work = pin!(work);
    let mut timer = None;
    poll_fn(|context| {
        if Instant::now() >= deadline {
            return Poll::Ready(Err(ErrorCode::Timeout));
        }
        if let Poll::Ready(result) = work.as_mut().poll(context) {
            return Poll::Ready(if Instant::now() >= deadline {
                Err(ErrorCode::Timeout)
            } else {
                result
            });
        }
        let timer = timer
            .get_or_insert_with(|| Delay::new(deadline.saturating_duration_since(Instant::now())));
        Pin::new(timer)
            .poll(context)
            .map(|()| Err(ErrorCode::Timeout))
    })
    .await
}
