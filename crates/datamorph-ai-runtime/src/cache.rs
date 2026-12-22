use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, Outcome, Provider, ProviderFuture, Request, Response, Usage,
};

#[derive(Clone, Copy)]
pub struct CachePolicy {
    pub ttl_ms: NonZeroU32,
    pub max_entries: NonZeroU32,
    /// Total serialized request keys and responses, excluding container overhead.
    pub max_bytes: NonZeroU32,
}

/// One private in-memory cache for a single tenant and fixed provider configuration.
pub struct CachedProvider<P> {
    upstream: P,
    policy: CachePolicy,
    cache: Mutex<Cache>,
}

#[derive(Default)]
struct Cache {
    entries: VecDeque<Entry>,
    bytes: usize,
}

struct Entry {
    key: Vec<u8>,
    response: Arc<[u8]>,
    inserted: Instant,
}

impl Cache {
    fn remove_first(&mut self) {
        if let Some(entry) = self.entries.pop_front() {
            self.bytes -= entry.key.len() + entry.response.len();
        }
    }

    fn purge(&mut self, policy: CachePolicy, now: Instant) {
        let ttl = Duration::from_millis(u64::from(policy.ttl_ms.get()));
        while self
            .entries
            .front()
            .is_some_and(|entry| now.duration_since(entry.inserted) >= ttl)
        {
            self.remove_first();
        }
    }
}

impl<P: Provider> CachedProvider<P> {
    pub fn new(upstream: P, policy: CachePolicy) -> Self {
        Self {
            upstream,
            policy,
            cache: Mutex::default(),
        }
    }

    fn find(&self, key: &[u8]) -> Option<Arc<[u8]>> {
        let mut cache = self.cache.lock().ok()?;
        cache.purge(self.policy, Instant::now());
        // ponytail: A bounded FIFO scan avoids a second index. Add one if measured lookups dominate.
        cache
            .entries
            .iter()
            .find(|entry| entry.key == key)
            .map(|entry| entry.response.clone())
    }

    fn store(&self, key: Vec<u8>, response: Vec<u8>) {
        let maximum = self.policy.max_bytes.get() as usize;
        let size = key.len().saturating_add(response.len());
        if size > maximum {
            return;
        }
        let Ok(mut cache) = self.cache.lock() else {
            return;
        };
        let now = Instant::now();
        cache.purge(self.policy, now);
        if cache.entries.iter().any(|entry| entry.key == key) {
            return;
        }
        while cache.entries.len() >= self.policy.max_entries.get() as usize
            || cache.bytes > maximum - size
        {
            cache.remove_first();
        }
        cache.entries.push_back(Entry {
            key,
            response: response.into(),
            inserted: now,
        });
        cache.bytes += size;
    }
}

impl<P: Provider> Provider for CachedProvider<P> {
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
            let inputs: Vec<_> = request.records.iter().map(|record| &record.input).collect();
            let key = serde_json::to_vec(&(
                request.version,
                request.operation,
                &request.output_schema,
                inputs,
            ))
            .map_err(|_| ErrorCode::SecurityViolation)?;
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            if let Some(bytes) = self.find(&key) {
                let mut response: Response =
                    serde_json::from_slice(&bytes).map_err(|_| ErrorCode::InvalidOutput)?;
                response.batch_id = request.batch_id;
                for outcome in &mut response.outcomes {
                    if let Outcome::Success { id, .. } = outcome {
                        *id = request.records[*id as usize].id;
                    }
                }
                // This invocation performed no inference.
                response.usage = Some(Usage {
                    input_tokens: 0,
                    output_tokens: 0,
                });
                response.validate_for(request, limits)?;
                return Ok(response);
            }
            let response = self.upstream.invoke(request, limits, deadline).await?;
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            response.validate_for(request, limits)?;
            if response
                .outcomes
                .iter()
                .all(|outcome| matches!(outcome, Outcome::Success { .. }))
            {
                let positions: BTreeMap<_, _> = request
                    .records
                    .iter()
                    .enumerate()
                    .map(|(position, record)| (record.id, position as u32))
                    .collect();
                let mut cached = response.clone();
                cached.batch_id = 0;
                cached.usage = None;
                for outcome in &mut cached.outcomes {
                    if let Outcome::Success { id, .. } = outcome {
                        *id = positions[id];
                    }
                }
                if let Ok(bytes) = serde_json::to_vec(&cached) {
                    self.store(key, bytes);
                }
            }
            Ok(response)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_reclaims_bytes_at_the_ttl_boundary() {
        let now = Instant::now();
        let policy = CachePolicy {
            ttl_ms: NonZeroU32::new(10).unwrap(),
            max_entries: NonZeroU32::MIN,
            max_bytes: NonZeroU32::new(64).unwrap(),
        };
        let mut cache = Cache {
            entries: VecDeque::from([Entry {
                key: vec![1],
                response: Arc::from([2, 3]),
                inserted: now,
            }]),
            bytes: 3,
        };
        cache.purge(policy, now + Duration::from_millis(9));
        assert_eq!(cache.bytes, 3);
        cache.purge(policy, now + Duration::from_millis(10));
        assert_eq!(cache.bytes, 0);
        assert!(cache.entries.is_empty());
    }
}
