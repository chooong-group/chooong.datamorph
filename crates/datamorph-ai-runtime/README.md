# DataMorph AI Gate runtime

The standalone Rust gate validates a batch of AI results before exposing field
updates. Build and test it without Python, a model server or credentials.

```sh
cargo test --locked --manifest-path crates/datamorph-ai-runtime/Cargo.toml
```

Create a `Gate` with a trusted registry, provider ID, operation, compiled
result schema, set of writable fields and invocation limits. Call `run` with
an opaque batch ID, records containing only host-approved input fields,
the caller deadline and a deterministic business rule check.

The gate uses the same schema document in the request and in local validation.
It checks response correlation through the registry. A successful provider
outcome must pass schema validation, top-level write authorization and the
host business rules before the gate returns its field updates. Authorizing a
field permits replacement of its entire value. Use the schema and business
rules to constrain a nested value. An absent field leaves it untouched and
explicit `null` is an update. Exact number representations survive validation.

Outcomes retain the provider's correlated record IDs and order. Invalid rows
return a stable error code without their raw outputs. Valid rows in the same
batch can still return updates. A provider call, correlation, deadline or
whole-response contract failure fails the batch. Usage remains optional.
Replay results pass the same checks as live results.

The gate enforces the monotonic deadline even while provider I/O is pending
and returns `AI_TIMEOUT` for the whole batch. Use `run_cancellable` with a
host signal that wakes the task on completion to receive `AI_CANCELLED`.
The gate forwards the same deadline to the provider and drops its future on
timeout or cancellation. This stops local waiting. Remote providers are
responsible for cancelling upstream work where their transport supports it.
Business rule callbacks must be synchronous and bounded. The gate checks
the deadline and cancellation before returning any updates.

The caller applies accepted updates and decides how to handle rejected rows. See
[the gate tests](tests/gate.rs) for mock and replay calls and
[the provider contract](../datamorph-ai-contract/README.md) for registry setup.

## Standard operations

Compile an `operations::OperationProfile` for one host-selected result field
and a schema byte limit. Use `PreparedOperation::operation()` and
`instructions()` when configuring the provider. The profile's `gate()`
method binds the compiled schema and permitted result field to the existing
registry. Supply the same business rules and approved inputs as for any gate.

| Profile | Result value |
|---|---|
| `classify` | One label from the host's list |
| `extract` | Evidence-backed value in the host's schema |
| `enrich` | Value derived from supplied context, in the host's schema |
| `normalize` | Value in the host's schema, following the host's normalization rules |
| `validate` | Plausible (`true`), contradictory (`false`) or unknown (`null`) |
| `repair` | A proposed correction in the host's schema |
| `map` | Object with one member per approved target field, each naming an approved source field or `null` |
| `route` | Approved route ID or `null` |
| `translate` | Nonempty text in the specified target language |
| `detect_anomaly` | Anomalous (`true`), normal (`false`) or unknown (`null`) |
| `match` | Approved master-record ID or `null` |
| `custom` | Value in the host's schema, with explicit host instructions |

An explicit `output_schema` is a Draft 2020-12 object schema with exactly
the selected field in `properties` and `required`, and
`additionalProperties: false`. Use a nested object for multiple output
values. Local references and exact number constraints are preserved.
The host sets the label, route, candidate and field allowlists. The
allowlisted values are sent in the result schema. Use values approved for
disclosure. Treat map, repair, route and match results as values for a host
decision. Use independent business checks for factual accuracy where
records could affect downstream decisions.

All profiles produce correlated outcomes, stable errors and optional
provider usage through the same gate. See the [offline file example for
all profiles](../../examples/README.md#run-all-standard-ai-operations).

## AI steps in a Rust file plan

When Core is built with `ai-gate`, use `FilePipeline::compile_with_ai` with
an `AiTextStep` binding keyed by the configured step ID. The binding
provides the registry, provider ID, operation, schema, approved input and
output columns, limits, timeout and business rules. For example, the
matching pipeline step can be:

```json
{"id":"classify","plugin":"ai.text","inputs":{"value":"name"},"output":"category"}
```

Both steps send one JSON object per source row with just the approved
String, Boolean, Int64 or UInt64 input column. They keep its JSON type,
including an explicit null for a null input. The `ai.text` output must
contain a JSON string under the bound output column name.

For a typed output, use `"plugin":"ai.column"` in the step and call
`binding.with_output_type(AiColumnType::UInt64)` on its host binding.
Pass the bindings to `FilePipeline::compile_with_ai_columns`. This method
also accepts text bindings converted with `AiColumnStep::from(binding)`.
Scalar output types are Boolean, Int64 and UInt64. Use
`with_nullable_text_output()` for strings that can also be null.
`with_json_output()` writes the validated value as JSON text in a String
column, preserving exact numbers and nested values. For this output
format an explicit JSON null is stored as the text `null`. Missing
members and values that fail schema or type checks become row diagnostics.
Call `require_new_output()` to forbid overwriting a column at binding time.
The CLI applies this rule to repair profiles.

Compilation checks the binding and computes the Arrow schema before
provider dispatch. The feature-enabled native CLI can bind the same steps
with a trusted `--ai-config` file. See the [offline CLI example](../../examples/README.md#run-offline-ai-steps).

The original zero-based source row index is both the batch and record ID.
Calls run sequentially inside the synchronous file executor. For resumption
with a checkpointed provider, keep the same source, logical plan and
approved provider configuration. Provider and validation errors follow the
file pipeline's configured abort or row rejection policy. Diagnostic
events contain the source row index and error code without the raw AI input
or output. With POSIX generation publication, the file engine commits the
result and its configured diagnostic file together.

On POSIX, pass an `AiIssueSinks` policy to `FilePlan::with_ai_issue_sinks`
to route AI diagnostics to the existing error file, a review NDJSON file or
a quarantine NDJSON file. Use row rejection, an error sink and a generation
manifest. Give the two additional files distinct names in the generation.
The host selects a destination from the diagnostic metadata. Non-AI diagnostics
still use the existing error sink. All three diagnostic files count toward
the same error and output budgets.

The generation contains the result and all three diagnostic files, including
empty files. Its version 2 manifest covers all four files for recovery.
Keep the approved source available and use the zero-based `record_index`
to locate an original row. The additional files carry diagnostic metadata
without source or provider payloads.

## Checkpoint storage on POSIX

With Core's `ai-gate` feature, Rust hosts can pass
`rust::ai_gate::FileCheckpointStore::open(directory, limits, maximum_exchange_bytes)`
to `contract::CheckpointProvider::new` with their provider. Open a private
directory (mode 0700, owned by the service) on a local filesystem that
supports atomic rename and directory syncing. Provision a separate directory
per tenant, run, gate and provider configuration. Keep it stable and retain
it for as long as the run can be resumed. Reuse the same batch IDs and request
payloads after a restart.

The store syncs an exclusive pending marker before dispatch and atomically
replaces it with a synced response. Pending entries require reconciliation
before another provider call can be considered. Checkpoints may contain
disclosed inputs and raw provider output. Budget disk space and manage access,
encryption and retention for the directory at the host. This adapter stores
provider exchanges. The caller still applies updates and publishes outputs.

## Concurrent batches

Pass a stream of prepared `BatchInput` values to `Gate::run_batches`. The host
assigns distinct batch IDs and supplies each batch's absolute deadline and
bounded record list. The positive concurrency limit applies to one output
stream. The gate only pulls upstream as capacity becomes available. It keeps
a slot occupied while a provider call is pending or an ordered result is
waiting for an earlier batch. Dropping the output stream drops its active
provider calls.

`OutputOrder::Input` emits batches and records in input order.
`OutputOrder::Completion` emits ready batches first and keeps the provider's
record order within them. Each completion includes its batch ID, including
failures, so unrelated batches can still finish. The single-batch methods
retain provider record order.

## Form batches from records

`Gate::run_records` forms batches from an asynchronous stream of records.
Use opaque record IDs that are unique within the stream. The first record
ID is also the batch ID. Each batch closes when it reaches the smallest
record limit set by the host, gate or provider, when `max_wait_ms` has elapsed
since the first record, or when the input ends. A wait of zero sends each
record separately. A sparse source can remain pending while the gate flushes
the records it already holds.

`timeout_ms` starts when the batch closes. The gate counts the compact JSON
request, including schema, IDs and separators, before adding a record. If the
next record would exceed the request byte limit, it starts the next batch.
A record that exceeds the limit on its own produces `AI_BUDGET_EXCEEDED`
under its record ID. Subsequent records continue through the stream.
The assembler holds at most one lookahead record within the request byte limit.
Completed batches use the same concurrency limit, upstream backpressure and
output order as `run_batches`.

## Conditional routing

Pass a stream of records and a deterministic host selector to
`route_records`. The selector can return `Route::Skip`, select one of the
host's prebound gates with `Route::Invoke`, or return a stable error.
Only selected records reach a provider. The caller retains the original
record for skipped rows. Each completion includes the original record ID.

The selected gate controls the provider, operation, schema, write policy and
limits. The routing stream executes one record per selected call. It shares
one concurrency limit across all selected gates and supports input or
completion order. Supply a bounded local selector, host-authorized inputs
and per-provider field disclosure as needed.

## Graceful shutdown

Use `StreamExt::take_until` from `futures-util` on the **input** passed to
`run_batches` or `run_records`. The host supplies a shutdown future that
wakes the task when it completes. On shutdown the input closes, the gate
flushes any records it already holds, and admitted batches finish under
their usual deadlines. Keep consuming completions until the output ends.

```rust
use futures_util::StreamExt;

let completions = gate.run_batches(
    batches.take_until(shutdown),
    max_in_flight,
    order,
    &business_rules,
);
```

Use the same input wrapper for `run_records`. Dropping the output stream
immediately releases pending local provider calls.

## Retry before provider execution

Register a provider wrapped in `RetryProvider` to opt in to retries. Use
the wrapper only for adapters whose batch-level `AI_RATE_LIMIT` guarantees
that the request was rejected before execution. The wrapper retries that
error with the same request, limits and deadline. It passes through other
failures and responses, including responses with per-record errors.

`RetryPolicy::max_attempts` includes the first call. Backoff ceilings double
from `initial_backoff_ms` up to `max_backoff_ms`, and the delay is randomly
selected from the upper half of the current ceiling. Exhausted attempts or
an interval that would use the remaining deadline return
`AI_RETRY_EXHAUSTED`. An elapsed deadline returns `AI_TIMEOUT`.
Cancellation drops pending backoff along with the provider future.

## Circuit breaker

Register a provider wrapped in `CircuitBreakerProvider` to isolate availability
failures. Each registration starts closed with its own failure count and
cooldown. Create separate registrations where circuit state must be isolated
between tenants or endpoints.

Batch-level `AI_PROVIDER_UNAVAILABLE` and `AI_TIMEOUT` count toward
`failure_threshold`. A returned batch response resets the count while the
circuit is closed. Other failures, including rate limits and caller
cancellation before the deadline, leave that count alone. After the threshold
is reached the circuit responds with `AI_PROVIDER_UNAVAILABLE` until
`cooldown_ms` has passed. The next eligible caller makes a single probe.
If it returns a batch response, ordinary calls resume. If it fails or is
dropped, the cooldown restarts. Results from calls admitted before recovery
cannot change the recovered circuit.

## Rate limiting

Register a provider wrapped in `RateLimitedProvider` to cap invocation
starts. `RateLimitPolicy` allows up to `max_requests` in a rolling
`window_ms` per registration. A call rejected by the limiter returns
`AI_RATE_LIMIT` immediately, before invoking the provider. Each admitted
invocation uses its window slot even if it fails or is cancelled.

Put the limiter inside `RetryProvider` to apply the cap to every attempt.
Independent registrations have separate limits. Use one shared registration
for calls that must consume the same quota.

## Token and cost budgets

Share an `Arc<ProviderBudget>` between the registrations that draw from one
allowance. Each `BudgetedProvider` reserves its input and output token
ceilings and their maximum cost before dispatch. The host sets each
registration's prices in the budget's currency. Prices are integer millionths
of a currency unit per million tokens, and the allowance is measured in
trillionths of a currency unit. Multiplication and refunding are exact.

A trusted adapter must enforce both ceilings for the whole invocation and
report all billable tokens. Put the budget inside `RetryProvider` to reserve
for every attempt. A valid response with reported usage refunds the unused
portion. Missing usage, any failed call, and cancellation retain the entire
reservation. Reported usage above either ceiling blocks further invocations
under the shared budget. Failed admission and ceiling violations return
`AI_BUDGET_EXCEEDED`.

The allowance lives in the host process for the lifetime of the shared
budget. Use a separate allowance for each tenant that has its own budget.

## Result caching

`CachedProvider` is opt-in. The host creates a private in-memory instance for
each tenant and provider, model, prompt, validation and inference-settings
revision. Replace the instance when any of those settings changes. Enable
caching only for adapters that use batch and record IDs for correlation.

The cache matches the operation, protocol version, exact output schema and
ordered input payloads. It stores only wire-valid responses with a success
for every record. Cache hits are correlated to the current IDs and incur
zero provider tokens. The gate still validates the current schema, write
policy and business rules. Put the cache outside wrappers that charge
provider attempts or their usage.

Set a TTL, entry count and serialized byte limit. Insertion evicts the
oldest entries to make room. Expired entries are removed on lookup or
insertion. The cache holds disclosed inputs and provider results in process
memory. It has no persistent storage.

## Deduplicate active calls

`DeduplicatingProvider` shares a running call when the operation, protocol,
schema, ordered inputs and request limits match. Enable it per tenant and
provider configuration, and only for adapters that treat IDs as correlation
metadata. Each waiter gets its own batch and record IDs back, including for
partial failures. For a combined cache and deduplication setup, put the
deduplicator outside the cache. Put both outside provider-attempt charging.

The first call's deadline bounds the shared provider work. Each waiter can
stop earlier. Dropping the last waiter drops the provider future. An upstream
failure is shared with current waiters. Later calls may start a new attempt.
Only one successful waiter receives the upstream token report. Other waiters
report zero additional tokens. The positive in-flight limit caps distinct
requests per registration. Additional distinct requests receive
`AI_BUDGET_EXCEEDED` while the registration is at capacity.

## Field disclosure

Register `FieldDisclosureProvider` as the outermost provider wrapper to
apply an explicit allowlist before cache, recording, retry or transport.
The host sets the allowed top-level field names for that registration.
Names match literally, including dots. A listed field discloses its entire
value, including any nested members. Use the host to prepare a narrower
value when only part of an object is approved.

Missing fields stay absent, null stays explicit and an empty allowlist sends
an empty object per record. The wrapper validates the source and projected
requests under the same request limits. Invalid inputs fail the batch before
any provider call. The gate's output schema and write policy apply separately.

## Error, review and quarantine diagnostics

`IssueOutputs` writes diagnostic metadata as NDJSON to three host-owned
sinks. Pass each batch or routing completion to the writer and choose a
destination from its stable error code and location. The writer emits one
entry for each rejected record and one entry for a batch-level failure.
An error from the single-record routing path carries the original record ID.
Accepted updates and skipped records produce no diagnostic entries.

Entries contain the scope, applicable IDs and error code. Use these IDs to
locate original records in host storage if authorized. The host owns sink
publication and recovery from write errors. The writer propagates I/O
errors and leaves already written entries in the sink.

## Streamed provider responses

Transport adapters can pass decoded body chunks to `decode_response_stream`.
The decoder checks the cumulative length before appending each chunk. It
stops reading and returns `AI_BUDGET_EXCEEDED` on overflow. A complete body
goes through the provider contract's normal JSON, size and correlation checks.
The cap applies to buffered response bytes. The transport owns its chunk size,
decompression limits and I/O cancellation. When the decoder runs inside an
invocation, the gate's deadline also covers reading the body.

## HTTP transport

The optional `provider-http` feature provides `http::HttpTransport` for Rust
provider adapters. Create one transport per trusted endpoint and reuse it
across calls. Clones share a pool with at most eight idle sockets and a
30-second idle timeout. Run `post_json` on a Tokio runtime with I/O and time
enabled. Pass the encoded request, invocation limits and absolute deadline.

The transport accepts HTTPS with certificate validation and HTTP at literal
loopback addresses for local services. The host owns endpoint authorization,
DNS and egress policy. Redirects, proxies, automatic retries and response
decompression are disabled. Non-success responses expose only the HTTP status.
The adapter interprets statuses and decodes and validates the provider's JSON.
A transport failure after possible dispatch returns `AI_AMBIGUOUS_RESULT`.
Dropping the future ends local waiting.

```sh
cargo test --locked --manifest-path crates/datamorph-ai-runtime/Cargo.toml --features provider-http
```

## Native providers

Enable `provider-http` and register a `native_provider::NativeProvider`
with `NativeProvider::bind(backend, settings)`. The host supplies the
model, one supported operation, task instructions, output mode and a
positive per-call output token ceiling. Run the gate on Tokio with I/O
and time enabled. Only disclose fields the host has approved.

| Backend | Bound API path | Authentication |
|---|---|---|
| `OpenAi` | `https://api.openai.com/v1/chat/completions` | Bearer credential |
| `Anthropic` | `https://api.anthropic.com/v1/messages` | Developer API key and Messages API version |
| `AzureOpenAi` | `/openai/v1/chat/completions` | Azure resource API key |
| `Ollama` | `/api/chat` | Local server without a key |
| `Vllm` | `/v1/chat/completions` | Optional bearer credential |
| `LlamaCpp` | `/v1/chat/completions` | Optional bearer credential |

For Azure, pass the resource origin and use the deployment name as
`model`. For the local servers, pass an origin such as
`http://127.0.0.1:11434`; the adapter adds the API path. HTTPS is required
for credentials. `Credential::new` takes an endpoint-scoped function
from the host that returns the current authorized credential or `None`.
The function runs only for a valid request about to be sent and should do
bounded local work. Missing or invalid credentials yield
`AI_SECURITY_VIOLATION`.

- `JsonObject` uses each API's JSON mode where available. Anthropic uses
  task instructions and local validation in this mode.
- `JsonSchema` sends the host's schema in the provider's native format.
  Choose a model that supports it and supply a schema accepted by that
  model. The adapter sends the schema as supplied and uses the same
  schema for local validation.
- `Tool` selects a single result tool called `datamorph_result`.
  DataMorph reads its arguments as output and never executes a tool.
  Use a compatible model and chat template. vLLM also requires a
  configured tool parser for named calls. Ollama's native chat
  adapter accepts the JSON modes.

The registry advertises the configured operation and one record per
call. The Rust host can inspect `output_mode()` and `max_output_tokens()`.
The provider sends the configured generation ceiling and rejects reported
output over that ceiling. The invocation separately limits request and
response bytes and holds one monotonic deadline. Input context limits
depend on the model and its server configuration.

The gate independently checks the result schema, field permissions and
business rules. The token report uses prompt and completion tokens for
Chat Completions, input and output tokens including prompt-cache tokens
for Anthropic, and evaluation counts for Ollama. Incomplete counts remain
unknown. The report provides token totals; provider-specific pricing for
cache reads and writes requires the host's billing details.

See the [TLS contract tests](src/native_provider/tests.rs) for registration
and example requests for all six backends.

## Pydantic AI sidecar

For the separately deployed Pydantic AI implementation, register
`sidecar::SidecarProvider` using the host-approved origin and capabilities.
See the [sidecar package](../../sidecars/pydantic-ai/README.md) for its
configuration, protocol and comparison benchmark.

## OpenAI-compatible Chat Completions

With `provider-http`, register an
`openai_compatible::OpenAiCompatibleProvider` in the host's provider registry.
Bind `HttpTransport` to the full, approved Chat Completions URL, for example
`http://127.0.0.1:8000/v1/chat/completions`. The host supplies the model, one
operation, task instructions and a positive `max_completion_tokens`.
Use an endpoint that accepts OpenAI Chat Completions JSON mode
(`response_format.type = "json_object"`) and `max_completion_tokens`.
This adapter is for endpoints the Rust host can call without credentials.
Run the gate on Tokio and pass only fields approved for disclosure.

Each call sends one record's input as a user message and the host's
instructions and result schema as system messages. The gate checks the
returned JSON against the schema, permitted writes and business rules.
DataMorph assigns the result to the original record ID. The adapter rejects
tool calls, reports truncation and refusals as row errors, and preserves
reported prompt and completion tokens. Missing usage stays unknown.
This adapter sets the output token ceiling. Input token limits and cost
accounting require additional provider support. An HTTP 429 reports an
ambiguous outcome because the adapter cannot establish that the compatible
server skipped inference.

The [loopback integration test](tests/http.rs) exercises the provider through
the public gate against an isolated Chat Completions fixture. Run it with
`cargo test --locked --manifest-path crates/datamorph-ai-runtime/Cargo.toml --features provider-http --test http openai_compatible_chat`.


## Securing a provider binding

Keep one set of provider instances, caches and audit stores per authenticated
tenant. Configure the tenant association in the host, outside the provider
wire format. Wrap the complete provider stack in `FieldDisclosureProvider`.
Its optional `with_pii_mask` redacts host-classified fields and detects common
PII in other JSON text, without converting numeric values to binary floats.
Place `AuditedProvider` inside that boundary. Its append callback receives
metadata only and must be bounded and tenant-local. A failure to write the
initial event prevents dispatch. A failure after dispatch is reported as an
ambiguous result. An initial event may also remain after cancellation.

Use `http::EndpointOptions` with the native or sidecar HTTP binding to configure
a pinned HTTPS peer, a private CA or a PEM client identity. HTTPS names are
checked independently of address pinning. Supply endpoint options only from
trusted host configuration. Set request and response budgets, concurrency,
deadlines, token ceilings and cache TTL when installing adapters. See the
[repository security notes](../../SECURITY.md#ai-providers) for storage and
retention requirements.

## Observability and operations

Set up one `Arc<Observability>` per tenant and immutable provider registration.
Supply short operator-assigned identifiers for the model revision, prompt
revision and schema revision to `Versions::new`. Change the corresponding
revision when any artifact changes. Rebuild the registration and scope cache,
replay and checkpoints to the new revision. Store the artifact references and,
for local artifacts, their checksums in the deployment inventory.

Use `Gate::run_observed`, `run_records_observed` or `run_batches_observed`
for end-to-end decisions. Wrap the actual provider with `ObservedProvider`
inside retries and caches. Pass the same collector to
`RetryProvider::with_observability` and `CachedProvider::with_observability`.
Put the existing field-disclosure layer on the outside. This counts every
actual attempt and avoids charging cache hits or replayed results as new calls.
In the Rust file engine, use `AiColumnStep::with_observability` for gate events.

- **Logs.** `with_log` accepts a host-owned callback for typed terminal events.
  Serialize each event to one JSON line. Gate events contain elapsed time,
  counts, a stable batch error code when present and artifact revisions.
  Send audit events from `AuditedProvider` to a separate private append sink.
  Audit events contain no raw provider data. Keep each audit sink scoped to
  one tenant and apply its retention policy. A start without a terminal
  event represents an unknown outcome.
- **Traces.** Enable the optional `otel` feature and initialize the host's
  OpenTelemetry tracer provider before constructing the bindings. Configure
  its exporter and sampler in the host, then flush it on shutdown. Gate
  spans parent provider-attempt spans. The Rust sidecar client forwards the
  W3C trace context, and the Python sidecar continues it in server and record
  spans. Record spans expose queue wait, model requests and reported usage.
  Trace attributes contain approved metadata. Keep baggage and payloads
  out of exporter configuration.
- **Metrics.** Serve `Observability::prometheus()` as
  `text/plain; version=0.0.4; charset=utf-8` from the host's private scrape
  endpoint. A file-based host can write the snapshot atomically to the
  node exporter's textfile directory when using a single writer. Provider
  and gate latency each have a separate histogram in seconds. Queue depth
  counts admitted batches through delivery, including ordered results
  waiting behind an earlier batch. Queue saturations count admissions that
  fill the configured stream buffer. Cache, retry and error counters use
  bounded labels. Attach operational target labels at scrape time and use
  separate collectors for separate currencies. Do not mix tenant snapshots
  on a publicly reachable endpoint.
- **Usage and quality.** Token totals count usage reported by observed
  attempts. Missing usage increments `datamorph_ai_usage_unknown_total`.
  When `TokenPrices` is configured, the estimated cost counter uses integer
  trillionths of the ledger currency. Prometheus stores samples as floats.
  Use the budget ledger for exact accounting. Accepted, rejected and
  unclassified records measure deterministic gate decisions. Report independent
  verdicts with `record_reference_verdict` for labeled reference cases.
  Calculate accuracy using only those verdicts.

For a canary, compare provider and gate latency with
`histogram_quantile(0.95, sum by (le) (rate(datamorph_ai_provider_duration_seconds_bucket[5m])))`
using the provider histogram for endpoint latency and the gate histogram for
end-to-end latency. Check the rates of timeouts, unknown usage, rejections,
retry attempts and saturation before increasing concurrency. If results
degrade, restore the previous model, prompt and schema together and switch
back to their isolated registration. Verify service readiness and replay a
known reference case before routing further production traffic.

For the sidecar deployment, TLS, readiness probes and OTLP export, see the
[sidecar guide](../../sidecars/pydantic-ai/README.md).

## Gate load benchmark

From the repository root, build once and time the executable separately.
The arguments are record count, maximum batch size, maximum in-flight
batches, and offered records per second. A rate of zero sends records as
fast as the gate can consume them.

```sh
cargo build --locked --release --manifest-path crates/datamorph-ai-runtime/Cargo.toml --example gate_load
gate_load=crates/datamorph-ai-runtime/target/release/examples/gate_load
time "$gate_load" 1000000 32 4 0
time "$gate_load" 25920000 32 4 100 > gate-load-72h.log
```

The second run schedules 100 records/s for 72 hours. Use the same binary,
batch size, in-flight limit and offered rate when comparing candidates.
Capture CPU time and peak resident memory with the host's process timing
tool. Compare the observed throughput with the offered rate and check the
maximum delay between scheduled and actual input in the paced run.
The report includes provider and gate latency histograms, throughput and
record totals. It exits with an error on a missing, duplicated, reordered
or altered result, or if the gate fails to reject any of the designated rows.

The built-in provider reverses response order and returns exact fixture
values. It measures gate processing with no network or model inference.
Use the sidecar comparison for local HTTP overhead and labeled cases
evaluated on the target model for semantic quality.

An optional fifth argument selects the workload. Use `echo` as the
comparison for `cache-hit` and `cache-miss` at the same batch size and
parallelism. Cache hits reuse the same input values with new row IDs.
Cache misses use distinct values. The reported cache counters include
the initial requests that fill the cache.
`skip` runs the host's routing API with every condition false and verifies
that each row is skipped in input order without registering a provider.

```sh
time "$gate_load" 100000 1 4 0 skip
for scenario in echo cache-hit cache-miss; do
  time "$gate_load" 100000 32 4 0 "$scenario"
done
for scenario in outage rate-limit retry-storm; do
  time "$gate_load" 1000 1 16 0 "$scenario"
done
```

The failure workloads use one row per batch so each batch error accounts
for exactly one input row. `outage` returns provider unavailability.
`rate-limit` admits at most 100 requests in a 60-second window and requires
unpaced input. `retry-storm` returns rate-limit errors on every provider
attempt and exercises exhaustion after three attempts. The output counts
batch failures separately from row rejections and reports retries and
error codes through the gate metrics.
