# DataMorph provider contract

This crate defines the Rust provider port and its version 1 JSON messages.
Build and test it with Cargo alone. The fixture provider runs offline.

```bash
cargo test --locked --manifest-path crates/datamorph-ai-contract/Cargo.toml
cargo run --locked --manifest-path crates/datamorph-ai-contract/Cargo.toml \
  --bin provider-schema -- request > provider-request.json
```

Pass `capabilities`, `request` or `response` to generate the corresponding
JSON Schema. The Rust types define all three messages.

The host registers providers and selects an operation, a result schema and
the fields to disclose. Wire version `"1"` rejects other versions and
unknown protocol fields. Payload objects preserve original JSON numbers,
distinguish absent members from null values and reject duplicate members
at any level. Every response includes the request batch ID and one outcome
per record ID. The order can differ from the request. Token counts are
optional and a missing count means unknown. Errors carry stable codes.

Transport adapters must bound received bytes before buffering, enforce the
caller deadline and protect request contents. The contract checks message size,
operation capability and response correlation. A gate must also validate the
result against its output schema, apply business rules and authorize any
field writes before committing data.

The offline `MockProvider` returns the configured fixture object for every
record. The round-trip in [the provider tests](tests/provider_contract.rs)
shows registration, capability discovery and invocation with the standalone crate.

`RecordingProvider` wraps a provider and gives each validated exchange to
a host-supplied recorder. `RecordedExchange::write_to` writes versioned JSON
under a byte limit. The recorder owns authorization, durable publication,
encryption and retention for that sink. Recordings can include disclosed
input values and raw provider output. A failed write fails the call. Use a
bounded local sink and commit each exchange atomically.

`ReplayProvider` uses only exchanges loaded and validated by the host.
It matches the operation, batch and record IDs, schema and exact payloads.
A missing exchange or ambiguous duplicate fails the replay. Use separate
registrations and storage per tenant, upstream provider and model/prompt/
validation revision. Replayed results still pass through the usual output
validation before they can be applied.
