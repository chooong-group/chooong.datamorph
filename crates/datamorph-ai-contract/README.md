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

## Offline host configuration

Use `Registry::from_offline_config` to build an offline registry from
versioned JSON under a host-supplied byte limit.

```json
{
  "version": "1",
  "providers": [
    {
      "id": "fixture",
      "backend": {
        "mock": {
          "capabilities": {
            "version": "1",
            "operations": ["classify"],
            "max_records": 4
          },
          "output": {"category": "sample"}
        }
      }
    },
    {"id": "approved_recording", "backend": {"replay": {}}}
  ]
}
```

The host provides each approved `ReplayProvider` separately, keyed by its
configured ID and scoped to the tenant. A missing replay fails with
`AI_PROVIDER_UNAVAILABLE`. Configuration with unknown fields, unknown
backends, invalid or duplicate provider IDs, or an unsupported version
fails with `AI_SECURITY_VIOLATION`. The byte limit returns
`AI_BUDGET_EXCEEDED` and an invalid mock output returns `AI_INVALID_OUTPUT`.
An empty provider list builds an empty registry.

The offline configuration accepts no paths, endpoints or credential fields.
Keep credentials in the host's credential store. A network adapter must
resolve its credential at the authorized transport boundary. Provider
requests, recordings and diagnostic errors must never contain credentials.

## Record and replay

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

## Resume provider batches

Register a provider wrapped in `CheckpointProvider` to reuse completed
batches after a restart. Supply a `CheckpointStore` scoped to the tenant,
run, gate and provider configuration. Use stable batch and record IDs.
The store must atomically reserve a batch before dispatch and commit
the exchange before returning success. Its methods run synchronously
and should use bounded local I/O. Use the same access and retention
controls as for recordings.

A matching completed batch returns the saved response with zero new
token usage. Gate validation still applies before accepting field updates.
A pending batch returns `AI_AMBIGUOUS_RESULT` and suppresses dispatch,
including after a provider failure, cancellation or failed checkpoint write.
Keep that entry until the host can reconcile the previous attempt. The
file pipeline needs its own checkpoint and publication logic.

## Result schemas

The host supplies a trusted JSON Schema object. The root dialect is Draft
2020-12. The `$schema` declaration is optional and, when present, must name
`https://json-schema.org/draft/2020-12/schema`. Internal references such as
`#/$defs/total` work offline. Unresolved references fail at compilation,
and validation never reads external files or URLs. Patterns use the
linear-time Rust regex engine. Use supported Draft 2020-12 keywords for
constraints. Unrecognized keywords and `format` are annotations under
the default vocabulary. Check domain formats through explicit rules.

Compile the schema with `OutputSchema::compile` when binding a gate.
Use `as_raw().to_owned()` for `Request.output_schema` and reuse the compiled
schema for each successful outcome, after the wire checks. `validate` checks
one raw object under the supplied byte limit. It preserves JSON types and
decimal precision and rejects duplicate members. An invalid schema or a
nonconforming result returns `AI_SCHEMA_VIOLATION`. An invalid result object
returns `AI_INVALID_OUTPUT` and a byte-limit violation returns
`AI_BUDGET_EXCEEDED`. These errors carry no schema or result values.

The Rust validator comes from `jsonschema`, built with arbitrary precision
and without HTTP or file retrieval. It is a dependency of this crate only.
