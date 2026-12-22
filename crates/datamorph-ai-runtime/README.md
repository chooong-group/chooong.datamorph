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

The caller applies accepted updates and decides how to handle rejected rows.
It must also enforce the deadline on pending provider I/O. See
[the gate tests](tests/gate.rs) for mock and replay calls and
[the provider contract](../datamorph-ai-contract/README.md) for registry setup.
