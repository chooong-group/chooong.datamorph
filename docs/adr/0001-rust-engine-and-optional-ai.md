# ADR 0001 · Rust engine and optional AI backends

Accepted on 14 December 2026.

## Context

DataMorph has a version 1 pipeline format, a CLI and Python plugin contracts.
The existing pipeline runs through Python and Polars with native Rust
components. Operators need the same pipeline and official plugins in a
Python-free installation.

## Decision

The target architecture uses one Rust engine for planning, plugin resolution,
execution, diagnostic output and publication. The native CLI and Python
bindings call that engine. The Python API preserves its import paths,
typed configuration, plugin contracts and observable error semantics. An
explicitly enabled adapter allows trusted Python plugins to run through the
same execution plan.

The AI Gate is optional and disabled by default. Deterministic
transformations take precedence. A versioned provider contract isolates
network access and inference behind explicit host configuration.
Pydantic AI is one replaceable external backend. Rust validates provider
results against the output schema, business rules and field permissions
before applying changes. The host compiles its Draft 2020-12 result schema
offline and uses the same document for the provider request and local
validation. Domain formats are checked by business rules.

## Migration and acceptance

Port shared components into Rust in steps and route existing callers
through each shared implementation. Compare result values, order,
diagnostics, CLI responses and reported errors against the pinned
reference suite. Use the same input and host configuration for performance
comparisons.

Switch the Python bindings and CLI to the Rust engine after functional,
API and performance parity. Qualify the official plugins in a Python-free
environment before removing the Python engine. Connect the production
AI Gate after the native pipeline passes that acceptance.

[Python API](../python-api.md) · [Plugin contracts](../plugins.md) ·
[Performance and qualification](../benchmarks.md)
