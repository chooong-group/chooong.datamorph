# Audit remediation

Reference revision `80e609282de260d4712ddbdd5e3328c591e6a569`. Work advances
in dependency order on one branch per phase. Local checks, cross-platform
qualification and release approval have separate evidence.

| Phase | Branch | Status |
| --- | --- | --- |
| 1 — Foundations | `audit/phase-1-foundations` | In progress |
| 2 — Architecture and compatibility | Pending | Open |
| 3 — Performance | Pending | Open |
| 4 — Industry standards | Pending | Open |
| 5 — Distribution | Pending | Open |

| Work item | Status | Finding, changes and evidence | Remaining work |
| --- | --- | --- | --- |
| A01 / F01 | In progress | A failure on the second fixed-path publication can expose separate runs. `core/generation.py` and `core/engine.py` implement an opt-in POSIX commit manifest. `test_publication.py` exercises checksums, row counts, concurrent writers, ENOSPC injection, process termination and a failed final sync. | Filesystem-specific crash and power-loss qualification. |
| A02 | In progress | A staged rename used the staging file's mode on overwrite. `core/publication.py` preserves POSIX modes and Linux ACLs. `core/acl.py` secures staging and copies the macOS and Windows access ACLs. Native regression tests inspect new and overwritten result and diagnostic ACLs on installed wheels. | Complete Windows qualification in PR CI. |
| A03 | In progress | The original activation accepts host-local paths and relies on trusted directories. `core/filesystem.py` adds a Linux host policy for regular files and controlled trees. `test_filesystem.py` checks links, traversal, special files and changes between compile and run. | Filesystem-specific adversarial testing and qualification beyond Linux ARM64. |
| A04 | In progress | Workspaces that survive interruption previously lacked ownership metadata. `core/workspace.py` marks and locks workspaces, supports age-based cleanup and offers a SIGTERM context. `test_workspace.py` checks SIGKILL, process ownership and retention. | Previous unmarked workspaces and unreferenced generations need operator review. Power-loss tests remain open. |
| A05 / F02 | Open | Plugin package identity and process isolation. | Phase 2. |
| A06 / F07 | Open | Enforce operating-system and pipeline resource budgets. | Phase 2. |
| A07 / F06 | In progress | Raw values had a single boolean switch. `core/diagnostics.py` and `test_formats.py` add field exclusion, masking and HMAC in parser and plugin diagnostics. | Audit error paths for accidental disclosure and qualify retention. |
| A08 | Complete | Formula-leading strings and headers were emitted verbatim. `core/spreadsheet.py` adds an opt-in text prefix, and `test_formats.py` checks every supported delimiter and typed negative numbers. The default format is unchanged. | |
| A09 | In progress | `core/errors.py` exposes typed configuration, runtime, security, resource, I/O and publication errors. `test_errors.py` and the format and publication tests verify context, record positions, compatibility with existing exception types, chaining and sanitized public messages. | Connect CLI output to these types in Phase 5. |
| A10 | Complete | Text field conversion previously aborted the run before the reject engine. `core/text_io.py` and `core/reject.py` preserve logical record indices and reject field violations before plugin steps. Independently parsed NDJSON results and row balance assertions cover source rejects, plugin rejects and duplicate removal. Parquet uses its stored schema and pipeline rules. | New format and type combinations are tracked under A11–A13. |
| A11 | Open | General controlled casting. | Phase 2. |
| A12 | Open | Complete CSV and NDJSON compatibility. | Phase 2. |
| A13 | Open | Parquet logical types and independent interoperability. | Phase 2. |
| A14 | Open | Generic UN/EDIFACT and official directory coverage. | Phase 4. |
| A15 | Open | Generic XML and official UBL schema and profile coverage. | Phase 4. |
| A16 | Open | Inventory and qualify all plugin packages. | Phase 4. |
| A17 / F10 | Open | Resilient VIES requests and deterministic snapshots. | Phase 4. |
| A18 | Open | Stable CLI and exit-code contract. | Phase 5. |
| A19 | Open | All seven public PyPI JSON endpoints returned HTTP 404 on 2026-12-12. | Project owner must secure the names. Build and qualify all release distributions in Phase 5. |
| A20 / F09, F11 | Open | Versioned public API and compatibility contracts. | Phase 2. |
| A21 | In progress | `email.py` shadowed the standard package for both contact scripts. `test_examples.py` runs all 89 examples directly. Branch coverage includes the six integration packages. Initial Rust tests exercise the Parquet footer reader. | Enforce per-package coverage thresholds, property tests, differential oracles, and parser fuzzing. |
| A22 / F03 | In progress | Local `pip-audit` reported no known vulnerabilities. Local `cargo audit` scanned 148 dependencies and reported two maintenance notices in transitive Polars dependencies. CI adds both lockfile audits. | Verify the CI job, review unsafe code, and qualify secret scanning, licensing, SBOM and fuzzing. |
| A23 / F04 | In progress | Existing platform, ABI and wheel CI remains in place. Added installed-wheel examples on Linux x86-64. | Verify actual CI on the candidate commit and introduce stable performance and security gates. |
| A24 | Open | Strict text paths need profiling and throughput improvements. | Phase 3. |
| A25 | Open | Reject processing repeats intermediate I/O. | Phase 3. |
| A26 | Open | Compare Polars, Rust and Python batch backends. | Phase 3. |
| A27 / F08 | Open | Representative benchmark matrix across formats, limits and hosts. | Phase 3. |
| A28 | Open | Reproducible measurements and raw evidence. | Phase 3. |
| A29 | Open | Stable performance regression gates. | Phase 3. |
| A30 / F05 | Open | Complete developer and operations documentation. | Phase 5. |

## Initial local baseline

The installed baseline returned 370 passing tests. On Darwin ARM64 with
CPython 3.13.14, Polars 1.44.2 UInt32 and one Polars thread, the existing
`benchmarks/text_formats.py` verified one million records per format without
rejects. Each format ran once. CSV took 1.630 s and peaked at 116,293,632
bytes RSS. NDJSON took 2.897 s and peaked at 128,270,336 bytes RSS.
These are local baseline observations. Matching Linux x86-64 hardware, a
strict direct reference path and repeat measurements remain open.

The macOS ARM64 wheel passed 573 Python tests, including 89 standalone
examples. That run skipped seven Linux-only filesystem tests. Two Rust
unit tests passed. The preceding coverage run measured 81.08% combined
statement and branch coverage across Core and six integrations.
All 17 selected filesystem, publication and workspace tests passed on
Linux ARM64 in a network-isolated container capped at one vCPU, 1 GiB RAM
and zero swap.

The installed-wheel matrix in [PR #16](https://github.com/chooong-group/chooong.datamorph/pull/16)
executes the access ACL regressions on Windows and macOS.

## Advisory references

`chrono` and `chrono-tz` enter the native build through Polars. The
corresponding advisories are classified as unmaintained. Evaluate upgrades
with Polars and the supported calendar and time-zone behavior.
[RustSec: chrono](https://rustsec.org/advisories/RUSTSEC-2026-0543.html)
[RustSec: chrono-tz](https://rustsec.org/advisories/RUSTSEC-2026-0555.html)
