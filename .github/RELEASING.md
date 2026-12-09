# Distribution builds

See [Contributing](../CONTRIBUTING.md) for executable build and import checks.
CI builds ABI3 wheels for Linux and macOS (x86_64/ARM64) and Windows (x86_64),
tests each on CPython 3.12–3.14, and rebuilds the sdist into a wheel.
Builds use the pinned Maturin and Rust versions and locked Cargo dependencies.
Linux wheel builds use Zig 0.15.2 and the manylinux_2_28 baseline.

The existing tag-triggered release workflow checks matching Python/Rust versions
and changelog notes, runs CI, then publishes through the `pypi` environment using
OIDC. It requires a PyPI Trusted Publisher configured for `chooong.datamorph`,
repository `chooong-group/chooong.datamorph`, workflow `release.yml` and environment
`pypi`. Publication configuration is not verified by local package builds.
A separate explicit release decision is required before tagging or publishing.

When preparing an authorized release, keep versions in `pyproject.toml`,
`datamorph-core/Cargo.toml`, `uv.lock` and `datamorph-core/Cargo.lock` consistent
and add versioned changelog notes. Review `LICENSE`, `THIRD_PARTY_NOTICES.txt`
and `licenses/rust-std.html` against the bundled native components.

Documentation deployment is a separate manual workflow gated by
`PAGES_DEPLOY_ENABLED` and the `github-pages` environment.
