# Distribution builds

See [Contributing](../CONTRIBUTING.md) for executable build and import checks.
CI builds ABI3 wheels for Linux and macOS (x86_64/ARM64) and Windows (x86_64),
tests each on CPython 3.12–3.14, and rebuilds the sdist into a wheel.
Each platform wheel contains all official integrations. The release uploads
those five wheels and the single `chooong.datamorph` sdist.
Builds use the pinned Maturin and Rust versions and locked Cargo dependencies.
Linux wheel builds use Zig 0.15.2 and the manylinux_2_28 baseline.

The existing tag-triggered release workflow checks matching Python/Rust versions
and changelog notes, runs CI, then publishes through the `pypi` environment using
OIDC. It requires a PyPI Trusted Publisher configured for `chooong.datamorph`,
repository `chooong-group/chooong.datamorph`, workflow `release.yml` and environment
`pypi`. Publication configuration is not verified by local package builds.
A separate explicit release decision is required before tagging or publishing.

For the first release, set up a [pending Trusted Publisher](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/)
for the normalized project name `chooong-datamorph` with those repository,
workflow and environment values. PyPI assigns the name at the first successful upload.
The first release uses the `0.1.0` changelog section and tag `v0.1.0`.

When preparing an authorized release, keep versions in `pyproject.toml`,
`datamorph-core/Cargo.toml`, `uv.lock` and `datamorph-core/Cargo.lock` consistent
and add versioned changelog notes. Review `LICENSE`, `THIRD_PARTY_NOTICES.txt`
and the files under `licenses/` against the bundled native components and
UBL schema catalog.

Documentation deployment is a separate manual workflow gated by
`PAGES_DEPLOY_ENABLED` and the `github-pages` environment.
