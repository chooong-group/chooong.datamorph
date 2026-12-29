# Releasing

## Validate

See [Contributing](../CONTRIBUTING.md) for local checks. CI builds ABI3 wheels
for Linux and macOS (x86-64 and ARM64) and Windows (x86-64), installs each on
CPython 3.12–3.14 and builds a wheel from the sdist. CI uploads five wheels and
one sdist as Actions artifacts. Linux builds use Zig 0.15.2 and manylinux_2_28.

After the reviewed changes merge, wait for CI on `main`. Download the
`dist-*` artifacts for that commit and install the matching wheel in a fresh
environment. Run `datamorph version` and the [quickstart](../docs/quickstart.md)
outside the checkout. Check the result and rejection records.

## Publish

Keep `pyproject.toml`, `datamorph-core/Cargo.toml`, `uv.lock`,
`datamorph-core/Cargo.lock` and the version in `CITATION.cff` aligned.
Set `date-released` in `CITATION.cff` when the publication date is settled.
Move release notes from `Unreleased` into a heading of the form `## X.Y.Z`.
The first release uses `## 0.1.0`.

Configure the PyPI Trusted Publisher with these values.

| Field | Value |
| --- | --- |
| PyPI project | `chooong-datamorph` |
| GitHub owner | `chooong-group` |
| Repository | `chooong.datamorph` |
| Workflow | `release.yml` |
| Environment | `pypi` |

For the first upload, use a [pending Trusted Publisher](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/).
PyPI assigns the project name on the first successful upload. Configure a
required reviewer on the GitHub `pypi` environment and restrict deployments to
tags matching `v*`. Protect release tags against updates and deletion.

After explicit release approval, create and push the annotated `vX.Y.Z` tag
on the verified `main` commit. The workflow checks both versions and the
changelog heading, runs CI, and waits for environment approval before
uploading through OIDC. It then attaches the same artifacts and changelog
notes to the GitHub Release.

If publishing fails, check PyPI for partial uploads before retrying. PyPI
files cannot be replaced. Correct published content in a new patch release.
If PyPI succeeds and the GitHub Release fails, rerun the GitHub Release job.
Verify the file list and README on PyPI, install from PyPI, and check the
GitHub Release notes and attachments.

## Third-party notices

Review `LICENSE`, `THIRD_PARTY_NOTICES.txt` and `licenses/` when updating
bundled native dependencies or the UBL schema catalog. The first release
pins lxml and python-stdnum to the versions tested for XML and VAT validation.

## Documentation

The `datamorph.chooong.com` CNAME points to `chooong-group.github.io`.
Configure GitHub Pages to use GitHub Actions and the custom domain with HTTPS.
Set the repository variable `PAGES_DEPLOY_ENABLED=true` and configure the
`github-pages` environment. To deploy, run **Documentation deployment**
on `main` and check the published links.
