# Contributing

Before opening a pull request, make sure all of the following pass:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo deny check
scripts/check-spdx.sh && scripts/check-public.sh
```

Guidelines:

- Commit messages are a single line in the imperative mood, with no body.
- Every `*.rs` file starts with `// SPDX-License-Identifier: AGPL-3.0-or-later`.
- Code, comments and documentation are written in English.
- Never commit secrets, personal paths or internal domains; use `example.org`
  in examples.
- By contributing you agree that your work is licensed under AGPL-3.0-or-later.

## Toolchain

The Rust version is pinned in three places that must be bumped together:
`channel` in `rust-toolchain.toml`, `rust-version` in the workspace
`Cargo.toml`, and the `rust:<version>-trixie` builder image in
`docker/Dockerfile`.

## Repository settings

The scheduled yt-dlp update workflow opens pull requests with the built-in
`GITHUB_TOKEN`. Enable **Settings > Actions > General > Workflow permissions >
Allow GitHub Actions to create and approve pull requests**, otherwise the
workflow fails when it tries to open the pull request.

The yt-dlp binary comes from the `ghcr.io/staticwire/yt-dlp-docker` package,
built by the separate yt-dlp-docker repository. While that package is private,
open its **Package settings > Manage Actions access** and grant this
repository read access; otherwise the CI docker job, the image workflow and the
update workflow cannot pull it. The workflows log in to `ghcr.io` with the
built-in `GITHUB_TOKEN` and request `packages: read`.

The update workflow pins the yt-dlp image as `<version>@sha256:<digest>` only
after `gh attestation verify` accepts its SLSA provenance from
`build-image.yml` of the yt-dlp-docker repository, read from the registry.

## Workflows

- Every action is pinned by full commit SHA with a version comment, and every
  image by digest (`docker/Dockerfile`, `ci-image/*.Dockerfile`); Dependabot
  proposes updates after a 7-day cooldown.
- Workflows start from `permissions: {}`, and each job asks only for what it
  needs, with a comment on every permission beyond `contents: read`.
- Checkouts use `persist-credentials: false`; the update workflow commits
  through the API, so no token reaches git.
- zizmor (pedantic persona) and actionlint check the workflows in CI; run
  `zizmor --persona pedantic .` locally before changing a workflow.
- The image is built, attested and signed by the reusable workflow
  `build-image.yml`, which `image.yml` calls. Keep every write permission and
  every signing step in that file: its path is the identity that verifiers pin.

## Releasing

1. Bump `version` in every `crates/*/Cargo.toml` (and the matching `version`
   of the internal path dependencies), run `cargo check --workspace` to update
   `Cargo.lock`, and commit.
2. Move the `Unreleased` entries in `CHANGELOG.md` under the new version.
3. Tag the commit as `vX.Y.Z` and push the tag; the image workflow publishes
   the release image and moves `latest`.
