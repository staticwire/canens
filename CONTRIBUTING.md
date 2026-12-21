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

- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/):
  `type(scope): subject`, one line of at most 50 characters, lowercase
  imperative subject, no body. Types: `feat`, `fix`, `perf`, `refactor`,
  `test`, `docs`, `build`, `ci`, `chore`; the scope is optional (for example
  `feat(audio): add volume ramp`). Mark breaking changes with `!` after the
  type or scope. Versions and release notes are derived from these messages.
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

## Workflows

- Every action is pinned by full commit SHA with a version comment, and every
  image by digest (`docker/Dockerfile`, `ci-image/*.Dockerfile`); Dependabot
  proposes updates after a 7-day cooldown.
- Workflows start from `permissions: {}`, and each job asks only for what it
  needs, with a comment on every permission beyond `contents: read`.
- Checkouts use `persist-credentials: false`; the update workflow commits
  through the API, so no token reaches git.
- yt-dlp, FFmpeg, ffprobe and Deno come from one runtime image of
  yt-dlp-docker, pinned in `docker/yt-dlp.version` as `<tag>@sha256:<digest>`.
  The update workflow pins a new image only after `gh attestation verify`
  accepts its SLSA provenance from `build-image.yml` of the yt-dlp-docker
  repository.
- zizmor (pedantic persona) and actionlint check the workflows in CI; run
  `zizmor --persona pedantic .` locally before changing a workflow.
- The image is built, attested and signed by the reusable workflow
  `build-image.yml`, which `image.yml` calls. Keep every write permission and
  every signing step in that file: its path is the identity that verifiers pin.

## Releasing

Releases are made by [release-please](https://github.com/googleapis/release-please) in `release.yml`. On every push to `main` it updates one release pull request: the next version follows from the Conventional Commits since the last release (`fix` bumps the patch version, `feat` the minor one, and while the version is below 1.0.0 a breaking change bumps the minor one too), and the release notes group their subjects by type, with breaking changes in a section of their own. The pull request sets the version in the workspace `Cargo.toml` and in `Cargo.lock`; every crate takes it through `version.workspace = true`, and the internal dependencies are listed between the `x-release-please` markers of `[workspace.dependencies]`.

Squash-merging the release pull request tags the commit as `vX.Y.Z` and creates a draft GitHub release. The `notes` job of `release.yml` frames the breaking changes in a warning alert, names the author of each pull request, and publishes the release. release-please works with the token of the release GitHub App of this repository (variable `RELEASE_APP_CLIENT_ID`, secret `RELEASE_APP_PRIVATE_KEY` of environment `release`), so CI runs on the release pull request without an approval, and the tag starts `image.yml`, which publishes the release image and moves `latest`. The version is never edited by hand.
