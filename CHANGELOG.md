# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Cargo workspace, toolchain pin, lint configuration, license and public-safety
  checks, and CI.
- Core domain: Matrix identifiers, tracks, a per-room FIFO queue with limits,
  repeat modes and history, room settings, the permission model and the chat
  command parser.
- SQLite store for room state and playlists, with migrations.
- Configuration from `canens.toml`, `CANENS_*` environment variables and
  `*_FILE` secrets, with validation and redacted errors.
- HTTP health (`/healthz`, `/readyz`) and metrics endpoints, and the `canens run`
  and `canens healthcheck` commands.
- Container image (ffmpeg, Deno and yt-dlp included, non-root, read-only root
  filesystem) with publishing and automated yt-dlp update workflows.
- Audio pipeline (ffmpeg decoding, volume, playback driver) and sources for
  YouTube and direct HTTP streams and radio, configured in the `[audio]`,
  `[http_source]` and `[youtube]` sections.
- `canens probe` command that checks whether a link plays, and a daily smoke
  test of real sources.
- Matrix support: login with a saved session, end-to-end encryption with
  recovery key handling, invite policy, command parsing, rendered replies, and
  per-room state that survives restarts.
- Playback in Matrix calls over LiveKit: one actor for each room with a queue,
  player and audio driver, restarts after a crash, and a limit on simultaneous
  calls.
- `canens run` connects all parts and reports ready after the first sync.
- `canens doctor` checks the configuration, data directory, homeserver, login,
  LiveKit server, cross-signing and external programs.

### Removed

- The `youtube.self_update` setting. Configuration files with unknown keys in
  a section are rejected with the name of the key.
