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
