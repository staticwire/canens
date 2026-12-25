// SPDX-License-Identifier: AGPL-3.0-or-later

//! `YouTube` provider backed by the external `yt-dlp` program.
//!
//! Every call runs `yt-dlp` with a fresh temporary directory as `HOME` and
//! cache. Cookies and the PO token are written to files inside that directory
//! and passed by path, so they never appear in the process arguments or
//! environment. The directory is removed when the call ends. The bot's own
//! environment is not passed on: yt-dlp gets only an allowlist of variables.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use canens_core::{Header, Source, StreamInput, StreamSpec, TrackRef};
use serde::Deserialize;
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use url::Url;

use crate::{Item, Provider, ProviderError, ProviderHealth, ResolveLimits, Resolved};

/// Hosts handled by this provider.
const HOSTS: [&str; 6] = [
    "youtube.com",
    "www.youtube.com",
    "m.youtube.com",
    "music.youtube.com",
    "youtu.be",
    "www.youtube-nocookie.com",
];

/// yt-dlp extractor names (`IE_NAME`, matched case-insensitively): single
/// videos, channels and tabs (including `YouTube` Music), `playlist?list=`
/// URLs, and `youtu.be` links that carry a playlist.
const EXTRACTORS: &str = "youtube,youtube:tab,youtube:playlist,youtubeytbe";

/// Extractor of `ytsearch` targets; only a search may use it.
const SEARCH_EXTRACTOR: &str = "youtube:search";

/// Protocols ffmpeg can open directly.
const URL_PROTOCOLS: [&str; 4] = ["https", "http", "m3u8_native", "m3u8"];

/// Format selection shared by `stream` and the command fallback.
const FORMAT: &str = "bestaudio/best";

const HEALTH_TTL: Duration = Duration::from_mins(5);
const HEALTH_TIMEOUT: Duration = Duration::from_secs(10);
const DENO: &str = "deno";

/// Longest wait for a media address to become valid.
pub const MAX_AVAILABLE_WAIT: Duration = Duration::from_mins(1);

/// Upper bound of the JSON read from yt-dlp.
const MAX_STDOUT: u64 = 64 * 1024 * 1024;
/// Upper bound of the diagnostics read from yt-dlp.
const MAX_STDERR: u64 = 64 * 1024;

const NOT_INSTALLED: &str = "yt-dlp is not installed";
const UPCOMING: &str = "stream has not started";
const PRIVATE_TITLE: &str = "[Private video]";
const DELETED_TITLE: &str = "[Deleted video]";

/// Configuration of the `YouTube` provider.
#[derive(Clone)]
pub struct YoutubeOptions {
    /// Path or name of the `yt-dlp` program.
    pub program: PathBuf,
    /// Cookies in Netscape format; redacted in `Debug` output.
    pub cookies: Option<String>,
    /// Cookie file, read on every call; when it exists it takes the place of
    /// [`Self::cookies`].
    pub cookie_file: Option<PathBuf>,
    /// PO token passed as `youtube:po_token`; redacted in `Debug` output.
    pub po_token: Option<String>,
    /// Time limit for resolving a URL.
    pub resolve_timeout: Duration,
    /// Time limit for obtaining a stream URL.
    pub stream_timeout: Duration,
}

impl fmt::Debug for YoutubeOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redact = |v: &Option<String>| v.as_ref().map(|_| "<redacted>");
        f.debug_struct("YoutubeOptions")
            .field("program", &self.program)
            .field("cookies", &redact(&self.cookies))
            .field("cookie_file", &self.cookie_file)
            .field("po_token", &redact(&self.po_token))
            .field("resolve_timeout", &self.resolve_timeout)
            .field("stream_timeout", &self.stream_timeout)
            .finish()
    }
}

/// `YouTube` videos, live streams and playlists through `yt-dlp`.
#[derive(Debug)]
pub struct Youtube {
    opts: YoutubeOptions,
    health: Mutex<Option<(Instant, ProviderHealth)>>,
}

impl Youtube {
    /// Creates the provider.
    #[must_use]
    pub fn new(cfg: YoutubeOptions) -> Self {
        Self {
            opts: cfg,
            health: Mutex::new(None),
        }
    }

    /// Flags passed to every yt-dlp invocation.
    fn common_args() -> Vec<String> {
        [
            "--ignore-config",
            "--no-warnings",
            "--no-progress",
            "--no-cache-dir",
            "--use-extractors",
            EXTRACTORS,
        ]
        .into_iter()
        .map(str::to_owned)
        .collect()
    }

    /// Runs yt-dlp with `extra` flags on `url` and returns its standard output.
    async fn run(
        &self,
        extra: &[&str],
        url: &str,
        timeout: Duration,
    ) -> Result<Vec<u8>, ProviderError> {
        let workspace = Workspace::create(&self.opts).await?;
        let result = self.run_in(&workspace, extra, url, timeout).await;
        workspace.remove().await;
        result
    }

    async fn run_in(
        &self,
        workspace: &Workspace,
        extra: &[&str],
        url: &str,
        timeout: Duration,
    ) -> Result<Vec<u8>, ProviderError> {
        let mut args: Vec<OsString> = Self::common_args().into_iter().map(Into::into).collect();
        if let Some(path) = &workspace.cookies {
            args.push("--cookies".into());
            args.push(path.into());
        }
        if let Some(path) = &workspace.config {
            args.push("--config-locations".into());
            args.push(path.into());
        }
        args.extend(extra.iter().map(Into::into));
        args.push("--".into());
        args.push(url.into());

        let mut cmd = child_command(&self.opts.program);
        cmd.args(args)
            .env("HOME", workspace.home())
            .env("XDG_CACHE_HOME", workspace.cache());
        match execute(cmd, timeout).await {
            Ok(out) if out.status.success() => Ok(out.stdout),
            Ok(out) => Err(classify(&out.stderr)),
            Err(ExecError::Timeout) => Err(ProviderError::Timeout),
            Err(ExecError::Spawn(e)) if e.kind() == io::ErrorKind::NotFound => {
                Err(ProviderError::Unavailable(NOT_INSTALLED.to_owned()))
            }
            Err(ExecError::Spawn(_)) => {
                Err(ProviderError::Internal("cannot start yt-dlp".to_owned()))
            }
        }
    }

    fn cached_health(&self) -> Option<ProviderHealth> {
        let guard = self.health.lock().unwrap_or_else(PoisonError::into_inner);
        guard
            .as_ref()
            .filter(|(at, _)| at.elapsed() < HEALTH_TTL)
            .map(|(_, h)| h.clone())
    }

    fn store_health(&self, health: &ProviderHealth) {
        let mut guard = self.health.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = Some((Instant::now(), health.clone()));
    }

    async fn check_health(&self) -> ProviderHealth {
        if let Err(why) = check_version(&self.opts.program, "yt-dlp").await {
            return ProviderHealth::Unhealthy(why);
        }
        if let Err(why) = check_version(Path::new(DENO), DENO).await {
            return ProviderHealth::Unhealthy(why);
        }
        ProviderHealth::Healthy
    }

    fn fallback_command(&self, url: &str) -> Result<StreamInput, ProviderError> {
        let program = self
            .opts
            .program
            .to_str()
            .ok_or_else(|| ProviderError::Internal("yt-dlp path is not UTF-8".to_owned()))?
            .to_owned();
        let mut args = Self::common_args();
        args.extend(
            ["-f", FORMAT, "-o", "-", "--", url]
                .into_iter()
                .map(str::to_owned),
        );
        Ok(StreamInput::Command { program, args })
    }
}

#[async_trait]
impl Provider for Youtube {
    fn id(&self) -> &'static str {
        Source::Youtube.as_str()
    }

    fn matches(&self, input: &Url) -> bool {
        matches!(input.scheme(), "https" | "http")
            && input.host_str().is_some_and(|h| HOSTS.contains(&h))
    }

    async fn resolve(
        &self,
        input: &Url,
        limits: &ResolveLimits,
    ) -> Result<Resolved, ProviderError> {
        let mut flags = vec!["--dump-single-json", "--flat-playlist"];
        if is_mix_with_video(input) {
            flags.push("--no-playlist");
        }
        let out = self
            .run(&flags, input.as_str(), self.opts.resolve_timeout)
            .await?;
        let info: Info = parse(&out)?;
        if info.kind.as_deref() == Some("playlist") || info.entries.is_some() {
            let title = info.title;
            let entries = info.entries.unwrap_or_default().into_iter().flatten();
            Ok(collect(
                None,
                title,
                entries.filter_map(entry_track),
                limits,
            ))
        } else {
            if info.is_upcoming() {
                return Err(ProviderError::Unavailable(UPCOMING.to_owned()));
            }
            let track = entry_track(info).ok_or(ProviderError::NotFound)?;
            Ok(collect(Some(track), None, std::iter::empty(), limits))
        }
    }

    async fn stream(&self, track: &TrackRef) -> Result<StreamSpec, ProviderError> {
        if !is_video_id(&track.locator) {
            return Err(ProviderError::NotFound);
        }
        let url = watch_url(&track.locator);
        let out = self
            .run(
                &["-f", FORMAT, "--dump-single-json", "--no-playlist"],
                &url,
                self.opts.stream_timeout,
            )
            .await?;
        let info: Info = parse(&out)?;
        if info.is_upcoming() {
            return Err(ProviderError::Unavailable(UPCOMING.to_owned()));
        }
        let live = info.is_live();
        let download = info
            .requested_downloads
            .and_then(|d| d.into_iter().next())
            .unwrap_or(Download {
                url: info.url,
                protocol: info.protocol,
                http_headers: info.http_headers,
                available_at: info.available_at,
            });
        let direct = download
            .protocol
            .as_deref()
            .is_some_and(|p| URL_PROTOCOLS.contains(&p));
        let input = match download.url {
            Some(media) if direct => {
                // The site refuses the address before that time.
                tokio::time::sleep(time_until(download.available_at, SystemTime::now())).await;
                StreamInput::Url {
                    url: media,
                    headers: download
                        .http_headers
                        .unwrap_or_default()
                        .into_iter()
                        .map(|(name, value)| Header { name, value })
                        .collect(),
                }
            }
            _ => self.fallback_command(&url)?,
        };
        Ok(StreamSpec {
            input,
            live,
            seekable: !live,
        })
    }

    async fn health(&self) -> ProviderHealth {
        if let Some(health) = self.cached_health() {
            return health;
        }
        let health = self.check_health().await;
        self.store_health(&health);
        health
    }

    async fn search(&self, query: &str, limit: usize) -> Result<Vec<TrackRef>, ProviderError> {
        let words: Vec<&str> = query
            .split(|c: char| c.is_whitespace() || c.is_control())
            .filter(|word| !word.is_empty())
            .collect();
        if words.is_empty() {
            return Err(ProviderError::NotFound);
        }
        let out = self
            .run(
                &[
                    "--dump-single-json",
                    "--flat-playlist",
                    // Adds to the extractors of `common_args`.
                    "--use-extractors",
                    SEARCH_EXTRACTOR,
                ],
                &format!("ytsearch{limit}:{}", words.join(" ")),
                self.opts.resolve_timeout,
            )
            .await?;
        let entries = parse(&out)?.entries.unwrap_or_default();
        Ok(entries
            .into_iter()
            .flatten()
            .filter_map(entry_track)
            .take(limit)
            .collect())
    }
}

/// Per-call temporary directory holding `HOME`, the cache and secret files.
struct Workspace {
    dir: TempDir,
    cookies: Option<PathBuf>,
    config: Option<PathBuf>,
}

impl Workspace {
    async fn create(opts: &YoutubeOptions) -> Result<Self, ProviderError> {
        if let Some(token) = &opts.po_token
            && !is_valid_po_token(token)
        {
            return Err(ProviderError::Unavailable(
                "the configured YouTube PO token is malformed".to_owned(),
            ));
        }
        let cookies = opts.cookies.clone();
        let cookie_file = opts.cookie_file.clone();
        let po_token = opts.po_token.clone();
        tokio::task::spawn_blocking(move || {
            let cookies = match cookie_file.map(std::fs::read_to_string) {
                Some(Ok(text)) => Some(text),
                Some(Err(e)) if e.kind() != io::ErrorKind::NotFound => {
                    return Err(format!("cannot read the YouTube cookies: {}", e.kind()));
                }
                _ => cookies,
            };
            // Only the kind: the full text of the error can hold a path.
            Self::create_blocking(cookies, po_token)
                .map_err(|e| format!("cannot prepare yt-dlp: {}", e.kind()))
        })
        .await
        .unwrap_or_else(|_| Err("cannot prepare yt-dlp".to_owned()))
        .map_err(ProviderError::Internal)
    }

    fn create_blocking(cookies: Option<String>, po_token: Option<String>) -> io::Result<Self> {
        let dir = tempfile::Builder::new()
            .prefix("canens-yt-dlp-")
            .tempdir()?;
        std::fs::create_dir(dir.path().join("cache"))?;
        let cookies = cookies
            .map(|text| {
                let path = dir.path().join("cookies.txt");
                write_private(&path, &text).map(|()| path)
            })
            .transpose()?;
        let config = po_token
            .map(|token| {
                let path = dir.path().join("yt-dlp.conf");
                let text = format!("--extractor-args \"youtube:po_token={token}\"\n");
                write_private(&path, &text).map(|()| path)
            })
            .transpose()?;
        Ok(Self {
            dir,
            cookies,
            config,
        })
    }

    fn home(&self) -> &Path {
        self.dir.path()
    }

    fn cache(&self) -> PathBuf {
        self.dir.path().join("cache")
    }

    /// Removes the directory off the async worker threads.
    async fn remove(self) {
        // Removal failures leave only a stale temporary directory behind.
        let _ = tokio::task::spawn_blocking(move || self.dir.close()).await;
    }
}

/// Creates `path` readable and writable by the owner only (0600) and writes
/// `text` to it. Fails if the file already exists.
fn write_private(path: &Path, text: &str) -> io::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(text.as_bytes())
}

/// Characters of a PO token (`<client>.<context>+<base64url>`, possibly
/// comma-separated); anything else could break out of the config file quoting.
fn is_valid_po_token(token: &str) -> bool {
    !token.is_empty()
        && token
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || ".+/=_-,:".contains(c))
}

fn is_video_id(id: &str) -> bool {
    id.len() == 11
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// Whether `input` names a video inside an auto-generated Mix (`list=RD…`).
/// A Mix is an endless radio of related songs, so only the video is queued.
fn is_mix_with_video(input: &Url) -> bool {
    let mut video = input.host_str() == Some("youtu.be") && input.path().len() > 1;
    let mut mix = false;
    for (key, value) in input.query_pairs() {
        match &*key {
            "v" if !value.is_empty() => video = true,
            "list" if value.starts_with("RD") => mix = true,
            _ => {}
        }
    }
    video && mix
}

fn watch_url(id: &str) -> String {
    format!("https://www.youtube.com/watch?v={id}")
}

/// The error text when `YouTube` asks to sign in.
pub const SIGN_IN_REQUIRED: &str = "YouTube asks to sign in; configure cookies for yt-dlp";

/// Maps a failed run's diagnostics to a user-safe error.
fn classify(stderr: &[u8]) -> ProviderError {
    let text = String::from_utf8_lossy(stderr);
    // The age check concerns one video and says nothing about the session.
    if text.contains("Sign in to confirm your age") {
        ProviderError::Unavailable("this video is age-restricted".to_owned())
    } else if text.contains("Sign in to confirm") || text.contains("Please sign in") {
        ProviderError::SignInRequired
    } else if text.contains("Private video") {
        ProviderError::Unavailable("this video is private".to_owned())
    } else if text.contains("Video unavailable") {
        ProviderError::NotFound
    } else {
        ProviderError::Unavailable("yt-dlp failed".to_owned())
    }
}

fn parse(out: &[u8]) -> Result<Info, ProviderError> {
    serde_json::from_slice(out)
        .map_err(|_| ProviderError::Internal("unexpected yt-dlp output".to_owned()))
}

/// Applies the limits to the resolved tracks, preserving their order.
fn collect(
    single: Option<TrackRef>,
    title: Option<String>,
    entries: impl Iterator<Item = TrackRef>,
    limits: &ResolveLimits,
) -> Resolved {
    let mut resolved = Resolved {
        title,
        items: Vec::new(),
        skipped_too_long: 0,
        truncated: 0,
    };
    for track in single.into_iter().chain(entries) {
        let too_long = matches!(
            (track.duration, limits.max_track_duration),
            (Some(d), Some(max)) if d > max
        );
        if too_long {
            resolved.skipped_too_long += 1;
        } else if resolved.items.len() < limits.max_tracks {
            resolved.items.push(Item::Ready(track));
        } else {
            resolved.truncated += 1;
        }
    }
    resolved
}

/// Builds a track from a video or flat playlist entry; `None` for entries
/// that cannot be played (private, deleted, upcoming or without an ID).
fn entry_track(info: Info) -> Option<TrackRef> {
    let id = info.id.as_deref().filter(|id| is_video_id(id))?;
    if matches!(info.title.as_deref(), Some(PRIVATE_TITLE | DELETED_TITLE)) || info.is_upcoming() {
        return None;
    }
    let is_live = info.is_live();
    let duration = if is_live {
        None
    } else {
        info.duration
            .and_then(|secs| Duration::try_from_secs_f64(secs).ok())
    };
    let original_url = Some(watch_url(id));
    let locator = id.to_owned();
    let artist = info
        .artist
        .or_else(|| info.artists.and_then(|a| a.into_iter().next()))
        .or(info.channel)
        .or(info.uploader);
    Some(TrackRef {
        source: Source::Youtube,
        locator,
        title: info.title,
        artist,
        duration,
        is_live,
        original_url,
    })
}

/// The subset of yt-dlp's info JSON this provider reads.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Info {
    #[serde(rename = "_type")]
    kind: Option<String>,
    id: Option<String>,
    title: Option<String>,
    duration: Option<f64>,
    artist: Option<String>,
    artists: Option<Vec<String>>,
    channel: Option<String>,
    uploader: Option<String>,
    live_status: Option<String>,
    is_live: Option<bool>,
    entries: Option<Vec<Option<Info>>>,
    url: Option<String>,
    protocol: Option<String>,
    http_headers: Option<BTreeMap<String, String>>,
    requested_downloads: Option<Vec<Download>>,
    available_at: Option<f64>,
}

impl Info {
    fn is_live(&self) -> bool {
        self.live_status.as_deref() == Some("is_live") || self.is_live == Some(true)
    }

    fn is_upcoming(&self) -> bool {
        self.live_status.as_deref() == Some("is_upcoming")
    }
}

/// One entry of `requested_downloads`.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Download {
    url: Option<String>,
    protocol: Option<String>,
    http_headers: Option<BTreeMap<String, String>>,
    /// Unix time in seconds.
    available_at: Option<f64>,
}

/// The time from `now` until the Unix time `at`, at most [`MAX_AVAILABLE_WAIT`].
fn time_until(at: Option<f64>, now: SystemTime) -> Duration {
    at.and_then(|at| Duration::try_from_secs_f64(at).ok())
        .and_then(|at| UNIX_EPOCH.checked_add(at))
        .and_then(|at| at.duration_since(now).ok())
        .map_or(Duration::ZERO, |left| left.min(MAX_AVAILABLE_WAIT))
}

/// Captured result of a finished process.
struct Output {
    status: ExitStatus,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

enum ExecError {
    Spawn(io::Error),
    Timeout,
}

/// Runs `cmd` to completion with captured, size-capped output. The process
/// is killed when the timeout expires or the future is dropped.
async fn execute(mut cmd: Command, timeout: Duration) -> Result<Output, ExecError> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = cmd.spawn().map_err(ExecError::Spawn)?;
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let finished = tokio::time::timeout(timeout, async {
        tokio::join!(
            read_capped(stdout, MAX_STDOUT),
            read_capped(stderr, MAX_STDERR),
            child.wait()
        )
    })
    .await;
    match finished {
        Ok((stdout, stderr, Ok(status))) => Ok(Output {
            status,
            stdout,
            stderr,
        }),
        Ok((_, _, Err(e))) => Err(ExecError::Spawn(e)),
        Err(_) => {
            // The process may have exited on its own in the meantime.
            let _ = child.kill().await;
            Err(ExecError::Timeout)
        }
    }
}

/// Reads at most `cap` bytes, then drops the pipe so a chatty process gets
/// `EPIPE` instead of blocking forever.
async fn read_capped(reader: Option<impl AsyncRead + Unpin>, cap: u64) -> Vec<u8> {
    let mut buf = Vec::new();
    if let Some(reader) = reader {
        // A read error leaves what was read so far; the exit status decides.
        let _ = reader.take(cap).read_to_end(&mut buf).await;
    }
    buf
}

/// A command for `program` with an empty environment except the variables
/// [`canens_core::child_env`] allows, so the bot's secrets stay out of it.
fn child_command(program: &Path) -> Command {
    let mut cmd = Command::new(program);
    cmd.env_clear()
        .envs(canens_core::child_env(std::env::vars_os()));
    cmd
}

/// Runs `<program> --version`; `Err` carries a user-safe reason.
async fn check_version(program: &Path, name: &str) -> Result<(), String> {
    let mut cmd = child_command(program);
    cmd.arg("--version");
    match execute(cmd, HEALTH_TIMEOUT).await {
        Ok(out) if out.status.success() => Ok(()),
        Ok(_) => Err(format!("{name} does not work")),
        Err(ExecError::Timeout) => Err(format!("{name} does not respond")),
        Err(ExecError::Spawn(e)) if e.kind() == io::ErrorKind::NotFound => {
            Err(format!("{name} is not installed"))
        }
        Err(ExecError::Spawn(_)) => Err(format!("{name} cannot be started")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn video_ids() {
        assert!(is_video_id("exampleId01"));
        assert!(is_video_id("-wNyEUrxzFU"));
        assert!(!is_video_id("short"));
        assert!(!is_video_id("--exec=evil"));
    }

    #[test]
    fn wait_for_the_address_is_bounded() {
        let now = UNIX_EPOCH + Duration::from_secs(1000);
        let left = |at| time_until(at, now);
        assert_eq!(left(Some(1004.5)), Duration::from_millis(4500));
        assert_eq!(left(Some(1e6)), MAX_AVAILABLE_WAIT);
        for none in [None, Some(1000.0), Some(3.0), Some(-1.0), Some(1e300)] {
            assert_eq!(left(none), Duration::ZERO, "{none:?}");
        }
    }

    #[test]
    fn po_tokens() {
        assert!(is_valid_po_token("web.gvs+AbC-_=/x,mweb.gvs+y"));
        assert!(!is_valid_po_token(""));
        assert!(!is_valid_po_token("a\"b"));
        assert!(!is_valid_po_token("a b"));
        assert!(!is_valid_po_token("a\nb"));
    }

    #[test]
    fn secret_files_are_private() {
        use std::os::unix::fs::PermissionsExt;
        let ws = Workspace::create_blocking(
            Some("cookies".to_owned()),
            Some("web.gvs+token".to_owned()),
        )
        .unwrap();
        for path in [ws.cookies.as_ref().unwrap(), ws.config.as_ref().unwrap()] {
            let mode = std::fs::metadata(path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "{}", path.display());
        }
        assert_eq!(
            std::fs::read_to_string(ws.cookies.as_ref().unwrap()).unwrap(),
            "cookies"
        );
    }

    #[test]
    fn classify_does_not_echo_stderr() {
        let err = classify(b"ERROR: https://media.example.org/secret?token=x");
        assert_eq!(err, ProviderError::Unavailable("yt-dlp failed".to_owned()));
    }
}
