// SPDX-License-Identifier: AGPL-3.0-or-later

//! Operator configuration: defaults, then `canens.toml`, then
//! `CANENS_<SECTION>__<KEY>` environment variables, then `*_FILE` secrets.

use std::collections::HashMap;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use canens_core::ids::UserId;
use canens_core::limits::Limits;
use figment::providers::{Format, Serialized, Toml};
use figment::value::Value;
use figment::{Figment, error::Kind};
use serde::Deserialize;
use thiserror::Error;
use url::Url;

use crate::secret::Secret;

/// Default location of the configuration file inside the container.
pub const DEFAULT_CONFIG_PATH: &str = "/config/canens.toml";

const ENV_PREFIX: &str = "CANENS_";
const MAX_VOLUME: u8 = 150;
const MAX_PREFIX_CHARS: usize = 3;

/// Secret fields as `(section, key)`; each may be given as `..._FILE`.
const SECRET_KEYS: [(&str, &str); 6] = [
    ("matrix", "password"),
    ("matrix", "access_token"),
    ("matrix", "recovery_key"),
    ("matrix", "store_passphrase"),
    ("youtube", "cookies"),
    ("youtube", "po_token"),
];

/// Environment keys (lowercase, dotted) whose values are parsed as
/// TOML-like structured values. Everything else is kept as a plain string, so
/// a numeric-looking password stays a string.
const STRUCTURED_KEYS: [&str; 10] = [
    "admins",
    "invites.allow_users",
    "invites.allow_servers",
    "youtube.enabled",
    "youtube.chromium_sandbox",
    "bandcamp.enabled",
    "http_source.enabled",
    "http_source.allow_private_networks",
    "playback.default_volume",
    "playback.max_active_calls",
];

/// Why the configuration could not be loaded.
///
/// Messages never contain secret values.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConfigError {
    /// The merged sources could not be parsed into a configuration.
    #[error("invalid configuration: {0}")]
    Invalid(String),
    /// A semantic check failed.
    #[error("invalid configuration: `{field}` {message}")]
    Validation {
        field: &'static str,
        message: String,
    },
    /// The configuration file exists but cannot be used.
    #[error("cannot read configuration file `{path}`: {reason}")]
    ConfigFile { path: String, reason: String },
    /// A `CANENS_*` environment variable is not valid UTF-8.
    #[error("environment variable {var} is not valid UTF-8")]
    NonUtf8Env { var: String },
    /// A secret is empty or contains only whitespace.
    #[error("secret given by {var} is empty")]
    EmptySecret { var: String },
    /// A `*_FILE` secret could not be read.
    #[error("cannot read secret file `{path}` named by {var}: {reason}")]
    SecretFile {
        var: String,
        path: String,
        reason: String,
    },
}

fn validation(field: &'static str, message: impl Into<String>) -> ConfigError {
    ConfigError::Validation {
        field,
        message: message.into(),
    }
}

/// The whole configuration.
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub matrix: MatrixConfig,
    #[serde(default)]
    pub http: HttpConfig,
    #[serde(default)]
    pub log: LogConfig,
    #[serde(default)]
    pub limits: Limits,
    #[serde(default)]
    pub playback: PlaybackConfig,
    #[serde(default)]
    pub youtube: YoutubeConfig,
    #[serde(default)]
    pub bandcamp: BandcampConfig,
    #[serde(default)]
    pub audio: AudioConfig,
    #[serde(default)]
    pub http_source: HttpSourceConfig,
    #[serde(default)]
    pub admins: Vec<UserId>,
    #[serde(default)]
    pub invites: InviteConfig,
    #[serde(default)]
    pub paths: PathsConfig,
}

/// How the bot learns which members are in a call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MembershipFormat {
    /// Legacy `m.call.member` room state events.
    #[default]
    RoomState,
    /// MSC4143 sticky events.
    Msc,
}

/// Matrix account and homeserver.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatrixConfig {
    pub homeserver: Url,
    pub user: String,
    #[serde(default)]
    pub password: Option<Secret>,
    #[serde(default)]
    pub access_token: Option<Secret>,
    #[serde(default)]
    pub recovery_key: Option<Secret>,
    #[serde(default)]
    pub store_passphrase: Option<Secret>,
    #[serde(default)]
    pub membership_format: MembershipFormat,
}

/// HTTP listener.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HttpConfig {
    pub bind: SocketAddr,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            bind: SocketAddr::from(([0, 0, 0, 0], 23648)),
        }
    }
}

/// Log output format.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    #[default]
    Pretty,
    Json,
}

/// Logging.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LogConfig {
    pub format: LogFormat,
    pub level: String,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            format: LogFormat::Pretty,
            level: "info".to_owned(),
        }
    }
}

/// Playback defaults.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PlaybackConfig {
    pub prefix: String,
    pub default_volume: u8,
    #[serde(with = "humantime_serde")]
    pub alone_timeout: Duration,
    #[serde(with = "humantime_serde")]
    pub idle_timeout: Duration,
    pub max_active_calls: usize,
}

impl Default for PlaybackConfig {
    fn default() -> Self {
        Self {
            prefix: "!".to_owned(),
            default_volume: 100,
            alone_timeout: Duration::from_secs(120),
            idle_timeout: Duration::from_secs(600),
            max_active_calls: 8,
        }
    }
}

/// Frequent requests put the `YouTube` account at risk.
const MIN_SESSION_CHECK_INTERVAL: Duration = Duration::from_mins(1);

/// `YouTube` source settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct YoutubeConfig {
    pub enabled: bool,
    /// Path or name of the `yt-dlp` program.
    pub program: PathBuf,
    /// Content of a Netscape-format `cookies.txt`, not a path.
    pub cookies: Option<Secret>,
    pub po_token: Option<Secret>,
    /// Time limit for resolving a link.
    #[serde(with = "humantime_serde")]
    pub resolve_timeout: Duration,
    /// Time limit for obtaining the stream of a track.
    #[serde(with = "humantime_serde")]
    pub stream_timeout: Duration,
    /// Time between two checks of the saved session.
    #[serde(with = "humantime_serde")]
    pub session_check_interval: Duration,
    /// Chromium program of the sign-in page.
    pub chromium: PathBuf,
    /// Chromium's sandbox; containers without user namespaces need it off.
    pub chromium_sandbox: bool,
}

impl Default for YoutubeConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            program: PathBuf::from("yt-dlp"),
            cookies: None,
            po_token: None,
            resolve_timeout: Duration::from_secs(60),
            stream_timeout: Duration::from_secs(30),
            session_check_interval: Duration::from_mins(10),
            chromium: PathBuf::from("chromium"),
            chromium_sandbox: true,
        }
    }
}

/// Tracks and albums of Bandcamp.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BandcampConfig {
    pub enabled: bool,
}

impl Default for BandcampConfig {
    fn default() -> Self {
        Self { enabled: true }
    }
}

/// Audio decoding.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AudioConfig {
    /// Longest wait for the first audio of a stream.
    #[serde(with = "humantime_serde")]
    pub start_timeout: Duration,
    /// Longest gap in the audio of a playing stream.
    #[serde(with = "humantime_serde")]
    pub stall_timeout: Duration,
    /// How long a paused decoder is kept running.
    #[serde(with = "humantime_serde")]
    pub pause_keep: Duration,
    /// Path or name of the `ffmpeg` program.
    pub ffmpeg: PathBuf,
}

impl Default for AudioConfig {
    fn default() -> Self {
        Self {
            start_timeout: Duration::from_secs(20),
            stall_timeout: Duration::from_secs(15),
            pause_keep: Duration::from_secs(60),
            ffmpeg: PathBuf::from("ffmpeg"),
        }
    }
}

/// Direct HTTP(S) streams and radio stations.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HttpSourceConfig {
    pub enabled: bool,
    /// Whether links may point into loopback, private and other internal
    /// networks.
    pub allow_private_networks: bool,
}

impl Default for HttpSourceConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            allow_private_networks: false,
        }
    }
}

/// The part of the configuration that describes the audio sources; it can be
/// loaded without a Matrix account (see [`load_sources`]).
#[derive(Debug, Clone, Deserialize)]
pub struct SourcesConfig {
    #[serde(default)]
    pub audio: AudioConfig,
    #[serde(default)]
    pub http_source: HttpSourceConfig,
    #[serde(default)]
    pub youtube: YoutubeConfig,
    #[serde(default)]
    pub bandcamp: BandcampConfig,
    #[serde(default)]
    pub limits: Limits,
    #[serde(default)]
    pub paths: PathsConfig,
}

impl Config {
    /// The source settings of this configuration.
    #[must_use]
    pub fn sources(&self) -> SourcesConfig {
        SourcesConfig {
            audio: self.audio.clone(),
            http_source: self.http_source.clone(),
            youtube: self.youtube.clone(),
            bandcamp: self.bandcamp.clone(),
            limits: self.limits.clone(),
            paths: self.paths.clone(),
        }
    }
}

/// Who may invite the bot to rooms.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct InviteConfig {
    pub allow_users: Vec<UserId>,
    pub allow_servers: Vec<String>,
}

/// Persistent directories.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PathsConfig {
    pub data: PathBuf,
    pub cache: PathBuf,
}

impl Default for PathsConfig {
    fn default() -> Self {
        Self {
            data: PathBuf::from("/data"),
            cache: PathBuf::from("/cache"),
        }
    }
}

/// Loads the configuration from `path` (default `/config/canens.toml`; a
/// missing file is not an error) and the given environment map.
///
/// The process environment is never read here; see [`load_from_process`].
#[allow(clippy::implicit_hasher)]
pub fn load(path: Option<&Path>, env: &HashMap<String, String>) -> Result<Config, ConfigError> {
    let (figment, known_secrets) = merged(path, env)?;
    let config: Config = figment
        .extract()
        .map_err(|e| convert_figment_error(&e, &known_secrets))?;
    validate(&config)?;
    Ok(config)
}

/// Loads only the source settings (`[audio]`, `[http_source]`, `[youtube]`,
/// `[bandcamp]` and `[limits]`) from the same sources as [`load`]; the Matrix settings
/// are neither required nor checked.
#[allow(clippy::implicit_hasher)]
pub fn load_sources(
    path: Option<&Path>,
    env: &HashMap<String, String>,
) -> Result<SourcesConfig, ConfigError> {
    let (figment, known_secrets) = merged(path, env)?;
    let config: SourcesConfig = figment
        .extract()
        .map_err(|e| convert_figment_error(&e, &known_secrets))?;
    validate_sources(&config.audio, &config.youtube)?;
    Ok(config)
}

/// Like [`load_sources`], using the real process environment.
pub fn load_sources_from_process(path: Option<&Path>) -> Result<SourcesConfig, ConfigError> {
    let env = env_from_os(std::env::vars_os())?;
    load_sources(path, &env)
}

/// Merges the file, the environment and the `*_FILE` secrets. Also returns
/// the secret values seen, so that errors can redact them.
fn merged(
    path: Option<&Path>,
    env: &HashMap<String, String>,
) -> Result<(Figment, Vec<String>), ConfigError> {
    let path = path.unwrap_or_else(|| Path::new(DEFAULT_CONFIG_PATH));
    let mut figment = Figment::new();
    if let Some(text) = read_config_file(path)? {
        figment = figment.merge(Toml::string(&text));
    }
    let mut known_secrets: Vec<String> = Vec::new();

    // Plain environment variables; `*_FILE` variables are handled below.
    let mut entries: Vec<(String, &String, &String)> = env
        .iter()
        .filter(|(k, _)| !k.ends_with("_FILE"))
        .filter_map(|(k, v)| {
            let rest = k.strip_prefix(ENV_PREFIX)?;
            let key = rest.to_ascii_lowercase().replace("__", ".");
            (!key.is_empty() && !key.split('.').any(str::is_empty)).then_some((key, k, v))
        })
        .collect();
    entries.sort();
    for (key, var, value) in entries {
        let value = value.clone();
        if SECRET_KEYS.iter().any(|(s, k)| key == format!("{s}.{k}")) {
            if value.trim().is_empty() {
                return Err(ConfigError::EmptySecret { var: var.clone() });
            }
            known_secrets.push(value.clone());
        }
        figment = figment.merge(Serialized::default(&key, env_value(&key, value)));
    }

    // File-based secrets override plain environment values.
    for (section, key) in SECRET_KEYS {
        let var = format!(
            "{ENV_PREFIX}{}__{}_FILE",
            section.to_ascii_uppercase(),
            key.to_ascii_uppercase()
        );
        let Some(file) = env.get(&var) else { continue };
        let content = std::fs::read_to_string(file).map_err(|e| ConfigError::SecretFile {
            var: var.clone(),
            path: file.clone(),
            reason: e.kind().to_string(),
        })?;
        let content = content.trim().to_owned();
        if content.is_empty() {
            return Err(ConfigError::EmptySecret { var });
        }
        known_secrets.push(content.clone());
        figment = figment.merge(Serialized::default(
            &format!("{section}.{key}"),
            Value::from(content),
        ));
    }

    Ok((figment, known_secrets))
}

/// Loads the configuration using the real process environment.
///
/// Only `CANENS_*` variables are read; one that is not valid UTF-8 is an
/// error, while other variables are ignored whatever they contain.
pub fn load_from_process(path: Option<&Path>) -> Result<Config, ConfigError> {
    let env = env_from_os(std::env::vars_os())?;
    load(path, &env)
}

/// Keeps the `CANENS_*` variables of an OS environment as UTF-8 strings.
fn env_from_os(
    vars: impl IntoIterator<Item = (OsString, OsString)>,
) -> Result<HashMap<String, String>, ConfigError> {
    let mut env = HashMap::new();
    for (name, value) in vars {
        let lossy = name.to_string_lossy();
        if !lossy.starts_with(ENV_PREFIX) {
            continue;
        }
        let var = lossy.into_owned();
        let (Ok(name), Ok(value)) = (name.into_string(), value.into_string()) else {
            return Err(ConfigError::NonUtf8Env { var });
        };
        env.insert(name, value);
    }
    Ok(env)
}

/// Reads the configuration file. A missing file yields `None`; anything else
/// that prevents reading it (a directory in its place, missing permissions)
/// is an error naming the path.
fn read_config_file(path: &Path) -> Result<Option<String>, ConfigError> {
    let file_error = |reason: String| ConfigError::ConfigFile {
        path: path.display().to_string(),
        reason,
    };
    let metadata = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(file_error(e.kind().to_string())),
    };
    if !metadata.is_file() {
        return Err(file_error("not a regular file".to_owned()));
    }
    std::fs::read_to_string(path)
        .map(Some)
        .map_err(|e| file_error(e.kind().to_string()))
}

fn env_value(key: &str, raw: String) -> Value {
    if STRUCTURED_KEYS.contains(&key) || key.starts_with("limits.") {
        // Parsing a `Value` is infallible.
        let Ok(value) = raw.parse::<Value>();
        value
    } else {
        Value::from(raw)
    }
}

/// Builds a message from a figment error that never echoes input values:
/// only the key path and the expectation are reported.
fn convert_figment_error(err: &figment::Error, secrets: &[String]) -> ConfigError {
    let mut parts = Vec::new();
    for e in err.clone() {
        let path = e.path.join(".");
        let detail = match &e.kind {
            Kind::InvalidType(_, expected) => format!("invalid type, expected {expected}"),
            Kind::InvalidValue(_, expected) => format!("invalid value, expected {expected}"),
            Kind::InvalidLength(_, expected) => format!("invalid length, expected {expected}"),
            Kind::UnknownField(name, _) => format!("unknown setting `{name}`"),
            Kind::UnknownVariant(_, expected) => {
                format!("unknown variant, expected one of {expected:?}")
            }
            Kind::MissingField(name) => format!("missing required field `{name}`"),
            // A message without a path comes from parsing a source (for
            // example TOML syntax errors), which may quote the input.
            Kind::Message(msg) if !e.path.is_empty() => msg.clone(),
            _ => "invalid or unparsable value (details withheld)".to_owned(),
        };
        parts.push(if path.is_empty() {
            detail
        } else {
            format!("`{path}`: {detail}")
        });
    }
    let mut message = parts.join("; ");
    for secret in secrets.iter().filter(|s| !s.is_empty()) {
        message = message.replace(secret.as_str(), "[redacted]");
    }
    ConfigError::Invalid(message)
}

fn validate(config: &Config) -> Result<(), ConfigError> {
    match (&config.matrix.password, &config.matrix.access_token) {
        (Some(_), Some(_)) => {
            return Err(validation(
                "matrix.password",
                "and `matrix.access_token` are mutually exclusive; set exactly one",
            ));
        }
        (None, None) => {
            return Err(validation(
                "matrix.password",
                "or `matrix.access_token` is required; set exactly one",
            ));
        }
        _ => {}
    }
    if config.playback.default_volume > MAX_VOLUME {
        return Err(validation(
            "playback.default_volume",
            format!("must be at most {MAX_VOLUME}"),
        ));
    }
    let prefix = &config.playback.prefix;
    let chars = prefix.chars().count();
    if chars == 0 || chars > MAX_PREFIX_CHARS || prefix.chars().any(char::is_whitespace) {
        return Err(validation(
            "playback.prefix",
            format!("must be 1 to {MAX_PREFIX_CHARS} non-whitespace characters"),
        ));
    }
    // User ids in `admins` and `invites.allow_users` are validated while
    // deserializing (`UserId` parses itself).
    validate_sources(&config.audio, &config.youtube)
}

fn validate_sources(audio: &AudioConfig, youtube: &YoutubeConfig) -> Result<(), ConfigError> {
    let durations = [
        ("audio.start_timeout", audio.start_timeout),
        ("audio.stall_timeout", audio.stall_timeout),
        ("youtube.resolve_timeout", youtube.resolve_timeout),
        ("youtube.stream_timeout", youtube.stream_timeout),
    ];
    for (field, value) in durations {
        if value.is_zero() {
            return Err(validation(field, "must be longer than zero"));
        }
    }
    if youtube.session_check_interval < MIN_SESSION_CHECK_INTERVAL {
        return Err(validation(
            "youtube.session_check_interval",
            "must be at least one minute",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::ffi::OsString;
    use std::io::Write;

    use super::*;

    fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn minimal() -> Vec<(&'static str, &'static str)> {
        vec![
            ("CANENS_MATRIX__HOMESERVER", "https://matrix.example.org"),
            ("CANENS_MATRIX__USER", "@canens:example.org"),
            ("CANENS_MATRIX__PASSWORD", "s3cret"),
        ]
    }

    fn write_file(dir: &tempfile::TempDir, name: &str, content: &str) -> std::path::PathBuf {
        let path = dir.path().join(name);
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(content.as_bytes()).unwrap();
        path
    }

    #[test]
    fn self_update_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_file(&dir, "canens.toml", "[youtube]\nself_update = true\n");
        let err = load(Some(&path), &env(&minimal())).unwrap_err();
        assert!(err.to_string().contains("self_update"), "{err}");
        let err = load_sources(Some(&path), &HashMap::new()).unwrap_err();
        assert!(err.to_string().contains("self_update"), "{err}");
    }

    #[test]
    fn unknown_keys_are_rejected_in_every_section() {
        let dir = tempfile::tempdir().unwrap();
        for section in [
            "matrix",
            "http",
            "log",
            "limits",
            "playback",
            "youtube",
            "bandcamp",
            "audio",
            "http_source",
            "invites",
            "paths",
        ] {
            let path = write_file(&dir, "c.toml", &format!("[{section}]\nnot_a_key = 1\n"));
            let err = load(Some(&path), &env(&minimal())).unwrap_err();
            assert!(err.to_string().contains("not_a_key"), "{section}: {err}");
        }
    }

    #[test]
    fn unrelated_top_level_variables_are_ignored() {
        // Kubernetes sets `CANENS_PORT` and the like for a service named canens.
        let mut vars = minimal();
        vars.push(("CANENS_SERVICE_HOST", "10.0.0.1"));
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("absent.toml");
        load(Some(&missing), &env(&vars)).unwrap();
    }

    #[test]
    fn defaults_without_file() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("absent.toml");
        let cfg = load(Some(&missing), &env(&minimal())).unwrap();
        assert_eq!(cfg.http.bind, "0.0.0.0:23648".parse().unwrap());
        assert_eq!(cfg.log.format, LogFormat::Pretty);
        assert_eq!(cfg.log.level, "info");
        assert_eq!(cfg.playback.prefix, "!");
        assert_eq!(cfg.playback.default_volume, 100);
        assert_eq!(cfg.playback.alone_timeout, Duration::from_secs(120));
        assert_eq!(cfg.playback.idle_timeout, Duration::from_secs(600));
        assert_eq!(cfg.playback.max_active_calls, 8);
        assert_eq!(cfg.matrix.membership_format, MembershipFormat::RoomState);
        assert_eq!(cfg.limits, Limits::default());
        assert!(cfg.youtube.enabled);
        assert!(cfg.youtube.cookies.is_none());
        assert_eq!(cfg.admins.len(), 0);
        assert_eq!(cfg.invites.allow_users.len(), 0);
        assert_eq!(cfg.invites.allow_servers.len(), 0);
        assert_eq!(cfg.paths.data, std::path::PathBuf::from("/data"));
        assert_eq!(cfg.paths.cache, std::path::PathBuf::from("/cache"));
    }

    #[test]
    fn source_sections_have_defaults() {
        let cfg = load(None, &env(&minimal())).unwrap();
        assert_eq!(cfg.audio.start_timeout, Duration::from_secs(20));
        assert_eq!(cfg.audio.stall_timeout, Duration::from_secs(15));
        assert_eq!(cfg.audio.pause_keep, Duration::from_secs(60));
        assert_eq!(cfg.audio.ffmpeg, PathBuf::from("ffmpeg"));
        assert!(cfg.http_source.enabled);
        assert!(!cfg.http_source.allow_private_networks);
        assert!(cfg.bandcamp.enabled);
        assert_eq!(cfg.youtube.program, PathBuf::from("yt-dlp"));
        assert_eq!(cfg.youtube.resolve_timeout, Duration::from_secs(60));
        assert_eq!(cfg.youtube.stream_timeout, Duration::from_secs(30));
    }

    #[test]
    fn source_sections_from_env() {
        let mut pairs = minimal();
        pairs.push(("CANENS_AUDIO__STALL_TIMEOUT", "7s"));
        pairs.push(("CANENS_AUDIO__FFMPEG", "/usr/local/bin/ffmpeg"));
        pairs.push(("CANENS_HTTP_SOURCE__ALLOW_PRIVATE_NETWORKS", "true"));
        pairs.push(("CANENS_HTTP_SOURCE__ENABLED", "false"));
        pairs.push(("CANENS_BANDCAMP__ENABLED", "false"));
        pairs.push(("CANENS_YOUTUBE__RESOLVE_TIMEOUT", "2m"));
        let cfg = load(None, &env(&pairs)).unwrap();
        assert_eq!(cfg.audio.stall_timeout, Duration::from_secs(7));
        assert_eq!(cfg.audio.ffmpeg, PathBuf::from("/usr/local/bin/ffmpeg"));
        assert!(cfg.http_source.allow_private_networks);
        assert!(!cfg.http_source.enabled);
        assert!(!cfg.bandcamp.enabled);
        assert!(!cfg.sources().bandcamp.enabled);
        assert_eq!(cfg.youtube.resolve_timeout, Duration::from_secs(120));
    }

    #[test]
    fn zero_timeout_rejected() {
        let mut pairs = minimal();
        pairs.push(("CANENS_AUDIO__START_TIMEOUT", "0s"));
        let err = load(None, &env(&pairs)).unwrap_err();
        assert!(err.to_string().contains("audio.start_timeout"), "{err}");
    }

    #[test]
    fn sources_load_without_matrix() {
        let pairs = [
            ("CANENS_HTTP_SOURCE__ALLOW_PRIVATE_NETWORKS", "true"),
            ("CANENS_AUDIO__STALL_TIMEOUT", "3s"),
        ];
        let cfg = load_sources(None, &env(&pairs)).unwrap();
        assert!(cfg.http_source.allow_private_networks);
        assert_eq!(cfg.audio.stall_timeout, Duration::from_secs(3));
        assert!(cfg.youtube.enabled);
        assert_eq!(cfg.limits, Limits::default());

        let err =
            load_sources(None, &env(&[("CANENS_YOUTUBE__STREAM_TIMEOUT", "0s")])).unwrap_err();
        assert!(err.to_string().contains("youtube.stream_timeout"), "{err}");
    }

    #[test]
    fn session_check_interval_is_at_least_one_minute() {
        let load = |value| {
            load_sources(
                None,
                &env(&[("CANENS_YOUTUBE__SESSION_CHECK_INTERVAL", value)]),
            )
        };
        let err = load("59s").unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid configuration: `youtube.session_check_interval` must be at least one minute"
        );
        let cfg = load("1m").unwrap();
        assert_eq!(cfg.youtube.session_check_interval, Duration::from_mins(1));
    }

    #[test]
    fn file_values_are_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_file(
            &dir,
            "c.toml",
            r#"
admins = ["@root:example.org"]
[matrix]
homeserver = "https://matrix.example.org"
user = "@canens:example.org"
access_token = "tok"
membership_format = "msc"
[playback]
alone_timeout = "2m"
[log]
format = "json"
[limits]
max_queue = 5
max_track_duration = "10m"
"#,
        );
        let cfg = load(Some(&path), &HashMap::new()).unwrap();
        assert_eq!(cfg.admins[0].as_str(), "@root:example.org");
        assert_eq!(cfg.matrix.membership_format, MembershipFormat::Msc);
        assert_eq!(cfg.playback.alone_timeout, Duration::from_secs(120));
        assert_eq!(cfg.log.format, LogFormat::Json);
        assert_eq!(cfg.limits.max_queue, 5);
        assert_eq!(
            cfg.limits.max_track_duration,
            Some(Duration::from_secs(600))
        );
        assert_eq!(cfg.matrix.access_token.unwrap().expose(), "tok");
    }

    #[test]
    fn env_overrides_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_file(
            &dir,
            "c.toml",
            "[matrix]\nhomeserver = \"https://matrix.example.org\"\nuser = \"@canens:example.org\"\npassword = \"p\"\n[playback]\nprefix = \".\"\n",
        );
        let cfg = load(Some(&path), &env(&[("CANENS_PLAYBACK__PREFIX", "?")])).unwrap();
        assert_eq!(cfg.playback.prefix, "?");
    }

    #[test]
    fn env_admins_array() {
        let mut pairs = minimal();
        pairs.push(("CANENS_ADMINS", r#"["@a:example.org", "@b:example.org"]"#));
        pairs.push(("CANENS_INVITES__ALLOW_SERVERS", r#"["example.org"]"#));
        pairs.push(("CANENS_YOUTUBE__ENABLED", "false"));
        pairs.push(("CANENS_PLAYBACK__DEFAULT_VOLUME", "80"));
        let cfg = load(None, &env(&pairs)).unwrap();
        assert_eq!(cfg.admins.len(), 2);
        assert_eq!(cfg.admins[1].as_str(), "@b:example.org");
        assert_eq!(cfg.invites.allow_servers, vec!["example.org".to_owned()]);
        assert!(!cfg.youtube.enabled);
        assert_eq!(cfg.playback.default_volume, 80);
    }

    #[test]
    fn numeric_looking_secret_stays_string() {
        let mut pairs = minimal();
        pairs.retain(|(k, _)| *k != "CANENS_MATRIX__PASSWORD");
        pairs.push(("CANENS_MATRIX__PASSWORD", "12345"));
        let cfg = load(None, &env(&pairs)).unwrap();
        assert_eq!(cfg.matrix.password.unwrap().expose(), "12345");
    }

    #[test]
    fn secret_from_file() {
        let dir = tempfile::tempdir().unwrap();
        let secret = write_file(&dir, "pw", "s3cret\n");
        let mut pairs = minimal();
        pairs.retain(|(k, _)| *k != "CANENS_MATRIX__PASSWORD");
        let secret_path = secret.to_str().unwrap().to_owned();
        pairs.push(("CANENS_MATRIX__PASSWORD_FILE", &secret_path));
        let cfg = load(None, &env(&pairs)).unwrap();
        assert_eq!(cfg.matrix.password.unwrap().expose(), "s3cret");
    }

    #[test]
    fn secret_file_overrides_plain_env() {
        let dir = tempfile::tempdir().unwrap();
        let secret = write_file(&dir, "pw", "  from-file \n");
        let secret_path = secret.to_str().unwrap().to_owned();
        let mut pairs = minimal();
        pairs.push(("CANENS_MATRIX__PASSWORD_FILE", &secret_path));
        let cfg = load(None, &env(&pairs)).unwrap();
        assert_eq!(cfg.matrix.password.unwrap().expose(), "from-file");
    }

    #[test]
    fn youtube_cookies_from_file_keep_content() {
        let dir = tempfile::tempdir().unwrap();
        let cookies = write_file(
            &dir,
            "cookies.txt",
            "# Netscape HTTP Cookie File\n.example.org\tTRUE\t/\tTRUE\t0\tk\tv\n",
        );
        let path = cookies.to_str().unwrap().to_owned();
        let mut pairs = minimal();
        pairs.push(("CANENS_YOUTUBE__COOKIES_FILE", &path));
        let cfg = load(None, &env(&pairs)).unwrap();
        let content = cfg.youtube.cookies.unwrap();
        assert!(content.expose().starts_with("# Netscape"));
        assert!(content.expose().contains('\t'));
    }

    #[test]
    fn missing_secret_file_names_variable_and_path() {
        let mut pairs = minimal();
        pairs.push(("CANENS_MATRIX__RECOVERY_KEY_FILE", "/nonexistent/recovery"));
        let err = load(None, &env(&pairs)).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("CANENS_MATRIX__RECOVERY_KEY_FILE"), "{msg}");
        assert!(msg.contains("/nonexistent/recovery"), "{msg}");
        assert!(!msg.contains("s3cret"), "{msg}");
    }

    #[test]
    fn both_password_and_token_rejected() {
        let mut pairs = minimal();
        pairs.push(("CANENS_MATRIX__ACCESS_TOKEN", "tok"));
        let err = load(None, &env(&pairs)).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("matrix.password"), "{msg}");
        assert!(msg.contains("matrix.access_token"), "{msg}");
    }

    #[test]
    fn neither_password_nor_token_rejected() {
        let pairs = [
            ("CANENS_MATRIX__HOMESERVER", "https://matrix.example.org"),
            ("CANENS_MATRIX__USER", "@canens:example.org"),
        ];
        let err = load(None, &env(&pairs)).unwrap_err();
        assert!(err.to_string().contains("matrix.password"));
    }

    #[test]
    fn volume_and_prefix_validated() {
        let mut pairs = minimal();
        pairs.push(("CANENS_PLAYBACK__DEFAULT_VOLUME", "151"));
        let err = load(None, &env(&pairs)).unwrap_err();
        assert!(err.to_string().contains("playback.default_volume"));

        for bad in ["", "abcd", "a b"] {
            let mut pairs = minimal();
            pairs.push(("CANENS_PLAYBACK__PREFIX", bad));
            let err = load(None, &env(&pairs)).unwrap_err();
            assert!(err.to_string().contains("playback.prefix"), "{bad:?}");
        }
    }

    #[test]
    fn invalid_admin_rejected() {
        let mut pairs = minimal();
        pairs.push(("CANENS_ADMINS", r#"["not-a-user"]"#));
        let err = load(None, &env(&pairs)).unwrap_err();
        assert!(err.to_string().contains("admins"));
    }

    #[test]
    fn invalid_invite_user_rejected() {
        let mut pairs = minimal();
        pairs.push(("CANENS_INVITES__ALLOW_USERS", r#"["garbage"]"#));
        let err = load(None, &env(&pairs)).unwrap_err();
        assert!(err.to_string().contains("invites.allow_users"), "{err}");
    }

    #[test]
    fn empty_secret_from_env_rejected() {
        let mut pairs = minimal();
        pairs.retain(|(k, _)| *k != "CANENS_MATRIX__PASSWORD");
        pairs.push(("CANENS_MATRIX__PASSWORD", "  "));
        let err = load(None, &env(&pairs)).unwrap_err();
        assert!(err.to_string().contains("CANENS_MATRIX__PASSWORD"), "{err}");
    }

    #[test]
    fn empty_secret_file_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let secret = write_file(&dir, "token", " \n");
        let secret_path = secret.to_str().unwrap().to_owned();
        let mut pairs = minimal();
        pairs.retain(|(k, _)| *k != "CANENS_MATRIX__PASSWORD");
        pairs.push(("CANENS_MATRIX__ACCESS_TOKEN_FILE", &secret_path));
        let err = load(None, &env(&pairs)).unwrap_err();
        assert!(
            err.to_string().contains("CANENS_MATRIX__ACCESS_TOKEN_FILE"),
            "{err}"
        );
    }

    #[test]
    fn config_path_that_is_a_directory_rejected() {
        // Docker creates a directory when the bind-mounted file is missing.
        let dir = tempfile::tempdir().unwrap();
        let err = load(Some(dir.path()), &env(&minimal())).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains(dir.path().to_str().unwrap()), "{msg}");
        assert!(msg.contains("not a regular file"), "{msg}");
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_config_file_rejected() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().unwrap();
        let path = write_file(&dir, "c.toml", "");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::read(&path).is_ok() {
            // Running with privileges that ignore file modes.
            return;
        }
        let err = load(Some(&path), &env(&minimal())).unwrap_err();
        assert!(err.to_string().contains(path.to_str().unwrap()), "{err}");
    }

    #[test]
    fn env_from_os_keeps_only_canens_variables() {
        let vars = vec![
            (OsString::from("PATH"), OsString::from("/usr/bin")),
            (
                OsString::from("CANENS_MATRIX__USER"),
                OsString::from("@canens:example.org"),
            ),
        ];
        let env = env_from_os(vars).unwrap();
        assert_eq!(env.len(), 1);
        assert_eq!(env["CANENS_MATRIX__USER"], "@canens:example.org");
    }

    #[cfg(unix)]
    #[test]
    fn env_from_os_rejects_non_utf8_canens_value() {
        use std::os::unix::ffi::OsStringExt as _;

        let vars = vec![
            (
                OsString::from("OTHER"),
                OsString::from_vec(vec![0xff, 0xfe]),
            ),
            (
                OsString::from("CANENS_MATRIX__PASSWORD"),
                OsString::from_vec(vec![b's', 0xff]),
            ),
        ];
        let err = env_from_os(vars).unwrap_err();
        assert_eq!(
            err,
            ConfigError::NonUtf8Env {
                var: "CANENS_MATRIX__PASSWORD".to_owned()
            }
        );
        assert!(err.to_string().contains("CANENS_MATRIX__PASSWORD"));
    }

    #[test]
    fn missing_matrix_section_is_an_error() {
        let err = load(None, &HashMap::new()).unwrap_err();
        assert!(err.to_string().contains("matrix"), "{err}");
    }

    #[test]
    fn debug_never_shows_secret() {
        let cfg = load(None, &env(&minimal())).unwrap();
        assert!(!format!("{cfg:?}").contains("s3cret"));
        assert!(format!("{cfg:?}").contains("[redacted]"));

        // A type error on a field next to a secret.
        let mut pairs = minimal();
        pairs.push(("CANENS_PLAYBACK__DEFAULT_VOLUME", "s3cret"));
        let err = load(None, &env(&pairs)).unwrap_err();
        assert!(!format!("{err:?}").contains("s3cret"));
        assert!(!err.to_string().contains("s3cret"));

        // A syntax error in a file that contains a secret.
        let dir = tempfile::tempdir().unwrap();
        let path = write_file(&dir, "bad.toml", "[matrix]\npassword = \"s3cret\" oops\n");
        let err = load(Some(&path), &HashMap::new()).unwrap_err();
        assert!(!format!("{err:?}").contains("s3cret"));
        assert!(!err.to_string().contains("s3cret"));

        // A wrongly typed secret.
        let path = write_file(&dir, "typed.toml", "[matrix]\npassword = 12345\n");
        let err = load(Some(&path), &HashMap::new()).unwrap_err();
        assert!(!err.to_string().contains("12345"));
    }

    #[test]
    fn example_toml_parses() {
        let text = include_str!("../../../canens.example.toml");
        assert!(!text.contains("s3cret"));
        let dir = tempfile::tempdir().unwrap();
        let path = write_file(&dir, "example.toml", text);
        let cfg = load(Some(&path), &env(&[("CANENS_MATRIX__PASSWORD", "x")])).unwrap();
        assert_eq!(
            cfg.matrix.homeserver.as_str(),
            "https://matrix.example.org/"
        );
        assert_eq!(cfg.matrix.user, "@canens:example.org");
        assert_eq!(cfg.audio.stall_timeout, Duration::from_secs(15));
        assert!(!cfg.http_source.allow_private_networks);
        assert_eq!(cfg.youtube.stream_timeout, Duration::from_secs(30));
        assert!(text.contains("\n[bandcamp]\n"));
        assert!(cfg.bandcamp.enabled);
        assert!(text.contains("\nsession_check_interval = \"10m\"\n"));
        assert_eq!(cfg.youtube.session_check_interval, Duration::from_mins(10));
    }
}
