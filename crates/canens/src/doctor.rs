// SPDX-License-Identifier: AGPL-3.0-or-later

//! `canens doctor`: checks the setup and prints one line for each check.
//!
//! The doctor never opens the crypto store, so it can run beside the bot. It
//! reads `session.json` only for the access token and prints no secrets.

use std::ffi::OsStr;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use url::Url;

use canens::config::{self, Config};
use canens::sources;

use crate::cli::ensure_writable_dir_async;

/// Time limit for each network call and each program.
const TIMEOUT: Duration = Duration::from_secs(10);
/// Longest version line that is printed.
const MAX_DETAIL: usize = 100;
/// MSC4143 transports endpoints and the field each carries its array in.
const TRANSPORTS: [(&str, &str); 2] = [
    ("_matrix/client/v1/rtc/transports", "transports"),
    (
        "_matrix/client/unstable/org.matrix.msc4143/rtc/transports",
        "rtc_transports",
    ),
];

/// The outcome of one check: the detail to print.
type Check = Result<String, String>;

/// Prints the check lines and remembers whether any failed.
#[derive(Default)]
struct Report {
    failed: bool,
}

impl Report {
    async fn line(&mut self, name: &str, result: Check) -> Result<()> {
        let text = match result {
            Ok(detail) => format!("ok   {name}: {detail}\n"),
            Err(detail) => {
                self.failed = true;
                format!("FAIL {name}: {detail}\n")
            }
        };
        let mut stdout = tokio::io::stdout();
        stdout
            .write_all(text.as_bytes())
            .await
            .context("writing to stdout")?;
        stdout.flush().await.context("writing to stdout")
    }
}

/// Runs every check; fails when any check failed.
pub async fn run(config_path: &Path) -> Result<()> {
    let mut report = Report::default();
    let cfg = match config::load_from_process(Some(config_path)) {
        Ok(cfg) => {
            report.line("config", Ok("loaded".to_owned())).await?;
            cfg
        }
        Err(e) => {
            report.line("config", Err(e.to_string())).await?;
            return Err(anyhow!("one or more checks failed"));
        }
    };

    let data_dir = cfg.paths.data.clone();
    let data = ensure_writable_dir_async(&data_dir)
        .await
        .map(|()| "writable".to_owned())
        .map_err(|e| format!("{e:#}"));
    report.line("data dir", data).await?;

    match reqwest::Client::builder().timeout(TIMEOUT).build() {
        Ok(http) => check_homeserver(&mut report, &http, &cfg).await?,
        Err(e) => {
            report
                .line("homeserver", Err(format!("building the HTTP client: {e}")))
                .await?;
        }
    }

    check_programs(&mut report, &cfg).await?;
    let health = tokio::time::timeout(TIMEOUT, sources::registry(&cfg.sources()).health()).await;
    match health {
        Ok(providers) => {
            for (id, health) in providers {
                let result = match health {
                    canens_providers::ProviderHealth::Healthy => Ok("healthy".to_owned()),
                    canens_providers::ProviderHealth::Unhealthy(why) => Err(why),
                };
                report.line(&format!("provider {id}"), result).await?;
            }
        }
        Err(_) => {
            report
                .line("providers", Err("health check timed out".to_owned()))
                .await?;
        }
    }

    if report.failed {
        Err(anyhow!("one or more checks failed"))
    } else {
        Ok(())
    }
}

/// The homeserver checks: reachability, the saved session, call focus and
/// cross-signing.
async fn check_homeserver(report: &mut Report, http: &reqwest::Client, cfg: &Config) -> Result<()> {
    let base = base_url(&cfg.matrix.homeserver);
    let versions = get_json(http, &base, "_matrix/client/versions", None)
        .await
        .and_then(|body| {
            body.get("versions")
                .and_then(Value::as_array)
                .map(|_| "answers /_matrix/client/versions".to_owned())
                .ok_or_else(|| "the answer lists no versions".to_owned())
        });
    let reachable = versions.is_ok();
    report.line("homeserver", versions).await?;
    if !reachable {
        report
            .line(
                "whoami",
                Err("skipped: the homeserver is unreachable".to_owned()),
            )
            .await?;
        report
            .line(
                "livekit focus",
                Err("skipped: the homeserver is unreachable".to_owned()),
            )
            .await?;
        return Ok(());
    }

    let token = saved_token(&cfg.paths.data.join("matrix").join("session.json")).await;
    let mut user_id = None;
    match &token {
        Ok(Some(token)) => {
            let whoami = get_json(http, &base, "_matrix/client/v3/account/whoami", Some(token))
                .await
                .and_then(|body| whoami_user(&body, &cfg.matrix.user));
            user_id = whoami.as_ref().ok().cloned();
            report
                .line("whoami", whoami.map(|id| format!("logged in as {id}")))
                .await?;
        }
        Ok(None) => {
            report
                .line("whoami", Ok("not logged in yet".to_owned()))
                .await?;
        }
        Err(e) => report.line("whoami", Err(e.clone())).await?,
    }

    let bearer = token.as_ref().ok().and_then(Option::as_deref);
    let well_known = well_known_bases(&cfg.matrix.user, &base);
    report
        .line(
            "livekit focus",
            livekit_focus(http, &well_known, &base, bearer).await,
        )
        .await?;

    let cross = match (&token, user_id) {
        (Ok(None), _) => Ok("not checked: not logged in yet".to_owned()),
        (Err(_), _) => Err("skipped: no usable session".to_owned()),
        (_, Some(user)) => cross_signing(http, &base, bearer, &user).await,
        (_, None) => Err("skipped: whoami failed".to_owned()),
    };
    report.line("cross-signing", cross).await
}

/// The user the homeserver reports for the saved token; it must be the
/// configured account.
fn whoami_user(body: &Value, expected: &str) -> Result<String, String> {
    let id = body
        .get("user_id")
        .and_then(Value::as_str)
        .ok_or_else(|| "the answer names no user".to_owned())?;
    if id == expected {
        Ok(id.to_owned())
    } else {
        Err(format!(
            "the saved session belongs to {id}, but the configured user is {expected}"
        ))
    }
}

/// Where client discovery may live: the server name of `user` (the part
/// after the colon), then the homeserver itself. Both are `https` unless the
/// homeserver URL says otherwise for the second entry.
fn well_known_bases(user: &str, homeserver: &Url) -> Vec<Url> {
    let mut bases = Vec::new();
    if let Some((_, server_name)) = user.split_once(':')
        && let Ok(url) = Url::parse(&format!("https://{server_name}/"))
        && url.host().is_some()
    {
        bases.push(url);
    }
    bases.push(homeserver.clone());
    bases
}

/// `homeserver` with a trailing slash in its path, so `join` appends.
fn base_url(homeserver: &Url) -> Url {
    let mut base = homeserver.clone();
    if !base.path().ends_with('/') {
        let path = format!("{}/", base.path());
        base.set_path(&path);
    }
    base
}

/// The access token of the saved session: `Ok(None)` before the first login.
async fn saved_token(path: &Path) -> Result<Option<String>, String> {
    let path = path.to_path_buf();
    let session = tokio::task::spawn_blocking(move || canens_matrix::load_session(&path))
        .await
        .map_err(|_| "reading the saved session failed".to_owned())?
        .map_err(|_| "the saved session file is invalid".to_owned())?;
    Ok(session.map(|s| s.tokens.access_token))
}

/// GETs `path` under `base` and parses the JSON answer. Errors never carry
/// the answer or the token.
async fn get_json(
    http: &reqwest::Client,
    base: &Url,
    path: &str,
    token: Option<&str>,
) -> Result<Value, String> {
    let url = base.join(path).map_err(|_| "invalid URL".to_owned())?;
    let mut request = http.get(url);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    send_json(request).await
}

async fn send_json(request: reqwest::RequestBuilder) -> Result<Value, String> {
    let response = request
        .send()
        .await
        .map_err(|e| format!("request failed: {}", e.without_url()))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("HTTP {}", status.as_u16()));
    }
    let bytes = response
        .bytes()
        .await
        .map_err(|e| format!("reading the answer failed: {}", e.without_url()))?;
    serde_json::from_slice(&bytes).map_err(|_| "the answer is not JSON".to_owned())
}

/// Whether `list` holds a `LiveKit` entry.
fn has_livekit(list: Option<&Value>) -> bool {
    list.and_then(Value::as_array).is_some_and(|a| {
        a.iter()
            .any(|e| e.get("type").and_then(Value::as_str) == Some("livekit"))
    })
}

/// Looks for a `LiveKit` focus in `/.well-known/matrix/client` under each of
/// `well_known`, then at the transports endpoints under `base`.
async fn livekit_focus(
    http: &reqwest::Client,
    well_known: &[Url],
    base: &Url,
    token: Option<&str>,
) -> Check {
    for host in well_known {
        if let Ok(body) = get_json(http, host, "/.well-known/matrix/client", None).await
            && has_livekit(body.get("org.matrix.msc4143.rtc_foci"))
        {
            return Ok("announced in /.well-known/matrix/client".to_owned());
        }
    }
    for (path, field) in TRANSPORTS {
        if let Ok(body) = get_json(http, base, path, token).await
            && has_livekit(body.get(field))
        {
            return Ok(format!("announced by /{path}"));
        }
    }
    Err(
        "none announced in /.well-known/matrix/client (org.matrix.msc4143.rtc_foci) \
         or by the rtc/transports endpoint; calls need a LiveKit server"
            .to_owned(),
    )
}

/// Asks the homeserver for the bot's own keys and looks for a master key.
async fn cross_signing(
    http: &reqwest::Client,
    base: &Url,
    token: Option<&str>,
    user: &str,
) -> Check {
    let url = base
        .join("_matrix/client/v3/keys/query")
        .map_err(|_| "invalid URL".to_owned())?;
    let query = serde_json::json!({ "device_keys": { user: [] } });
    let mut request = http
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(query.to_string());
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let body = send_json(request).await?;
    if body
        .get("master_keys")
        .and_then(|m| m.get(user))
        .is_some_and(Value::is_object)
    {
        Ok("the bot has a master key".to_owned())
    } else {
        Err("the bot has no master key; start the bot once to create it".to_owned())
    }
}

/// Checks the programs the bot starts.
async fn check_programs(report: &mut Report, cfg: &Config) -> Result<()> {
    report
        .line(
            "ffmpeg",
            version(cfg.audio.ffmpeg.as_os_str(), "-version").await,
        )
        .await?;
    if cfg.youtube.enabled {
        report
            .line(
                "yt-dlp",
                version(cfg.youtube.program.as_os_str(), "--version").await,
            )
            .await?;
        report
            .line("deno", version(OsStr::new("deno"), "--version").await)
            .await?;
    }
    Ok(())
}

/// Runs `program arg` and returns the first line it prints.
async fn version(program: &OsStr, arg: &str) -> Check {
    let child = tokio::process::Command::new(program)
        .arg(arg)
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    let output = tokio::time::timeout(TIMEOUT, child)
        .await
        .map_err(|_| "timed out".to_owned())?
        .map_err(|e| format!("cannot run it: {}", e.kind()))?;
    if !output.status.success() {
        return Err(format!("exited with {}", output.status));
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let line: String = text
        .lines()
        .next()
        .unwrap_or("")
        .chars()
        .filter(|c| !c.is_control())
        .take(MAX_DETAIL)
        .collect();
    Ok(if line.is_empty() {
        "runs".to_owned()
    } else {
        line
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    use axum::Router;
    use axum::routing::get;

    /// Serves `well_known` as the client well-known; returns its base URL.
    async fn serve(well_known: &'static str) -> Url {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let app = Router::new().route(
            "/.well-known/matrix/client",
            get(move || async move { well_known }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Url::parse(&format!("http://127.0.0.1:{port}/")).unwrap()
    }

    const FOCUS: &str = r#"{"org.matrix.msc4143.rtc_foci":[{"type":"livekit","livekit_service_url":"https://lk.example.org"}]}"#;
    const NO_FOCUS: &str = r#"{"m.homeserver":{"base_url":"http://localhost"}}"#;

    #[test]
    fn well_known_is_asked_on_the_server_name_first() {
        let home = Url::parse("https://matrix.example.org/").unwrap();
        let bases = well_known_bases("@canens:example.org", &home);
        assert_eq!(
            bases.iter().map(Url::as_str).collect::<Vec<_>>(),
            ["https://example.org/", "https://matrix.example.org/"]
        );
        assert_eq!(well_known_bases("garbage", &home), [home]);
    }

    #[tokio::test]
    async fn focus_is_found_on_the_delegating_domain() {
        let http = reqwest::Client::new();
        let delegating = serve(FOCUS).await;
        // The homeserver itself announces nothing (it serves 404 for everything).
        let homeserver = serve(NO_FOCUS).await;
        let found =
            livekit_focus(&http, &[delegating, homeserver.clone()], &homeserver, None).await;
        assert!(found.is_ok(), "{found:?}");
    }

    #[tokio::test]
    async fn missing_focus_everywhere_fails() {
        let http = reqwest::Client::new();
        let homeserver = serve(NO_FOCUS).await;
        let found =
            livekit_focus(&http, std::slice::from_ref(&homeserver), &homeserver, None).await;
        assert!(found.is_err());
    }

    #[test]
    fn whoami_must_match_the_configured_user() {
        let body = serde_json::json!({ "user_id": "@other:example.org" });
        assert!(whoami_user(&body, "@canens:example.org").is_err());
        let body = serde_json::json!({ "user_id": "@canens:example.org" });
        assert_eq!(
            whoami_user(&body, "@canens:example.org").unwrap(),
            "@canens:example.org"
        );
    }
}
