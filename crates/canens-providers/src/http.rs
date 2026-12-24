// SPDX-License-Identifier: AGPL-3.0-or-later

//! Provider for plain HTTP(S) audio files, internet radio streams and the
//! m3u/pls playlists that point to them.
//!
//! All requests go through [`GuardedClient`]. Error texts never contain URLs
//! or server responses.

use std::time::Duration;

use async_trait::async_trait;
use canens_core::{Source, StreamInput, StreamSpec, TrackRef};
use canens_net::{GuardedClient, NetError, NetPolicy, check_url, classify, client};
use percent_encoding::percent_decode_str;
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderMap};
use url::Url;

use crate::{Item, Provider, ProviderError, ProviderHealth, ResolveLimits, Resolved};

/// Upper bound of a playlist body.
const MAX_BODY: usize = 64 * 1024;

const M3U_TYPES: [&str; 4] = [
    "audio/x-mpegurl",
    "audio/mpegurl",
    "application/vnd.apple.mpegurl",
    "application/x-mpegurl",
];
const PLS_TYPES: [&str; 2] = ["audio/x-scpls", "application/pls+xml"];

/// Provider for direct HTTP(S) streams. Registered last: it matches any
/// `http`/`https` URL.
#[derive(Debug)]
pub struct Http {
    policy: NetPolicy,
    probe_timeout: Duration,
    client: Result<GuardedClient, String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PlaylistKind {
    M3u,
    Pls,
}

enum Probe {
    Track(TrackRef),
    Playlist(Vec<Url>),
}

impl Http {
    /// Creates the provider. `probe_timeout` bounds a whole `resolve`.
    #[must_use]
    pub fn new(policy: NetPolicy, probe_timeout: Duration) -> Self {
        let client = client(&policy).map_err(|e| e.to_string());
        Self {
            policy,
            probe_timeout,
            client,
        }
    }

    fn client(&self) -> Result<&GuardedClient, ProviderError> {
        self.client
            .as_ref()
            .map_err(|_| ProviderError::Internal("http client is not available".into()))
    }

    async fn resolve_inner(&self, input: &Url) -> Result<Resolved, ProviderError> {
        check_url(input, &self.policy).map_err(map_net)?;
        let client = self.client()?;
        let mut url = input.clone();
        let mut nested = false;
        loop {
            match probe(client, &url, input).await? {
                Probe::Track(track) => {
                    return Ok(Resolved {
                        title: None,
                        items: vec![Item::Ready(track)],
                        skipped_too_long: 0,
                        truncated: 0,
                    });
                }
                Probe::Playlist(urls) => {
                    if nested {
                        return Err(ProviderError::Unsupported);
                    }
                    nested = true;
                    url = urls.into_iter().next().ok_or(ProviderError::NotFound)?;
                }
            }
        }
    }
}

pub(crate) fn map_net(err: NetError) -> ProviderError {
    match err {
        NetError::Forbidden => ProviderError::Unavailable("address not allowed".into()),
        NetError::Scheme => ProviderError::Unsupported,
        NetError::TooManyRedirects => ProviderError::Unavailable("too many redirects".into()),
        NetError::Http(e) if e.is_timeout() => ProviderError::Timeout,
        NetError::Http(_) => ProviderError::Unavailable("request failed".into()),
    }
}

fn essence(headers: &HeaderMap) -> String {
    headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .map_or_else(String::new, |v| v.trim().to_ascii_lowercase())
}

fn has_icy(headers: &HeaderMap) -> bool {
    headers.keys().any(|k| k.as_str().starts_with("icy-"))
}

fn playlist_kind(url: &Url, ctype: &str, icy: bool) -> Option<PlaylistKind> {
    if M3U_TYPES.contains(&ctype) {
        return Some(PlaylistKind::M3u);
    }
    if PLS_TYPES.contains(&ctype) {
        return Some(PlaylistKind::Pls);
    }
    if icy || ctype.starts_with("text/html") {
        return None;
    }
    let last = url.path_segments()?.next_back()?;
    let ext = std::path::Path::new(last).extension()?.to_str()?;
    if ext.eq_ignore_ascii_case("m3u") || ext.eq_ignore_ascii_case("m3u8") {
        Some(PlaylistKind::M3u)
    } else if ext.eq_ignore_ascii_case("pls") {
        Some(PlaylistKind::Pls)
    } else {
        None
    }
}

fn is_audio(ctype: &str, icy: bool) -> bool {
    ctype.starts_with("audio/")
        || ctype == "application/ogg"
        || (ctype == "application/octet-stream" && icy)
}

fn title_from_url(url: &Url) -> Option<String> {
    let segment = url.path_segments()?.next_back()?;
    let decoded = percent_decode_str(segment).decode_utf8_lossy();
    let stem = match decoded.rsplit_once('.') {
        Some((stem, _)) if !stem.is_empty() => stem,
        _ => &decoded,
    };
    let stem = stem.trim();
    (!stem.is_empty()).then(|| stem.to_owned())
}

async fn probe(client: &GuardedClient, url: &Url, original: &Url) -> Result<Probe, ProviderError> {
    let mut response = client
        .get(url)
        .map_err(map_net)?
        .header("Icy-MetaData", "1")
        .send()
        .await
        .map_err(|e| map_net(classify(e)))?;
    let status = response.status();
    if status == reqwest::StatusCode::NOT_FOUND || status == reqwest::StatusCode::GONE {
        return Err(ProviderError::NotFound);
    }
    if !status.is_success() {
        return Err(ProviderError::Unavailable("request failed".into()));
    }
    let headers = response.headers().clone();
    let ctype = essence(&headers);
    let icy = has_icy(&headers);

    if let Some(kind) = playlist_kind(url, &ctype, icy) {
        let mut body = Vec::new();
        while body.len() < MAX_BODY {
            match response.chunk().await {
                Ok(Some(chunk)) => {
                    let room = MAX_BODY - body.len();
                    body.extend_from_slice(&chunk[..chunk.len().min(room)]);
                }
                Ok(None) => break,
                Err(e) => return Err(map_net(classify(e))),
            }
        }
        let text = String::from_utf8_lossy(&body);
        // An HLS media playlist lists segments, not a station.
        if text.contains("#EXT-X-TARGETDURATION") {
            return Err(ProviderError::Unsupported);
        }
        let urls = match kind {
            PlaylistKind::M3u => canens_net::parse_m3u(&text),
            PlaylistKind::Pls => canens_net::parse_pls(&text),
        };
        if urls.is_empty() {
            return Err(ProviderError::NotFound);
        }
        return Ok(Probe::Playlist(urls));
    }

    if !is_audio(&ctype, icy) {
        return Err(ProviderError::Unsupported);
    }
    let live = icy || !headers.contains_key(CONTENT_LENGTH);
    let title = headers
        .get("icy-name")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_owned)
        .or_else(|| title_from_url(url));
    Ok(Probe::Track(TrackRef {
        source: Source::Http,
        locator: url.to_string(),
        title,
        artist: None,
        duration: None,
        is_live: live,
        original_url: Some(original.to_string()),
    }))
}

#[async_trait]
impl Provider for Http {
    fn id(&self) -> &'static str {
        Source::Http.as_str()
    }

    fn matches(&self, input: &Url) -> bool {
        matches!(input.scheme(), "http" | "https")
    }

    async fn resolve(
        &self,
        input: &Url,
        _limits: &ResolveLimits,
    ) -> Result<Resolved, ProviderError> {
        tokio::time::timeout(self.probe_timeout, self.resolve_inner(input))
            .await
            .map_err(|_| ProviderError::Timeout)?
    }

    async fn stream(&self, track: &TrackRef) -> Result<StreamSpec, ProviderError> {
        Ok(StreamSpec {
            input: StreamInput::Fetched {
                url: track.locator.clone(),
                icy: track.is_live,
            },
            live: track.is_live,
            seekable: !track.is_live,
        })
    }

    async fn health(&self) -> ProviderHealth {
        ProviderHealth::Healthy
    }
}
