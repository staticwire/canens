// SPDX-License-Identifier: AGPL-3.0-or-later

//! Provider for the public track and album pages of Bandcamp.
//!
//! Audio addresses are signed and expire. The locator names the page and the
//! ID of the track, and every playback reads the page again. Error texts never
//! contain URLs or text of the site.

use std::time::Duration;

use async_trait::async_trait;
use canens_core::{Source, StreamInput, StreamSpec, TrackRef};
use canens_net::{GuardedClient, NetPolicy, classify, client};
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use crate::http::map_net;
use crate::{Item, Provider, ProviderError, ProviderHealth, ResolveLimits, Resolved};

/// Upper bound of a page.
const MAX_PAGE: usize = 4 * 1024 * 1024;

/// Upper bound of the page data, before decoding.
const MAX_DATA: usize = 1024 * 1024;

/// Entries of an album that are looked at; the rest counts as truncated.
const MAX_ENTRIES: usize = 1000;

/// Characters kept of the artist of a page, which every entry can copy.
const MAX_ARTIST: usize = 500;

/// Longest path to the page of a track, in bytes.
const MAX_PATH: usize = 300;

/// Upper bound of a character reference, from after `&` to its `;`.
const MAX_REFERENCE: usize = 10;

/// Title of the page that the bot check of the site answers with.
const BOT_CHECK_TITLE: &str = "Client Challenge";

const REFUSED: &str = "only tracks and albums can be played from Bandcamp";
const SILENT_TRACK: &str = "this track cannot be streamed on Bandcamp";
const SILENT_ALBUM: &str = "this album cannot be streamed on Bandcamp";
const CAPPED: &str = "Bandcamp asks to buy this release to keep listening";
const NOT_LET_IN: &str = "Bandcamp did not let the bot in";
const UNREADABLE: &str = "the page could not be read";

/// Tracks and albums of Bandcamp, read from their public pages.
#[derive(Debug)]
pub struct Bandcamp {
    time_limit: Duration,
    gateway: String,
    client: Result<GuardedClient, String>,
}

impl Bandcamp {
    /// Creates the provider. `time_limit` bounds a whole `resolve` or `stream`.
    #[must_use]
    pub fn new(policy: NetPolicy, time_limit: Duration) -> Self {
        Self {
            time_limit,
            gateway: String::new(),
            client: client(&policy).map_err(|e| e.to_string()),
        }
    }

    /// Puts `gateway` in front of the address of every page, for tests with a
    /// local server. The rules for links, locators and audio addresses stay.
    #[doc(hidden)]
    #[must_use]
    pub fn with_gateway(mut self, gateway: &Url) -> Self {
        self.gateway = gateway.to_string();
        self
    }

    fn client(&self) -> Result<&GuardedClient, ProviderError> {
        self.client
            .as_ref()
            .map_err(|_| ProviderError::Internal("http client is not available".into()))
    }

    async fn read(&self, page: &Url) -> Result<Release, ProviderError> {
        let address =
            Url::parse(&format!("{}{page}", self.gateway)).map_err(|_| unavailable(REFUSED))?;
        let mut response = self
            .client()?
            .get(&address)
            .map_err(map_net)?
            .send()
            .await
            .map_err(|e| map_net(classify(e)))?;
        match response.status() {
            StatusCode::NOT_FOUND | StatusCode::GONE => return Err(ProviderError::NotFound),
            StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS => {
                return Err(unavailable(NOT_LET_IN));
            }
            status if !status.is_success() => return Err(unavailable("request failed")),
            _ => {}
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|e| map_net(classify(e)))? {
            if body.len() + chunk.len() > MAX_PAGE {
                return Err(unavailable(UNREADABLE));
            }
            body.extend_from_slice(&chunk);
        }
        let text = String::from_utf8_lossy(&body);
        match attribute(&text) {
            Some(data) if data.len() > MAX_DATA => Err(unavailable(UNREADABLE)),
            Some(data) => serde_json::from_str(&decode(data)).map_err(|_| unavailable(UNREADABLE)),
            None if text.contains(BOT_CHECK_TITLE) => Err(unavailable(NOT_LET_IN)),
            None => Err(unavailable(UNREADABLE)),
        }
    }

    async fn resolve_inner(
        &self,
        input: &Url,
        limits: &ResolveLimits,
    ) -> Result<Resolved, ProviderError> {
        let page = page_address(input).ok_or_else(|| unavailable(REFUSED))?;
        let release = self.read(&page).await?;
        let (title, silent, count) = match release.item_type {
            ItemType::Track => (None, SILENT_TRACK, 1),
            ItemType::Album => (release.current.title, SILENT_ALBUM, MAX_ENTRIES),
        };
        let page_artist: Option<String> = release
            .artist
            .map(|artist| artist.chars().take(MAX_ARTIST).collect());
        let unseen = match release.item_type {
            ItemType::Track => 0,
            ItemType::Album => release.trackinfo.len().saturating_sub(MAX_ENTRIES),
        };
        let mut resolved = Resolved {
            title,
            items: Vec::new(),
            skipped_too_long: 0,
            truncated: unseen,
        };
        let mut playable = false;
        let mut ready = 0;
        let mut capped = false;
        for entry in release.trackinfo.into_iter().take(count) {
            capped |= entry.is_capped();
            let duration = entry.duration();
            let id = entry.id().filter(|_| entry.audio().is_some());
            let artist = entry.artist.or_else(|| page_artist.clone());
            let Some(id) = id else {
                resolved.items.push(Item::Unresolved {
                    title: entry.title.unwrap_or_default(),
                    artist,
                    duration,
                });
                continue;
            };
            playable = true;
            let too_long = matches!(
                (duration, limits.max_track_duration),
                (Some(d), Some(max)) if d > max
            );
            if too_long {
                resolved.skipped_too_long += 1;
            } else if ready < limits.max_tracks {
                ready += 1;
                let own_page = entry
                    .title_link
                    .and_then(|link| track_page(&page, &link))
                    .unwrap_or_else(|| page.clone());
                resolved.items.push(Item::Ready(TrackRef {
                    source: Source::Bandcamp,
                    locator: format!("{own_page}#{id}"),
                    title: entry.title,
                    artist,
                    duration,
                    is_live: false,
                    original_url: Some(own_page.into()),
                }));
            } else {
                resolved.truncated += 1;
            }
        }
        if !playable {
            return Err(unavailable(if capped { CAPPED } else { silent }));
        }
        Ok(resolved)
    }

    async fn stream_inner(&self, locator: &str) -> Result<StreamSpec, ProviderError> {
        let (page, id) = parse_locator(locator).ok_or_else(|| unavailable(REFUSED))?;
        let release = self.read(&page).await?;
        let entry = release
            .trackinfo
            .iter()
            .find(|entry| entry.id() == Some(id))
            .ok_or(ProviderError::NotFound)?;
        let audio = entry.audio().ok_or_else(|| {
            unavailable(if entry.is_capped() {
                CAPPED
            } else {
                SILENT_TRACK
            })
        })?;
        let url = audio_address(audio).ok_or_else(|| unavailable(UNREADABLE))?;
        Ok(StreamSpec {
            input: StreamInput::Fetched {
                url: url.into(),
                icy: false,
            },
            live: false,
            seekable: true,
        })
    }
}

fn unavailable(text: &str) -> ProviderError {
    ProviderError::Unavailable(text.to_owned())
}

/// Address of the track or album page that `input` names; `None` for any
/// other link.
fn page_address(input: &Url) -> Option<Url> {
    let artist = input.host_str()?.strip_suffix(".bandcamp.com")?;
    let mut segments = input.path_segments()?;
    let (kind, slug) = (segments.next()?, segments.next()?);
    let plain = matches!(input.scheme(), "http" | "https")
        && !artist.is_empty()
        && input.port().is_none()
        && input.username().is_empty()
        && input.password().is_none()
        && matches!(segments.next(), None | Some(""))
        && segments.next().is_none();
    if !plain || !matches!(kind, "track" | "album") || slug.is_empty() {
        return None;
    }
    Url::parse(&format!("https://{artist}.bandcamp.com/{kind}/{slug}")).ok()
}

/// Page of a track from its `title_link`, when that is a plain path.
fn track_page(page: &Url, link: &str) -> Option<Url> {
    let url = page.join(link).ok()?;
    if link.len() > MAX_PATH || !link.starts_with("/track/") || url.path() != link {
        return None;
    }
    page_address(&url)
}

fn parse_locator(locator: &str) -> Option<(Url, u64)> {
    let url = Url::parse(locator).ok()?;
    let id = url.fragment()?.parse().ok()?;
    Some((page_address(&url)?, id))
}

fn audio_address(address: &str) -> Option<Url> {
    let url = Url::parse(address).ok()?;
    let host = url.host_str()?;
    let own = host == "bcbits.com" || host.ends_with(".bcbits.com");
    (own && url.scheme() == "https").then_some(url)
}

/// Raw value of the `data-tralbum` attribute.
fn attribute(page: &str) -> Option<&str> {
    let (_, rest) = page.split_once("data-tralbum=\"")?;
    rest.split_once('"').map(|(value, _)| value)
}

/// Replaces the character references of an attribute value. Unknown and
/// broken ones stay as they are.
fn decode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut rest = value;
    while let Some((before, after)) = rest.split_once('&') {
        out.push_str(before);
        if let Some((c, tail)) = reference(after) {
            out.push(c);
            rest = tail;
        } else {
            out.push('&');
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

/// Character named at the start of `text`, and the text after its `;`.
fn reference(text: &str) -> Option<(char, &str)> {
    let end = text.bytes().take(MAX_REFERENCE).position(|b| b == b';')?;
    let c = match &text[..end] {
        "quot" => '"',
        "amp" => '&',
        "apos" => '\'',
        "lt" => '<',
        "gt" => '>',
        name => {
            let number = name.strip_prefix('#')?;
            let code = match number.strip_prefix(['x', 'X']) {
                Some(hex) => u32::from_str_radix(hex, 16),
                None => number.parse(),
            };
            char::from_u32(code.ok()?)?
        }
    };
    Some((c, &text[end + 1..]))
}

#[async_trait]
impl Provider for Bandcamp {
    fn id(&self) -> &'static str {
        Source::Bandcamp.as_str()
    }

    fn matches(&self, input: &Url) -> bool {
        matches!(input.scheme(), "http" | "https")
            && input
                .host_str()
                .is_some_and(|h| h == "bandcamp.com" || h.ends_with(".bandcamp.com"))
    }

    async fn resolve(
        &self,
        input: &Url,
        limits: &ResolveLimits,
    ) -> Result<Resolved, ProviderError> {
        tokio::time::timeout(self.time_limit, self.resolve_inner(input, limits))
            .await
            .map_err(|_| ProviderError::Timeout)?
    }

    async fn stream(&self, track: &TrackRef) -> Result<StreamSpec, ProviderError> {
        tokio::time::timeout(self.time_limit, self.stream_inner(&track.locator))
            .await
            .map_err(|_| ProviderError::Timeout)?
    }

    async fn health(&self) -> ProviderHealth {
        ProviderHealth::Healthy
    }
}

/// The subset of the page data this provider reads.
#[derive(Deserialize)]
struct Release {
    artist: Option<String>,
    current: Current,
    item_type: ItemType,
    trackinfo: Vec<Entry>,
}

#[derive(Deserialize)]
struct Current {
    title: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum ItemType {
    Track,
    Album,
}

/// One entry of `trackinfo`.
#[derive(Deserialize)]
struct Entry {
    id: Option<u64>,
    track_id: Option<u64>,
    title: Option<String>,
    artist: Option<String>,
    title_link: Option<String>,
    #[serde(default)]
    duration: Value,
    file: Option<AudioFile>,
    is_capped: Option<bool>,
}

#[derive(Deserialize)]
struct AudioFile {
    #[serde(rename = "mp3-128")]
    mp3: Option<String>,
}

impl Entry {
    fn id(&self) -> Option<u64> {
        self.track_id.or(self.id)
    }

    fn is_capped(&self) -> bool {
        self.is_capped == Some(true)
    }

    /// Audio address, unless the entry has none or asks to buy the release.
    fn audio(&self) -> Option<&str> {
        let file = self.file.as_ref().filter(|_| !self.is_capped())?;
        file.mp3.as_deref()
    }

    fn duration(&self) -> Option<Duration> {
        Duration::try_from_secs_f64(self.duration.as_f64()?)
            .ok()
            .filter(|d| !d.is_zero())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attribute_ends_at_its_quote() {
        assert_eq!(
            attribute(r#"<script data-tralbum="{&quot;a&quot;:1}" data-b="2">"#),
            Some("{&quot;a&quot;:1}")
        );
        assert_eq!(attribute(r#"<p data-tralbum="">"#), Some(""));
        for page in [
            "",
            "<p>",
            "data-tralbum",
            "data-tralbum=",
            r#"data-tralbum=""#,
            r#"<p data-tralbum="{&quot;a"#,
            r#"<p data-tralbum-old="1">"#,
        ] {
            assert_eq!(attribute(page), None, "{page}");
        }
    }

    #[test]
    fn references_are_decoded_once() {
        for (value, text) in [
            (
                "&quot;Rock &amp; Roll&quot; isn&#39;t",
                r#""Rock & Roll" isn't"#,
            ),
            ("&lt;b&gt; &apos;", "<b> '"),
            ("&amp;quot;", "&quot;"),
            ("&#x27;&#X41;&#1046;", "'A\u{416}"),
            ("&#x10FFFF;", "\u{10FFFF}"),
        ] {
            assert_eq!(decode(value), text, "{value}");
        }
    }

    #[test]
    fn broken_references_stay_as_they_are() {
        for value in [
            "&",
            "&&&;",
            "&;",
            "&#;",
            "&#x;",
            "&quot",
            "&nosuchname;",
            "&\u{416}\u{416}\u{416}\u{416}\u{416}\u{416};",
            // Surrogates, values past Unicode and values past `u32`.
            "&#xD800;",
            "&#x110000;",
            "&#99999999999;",
            "&#-1;",
            // An apostrophe, but longer than `MAX_REFERENCE`.
            "&#00000000039;",
        ] {
            assert_eq!(decode(value), value);
        }
    }
}
