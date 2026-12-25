// SPDX-License-Identifier: AGPL-3.0-or-later

//! The Bandcamp provider against a local server.

#![allow(clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::Request;
use axum::http::{HeaderMap, StatusCode, header};
use canens_core::{Source, StreamInput, StreamSpec, TrackRef};
use canens_net::NetPolicy;
use canens_providers::{
    Bandcamp, Item, Provider, ProviderError, ProviderHealth, ResolveLimits, Resolved,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use url::Url;

const TRACK: &str = "https://artist.bandcamp.com/track/intro";
const ALBUM: &str = "https://artist.bandcamp.com/album/first";
const MAX_PAGE: usize = 4 * 1024 * 1024;
const MAX_DATA: usize = 1024 * 1024;

const REFUSED: &str = "only tracks and albums can be played from Bandcamp";
const SILENT_TRACK: &str = "this track cannot be streamed on Bandcamp";
const SILENT_ALBUM: &str = "this album cannot be streamed on Bandcamp";
const CAPPED: &str = "Bandcamp asks to buy this release to keep listening";
const NOT_LET_IN: &str = "Bandcamp did not let the bot in";
const UNREADABLE: &str = "the page could not be read";

type Reply = (StatusCode, HeaderMap, Vec<u8>);

/// Local stand-in for the site. The request path is the whole address of the
/// page that the provider opens.
struct Site {
    gateway: Url,
    seen: Arc<Mutex<Vec<(String, HeaderMap)>>>,
}

impl Site {
    async fn serve<const N: usize>(replies: [(&str, Reply); N]) -> Self {
        let replies: HashMap<String, Reply> = replies
            .into_iter()
            .map(|(address, reply)| (address.to_owned(), reply))
            .collect();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let app = Router::new().fallback(move |request: Request| {
            let address = request.uri().to_string()[1..].to_owned();
            let reply = replies.get(&address).cloned();
            log.lock()
                .unwrap()
                .push((address, request.headers().clone()));
            async move { reply.unwrap_or_else(|| status(404)) }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = gateway(&listener);
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self { gateway, seen }
    }

    fn provider(&self) -> Bandcamp {
        provider(&self.gateway, Duration::from_secs(10))
    }

    fn opened(&self) -> Vec<String> {
        let seen = self.seen.lock().unwrap();
        seen.iter().map(|(address, _)| address.clone()).collect()
    }
}

fn gateway(listener: &TcpListener) -> Url {
    let addr = listener.local_addr().unwrap();
    Url::parse(&format!("http://{addr}/")).unwrap()
}

fn provider(gateway: &Url, limit: Duration) -> Bandcamp {
    let policy = NetPolicy {
        allow_private_networks: true,
        ..NetPolicy::default()
    };
    Bandcamp::new(policy, limit).with_gateway(gateway)
}

fn status(code: u16) -> Reply {
    (
        StatusCode::from_u16(code).unwrap(),
        HeaderMap::new(),
        "<title>secret text of the site</title>".into(),
    )
}

fn html(body: impl Into<Vec<u8>>) -> Reply {
    (StatusCode::OK, HeaderMap::new(), body.into())
}

fn redirect(to: &str) -> Reply {
    let mut reply = status(302);
    reply.1.insert(header::LOCATION, to.parse().unwrap());
    reply
}

fn with_cookie(mut reply: Reply) -> Reply {
    reply
        .1
        .insert(header::SET_COOKIE, "session=1; Path=/".parse().unwrap());
    reply
}

fn page(data: &Value) -> Reply {
    let data = data
        .to_string()
        .replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;");
    html(format!(
        "<html><head><title>Intro | Artist</title>\
         <script data-tralbum=\"{data}\" data-other=\"{{}}\"></script></head></html>"
    ))
}

fn release(item_type: &str, entries: &[Value]) -> Value {
    json!({
        "artist": "Page Artist",
        "current": { "title": "Release", "about": null },
        "item_type": item_type,
        "trackinfo": entries,
    })
}

fn track_page(entry: Value) -> Reply {
    page(&release("track", &[entry]))
}

fn album_page(entries: &[Value]) -> Reply {
    page(&release("album", entries))
}

fn audio(id: u64) -> String {
    format!("https://t4.bcbits.com/stream/0a1b/mp3-128/{id}?p=0&ts=1&t=2&token=3")
}

fn entry(id: u64, slug: &str) -> Value {
    json!({
        "id": id,
        "track_id": id,
        "title": format!("Title {id}"),
        "artist": null,
        "title_link": format!("/track/{slug}"),
        "duration": 61.5,
        "file": { "mp3-128": audio(id) },
        "is_capped": null,
    })
}

fn with(mut entry: Value, field: &str, value: Value) -> Value {
    entry[field] = value;
    entry
}

fn silent(id: u64) -> Value {
    with(
        with(entry(id, "silent"), "file", Value::Null),
        "duration",
        json!(0.0),
    )
}

fn capped(id: u64) -> Value {
    with(entry(id, "capped"), "is_capped", json!(true))
}

fn limits() -> ResolveLimits {
    ResolveLimits {
        max_tracks: 10,
        max_track_duration: None,
    }
}

fn url(address: &str) -> Url {
    Url::parse(address).unwrap()
}

fn unavailable(text: &str) -> ProviderError {
    ProviderError::Unavailable(text.to_owned())
}

/// What `entry` resolves to.
fn track(id: u64, page: &str) -> TrackRef {
    TrackRef {
        source: Source::Bandcamp,
        locator: format!("{page}#{id}"),
        title: Some(format!("Title {id}")),
        artist: Some("Page Artist".to_owned()),
        duration: Some(Duration::from_millis(61_500)),
        is_live: false,
        original_url: Some(page.to_owned()),
    }
}

fn unresolved(id: u64, duration: Option<Duration>) -> Item {
    Item::Unresolved {
        title: format!("Title {id}"),
        artist: Some("Page Artist".to_owned()),
        duration,
    }
}

async fn resolve_one(reply: Reply, address: &str) -> Result<Resolved, ProviderError> {
    let site = Site::serve([(address, reply)]).await;
    site.provider().resolve(&url(address), &limits()).await
}

async fn only_track(reply: Reply, address: &str) -> TrackRef {
    let resolved = resolve_one(reply, address).await.unwrap();
    match <[Item; 1]>::try_from(resolved.items).unwrap() {
        [Item::Ready(track)] => track,
        [other] => panic!("expected a ready track, got {other:?}"),
    }
}

async fn stream_one(reply: Reply, locator: &str) -> Result<StreamSpec, ProviderError> {
    let page = locator.split('#').next().unwrap();
    let site = Site::serve([(page, reply)]).await;
    let mut wanted = track(1, page);
    wanted.locator = locator.to_owned();
    site.provider().stream(&wanted).await
}

#[tokio::test]
async fn provider_is_healthy_and_has_no_search() {
    let p = Bandcamp::new(NetPolicy::default(), Duration::from_secs(1));
    assert_eq!(p.id(), Source::Bandcamp.as_str());
    assert_eq!(p.health().await, ProviderHealth::Healthy);
    assert_eq!(
        p.search("intro", 5).await.unwrap_err(),
        ProviderError::Unsupported
    );
}

#[test]
fn every_link_of_the_site_matches() {
    let p = Bandcamp::new(NetPolicy::default(), Duration::from_secs(1));
    for address in [
        TRACK,
        ALBUM,
        "http://artist.bandcamp.com/track/intro",
        "https://bandcamp.com/",
        "https://ARTIST.Bandcamp.com/music",
        "https://artist.bandcamp.com:8443/track/intro",
        "https://user:password@artist.bandcamp.com/track/intro",
    ] {
        assert!(p.matches(&url(address)), "{address}");
    }
    for address in [
        "https://evil-bandcamp.com/track/intro",
        "https://evilbandcamp.com/track/intro",
        "https://bandcamp.com.example.org/track/intro",
        "https://bandcamp.com@example.org/track/intro",
        "https://example.org/artist.bandcamp.com/track/intro",
        "ftp://artist.bandcamp.com/track/intro",
    ] {
        assert!(!p.matches(&url(address)), "{address}");
    }
}

#[tokio::test]
async fn track_page_gives_one_track() {
    let resolved = resolve_one(track_page(entry(7, "intro")), TRACK).await;
    assert_eq!(
        resolved.unwrap(),
        Resolved {
            title: None,
            items: vec![Item::Ready(track(7, TRACK))],
            skipped_too_long: 0,
            truncated: 0,
        }
    );
}

#[tokio::test]
async fn track_page_gives_only_its_first_entry() {
    let reply = page(&release("track", &[entry(7, "intro"), entry(8, "next")]));
    let resolved = resolve_one(reply, TRACK).await.unwrap();
    assert_eq!(resolved.items, [Item::Ready(track(7, TRACK))]);
    assert_eq!((resolved.skipped_too_long, resolved.truncated), (0, 0));
}

#[tokio::test]
async fn album_page_gives_its_tracks_in_order() {
    let guest = with(entry(2, "second"), "artist", json!("Guest"));
    let reply = album_page(&[entry(9, "opener"), guest, entry(5, "closer")]);
    let mut second = track(2, "https://artist.bandcamp.com/track/second");
    second.artist = Some("Guest".to_owned());
    assert_eq!(
        resolve_one(reply, ALBUM).await.unwrap(),
        Resolved {
            title: Some("Release".to_owned()),
            items: vec![
                Item::Ready(track(9, "https://artist.bandcamp.com/track/opener")),
                Item::Ready(second),
                Item::Ready(track(5, "https://artist.bandcamp.com/track/closer")),
            ],
            skipped_too_long: 0,
            truncated: 0,
        }
    );
}

#[tokio::test]
async fn titles_keep_quotes_ampersands_and_apostrophes() {
    let title = r#""Rock & Roll" isn't &quot;dead&quot;"#;
    let reply = track_page(with(entry(1, "intro"), "title", json!(title)));
    let track = only_track(reply, TRACK).await;
    assert_eq!(track.title.as_deref(), Some(title));
}

#[tokio::test]
async fn durations_that_are_no_positive_number_are_unknown() {
    for duration in [
        json!(0.0),
        json!(-3.5),
        json!(1e300),
        json!("61"),
        json!(null),
    ] {
        let reply = track_page(with(entry(1, "intro"), "duration", duration.clone()));
        assert_eq!(only_track(reply, TRACK).await.duration, None, "{duration}");
    }
}

#[tokio::test]
async fn album_reports_entries_without_audio() {
    let guest = with(silent(1), "artist", json!("Guest"));
    let reply = album_page(&[guest, entry(2, "second"), capped(3), entry(4, "last")]);
    let resolved = resolve_one(reply, ALBUM).await.unwrap();
    assert_eq!(
        resolved.items,
        [
            Item::Unresolved {
                title: "Title 1".to_owned(),
                artist: Some("Guest".to_owned()),
                duration: None,
            },
            Item::Ready(track(2, "https://artist.bandcamp.com/track/second")),
            unresolved(3, Some(Duration::from_millis(61_500))),
            Item::Ready(track(4, "https://artist.bandcamp.com/track/last")),
        ]
    );
}

#[tokio::test]
async fn entry_under_its_play_limit_plays() {
    let reply = track_page(with(entry(7, "intro"), "is_capped", json!(false)));
    assert_eq!(only_track(reply.clone(), TRACK).await, track(7, TRACK));
    assert!(stream_one(reply, &format!("{TRACK}#7")).await.is_ok());
}

#[tokio::test]
async fn files_without_the_known_format_are_no_audio() {
    for file in [
        json!({}),
        json!({ "mp3-128": null }),
        json!({ "mp3-v0": audio(1) }),
    ] {
        let other = with(entry(1, "first"), "file", file.clone());
        let reply = album_page(&[other, entry(2, "second")]);
        let resolved = resolve_one(reply.clone(), ALBUM).await.unwrap();
        assert_eq!(
            resolved.items,
            [
                unresolved(1, Some(Duration::from_millis(61_500))),
                Item::Ready(track(2, "https://artist.bandcamp.com/track/second")),
            ],
            "{file}"
        );
        assert_eq!(
            stream_one(reply, &format!("{ALBUM}#1")).await.unwrap_err(),
            unavailable(SILENT_TRACK),
            "{file}"
        );
    }
}

#[tokio::test]
async fn entry_without_an_id_is_unresolved() {
    let nameless = with(
        with(entry(1, "first"), "id", Value::Null),
        "track_id",
        Value::Null,
    );
    let reply = album_page(&[nameless, entry(2, "second")]);
    assert_eq!(
        resolve_one(reply, ALBUM).await.unwrap().items,
        [
            unresolved(1, Some(Duration::from_millis(61_500))),
            Item::Ready(track(2, "https://artist.bandcamp.com/track/second")),
        ]
    );
}

#[tokio::test]
async fn releases_with_nothing_to_play_say_why() {
    for (reply, address, text) in [
        (track_page(silent(1)), TRACK, SILENT_TRACK),
        (track_page(capped(1)), TRACK, CAPPED),
        (album_page(&[silent(1), silent(2)]), ALBUM, SILENT_ALBUM),
        (album_page(&[]), ALBUM, SILENT_ALBUM),
        (album_page(&[capped(1), capped(2)]), ALBUM, CAPPED),
        (album_page(&[silent(1), capped(2)]), ALBUM, CAPPED),
        (
            track_page(with(silent(1), "is_capped", json!(true))),
            TRACK,
            CAPPED,
        ),
    ] {
        assert_eq!(
            resolve_one(reply, address).await.unwrap_err(),
            unavailable(text)
        );
    }
}

#[tokio::test]
async fn limits_of_number_and_length_apply() {
    let long = with(entry(1, "long"), "duration", json!(601.0));
    let edge = with(entry(2, "edge"), "duration", json!(600.0));
    let unknown = with(entry(3, "unknown"), "duration", json!(0.0));
    let reply = album_page(&[
        silent(8),
        long.clone(),
        edge,
        unknown,
        entry(4, "fourth"),
        entry(5, "fifth"),
        long.clone(),
    ]);
    let site = Site::serve([(ALBUM, reply), (TRACK, track_page(long))]).await;
    let limits = ResolveLimits {
        max_tracks: 2,
        max_track_duration: Some(Duration::from_mins(10)),
    };
    let album = site.provider().resolve(&url(ALBUM), &limits).await.unwrap();
    let locators: Vec<_> = album
        .items
        .iter()
        .filter_map(|item| match item {
            Item::Ready(track) => Some(track.locator.as_str()),
            Item::Unresolved { .. } => None,
        })
        .collect();
    assert_eq!(
        locators,
        [
            "https://artist.bandcamp.com/track/edge#2",
            "https://artist.bandcamp.com/track/unknown#3",
        ]
    );
    assert_eq!(album.items.len(), 3);
    assert_eq!((album.skipped_too_long, album.truncated), (2, 2));

    let single = site.provider().resolve(&url(TRACK), &limits).await.unwrap();
    assert_eq!(single.items, []);
    assert_eq!((single.skipped_too_long, single.truncated), (1, 0));
}

#[tokio::test]
async fn odd_title_links_leave_the_page_that_was_asked_for() {
    for link in [
        json!(null),
        json!(""),
        json!("https://example.org/track/intro"),
        json!("//example.org/track/intro"),
        json!("/\t/example.org/track/intro"),
        json!("/album/other"),
        json!("/track/"),
        json!("/track/a/b"),
        json!("/track/../album/other"),
        json!("/track/intro?a=1"),
        json!("/track/intro#2"),
        json!("track/intro"),
        json!(format!("/track/{}", "x".repeat(300))),
    ] {
        let reply = album_page(&[with(entry(1, "x"), "title_link", link.clone())]);
        assert_eq!(only_track(reply, ALBUM).await, track(1, ALBUM), "{link}");
    }
}

#[tokio::test]
async fn links_are_opened_with_https_and_without_query() {
    let site = Site::serve([(TRACK, track_page(entry(7, "intro")))]).await;
    for link in [
        "http://artist.bandcamp.com/track/intro",
        "https://artist.bandcamp.com/track/intro?from=search#lyrics",
    ] {
        let resolved = site.provider().resolve(&url(link), &limits()).await;
        assert_eq!(
            resolved.unwrap().items,
            [Item::Ready(track(7, TRACK))],
            "{link}"
        );
    }
    assert_eq!(site.opened(), [TRACK, TRACK]);
}

#[tokio::test]
async fn refused_links_open_nothing() {
    let site = Site::serve([]).await;
    for link in [
        "https://bandcamp.com/",
        "https://bandcamp.com/track/intro",
        "https://.bandcamp.com/track/intro",
        "https://artist.bandcamp.com/",
        "https://artist.bandcamp.com/music",
        "https://artist.bandcamp.com/merch/shirt",
        "https://artist.bandcamp.com/track",
        "https://artist.bandcamp.com/track/",
        "https://artist.bandcamp.com/track/intro/more",
        "https://artist.bandcamp.com/album/",
        "https://artist.bandcamp.com:8443/track/intro",
        "https://user@artist.bandcamp.com/track/intro",
        "https://:password@artist.bandcamp.com/track/intro",
        "https://example.org/track/intro",
        "ftp://artist.bandcamp.com/track/intro",
    ] {
        assert_eq!(
            site.provider().resolve(&url(link), &limits()).await,
            Err(unavailable(REFUSED)),
            "{link}"
        );
    }
    assert_eq!(site.opened(), [""; 0]);
}

#[tokio::test]
async fn bad_locators_open_nothing() {
    let site = Site::serve([]).await;
    for locator in [
        "",
        "7",
        TRACK,
        "https://artist.bandcamp.com/track/intro#",
        "https://artist.bandcamp.com/track/intro#x",
        "https://artist.bandcamp.com/track/intro#-7",
        "https://artist.bandcamp.com/music#7",
        "https://bandcamp.com/track/intro#7",
        "https://example.org/track/intro#7",
        "https://artist.bandcamp.com:8443/track/intro#7",
        "file:///track/intro#7",
        "ftp://artist.bandcamp.com/track/intro#7",
    ] {
        let mut wanted = track(7, TRACK);
        wanted.locator = locator.to_owned();
        assert_eq!(
            site.provider().stream(&wanted).await,
            Err(unavailable(REFUSED)),
            "{locator}"
        );
    }
    assert_eq!(site.opened(), [""; 0]);
}

#[tokio::test]
async fn stream_reads_the_page_of_the_track_again() {
    let second = "https://artist.bandcamp.com/track/second";
    let unlinked = with(entry(3, "x"), "title_link", Value::Null);
    let site = Site::serve([
        (ALBUM, album_page(&[entry(2, "second"), unlinked])),
        (second, track_page(entry(2, "second"))),
    ])
    .await;
    let p = site.provider();
    let resolved = p.resolve(&url(ALBUM), &limits()).await.unwrap();
    for (item, id) in resolved.items.iter().zip([2, 3]) {
        let Item::Ready(track) = item else {
            panic!("expected a ready track, got {item:?}");
        };
        assert_eq!(
            p.stream(track).await.unwrap(),
            StreamSpec {
                input: StreamInput::Fetched {
                    url: audio(id),
                    icy: false,
                },
                live: false,
                seekable: true,
            }
        );
    }
    assert_eq!(site.opened(), [ALBUM, second, ALBUM]);
}

#[tokio::test]
async fn track_id_names_the_entry_before_id() {
    // The `id` of the second entry is the `track_id` of the first.
    let entries = [
        with(entry(1, "x"), "track_id", json!(2)),
        with(entry(2, "x"), "track_id", json!(3)),
        with(entry(4, "x"), "track_id", Value::Null),
    ]
    .map(|entry| with(entry, "title_link", Value::Null));
    let site = Site::serve([(ALBUM, album_page(&entries))]).await;
    let p = site.provider();
    let resolved = p.resolve(&url(ALBUM), &limits()).await.unwrap();
    assert_eq!(resolved.items.len(), 3);
    for (item, (wanted, file)) in resolved.items.iter().zip([(2, 1), (3, 2), (4, 4)]) {
        let Item::Ready(track) = item else {
            panic!("expected a ready track, got {item:?}");
        };
        assert_eq!(track.locator, format!("{ALBUM}#{wanted}"));
        let StreamInput::Fetched { url, .. } = p.stream(track).await.unwrap().input else {
            panic!("expected a fetched stream");
        };
        assert_eq!(url, audio(file));
    }
}

#[tokio::test]
async fn stream_needs_the_wanted_entry() {
    let locator = format!("{ALBUM}#1");
    for (entries, error) in [
        (vec![entry(2, "second")], ProviderError::NotFound),
        (
            vec![silent(1), entry(2, "second")],
            unavailable(SILENT_TRACK),
        ),
        (vec![capped(1), entry(2, "second")], unavailable(CAPPED)),
    ] {
        let result = stream_one(album_page(&entries), &locator).await;
        assert_eq!(result.unwrap_err(), error);
    }
}

#[tokio::test]
async fn audio_comes_only_from_the_hosts_of_the_site() {
    let locator = format!("{TRACK}#1");
    let reply = |address: &str| {
        track_page(with(
            entry(1, "intro"),
            "file",
            json!({ "mp3-128": address }),
        ))
    };
    for address in ["https://bcbits.com/a?token=1", "https://t4.bcbits.com/a"] {
        let spec = stream_one(reply(address), &locator).await.unwrap();
        let StreamInput::Fetched { url, .. } = spec.input else {
            panic!("expected a fetched stream");
        };
        assert_eq!(url, address);
    }
    for address in [
        "http://t4.bcbits.com/a",
        "https://example.org/a",
        "https://evilbcbits.com/a",
        "https://bcbits.com.example.org/a",
        "https://t4.bcbits.com@example.org/a",
        "file:///etc/passwd",
        "//t4.bcbits.com/a",
        "",
    ] {
        assert_eq!(
            stream_one(reply(address), &locator).await.unwrap_err(),
            unavailable(UNREADABLE),
            "{address}"
        );
    }
}

/// `resolve` and `stream` fail the same way, each with one request.
async fn assert_failure(reply: Reply, error: &ProviderError) {
    let site = Site::serve([(TRACK, reply)]).await;
    let p = site.provider();
    assert_eq!(&p.resolve(&url(TRACK), &limits()).await.unwrap_err(), error);
    assert_eq!(site.opened(), [TRACK]);
    assert_eq!(&p.stream(&track(1, TRACK)).await.unwrap_err(), error);
    assert_eq!(site.opened(), [TRACK, TRACK]);
}

#[tokio::test]
async fn bot_check_ends_the_attempt() {
    let check = html("<html><head><title>Client Challenge</title></head></html>");
    for reply in [check, status(403), status(429)] {
        assert_failure(reply, &unavailable(NOT_LET_IN)).await;
    }
}

#[tokio::test]
async fn release_named_like_the_bot_check_plays() {
    let (code, headers, mut body) = track_page(entry(7, "intro"));
    body.extend_from_slice(b"<title>Client Challenge</title>");
    let reply = (code, headers, body);
    assert_eq!(only_track(reply, TRACK).await, track(7, TRACK));
}

#[tokio::test]
async fn http_failures_have_fixed_texts() {
    for (code, error) in [
        (404, ProviderError::NotFound),
        (410, ProviderError::NotFound),
        (400, unavailable("request failed")),
        (451, unavailable("request failed")),
        (500, unavailable("request failed")),
        (503, unavailable("request failed")),
    ] {
        assert_failure(status(code), &error).await;
    }
}

#[tokio::test]
async fn pages_without_usable_data_are_unreadable() {
    let deep = "[".repeat(100_000);
    for body in [
        String::new(),
        "<html><title>Intro</title></html>".to_owned(),
        r#"<p data-tralbum="{&quot;artist&quot;:"#.to_owned(),
        r#"<p data-tralbum="{&quot;artist&quot;:">"#.to_owned(),
        r#"<p data-tralbum="{}">"#.to_owned(),
        r#"<p data-tralbum="&#xD800;&nosuch;">"#.to_owned(),
        format!(r#"<p data-tralbum="{deep}">"#),
        format!(r#"<p data-tralbum="{{&quot;trackinfo&quot;:[{{&quot;duration&quot;:{deep}">"#),
    ] {
        assert_failure(html(body), &unavailable(UNREADABLE)).await;
    }
}

#[tokio::test]
async fn pages_are_read_up_to_the_limit() {
    let (code, headers, mut body) = track_page(entry(7, "intro"));
    body.resize(MAX_PAGE, b' ');
    let full = (code, headers.clone(), body.clone());
    assert_eq!(only_track(full, TRACK).await, track(7, TRACK));
    body.push(b' ');
    assert_failure((code, headers, body), &unavailable(UNREADABLE)).await;
}

#[tokio::test]
async fn page_data_is_read_up_to_its_own_limit() {
    let data = release("track", &[entry(7, "intro")])
        .to_string()
        .replace('"', "&quot;");
    let reply = |size: usize| {
        let padding = " ".repeat(size - data.len());
        html(format!("<p data-tralbum=\"{data}{padding}\">"))
    };
    assert_eq!(only_track(reply(MAX_DATA), TRACK).await, track(7, TRACK));
    assert_failure(reply(MAX_DATA + 1), &unavailable(UNREADABLE)).await;
}

#[tokio::test]
async fn huge_albums_and_artist_names_are_cut() {
    let mut entries = vec![entry(1, "first")];
    entries.resize(1002, json!({ "title": "x" }));
    let mut album = release("album", &entries);
    album["artist"] = json!("\u{e9}".repeat(501));
    let resolved = resolve_one(page(&album), ALBUM).await.unwrap();
    assert_eq!((resolved.items.len(), resolved.truncated), (1000, 2));
    let artist = Some("\u{e9}".repeat(500));
    let Item::Ready(first) = &resolved.items[0] else {
        panic!("expected a ready track");
    };
    assert_eq!(first.artist, artist);
    assert!(matches!(&resolved.items[999], Item::Unresolved { artist: a, .. } if *a == artist));
}

#[tokio::test]
async fn bytes_that_are_no_utf8_do_not_spoil_a_page() {
    let (code, headers, mut body) = track_page(entry(7, "intro"));
    body.push(0xff);
    let reply = (code, headers, body);
    assert_eq!(only_track(reply, TRACK).await, track(7, TRACK));
}

/// The server reads the request, sends `answer` and closes the connection.
async fn assert_failed_request(answer: Vec<u8>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p = provider(&gateway(&listener), Duration::from_secs(10));
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            // Closing a socket with unread input resets the connection.
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                assert_ne!(socket.read_buf(&mut request).await.unwrap(), 0);
            }
            socket.write_all(&answer).await.unwrap();
        }
    });
    let error = unavailable("request failed");
    assert_eq!(p.resolve(&url(TRACK), &limits()).await.unwrap_err(), error);
    assert_eq!(p.stream(&track(1, TRACK)).await.unwrap_err(), error);
}

#[tokio::test]
async fn connection_closed_without_an_answer_is_a_failed_request() {
    assert_failed_request(Vec::new()).await;
}

#[tokio::test]
async fn page_that_breaks_off_is_a_failed_request() {
    let (_, _, body) = track_page(entry(1, "intro"));
    let length = body.len() + 1;
    let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {length}\r\n\r\n");
    assert_failed_request([head.into_bytes(), body].concat()).await;
}

#[tokio::test]
async fn one_limit_covers_a_page_that_never_ends() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p = provider(&gateway(&listener), Duration::from_millis(300));
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let head = b"HTTP/1.1 200 OK\r\ncontent-length: 1000000\r\n\r\n";
                let mut sent = socket.write_all(head).await;
                while sent.is_ok() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    sent = socket.write_all(b" ").await;
                }
            });
        }
    });
    let wanted = track(1, TRACK);
    let (resolved, streamed) = tokio::time::timeout(Duration::from_secs(10), async {
        (
            p.resolve(&url(TRACK), &limits()).await,
            p.stream(&wanted).await,
        )
    })
    .await
    .unwrap();
    assert_eq!(resolved.unwrap_err(), ProviderError::Timeout);
    assert_eq!(streamed.unwrap_err(), ProviderError::Timeout);
}

#[tokio::test]
async fn server_that_does_not_answer_times_out() {
    // The kernel accepts the connection; nobody reads the request.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p = provider(&gateway(&listener), Duration::from_millis(300));
    let resolved = tokio::time::timeout(Duration::from_secs(10), p.resolve(&url(TRACK), &limits()))
        .await
        .unwrap();
    assert_eq!(resolved.unwrap_err(), ProviderError::Timeout);
}

#[tokio::test]
async fn redirect_to_another_domain_keeps_the_page() {
    let own = Site::serve([("track/intro", track_page(entry(7, "intro")))]).await;
    let port = own.gateway.port().unwrap();
    let moved = format!("http://localhost:{port}/track/intro");
    let site = Site::serve([(TRACK, redirect(&moved))]).await;
    let resolved = site.provider().resolve(&url(TRACK), &limits()).await;
    assert_eq!(resolved.unwrap().items, [Item::Ready(track(7, TRACK))]);
    assert_eq!(own.opened(), ["track/intro"]);
}

#[tokio::test]
async fn cookies_are_never_sent_back() {
    let site = Site::serve([
        (ALBUM, with_cookie(redirect("/moved"))),
        ("moved", with_cookie(album_page(&[entry(7, "intro")]))),
        (TRACK, with_cookie(track_page(entry(7, "intro")))),
    ])
    .await;
    let p = site.provider();
    p.resolve(&url(ALBUM), &limits()).await.unwrap();
    p.stream(&track(7, TRACK)).await.unwrap();
    p.stream(&track(7, TRACK)).await.unwrap();
    assert_eq!(site.opened(), [ALBUM, "moved", TRACK, TRACK]);
    for (address, headers) in site.seen.lock().unwrap().iter() {
        assert!(!headers.contains_key(header::COOKIE), "{address}");
    }
}

#[tokio::test]
async fn private_addresses_stay_behind_the_guard() {
    let site = Site::serve([(TRACK, track_page(entry(7, "intro")))]).await;
    let p = Bandcamp::new(NetPolicy::default(), Duration::from_secs(5)).with_gateway(&site.gateway);
    assert_eq!(
        p.resolve(&url(TRACK), &limits()).await.unwrap_err(),
        unavailable("address not allowed")
    );
    assert_eq!(site.opened(), [""; 0]);
}

#[tokio::test]
async fn slash_at_the_end_of_a_link_changes_nothing() {
    let site = Site::serve([
        (TRACK, track_page(entry(7, "intro"))),
        (ALBUM, album_page(&[entry(7, "intro")])),
    ])
    .await;
    for link in [TRACK, ALBUM] {
        let resolved = site
            .provider()
            .resolve(&url(&format!("{link}/")), &limits())
            .await;
        assert_eq!(
            resolved.map(|r| r.items),
            Ok(vec![Item::Ready(track(7, TRACK))]),
            "{link}/"
        );
    }
    assert_eq!(site.opened(), [TRACK, ALBUM]);
}
