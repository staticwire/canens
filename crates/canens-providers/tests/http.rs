// SPDX-License-Identifier: AGPL-3.0-or-later

//! The http provider against a local server.

#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use canens_core::{Source, StreamInput, TrackRef};
use canens_net::NetPolicy;
use canens_providers::{Http, Item, Provider, ProviderError, ResolveLimits};
use url::Url;

fn limits() -> ResolveLimits {
    ResolveLimits {
        max_tracks: 10,
        max_track_duration: None,
    }
}

fn provider(allow_private: bool) -> Http {
    Http::new(
        NetPolicy {
            allow_private_networks: allow_private,
            ..NetPolicy::default()
        },
        Duration::from_secs(5),
    )
}

const HLS_TYPE: &str = "application/vnd.apple.mpegurl";
const HLS_MEDIA: &str = "#EXTM3U\n#EXT-X-TARGETDURATION:10\n#EXTINF:10,\nhttp://example.org/s.ts\n";

/// A body without Content-Length (chunked transfer).
fn chunked_body() -> Body {
    let chunk: Result<Vec<u8>, Infallible> = Ok(vec![1u8; 16]);
    Body::from_stream(futures_util::stream::iter([chunk]))
}

async fn serve() -> (SocketAddr, Arc<AtomicUsize>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let counter = Arc::clone(&hits);
    let radio = format!("http://{addr}/radio");
    let list = format!("http://{addr}/list.m3u");
    let (radio2, list2) = (radio.clone(), list.clone());
    let app = Router::new()
        .route(
            "/My%20Song.mp3",
            get(move || {
                counter.fetch_add(1, Ordering::SeqCst);
                async { ([(header::CONTENT_TYPE, "audio/mpeg")], vec![0u8; 16]) }
            }),
        )
        .route(
            "/radio",
            get(|| async {
                let body = chunked_body();
                (
                    [
                        (header::CONTENT_TYPE, "audio/mpeg"),
                        (header::HeaderName::from_static("icy-name"), "Radio One"),
                    ],
                    body,
                )
                    .into_response()
            }),
        )
        .route(
            "/list.m3u",
            get(move || {
                let body = format!("#EXTM3U\n{radio}\n");
                async move { ([(header::CONTENT_TYPE, "audio/x-mpegurl")], body) }
            }),
        )
        .route(
            "/list.pls",
            get(move || {
                let body = format!("[playlist]\nFile1={radio2}\nNumberOfEntries=1\n");
                async move { ([(header::CONTENT_TYPE, "audio/x-scpls")], body) }
            }),
        )
        .route(
            "/nest.m3u",
            get(move || {
                let body = format!("{list2}\n");
                async move { ([(header::CONTENT_TYPE, "audio/x-mpegurl")], body) }
            }),
        )
        .route(
            "/hls.m3u8",
            get(|| async { ([(header::CONTENT_TYPE, HLS_TYPE)], HLS_MEDIA) }),
        )
        .route(
            "/page.html",
            get(|| async { ([(header::CONTENT_TYPE, "text/html")], "<html></html>") }),
        );
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (addr, hits)
}

fn url(addr: SocketAddr, path: &str) -> Url {
    Url::parse(&format!("http://{addr}{path}")).unwrap()
}

async fn track(p: &Http, u: &Url) -> TrackRef {
    let resolved = p.resolve(u, &limits()).await.unwrap();
    assert_eq!(resolved.items.len(), 1);
    match resolved.items.into_iter().next().unwrap() {
        Item::Ready(t) => t,
        Item::Unresolved { .. } => panic!("expected a ready track"),
    }
}

#[tokio::test]
async fn id_equals_source_name_and_matches_http_only() {
    let p = provider(false);
    assert_eq!(p.id(), Source::Http.as_str());
    assert!(p.matches(&Url::parse("https://example.org/a").unwrap()));
    assert!(p.matches(&Url::parse("http://example.org/a").unwrap()));
    assert!(!p.matches(&Url::parse("ftp://example.org/a").unwrap()));
}

#[tokio::test]
async fn file_with_content_length_is_seekable() {
    let (addr, _) = serve().await;
    let p = provider(true);
    let u = url(addr, "/My%20Song.mp3");
    let t = track(&p, &u).await;
    assert!(!t.is_live);
    assert_eq!(t.title.as_deref(), Some("My Song"));
    assert_eq!(t.duration, None);
    assert_eq!(t.source, Source::Http);
    assert_eq!(t.original_url.as_deref(), Some(u.as_str()));
    let spec = p.stream(&t).await.unwrap();
    assert!(!spec.live);
    assert!(spec.seekable);
    assert_eq!(
        spec.input,
        StreamInput::Fetched {
            url: u.to_string(),
            icy: false
        }
    );
}

#[tokio::test]
async fn icy_stream_is_live_and_titled_by_icy_name() {
    let (addr, _) = serve().await;
    let p = provider(true);
    let t = track(&p, &url(addr, "/radio")).await;
    assert!(t.is_live);
    assert_eq!(t.title.as_deref(), Some("Radio One"));
    let spec = p.stream(&t).await.unwrap();
    assert!(spec.live);
    assert!(!spec.seekable);
    assert!(matches!(spec.input, StreamInput::Fetched { icy: true, .. }));
}

#[tokio::test]
async fn m3u_and_pls_lead_to_the_stream() {
    let (addr, _) = serve().await;
    let p = provider(true);
    for path in ["/list.m3u", "/list.pls"] {
        let u = url(addr, path);
        let t = track(&p, &u).await;
        assert_eq!(t.locator, url(addr, "/radio").as_str(), "{path}");
        assert_eq!(t.title.as_deref(), Some("Radio One"));
        assert!(t.is_live);
        assert_eq!(t.original_url.as_deref(), Some(u.as_str()));
    }
}

#[tokio::test]
async fn playlist_inside_playlist_is_rejected() {
    let (addr, _) = serve().await;
    let err = provider(true)
        .resolve(&url(addr, "/nest.m3u"), &limits())
        .await
        .unwrap_err();
    assert_eq!(err, ProviderError::Unsupported);
}

#[tokio::test]
async fn html_and_hls_segments_are_unsupported() {
    let (addr, _) = serve().await;
    for path in ["/page.html", "/hls.m3u8"] {
        let err = provider(true)
            .resolve(&url(addr, path), &limits())
            .await
            .unwrap_err();
        assert_eq!(err, ProviderError::Unsupported, "{path}");
    }
}

#[tokio::test]
async fn missing_resource_is_not_found() {
    let (addr, _) = serve().await;
    let err = provider(true)
        .resolve(&url(addr, "/nope.mp3"), &limits())
        .await
        .unwrap_err();
    assert_eq!(err, ProviderError::NotFound);
}

#[tokio::test]
async fn private_address_is_blocked_without_a_request() {
    let (addr, hits) = serve().await;
    let err = provider(false)
        .resolve(&url(addr, "/My%20Song.mp3"), &limits())
        .await
        .unwrap_err();
    assert_eq!(
        err,
        ProviderError::Unavailable("address not allowed".into())
    );
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn health_is_always_healthy() {
    assert_eq!(
        provider(false).health().await,
        canens_providers::ProviderHealth::Healthy
    );
}
