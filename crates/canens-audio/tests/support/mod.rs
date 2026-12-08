// SPDX-License-Identifier: AGPL-3.0-or-later

//! Shared helpers for tests that run ffmpeg: locating the binary and a local
//! HTTP server with generated audio.

#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss
)]

use std::convert::Infallible;
use std::f64::consts::PI;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use canens_net::NetPolicy;
use futures_util::stream::{self, StreamExt};

/// Sample rate of the generated audio.
pub const RATE: u32 = 48_000;
/// Frequency of the generated sine.
pub const TONE_HZ: f64 = 440.0;
/// `icy-metaint` of the ICY stream.
pub const METAINT: usize = 8192;
/// Titles announced by the ICY stream, in order.
pub const ICY_TITLES: [&str; 2] = ["First Song", "Second Song"];

/// The ffmpeg binary: `CANENS_TEST_FFMPEG`, else `ffmpeg` from `PATH`.
pub fn ffmpeg() -> PathBuf {
    if let Some(path) = std::env::var_os("CANENS_TEST_FFMPEG").filter(|p| !p.is_empty()) {
        return PathBuf::from(path);
    }
    std::env::var_os("PATH")
        .and_then(|paths| {
            std::env::split_paths(&paths)
                .map(|dir| dir.join("ffmpeg"))
                .find(|p| p.is_file())
        })
        .unwrap_or_else(|| panic!("ffmpeg is required for these tests; set CANENS_TEST_FFMPEG"))
}

/// Network policy for the local test server.
pub fn lax_policy() -> NetPolicy {
    NetPolicy {
        allow_private_networks: true,
        ..NetPolicy::default()
    }
}

/// Interleaved stereo s16le samples of a 440 Hz sine.
pub fn sine_pcm(seconds: f64) -> Vec<u8> {
    let frames = (f64::from(RATE) * seconds).round() as usize;
    let mut out = Vec::with_capacity(frames * 4);
    for i in 0..frames {
        let t = i as f64 / f64::from(RATE);
        let s = ((2.0 * PI * TONE_HZ * t).sin() * 12_000.0) as i16;
        out.extend_from_slice(&s.to_le_bytes());
        out.extend_from_slice(&s.to_le_bytes());
    }
    out
}

/// A WAV header for stereo s16le at `RATE` declaring `data_len` bytes.
pub fn wav_header(data_len: u32) -> Vec<u8> {
    let mut h = Vec::with_capacity(44);
    h.extend_from_slice(b"RIFF");
    h.extend_from_slice(&data_len.saturating_add(36).to_le_bytes());
    h.extend_from_slice(b"WAVEfmt ");
    h.extend_from_slice(&16u32.to_le_bytes());
    h.extend_from_slice(&1u16.to_le_bytes());
    h.extend_from_slice(&2u16.to_le_bytes());
    h.extend_from_slice(&RATE.to_le_bytes());
    h.extend_from_slice(&(RATE * 4).to_le_bytes());
    h.extend_from_slice(&4u16.to_le_bytes());
    h.extend_from_slice(&16u16.to_le_bytes());
    h.extend_from_slice(b"data");
    h.extend_from_slice(&data_len.to_le_bytes());
    h
}

/// A complete WAV file of a 440 Hz sine.
pub fn sine_wav(seconds: f64) -> Vec<u8> {
    let pcm = sine_pcm(seconds);
    let mut out = wav_header(u32::try_from(pcm.len()).unwrap());
    out.extend_from_slice(&pcm);
    out
}

fn icy_block(title: Option<&str>) -> Vec<u8> {
    let Some(title) = title else {
        return vec![0];
    };
    let text = format!("StreamTitle='{title}';");
    let units = text.len().div_ceil(16);
    let mut out = vec![u8::try_from(units).unwrap()];
    out.extend_from_slice(text.as_bytes());
    out.resize(1 + units * 16, 0);
    out
}

/// 2 s of WAV with ICY metadata every `METAINT` bytes: the first title in the
/// first block, the second title halfway, empty blocks elsewhere.
fn icy_body() -> Vec<u8> {
    let audio = sine_wav(2.0);
    let chunks: Vec<&[u8]> = audio.chunks(METAINT).collect();
    let half = chunks.len() / 2;
    let mut out = Vec::new();
    for (i, chunk) in chunks.iter().enumerate() {
        out.extend_from_slice(chunk);
        if chunk.len() == METAINT {
            let title = match i {
                0 => Some(ICY_TITLES[0]),
                i if i == half => Some(ICY_TITLES[1]),
                _ => None,
            };
            out.extend_from_slice(&icy_block(title));
        }
    }
    out
}

/// A running local test server.
#[derive(Debug, Clone)]
pub struct TestServer {
    pub addr: SocketAddr,
    hits: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
}

impl TestServer {
    /// `http://127.0.0.1:<port><path>`.
    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    /// Number of requests the server has seen.
    pub fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    /// Number of `/stall` response bodies the server has dropped, which
    /// happens when the client closes the connection.
    pub fn closed(&self) -> usize {
        self.closed.load(Ordering::SeqCst)
    }
}

/// Counts a dropped response body.
struct DropCount(Arc<AtomicUsize>);

impl Drop for DropCount {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

async fn count(State(hits): State<Arc<AtomicUsize>>, req: Request, next: Next) -> Response {
    hits.fetch_add(1, Ordering::SeqCst);
    next.run(req).await
}

async fn icy(headers: HeaderMap) -> Response {
    let wants_meta = headers
        .get("icy-metadata")
        .is_some_and(|v| v.as_bytes() == b"1");
    if wants_meta {
        (
            [
                (header::CONTENT_TYPE, "audio/wav".to_owned()),
                (
                    header::HeaderName::from_static("icy-metaint"),
                    METAINT.to_string(),
                ),
            ],
            icy_body(),
        )
            .into_response()
    } else {
        ([(header::CONTENT_TYPE, "audio/wav")], sine_wav(2.0)).into_response()
    }
}

/// Audio for 1 s of wall time, then the connection stays open without data.
///
/// Four 0.5 s chunks go out 250 ms apart: ffmpeg probes a piped WAV for
/// a little more than 1 s of audio before it writes anything.
async fn stall(State(closed): State<Arc<AtomicUsize>>) -> Response {
    let guard = DropCount(closed);
    let pcm = sine_pcm(2.0);
    let mut chunks: Vec<Vec<u8>> = pcm.chunks(pcm.len() / 4).map(<[u8]>::to_vec).collect();
    chunks[0].splice(0..0, wav_header(u32::MAX - 64));
    let paced = stream::iter(chunks.into_iter().enumerate()).then(|(i, chunk)| async move {
        if i > 0 {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Ok::<_, Infallible>(Bytes::from(chunk))
    });
    let body = paced.chain(stream::pending()).map(move |chunk| {
        let _ = &guard;
        chunk
    });
    (
        [(header::CONTENT_TYPE, "audio/wav")],
        Body::from_stream(body),
    )
        .into_response()
}

/// `icy-metaint` of the `/icy-stall` stream.
pub const STALL_METAINT: usize = 16;

/// Like `/stall` with ICY metadata every `STALL_METAINT` bytes, but after the
/// audio a new title arrives every 200 ms, each after only `STALL_METAINT`
/// bytes of silence: far too little audio for a frame.
async fn icy_stall() -> Response {
    let mut audio = sine_wav(2.0);
    audio.resize(audio.len().next_multiple_of(STALL_METAINT), 0);
    let mut body = Vec::new();
    for chunk in audio.chunks(STALL_METAINT) {
        body.extend_from_slice(chunk);
        body.push(0);
    }
    let chunks: Vec<Vec<u8>> = body
        .chunks(body.len() / 4 + 1)
        .map(<[u8]>::to_vec)
        .collect();
    let paced = stream::iter(chunks.into_iter().enumerate()).then(|(i, chunk)| async move {
        if i > 0 {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Ok::<_, Infallible>(Bytes::from(chunk))
    });
    let titles = stream::iter(0u32..).then(|n| async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let mut chunk = vec![0; STALL_METAINT];
        chunk.extend_from_slice(&icy_block(Some(&format!("Tick {n}"))));
        Ok::<_, Infallible>(Bytes::from(chunk))
    });
    (
        [
            (header::CONTENT_TYPE, "audio/wav".to_owned()),
            (
                header::HeaderName::from_static("icy-metaint"),
                STALL_METAINT.to_string(),
            ),
        ],
        Body::from_stream(paced.chain(titles)),
    )
        .into_response()
}

/// Response headers, then no data at all.
async fn silent() -> Response {
    let body = stream::pending::<Result<Bytes, Infallible>>();
    (
        [(header::CONTENT_TYPE, "audio/wav")],
        Body::from_stream(body),
    )
        .into_response()
}

/// `/sine.wav` with byte ranges, like the media servers a URL input points
/// at: ffmpeg seeks a URL input with a range request, and recent ffmpeg
/// returns no audio at all when it cannot.
async fn ranged_sine(headers: HeaderMap) -> Response {
    let audio = sine_wav(3.0);
    let len = audio.len();
    let range = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("bytes="))
        .and_then(|v| v.split_once('-'))
        .and_then(|(start, end)| {
            let start: usize = start.parse().ok()?;
            let end: usize = if end.is_empty() {
                len - 1
            } else {
                end.parse().ok()?
            };
            (start <= end && end < len).then_some((start, end))
        });
    match range {
        Some((start, end)) => (
            StatusCode::PARTIAL_CONTENT,
            [
                (header::CONTENT_TYPE, "audio/wav".to_owned()),
                (header::ACCEPT_RANGES, "bytes".to_owned()),
                (header::CONTENT_RANGE, format!("bytes {start}-{end}/{len}")),
            ],
            audio[start..=end].to_vec(),
        )
            .into_response(),
        None => (
            [
                (header::CONTENT_TYPE, "audio/wav"),
                (header::ACCEPT_RANGES, "bytes"),
            ],
            audio,
        )
            .into_response(),
    }
}

/// Starts the server on an ephemeral loopback port.
///
/// Routes: `/sine.wav` (3 s, 440 Hz), `/one.wav` (1 s, 440 Hz), `/icy` (ICY
/// stream with two titles when requested with `Icy-MetaData: 1`), `/stall`
/// (audio for 1 s, then silence), `/icy-stall` (audio for 1 s, then only ICY
/// titles), `/silent` (no data at all), `/page.html` (HTML).
pub async fn serve() -> TestServer {
    let hits = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/sine.wav", get(ranged_sine))
        .route(
            "/one.wav",
            get(|| async { ([(header::CONTENT_TYPE, "audio/wav")], sine_wav(1.0)) }),
        )
        .route("/icy", get(icy))
        .route("/stall", get(stall).with_state(Arc::clone(&closed)))
        .route("/icy-stall", get(icy_stall))
        .route("/silent", get(silent))
        .route(
            "/page.html",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/html")],
                    "<!doctype html><html><body><p>not audio</p></body></html>",
                )
            }),
        )
        .layer(middleware::from_fn_with_state(Arc::clone(&hits), count));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    TestServer { addr, hits, closed }
}

/// Default timeouts for tests.
pub fn timeouts() -> canens_audio::Timeouts {
    canens_audio::Timeouts {
        first_byte: Duration::from_secs(10),
        stall: Duration::from_secs(10),
        kill_grace: Duration::from_secs(2),
    }
}
