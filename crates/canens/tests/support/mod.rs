// SPDX-License-Identifier: AGPL-3.0-or-later

//! Shared helpers for tests that run ffmpeg: locating the binary and a local
//! HTTP server with generated audio. Trimmed from the `canens-audio` tests.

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
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::http::header;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use canens_net::NetPolicy;
use futures_util::stream::{self, StreamExt};

/// Sample rate of the generated audio.
pub const RATE: u32 = 48_000;
/// Frequency of the generated sine.
pub const TONE_HZ: f64 = 440.0;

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

/// A running local test server.
#[derive(Debug, Clone)]
pub struct TestServer {
    pub addr: SocketAddr,
}

impl TestServer {
    /// `http://127.0.0.1:<port><path>`.
    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }
}

/// Audio for 1 s of wall time, then the connection stays open without data,
/// so the track keeps playing for as long as a test needs it.
///
/// Four 0.5 s chunks go out 250 ms apart: ffmpeg probes a piped WAV for
/// a little more than 1 s of audio before it writes anything.
async fn endless() -> Response {
    held_open(&sine_pcm(2.0), 4)
}

/// The same with audio for 30 s, sent at four times the speed of playback.
async fn long() -> Response {
    held_open(&sine_pcm(30.0), 30)
}

/// Sends `pcm` as a WAV in `parts` chunks 250 ms apart and then nothing.
fn held_open(pcm: &[u8], parts: usize) -> Response {
    let mut chunks: Vec<Vec<u8>> = pcm.chunks(pcm.len() / parts).map(<[u8]>::to_vec).collect();
    chunks[0].splice(0..0, wav_header(u32::MAX - 64));
    let paced = stream::iter(chunks.into_iter().enumerate()).then(|(i, chunk)| async move {
        if i > 0 {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Ok::<_, Infallible>(Bytes::from(chunk))
    });
    (
        [(header::CONTENT_TYPE, "audio/wav")],
        Body::from_stream(paced.chain(stream::pending())),
    )
        .into_response()
}

/// A 30 s WAV of the sine, served whole.
async fn tone() -> Response {
    let pcm = sine_pcm(30.0);
    let mut body = wav_header(pcm.len() as u32);
    body.extend_from_slice(&pcm);
    ([(header::CONTENT_TYPE, "audio/wav")], body).into_response()
}

/// Starts the server on an ephemeral loopback port.
///
/// Routes: `/endless` and `/long` (audio for 1 s and for 7.5 s, then an open
/// connection without data) and `/tone.wav` (the sine for 30 s, then the end of the file).
pub async fn serve() -> TestServer {
    let app = Router::new()
        .route("/endless", get(endless))
        .route("/long", get(long))
        .route("/tone.wav", get(tone));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    TestServer { addr }
}
