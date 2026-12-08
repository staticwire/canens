// SPDX-License-Identifier: AGPL-3.0-or-later

//! Behavior of the ffmpeg decoder against a local HTTP server.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::cast_precision_loss)]

mod support;

use std::time::{Duration, Instant};

use canens_audio::{DecodeError, DecodeEvent, Decoder, FfmpegConfig, Frame};
use canens_core::stream::{Header, StreamInput, StreamSpec};
use canens_net::NetPolicy;
use support::{ICY_TITLES, TONE_HZ, TestServer};

fn config(net: NetPolicy) -> FfmpegConfig {
    FfmpegConfig {
        program: support::ffmpeg(),
        timeouts: support::timeouts(),
        net,
    }
}

fn spec(input: StreamInput) -> StreamSpec {
    StreamSpec {
        input,
        live: false,
        seekable: true,
    }
}

fn url_input(server: &TestServer, path: &str) -> StreamSpec {
    spec(StreamInput::Url {
        url: server.url(path),
        headers: vec![Header {
            name: "X-Test".into(),
            value: "1".into(),
        }],
    })
}

fn fetched_input(server: &TestServer, path: &str, icy: bool) -> StreamSpec {
    spec(StreamInput::Fetched {
        url: server.url(path),
        icy,
    })
}

#[derive(Debug)]
struct Run {
    frames: Vec<Frame>,
    titles: Vec<String>,
    end: DecodeEvent,
}

async fn drain(decoder: &mut Decoder) -> Run {
    let mut frames = Vec::new();
    let mut titles = Vec::new();
    let end = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match decoder.next().await {
                DecodeEvent::Frame(f) => frames.push(f),
                DecodeEvent::IcyTitle(t) => titles.push(t),
                end => return end,
            }
        }
    })
    .await
    .expect("decoder did not finish");
    Run {
        frames,
        titles,
        end,
    }
}

async fn decode(cfg: &FfmpegConfig, spec: &StreamSpec, from: Duration) -> Run {
    let mut decoder = Decoder::start(cfg, spec, from).await.unwrap();
    let run = drain(&mut decoder).await;
    decoder.stop().await;
    run
}

/// Frequency of the left channel from its zero crossings.
fn frequency(frames: &[Frame]) -> f64 {
    let left: Vec<i16> = frames
        .iter()
        .flat_map(|f| f.0.iter().step_by(2).copied())
        .collect();
    let crossings = left.windows(2).filter(|w| (w[0] < 0) != (w[1] < 0)).count();
    let seconds = left.len() as f64 / 48_000.0;
    crossings as f64 / 2.0 / seconds
}

fn assert_frames_near(frames: usize, expected: usize, slack: usize) {
    assert!(
        frames.abs_diff(expected) <= slack,
        "got {frames} frames, expected {expected} +- {slack}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn sine_wav_decodes_to_440hz() {
    let server = support::serve().await;
    let run = decode(
        &config(support::lax_policy()),
        &url_input(&server, "/sine.wav"),
        Duration::ZERO,
    )
    .await;
    assert!(matches!(run.end, DecodeEvent::Ended), "{:?}", run.end);
    assert_frames_near(run.frames.len(), 300, 1);
    let hz = frequency(&run.frames);
    assert!((hz - TONE_HZ).abs() <= 2.0, "frequency {hz}");
}

#[tokio::test(flavor = "multi_thread")]
async fn fetched_wav_decodes_to_440hz() {
    let server = support::serve().await;
    let run = decode(
        &config(support::lax_policy()),
        &fetched_input(&server, "/sine.wav", false),
        Duration::ZERO,
    )
    .await;
    assert!(matches!(run.end, DecodeEvent::Ended), "{:?}", run.end);
    assert_frames_near(run.frames.len(), 300, 1);
    let hz = frequency(&run.frames);
    assert!((hz - TONE_HZ).abs() <= 2.0, "frequency {hz}");
}

#[tokio::test(flavor = "multi_thread")]
async fn seek_skips_audio() {
    let server = support::serve().await;
    let run = decode(
        &config(support::lax_policy()),
        &url_input(&server, "/sine.wav"),
        Duration::from_secs(2),
    )
    .await;
    assert!(matches!(run.end, DecodeEvent::Ended), "{:?}", run.end);
    assert_frames_near(run.frames.len(), 100, 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn icy_titles_arrive() {
    let server = support::serve().await;
    let run = decode(
        &config(support::lax_policy()),
        &fetched_input(&server, "/icy", true),
        Duration::ZERO,
    )
    .await;
    assert!(matches!(run.end, DecodeEvent::Ended), "{:?}", run.end);
    assert_eq!(run.titles, ICY_TITLES);
    // Metadata bytes must not reach ffmpeg: the audio is the clean 2 s sine.
    assert_frames_near(run.frames.len(), 200, 1);
    let hz = frequency(&run.frames);
    assert!((hz - TONE_HZ).abs() <= 2.0, "frequency {hz}");
}

#[tokio::test(flavor = "multi_thread")]
async fn stall_detected() {
    let server = support::serve().await;
    let mut cfg = config(support::lax_policy());
    cfg.timeouts.stall = Duration::from_secs(2);
    let mut decoder = Decoder::start(
        &cfg,
        &fetched_input(&server, "/stall", false),
        Duration::ZERO,
    )
    .await
    .unwrap();
    let mut frames = 0;
    let mut last = Instant::now();
    let end = loop {
        match decoder.next().await {
            DecodeEvent::Frame(_) => {
                frames += 1;
                last = Instant::now();
            }
            DecodeEvent::IcyTitle(_) => {}
            end => break end,
        }
    };
    let waited = last.elapsed();
    decoder.stop().await;
    assert!(
        matches!(end, DecodeEvent::Failed(DecodeError::Stalled)),
        "{end:?}"
    );
    assert!(frames > 0, "no audio before the stall");
    assert!(
        waited >= Duration::from_secs(1) && waited <= Duration::from_secs(3),
        "stall reported after {waited:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn first_byte_timeout_detected() {
    let server = support::serve().await;
    let mut cfg = config(support::lax_policy());
    cfg.timeouts.first_byte = Duration::from_secs(1);
    let started = Instant::now();
    let run = decode(
        &cfg,
        &fetched_input(&server, "/silent", false),
        Duration::ZERO,
    )
    .await;
    assert!(
        matches!(run.end, DecodeEvent::Failed(DecodeError::FirstByteTimeout)),
        "{:?}",
        run.end
    );
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test(flavor = "multi_thread")]
async fn paused_consumer_is_not_stalled() {
    let server = support::serve().await;
    let mut cfg = config(support::lax_policy());
    cfg.timeouts.stall = Duration::from_secs(1);
    cfg.timeouts.first_byte = Duration::from_secs(1);
    let mut decoder = Decoder::start(&cfg, &url_input(&server, "/sine.wav"), Duration::ZERO)
        .await
        .unwrap();
    // Not polling for longer than both timeouts is a pause, not a stall.
    tokio::time::sleep(Duration::from_secs(3)).await;
    // 3 s of PCM (576 kB) is far more than the channel and the pipe hold, so
    // a paused consumer leaves ffmpeg blocked on its stdout, not finished.
    let pid = decoder.pid().expect("running decoder has a pid");
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let state = stat.rsplit(')').next().unwrap().split_whitespace().next();
    assert_ne!(state, Some("Z"), "ffmpeg finished while paused: {stat}");
    let run = drain(&mut decoder).await;
    decoder.stop().await;
    assert!(matches!(run.end, DecodeEvent::Ended), "{:?}", run.end);
    assert_frames_near(run.frames.len(), 300, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn html_fails_cleanly() {
    let server = support::serve().await;
    let run = decode(
        &config(support::lax_policy()),
        &url_input(&server, "/page.html"),
        Duration::ZERO,
    )
    .await;
    let DecodeEvent::Failed(DecodeError::Exit { code, stderr_tail }) = &run.end else {
        panic!("expected an exit failure, got {:?}", run.end);
    };
    assert_ne!(*code, Some(0));
    assert!(!stderr_tail.trim().is_empty(), "stderr tail is empty");
    assert!(!stderr_tail.contains("://"), "url in stderr: {stderr_tail}");
    assert!(
        !stderr_tail.contains("page.html"),
        "url in stderr: {stderr_tail}"
    );
    let DecodeEvent::Failed(err) = run.end else {
        unreachable!()
    };
    let shown = err.to_string();
    assert!(!shown.contains("://"), "url in error: {shown}");
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_kills_child() {
    let server = support::serve().await;
    let mut decoder = Decoder::start(
        &config(support::lax_policy()),
        &fetched_input(&server, "/stall", false),
        Duration::ZERO,
    )
    .await
    .unwrap();
    assert!(matches!(decoder.next().await, DecodeEvent::Frame(_)));
    let pid = decoder.pid().expect("running decoder has a pid");
    assert!(std::path::Path::new(&format!("/proc/{pid}")).exists());
    let started = Instant::now();
    decoder.stop().await;
    assert!(started.elapsed() < Duration::from_secs(4));
    assert!(
        !std::path::Path::new(&format!("/proc/{pid}")).exists(),
        "ffmpeg {pid} still exists after stop"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn private_url_refused() {
    let server = support::serve().await;
    let run = decode(
        &config(NetPolicy::default()),
        &fetched_input(&server, "/sine.wav", false),
        Duration::ZERO,
    )
    .await;
    let DecodeEvent::Failed(DecodeError::Net(msg)) = &run.end else {
        panic!("expected a network failure, got {:?}", run.end);
    };
    assert!(!msg.contains("127.0.0.1"), "url in error: {msg}");
    assert_eq!(run.frames.len(), 0);
    assert_eq!(server.hits(), 0, "the server must not see a request");
}

#[tokio::test(flavor = "multi_thread")]
async fn command_output_is_piped_into_ffmpeg() {
    // lavfi generates the input here only; production code never uses it.
    let ffmpeg = support::ffmpeg();
    let input = StreamInput::Command {
        program: ffmpeg.to_string_lossy().into_owned(),
        args: [
            "-hide_banner",
            "-loglevel",
            "error",
            "-nostdin",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000:duration=1",
            "-f",
            "wav",
            "pipe:1",
        ]
        .map(String::from)
        .to_vec(),
    };
    let run = decode(&config(support::lax_policy()), &spec(input), Duration::ZERO).await;
    assert!(matches!(run.end, DecodeEvent::Ended), "{:?}", run.end);
    assert_frames_near(run.frames.len(), 100, 1);
    let hz = frequency(&run.frames);
    assert!((hz - TONE_HZ).abs() <= 2.0, "frequency {hz}");
}
