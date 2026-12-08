// SPDX-License-Identifier: AGPL-3.0-or-later

//! Behavior of the ffmpeg decoder against a local HTTP server.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::cast_precision_loss)]

mod support;

use std::time::{Duration, Instant};

use canens_audio::{DecodeError, DecodeEvent, Decoder, FfmpegConfig, Frame};
use canens_core::stream::{Header, StreamInput, StreamSpec};
use canens_net::NetPolicy;
use support::{ICY_TITLES, TONE_HZ, TestServer};
use tokio::time::timeout;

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

#[tokio::test(flavor = "multi_thread")]
async fn drop_releases_the_connection() {
    let server = support::serve().await;
    let mut cfg = config(support::lax_policy());
    cfg.timeouts.stall = Duration::from_secs(1);
    let mut decoder = Decoder::start(
        &cfg,
        &fetched_input(&server, "/stall", false),
        Duration::ZERO,
    )
    .await
    .unwrap();
    let run = drain(&mut decoder).await;
    assert!(
        matches!(run.end, DecodeEvent::Failed(DecodeError::Stalled)),
        "{:?}",
        run.end
    );
    assert_eq!(server.closed(), 0, "the connection closed before the drop");
    drop(decoder);
    let closed = timeout(Duration::from_secs(3), async {
        while server.closed() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(closed.is_ok(), "the server still holds the connection");
}

/// Writes a wrapper that runs ffmpeg, closes its stdout, and only exits
/// (with ffmpeg's status) 0.5 s later, so the decoder has to wait for it.
fn slow_exit_wrapper() -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = std::env::temp_dir().join(format!("canens-slow-exit-{}.sh", std::process::id()));
    let ffmpeg = support::ffmpeg().to_string_lossy().replace('\'', r"'\''");
    let script =
        format!("#!/bin/sh\n'{ffmpeg}' \"$@\"\nstatus=$?\nexec >&-\nsleep 0.5\nexit $status\n");
    std::fs::write(&path, script).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelled_next_still_reports_exit() {
    let server = support::serve().await;
    let wrapper = slow_exit_wrapper();
    let mut cfg = config(support::lax_policy());
    cfg.program.clone_from(&wrapper);
    let spec = url_input(&server, "/page.html");
    // Other tests spawning processes can briefly hold the new script open
    // for writing (ETXTBSY), so retry the start.
    let mut decoder = None;
    for _ in 0..20 {
        if let Ok(started) = Decoder::start(&cfg, &spec, Duration::ZERO).await {
            decoder = Some(started);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut decoder = decoder.expect("the wrapper did not start");
    // Cancel `next()` after a few microseconds, again and again, as a
    // `tokio::select!` loop with a busy other branch would. The 0.5 s exit
    // wait is cancelled many times.
    let started = Instant::now();
    let (end, cancelled) = timeout(Duration::from_secs(60), async {
        let mut cancelled = 0u32;
        loop {
            match timeout(Duration::from_micros(50), decoder.next()).await {
                Err(_) => cancelled += 1,
                Ok(DecodeEvent::Frame(_) | DecodeEvent::IcyTitle(_)) => {}
                Ok(end) => return (end, cancelled),
            }
        }
    })
    .await
    .expect("decoder did not finish");
    let _ = std::fs::remove_file(&wrapper);
    assert!(cancelled > 0, "next() was never cancelled");
    assert!(
        started.elapsed() >= Duration::from_millis(400),
        "the end did not wait for the exit"
    );
    let DecodeEvent::Failed(DecodeError::Exit { code, stderr_tail }) = &end else {
        panic!("expected an exit failure, got {end:?}");
    };
    assert_ne!(*code, Some(0));
    assert!(!stderr_tail.trim().is_empty(), "stderr tail is empty");
    assert!(matches!(decoder.next().await, DecodeEvent::Ended));
    decoder.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failing_source_is_reported() {
    // lavfi generates the input here only; production code never uses it.
    let script = r#""$0" -hide_banner -loglevel error -nostdin -f lavfi \
        -i sine=frequency=440:sample_rate=48000:duration=1 -f wav pipe:1 &&
        echo "source broke reading https://media.example.org/a?sig=S" >&2
        exit 1"#;
    let input = StreamInput::Command {
        program: "sh".into(),
        args: vec![
            "-c".into(),
            script.into(),
            support::ffmpeg().to_string_lossy().into_owned(),
        ],
    };
    let run = decode(&config(support::lax_policy()), &spec(input), Duration::ZERO).await;
    // ffmpeg decodes the audio cleanly; only the source's status shows it failed.
    assert_frames_near(run.frames.len(), 100, 1);
    let DecodeEvent::Failed(DecodeError::Exit { code, stderr_tail }) = &run.end else {
        panic!("expected an exit failure, got {:?}", run.end);
    };
    assert_eq!(*code, Some(1));
    assert_eq!(stderr_tail, "source broke reading");
}

#[tokio::test(flavor = "multi_thread")]
async fn icy_titles_do_not_hide_a_stall() {
    let server = support::serve().await;
    let mut cfg = config(support::lax_policy());
    cfg.timeouts.stall = Duration::from_secs(2);
    let mut decoder = Decoder::start(
        &cfg,
        &fetched_input(&server, "/icy-stall", true),
        Duration::ZERO,
    )
    .await
    .unwrap();
    let mut frames = 0;
    let mut titles_after_audio = 0;
    let mut last = Instant::now();
    let end = timeout(Duration::from_secs(20), async {
        loop {
            match decoder.next().await {
                DecodeEvent::Frame(_) => {
                    frames += 1;
                    titles_after_audio = 0;
                    last = Instant::now();
                }
                DecodeEvent::IcyTitle(_) => titles_after_audio += 1,
                end => return end,
            }
        }
    })
    .await
    .expect("titles hid the stall");
    let waited = last.elapsed();
    decoder.stop().await;
    assert!(
        matches!(end, DecodeEvent::Failed(DecodeError::Stalled)),
        "{end:?}"
    );
    assert!(frames > 0, "no audio before the stall");
    assert!(titles_after_audio >= 3, "{titles_after_audio} titles");
    assert!(
        waited >= Duration::from_secs(1) && waited <= Duration::from_secs(3),
        "stall reported after {waited:?}"
    );
}

const CANARY: &str = "CANENS_TEST_CANARY";

/// Runs the test `name` of this binary in a child process whose environment
/// holds the canary, since this process cannot change its own environment
/// safely, and checks that it ran and passed.
fn run_with_canary(name: &str) {
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--test-threads=1"])
        .env(CANARY, "leaked-canary")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.contains("1 passed"), "{stdout}");
}

#[test]
fn parent_environment_does_not_reach_child_processes() {
    run_with_canary("canary_inner");
}

/// Does nothing unless started by
/// `parent_environment_does_not_reach_child_processes`. It runs alone in its
/// process, so the new wrapper script cannot be held open by another test.
#[tokio::test(flavor = "multi_thread")]
async fn canary_inner() {
    use std::os::unix::fs::PermissionsExt;
    if std::env::var_os(CANARY).is_none() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("canens-env-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let quote = |p: &std::path::Path| p.to_string_lossy().replace('\'', r"'\''");
    let ffmpeg = support::ffmpeg();
    let ffmpeg_env = dir.join("ffmpeg.env");
    let source_env = dir.join("source.env");
    let wrapper = dir.join("ffmpeg");
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\nenv > '{}'\nexec '{}' \"$@\"\n",
            quote(&ffmpeg_env),
            quote(&ffmpeg)
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut cfg = config(support::lax_policy());
    cfg.program.clone_from(&wrapper);

    // lavfi generates the input here only; production code never uses it.
    let script = r#"env > "$1"; exec "$0" -hide_banner -loglevel error -nostdin -f lavfi \
        -i sine=frequency=440:sample_rate=48000:duration=1 -f wav pipe:1"#;
    let input = StreamInput::Command {
        program: "sh".into(),
        args: vec![
            "-c".into(),
            script.into(),
            ffmpeg.to_string_lossy().into_owned(),
            source_env.to_string_lossy().into_owned(),
        ],
    };
    let run = decode(&cfg, &spec(input), Duration::ZERO).await;
    let ffmpeg_vars = std::fs::read_to_string(&ffmpeg_env).unwrap();
    let source_vars = std::fs::read_to_string(&source_env).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    assert!(matches!(run.end, DecodeEvent::Ended), "{:?}", run.end);
    for vars in [&ffmpeg_vars, &source_vars] {
        assert!(!vars.contains(CANARY), "{vars}");
        assert!(!vars.contains("leaked-canary"), "{vars}");
        assert!(vars.lines().any(|l| l.starts_with("PATH=")), "{vars}");
    }
    let var = |name: &str| {
        source_vars
            .lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix('='))
            .map_or_else(
                || panic!("{name} is not set: {source_vars}"),
                std::path::PathBuf::from,
            )
    };
    let home = var("HOME");
    assert_eq!(home, std::env::temp_dir());
    assert!(var("XDG_CACHE_HOME").starts_with(&home));
}
