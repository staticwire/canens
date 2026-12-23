// SPDX-License-Identifier: AGPL-3.0-or-later

//! Integration tests.

#![allow(clippy::unwrap_used)]

use assert_cmd::Command;
use predicates::prelude::*;

#[test]
fn cli_healthcheck_fails_when_nothing_listens() {
    Command::cargo_bin("canens")
        .unwrap()
        .args(["healthcheck", "--url", "http://127.0.0.1:1/healthz"])
        .assert()
        .code(1)
        .stderr(predicate::str::is_empty().not());
}

#[test]
fn cli_version_prints_semver() {
    Command::cargo_bin("canens")
        .unwrap()
        .arg("--version")
        .assert()
        .success()
        .stdout(predicate::str::is_match(r"^canens \d+\.\d+\.\d+").unwrap());
}

#[cfg(unix)]
#[test]
fn cli_run_fails_clearly_when_data_dir_is_read_only() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o555)).unwrap();
    if std::fs::write(data.join("probe"), b"").is_ok() {
        // Running with privileges that ignore file modes (root).
        return;
    }
    Command::cargo_bin("canens")
        .unwrap()
        .env_clear()
        .env("CANENS_MATRIX__HOMESERVER", "https://matrix.example.org")
        .env("CANENS_MATRIX__USER", "@canens:example.org")
        .env("CANENS_MATRIX__PASSWORD", "x")
        .env("CANENS_PATHS__DATA", &data)
        .env("CANENS_HTTP__BIND", "127.0.0.1:0")
        .args(["run", "--config"])
        .arg(dir.path().join("absent.toml"))
        .assert()
        .code(1)
        .stderr(predicate::str::contains(data.to_str().unwrap()))
        .stderr(predicate::str::contains("uid"));
}

#[test]
fn cli_healthcheck_does_not_follow_redirects() {
    use std::io::{Read as _, Write as _};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        // Answer every connection with a redirect to a 200 page; following it
        // would make the probe pass.
        listener.set_nonblocking(false).unwrap();
        for stream in listener.incoming().take(2) {
            let Ok(mut stream) = stream else { break };
            let mut buf = [0_u8; 1024];
            let n = stream.read(&mut buf).unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]);
            let response = if request.starts_with("GET /ok ") {
                "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_owned()
            } else {
                format!(
                    "HTTP/1.1 302 Found\r\nlocation: http://127.0.0.1:{port}/ok\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                )
            };
            let _ = stream.write_all(response.as_bytes());
            if request.starts_with("GET /healthz ") {
                // The probe must stop here; unblock the loop if it does not.
                break;
            }
        }
    });
    Command::cargo_bin("canens")
        .unwrap()
        .args(["healthcheck", "--url"])
        .arg(format!("http://127.0.0.1:{port}/healthz"))
        .assert()
        .code(1)
        .stderr(predicate::str::contains("302"));
    server.join().unwrap();
}

#[test]
fn cli_healthcheck_default_url_uses_bind_port() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    Command::cargo_bin("canens")
        .unwrap()
        .env("CANENS_HTTP__BIND", format!("0.0.0.0:{port}"))
        .arg("healthcheck")
        .assert()
        .code(1)
        .stderr(predicate::str::contains(format!(
            "http://127.0.0.1:{port}/healthz"
        )));
}

/// The ffmpeg binary: `CANENS_TEST_FFMPEG`, else `ffmpeg` from `PATH`.
fn ffmpeg() -> std::path::PathBuf {
    if let Some(path) = std::env::var_os("CANENS_TEST_FFMPEG").filter(|p| !p.is_empty()) {
        return std::path::PathBuf::from(path);
    }
    std::env::var_os("PATH")
        .and_then(|paths| {
            std::env::split_paths(&paths)
                .map(|dir| dir.join("ffmpeg"))
                .find(|p| p.is_file())
        })
        .unwrap_or_else(|| panic!("ffmpeg is required for these tests; set CANENS_TEST_FFMPEG"))
}

/// A 6 s, 440 Hz mono WAV at half scale.
fn sine_wav() -> Vec<u8> {
    const RATE: u32 = 8000;
    let samples: Vec<i16> = (0..RATE * 6)
        .map(|n| {
            let t = f64::from(n) / f64::from(RATE);
            #[allow(clippy::cast_possible_truncation)]
            let s = ((t * 440.0 * std::f64::consts::TAU).sin() * 16_384.0) as i16;
            s
        })
        .collect();
    let data_len = u32::try_from(samples.len() * 2).unwrap();
    let mut wav = Vec::new();
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&(36 + data_len).to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt ");
    wav.extend_from_slice(&16_u32.to_le_bytes());
    wav.extend_from_slice(&1_u16.to_le_bytes()); // PCM
    wav.extend_from_slice(&1_u16.to_le_bytes()); // mono
    wav.extend_from_slice(&RATE.to_le_bytes());
    wav.extend_from_slice(&(RATE * 2).to_le_bytes());
    wav.extend_from_slice(&2_u16.to_le_bytes());
    wav.extend_from_slice(&16_u16.to_le_bytes());
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&data_len.to_le_bytes());
    for s in samples {
        wav.extend_from_slice(&s.to_le_bytes());
    }
    wav
}

/// Serves `sine.wav` on a loopback port until the test process ends.
fn serve_sine() -> u16 {
    use std::io::{Read as _, Write as _};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let body = sine_wav();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let body = body.clone();
            std::thread::spawn(move || {
                let mut buf = [0_u8; 2048];
                let _ = stream.read(&mut buf);
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: audio/wav\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(head.as_bytes());
                let _ = stream.write_all(&body);
            });
        }
    });
    port
}

fn probe_cmd(dir: &tempfile::TempDir, port: u16) -> Command {
    let mut cmd = Command::cargo_bin("canens").unwrap();
    cmd.env_clear()
        .env("CANENS_AUDIO__FFMPEG", ffmpeg())
        .args(["probe", "--config"])
        .arg(dir.path().join("absent.toml"))
        .arg(format!("http://127.0.0.1:{port}/sine.wav"));
    cmd
}

#[test]
fn cli_probe_refuses_private_address_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let port = serve_sine();
    probe_cmd(&dir, port)
        .assert()
        .code(1)
        .stderr(predicate::str::contains("address not allowed"));
}

#[test]
fn cli_probe_plays_a_local_file_when_private_networks_are_allowed() {
    let dir = tempfile::tempdir().unwrap();
    let port = serve_sine();
    probe_cmd(&dir, port)
        .env("CANENS_HTTP_SOURCE__ALLOW_PRIVATE_NETWORKS", "true")
        .assert()
        .success()
        .stdout(predicate::str::contains("provider:  http"))
        .stdout(predicate::str::contains("title:     sine"))
        .stdout(predicate::str::contains("frames:    500/500"))
        .stdout(predicate::str::contains("RMS"));
}

#[cfg(unix)]
#[test]
fn cli_probe_exits_with_3_when_youtube_asks_to_sign_in() {
    let dir = tempfile::tempdir().unwrap();
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../canens-providers/tests/fake-yt-dlp.sh");
    let program = dir.path().join("yt-dlp");
    std::os::unix::fs::symlink(script, &program).unwrap();
    std::fs::write(dir.path().join("env"), "FAKE_YTDLP_MODE=signin\n").unwrap();
    Command::cargo_bin("canens")
        .unwrap()
        .env_clear()
        .env("CANENS_YOUTUBE__PROGRAM", &program)
        .args(["probe", "--config"])
        .arg(dir.path().join("absent.toml"))
        .arg("https://youtu.be/exampleId01")
        .assert()
        .code(3)
        .stderr("error: YouTube asks to sign in; configure cookies for yt-dlp\n");
}

#[test]
fn cli_probe_rejects_too_many_seconds() {
    Command::cargo_bin("canens")
        .unwrap()
        .args(["probe", "--seconds", "61", "https://radio.example.org/"])
        .assert()
        .code(2);
}

#[test]
fn cli_probe_fails_when_the_track_is_shorter_than_the_probe() {
    let dir = tempfile::tempdir().unwrap();
    let port = serve_sine();
    probe_cmd(&dir, port)
        .env("CANENS_HTTP_SOURCE__ALLOW_PRIVATE_NETWORKS", "true")
        .args(["--seconds", "8"])
        .assert()
        .code(1)
        .stdout(predicate::str::contains("frames:    600/800"))
        .stderr(predicate::str::contains("ended"));
}

/// Serves a homeserver that answers `versions` and a `well-known` without
/// a call focus; everything else is 404. Returns its port.
fn serve_homeserver() -> u16 {
    use axum::Router;
    use axum::routing::get;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let app = Router::new()
                .route(
                    "/_matrix/client/versions",
                    get(|| async { r#"{"versions":["v1.11"]}"# }),
                )
                .route(
                    "/.well-known/matrix/client",
                    get(|| async { r#"{"m.homeserver":{"base_url":"http://localhost"}}"# }),
                );
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            axum::serve(listener, app).await.unwrap();
        });
    });
    port
}

fn doctor_cmd(dir: &tempfile::TempDir, port: u16, config: &str) -> Command {
    let mut cmd = Command::cargo_bin("canens").unwrap();
    cmd.arg("doctor")
        .args(["--config", config])
        .env(
            "CANENS_MATRIX__HOMESERVER",
            format!("http://127.0.0.1:{port}"),
        )
        .env("CANENS_MATRIX__USER", "@canens:example.org")
        .env("CANENS_MATRIX__PASSWORD", "doctor-test-password")
        .env("CANENS_PATHS__DATA", dir.path())
        .env("CANENS_YOUTUBE__ENABLED", "false")
        .env("CANENS_HTTP_SOURCE__ENABLED", "false");
    cmd
}

#[test]
fn doctor_fails_without_a_livekit_focus_and_keeps_secrets_out() {
    let dir = tempfile::tempdir().unwrap();
    let port = serve_homeserver();
    doctor_cmd(&dir, port, "/nonexistent/canens.toml")
        .assert()
        .code(1)
        .stdout(predicate::str::contains("ok   config: loaded"))
        .stdout(predicate::str::contains("ok   data dir:"))
        .stdout(predicate::str::contains("ok   homeserver:"))
        .stdout(predicate::str::contains("ok   whoami: not logged in yet"))
        .stdout(predicate::str::contains("FAIL livekit focus:"))
        .stdout(predicate::str::contains("doctor-test-password").not())
        .stderr(predicate::str::contains("doctor-test-password").not());
}

/// The homeserver takes no login, so the bot ends right after its start.
#[test]
fn cli_run_removes_the_browser_profile_of_a_killed_bot() {
    let dir = tempfile::tempdir().unwrap();
    let youtube = dir.path().join("youtube");
    std::fs::create_dir_all(youtube.join("profile-old")).unwrap();
    std::fs::write(youtube.join("profile-old/Cookies"), "session").unwrap();
    std::fs::write(youtube.join("cookies.txt"), "").unwrap();
    Command::cargo_bin("canens")
        .unwrap()
        .env(
            "CANENS_MATRIX__HOMESERVER",
            format!("http://127.0.0.1:{}", serve_homeserver()),
        )
        .env("CANENS_MATRIX__USER", "@canens:example.org")
        .env("CANENS_MATRIX__PASSWORD", "x")
        .env("CANENS_PATHS__DATA", dir.path())
        .env("CANENS_HTTP__BIND", "127.0.0.1:0")
        .args(["run", "--config", "/nonexistent/canens.toml"])
        .timeout(std::time::Duration::from_secs(20))
        .assert()
        .code(1)
        .stderr(predicate::str::contains("connecting to Matrix"));
    assert!(!youtube.join("profile-old").exists());
    assert!(youtube.join("cookies.txt").exists());
}

#[test]
fn doctor_reports_an_unreachable_homeserver() {
    let dir = tempfile::tempdir().unwrap();
    doctor_cmd(&dir, 1, "/nonexistent/canens.toml")
        .assert()
        .code(1)
        .stdout(predicate::str::contains("FAIL homeserver:"));
}

#[test]
fn doctor_rejects_the_removed_self_update_setting() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("canens.toml");
    std::fs::write(&config, "[youtube]\nself_update = true\n").unwrap();
    doctor_cmd(&dir, 1, config.to_str().unwrap())
        .assert()
        .code(1)
        .stdout(predicate::str::contains("FAIL config:"))
        .stdout(predicate::str::contains("self_update"));
}
