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
