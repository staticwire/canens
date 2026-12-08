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
