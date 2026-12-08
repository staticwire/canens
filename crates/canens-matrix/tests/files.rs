// SPDX-License-Identifier: AGPL-3.0-or-later

//! File-permission and policy tests that need no homeserver.

#![allow(clippy::expect_used)]

use std::os::unix::fs::PermissionsExt;

use canens_core::UserId;
use canens_matrix::{InvitePolicy, load_session, save_session, write_secret_file};
use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::ruma::{device_id, user_id};
use matrix_sdk::{SessionMeta, SessionTokens};

fn uid(s: &str) -> UserId {
    UserId::parse(s).expect("valid user id")
}

fn mode(path: &std::path::Path) -> u32 {
    std::fs::metadata(path)
        .expect("metadata")
        .permissions()
        .mode()
        & 0o777
}

#[test]
fn secret_file_is_0600() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("recovery-key.txt");
    write_secret_file(&path, "secret").expect("write");
    assert_eq!(mode(&path), 0o600);
    assert_eq!(std::fs::read_to_string(&path).expect("read"), "secret");
}

#[test]
fn secret_file_never_overwrites() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("recovery-key.txt");
    write_secret_file(&path, "first").expect("write");
    let err = write_secret_file(&path, "second").expect_err("must refuse");
    assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read_to_string(&path).expect("read"), "first");
}

#[test]
fn session_roundtrip() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("session.json");
    let session = MatrixSession {
        meta: SessionMeta {
            user_id: user_id!("@bot:example.org").to_owned(),
            device_id: device_id!("DEVICE").to_owned(),
        },
        tokens: SessionTokens {
            access_token: "tok".to_owned(),
            refresh_token: None,
        },
    };
    save_session(&path, &session).expect("save");
    assert_eq!(mode(&path), 0o600);
    let loaded = load_session(&path).expect("load").expect("present");
    assert_eq!(loaded, session);
    assert!(
        load_session(&dir.path().join("none.json"))
            .expect("load")
            .is_none()
    );
}

#[test]
fn invite_policy() {
    let policy = InvitePolicy {
        admins: vec![uid("@root:admin.example.org")],
        allow_users: vec![uid("@friend:other.example.net")],
        allow_servers: vec!["example.org".to_owned()],
    };
    assert!(policy.accepts(&uid("@root:admin.example.org")));
    assert!(policy.accepts(&uid("@friend:other.example.net")));
    assert!(policy.accepts(&uid("@anyone:example.org")));
    assert!(!policy.accepts(&uid("@stranger:elsewhere.example.net")));
    assert!(!policy.accepts(&uid("@a:example.org.evil")));
    assert!(!policy.accepts(&uid("@friend:example.net")));
    assert!(!InvitePolicy::default().accepts(&uid("@a:example.org")));
}

#[test]
fn settings_debug_redacts_secrets() {
    let settings = canens_matrix::MatrixSettings {
        homeserver: "https://example.org".parse().expect("url"),
        user: "bot".to_owned(),
        password: Some("pw-secret".to_owned()),
        access_token: Some("tok-secret".to_owned()),
        recovery_key: Some("key-secret".to_owned()),
        store_passphrase: Some("pass-secret".to_owned()),
        data_dir: "/data/matrix".into(),
    };
    let text = format!("{settings:?}");
    assert!(!text.contains("secret"), "{text}");
    assert!(text.contains("bot"));
}
