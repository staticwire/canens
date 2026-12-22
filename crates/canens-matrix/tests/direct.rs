// SPDX-License-Identifier: AGPL-3.0-or-later

//! Direct chats against canned HTTP answers on loopback.

#![allow(clippy::unwrap_used)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use canens_core::{RoomKey, UserId};
use canens_matrix::{Client, MatrixError, Outbox, Rendered};
use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::ruma::RoomId;
use matrix_sdk::{SessionMeta, SessionTokens};
use serde_json::{Value, json};

struct Homeserver {
    /// Number of rooms created so far; each new room gets the next number.
    created: AtomicUsize,
    /// Membership of Alice in the member list of every room.
    alice: &'static str,
    /// Answer to `/sync`.
    sync: Value,
    /// Endpoint that answers `M_FORBIDDEN`.
    forbidden: Option<&'static str>,
    /// Time between the creation of a room and the answer.
    answer_after: Duration,
    /// Whether a proxy loses the answer to a created room.
    lost_answer: bool,
    /// Content of `m.direct` that the client uploaded last.
    marked: Mutex<Value>,
    /// Transaction IDs of the messages, one per request.
    transactions: Mutex<Vec<String>>,
}

impl Homeserver {
    fn new(alice: &'static str, sync: Value) -> Self {
        Self {
            created: AtomicUsize::new(0),
            alice,
            sync,
            forbidden: None,
            answer_after: Duration::ZERO,
            lost_answer: false,
            marked: Mutex::default(),
            transactions: Mutex::default(),
        }
    }

    fn respond(&self, request: &str, body: &[u8]) -> (&'static str, Value) {
        let member = |user: &str, membership: &str| {
            json!({
                "type": "m.room.member",
                "event_id": format!("${membership}"),
                "room_id": "!old:example.org",
                "sender": "@canens:example.org",
                "state_key": user,
                "origin_server_ts": 1,
                "content": {"membership": membership},
            })
        };
        if self.forbidden.is_some_and(|path| request.contains(path)) {
            (
                "403 Forbidden",
                json!({"errcode": "M_FORBIDDEN", "error": "forbidden"}),
            )
        } else if request.contains("/versions") {
            ("200 OK", json!({"versions": ["v1.11"]}))
        } else if request.contains("/sync") {
            ("200 OK", self.sync.clone())
        } else if request.contains("/createRoom") {
            let n = self.created.fetch_add(1, Ordering::SeqCst) + 1;
            std::thread::sleep(self.answer_after);
            let status = if self.lost_answer {
                "502 Bad Gateway"
            } else {
                "200 OK"
            };
            (status, json!({"room_id": direct(n)}))
        } else if request.contains("/join") {
            let n = self.created.load(Ordering::SeqCst);
            ("200 OK", json!({"room_id": direct(n)}))
        } else if request.contains("/members") {
            let chunk = [
                member("@canens:example.org", "join"),
                member("@alice:example.org", self.alice),
            ];
            ("200 OK", json!({"chunk": chunk}))
        } else if request.starts_with("PUT") && request.contains("/account_data/m.direct") {
            *self.marked.lock().unwrap() = serde_json::from_slice(body).unwrap();
            ("200 OK", json!({}))
        } else if let Some((_, sent)) = request.split_once("/send/m.room.message/") {
            let id = sent.split(' ').next().unwrap().to_owned();
            self.transactions.lock().unwrap().push(id);
            ("200 OK", json!({"event_id": "$message"}))
        } else {
            (
                "404 Not Found",
                json!({"errcode": "M_NOT_FOUND", "error": "not found"}),
            )
        }
    }
}

/// ID of the `n`th created room.
fn direct(n: usize) -> String {
    format!("!direct{n}:example.org")
}

/// Answers one request.
fn answer(stream: TcpStream, server: &Homeserver) {
    let mut reader = BufReader::new(stream);
    let mut request = String::new();
    reader.read_line(&mut request).unwrap();
    let mut length = 0;
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).unwrap();
        if header.trim().is_empty() {
            break;
        }
        if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();

    let (status, body) = server.respond(&request, &body);
    let body = body.to_string();
    write!(
        reader.into_inner(),
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
}

/// Starts `server` and returns a client that is logged in to it.
async fn log_in(server: Homeserver) -> (Client, Arc<Homeserver>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = Arc::new(server);
    let shared = Arc::clone(&server);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let server = Arc::clone(&shared);
            std::thread::spawn(move || answer(stream.unwrap(), &server));
        }
    });
    let client = Client::builder().homeserver_url(url).build().await.unwrap();
    client
        .restore_session(MatrixSession {
            meta: SessionMeta {
                user_id: "@canens:example.org".try_into().unwrap(),
                device_id: "TEST".into(),
            },
            tokens: SessionTokens {
                access_token: "token".to_owned(),
                refresh_token: None,
            },
        })
        .await
        .unwrap();
    (client, server)
}

/// Sync answer with `room` as the direct chat with Alice, in the `join` or `leave` section.
///
/// The members are left out, so the client has to ask for them.
fn direct_chat(section: &str, room: &str, encrypted: bool) -> Value {
    let event = |kind: &str, content: Value| {
        json!({
            "type": kind,
            "event_id": format!("${kind}"),
            "sender": "@canens:example.org",
            "state_key": "",
            "origin_server_ts": 1,
            "content": content,
        })
    };
    let mut state = vec![
        event("m.room.join_rules", json!({"join_rule": "invite"})),
        event(
            "m.room.history_visibility",
            json!({"history_visibility": "invited"}),
        ),
    ];
    if encrypted {
        state.push(event(
            "m.room.encryption",
            json!({"algorithm": "m.megolm.v1.aes-sha2"}),
        ));
    }
    let direct = json!({"@alice:example.org": [room]});
    json!({
        "next_batch": "s1",
        "account_data": {"events": [{"type": "m.direct", "content": direct}]},
        "rooms": {section: {room: {
            "state": {"events": state},
            "timeline": {"events": [], "limited": false},
        }}},
    })
}

fn alice() -> UserId {
    UserId::parse("@alice:example.org").unwrap()
}

#[tokio::test]
async fn second_call_before_the_sync_returns_the_same_room() {
    let (client, server) = log_in(Homeserver::new("invite", json!({}))).await;
    let outbox = Outbox::new(client);
    let first = outbox.direct_room(&alice()).await.unwrap();
    let second = outbox.clone().direct_room(&alice()).await.unwrap();
    assert_eq!(first.as_str(), "!direct1:example.org");
    assert_eq!(second, first);
    assert_eq!(server.created.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn created_chat_is_known_and_marked_as_direct() {
    let (client, server) = log_in(Homeserver::new("invite", json!({}))).await;
    let room = Outbox::new(client.clone())
        .direct_room(&alice())
        .await
        .unwrap();
    let id = RoomId::parse(room.as_str()).unwrap();
    assert!(client.get_room(&id).is_some(), "the SDK does not know {id}");
    assert_eq!(
        *server.marked.lock().unwrap(),
        json!({"@alice:example.org": ["!direct1:example.org"]})
    );
}

#[tokio::test]
async fn synced_private_chat_is_reused() {
    for membership in ["join", "invite"] {
        let sync = direct_chat("join", "!old:example.org", true);
        let (client, server) = log_in(Homeserver::new(membership, sync)).await;
        client.sync_once(SyncSettings::new()).await.unwrap();
        let room = Outbox::new(client).direct_room(&alice()).await.unwrap();
        assert_eq!(room.as_str(), "!old:example.org", "{membership}");
        assert_eq!(server.created.load(Ordering::SeqCst), 0, "{membership}");
    }
}

#[tokio::test]
async fn synced_chat_without_encryption_is_replaced() {
    let sync = direct_chat("join", "!old:example.org", false);
    let (client, _) = log_in(Homeserver::new("join", sync)).await;
    client.sync_once(SyncSettings::new()).await.unwrap();
    let room = Outbox::new(client).direct_room(&alice()).await.unwrap();
    assert_eq!(room.as_str(), "!direct1:example.org");
}

#[tokio::test]
async fn synced_chat_that_the_user_left_is_replaced() {
    let sync = direct_chat("join", "!old:example.org", true);
    let (client, _) = log_in(Homeserver::new("leave", sync)).await;
    client.sync_once(SyncSettings::new()).await.unwrap();
    let room = Outbox::new(client).direct_room(&alice()).await.unwrap();
    assert_eq!(room.as_str(), "!direct1:example.org");
}

#[tokio::test]
async fn created_chat_that_the_bot_left_is_replaced() {
    let sync = direct_chat("leave", "!direct1:example.org", true);
    let (client, _) = log_in(Homeserver::new("invite", sync)).await;
    let outbox = Outbox::new(client.clone());
    let first = outbox.direct_room(&alice()).await.unwrap();
    assert_eq!(first.as_str(), "!direct1:example.org");
    client.sync_once(SyncSettings::new()).await.unwrap();
    let second = outbox.direct_room(&alice()).await.unwrap();
    assert_eq!(second.as_str(), "!direct2:example.org");
}

#[tokio::test]
async fn unknown_members_are_an_error_and_create_nothing() {
    let sync = direct_chat("join", "!old:example.org", true);
    let (client, server) = log_in(Homeserver {
        forbidden: Some("/members"),
        ..Homeserver::new("join", sync)
    })
    .await;
    client.sync_once(SyncSettings::new()).await.unwrap();
    let result = Outbox::new(client).direct_room(&alice()).await;
    assert!(matches!(result, Err(MatrixError::Sdk(_))), "{result:?}");
    assert_eq!(server.created.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn refused_creation_is_an_error() {
    let (client, _) = log_in(Homeserver {
        forbidden: Some("/createRoom"),
        ..Homeserver::new("invite", json!({}))
    })
    .await;
    let result = Outbox::new(client).direct_room(&alice()).await;
    assert!(matches!(result, Err(MatrixError::Sdk(_))), "{result:?}");
}

#[tokio::test]
async fn creation_outlives_the_call_that_started_it() {
    let (client, server) = log_in(Homeserver {
        answer_after: Duration::from_millis(300),
        ..Homeserver::new("invite", json!({}))
    })
    .await;
    let outbox = Outbox::new(client);
    let first = outbox.clone();
    let call = tokio::spawn(async move { first.direct_room(&alice()).await });
    let started = async {
        while server.created.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), started)
        .await
        .unwrap();
    call.abort();
    let room = outbox.direct_room(&alice()).await.unwrap();
    assert_eq!(room.as_str(), "!direct1:example.org");
    assert_eq!(server.created.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn creation_with_a_lost_answer_is_not_repeated() {
    let (client, server) = log_in(Homeserver {
        lost_answer: true,
        ..Homeserver::new("invite", json!({}))
    })
    .await;
    let outbox = Outbox::new(client);
    let result = tokio::time::timeout(Duration::from_secs(10), outbox.direct_room(&alice())).await;
    assert!(
        matches!(result, Ok(Err(MatrixError::Sdk(_)))),
        "{result:?}, {} rooms",
        server.created.load(Ordering::SeqCst)
    );
    assert_eq!(server.created.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn repeated_notice_keeps_its_transaction_id() {
    let sync = direct_chat("join", "!old:example.org", false);
    let (client, server) = log_in(Homeserver::new("join", sync)).await;
    client.sync_once(SyncSettings::new()).await.unwrap();
    let outbox = Outbox::new(client);
    let room = RoomKey::parse("!old:example.org").unwrap();
    let notice = Rendered {
        plain: Some("hi".to_owned()),
        ..Rendered::default()
    };
    for id in ["first", "first", "second"] {
        outbox.notice_once(&room, &notice, id).await.unwrap();
    }
    assert_eq!(
        *server.transactions.lock().unwrap(),
        ["first", "first", "second"]
    );
}
