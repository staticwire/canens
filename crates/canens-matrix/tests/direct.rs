// SPDX-License-Identifier: AGPL-3.0-or-later

//! Direct chats against canned HTTP answers on loopback.

#![allow(clippy::unwrap_used)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use canens_core::{Command, Reply, RoomKey, TrackView, UserId};
use canens_matrix::{
    Client, InboundFilter, Incoming, InvitePolicy, MatrixError, Outbox, Rendered, render,
};
use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::ruma::RoomId;
use matrix_sdk::ruma::events::StateEventType;
use matrix_sdk::sliding_sync::Version;
use matrix_sdk::{EncryptionState, SessionMeta, SessionTokens, SlidingSyncList};
use serde_json::{Value, json};
use tokio::sync::mpsc;

struct Homeserver {
    /// Number of rooms created so far; each new room gets the next number.
    created: AtomicUsize,
    /// Membership of Alice in the member list of every room.
    alice: &'static str,
    /// Another member of every room and their membership.
    third: Option<(&'static str, &'static str)>,
    /// Answer to `/sync`.
    sync: Mutex<Value>,
    /// Endpoint that answers `M_FORBIDDEN`.
    forbidden: Option<&'static str>,
    /// Endpoint that answers `M_NOT_FOUND`.
    missing: Option<&'static str>,
    /// Endpoint that answers `M_UNKNOWN`, which the client does not repeat.
    failing: Option<&'static str>,
    /// Endpoint that answers `502 Bad Gateway`.
    unavailable: Option<&'static str>,
    /// Endpoint that takes requests and never answers.
    silent: Option<&'static str>,
    /// Whether created rooms are encrypted as requested.
    encrypts: bool,
    /// Time between the creation of a room and the answer.
    answer_after: Duration,
    /// Time before the answer with the encryption event of a room.
    state_after: Duration,
    /// Whether a proxy loses the answer to a created room.
    lost_answer: bool,
    /// Content of `m.direct` that the client uploaded last.
    marked: Mutex<Value>,
    /// Transaction IDs of the messages, one per request.
    transactions: Mutex<Vec<String>>,
    /// Contents of the plain messages.
    messages: Mutex<Vec<Value>>,
    /// Number of encrypted messages; `transactions` holds only the plain ones.
    encrypted: AtomicUsize,
    /// Contents of the reactions.
    reactions: Mutex<Vec<Value>>,
    /// IDs of the redacted events.
    redacted: Mutex<Vec<String>>,
}

impl Homeserver {
    fn new(alice: &'static str, sync: Value) -> Self {
        Self {
            created: AtomicUsize::new(0),
            alice,
            third: None,
            sync: Mutex::new(sync),
            forbidden: None,
            missing: None,
            failing: None,
            unavailable: None,
            silent: None,
            encrypts: true,
            answer_after: Duration::ZERO,
            state_after: Duration::ZERO,
            lost_answer: false,
            marked: Mutex::default(),
            transactions: Mutex::default(),
            messages: Mutex::default(),
            encrypted: AtomicUsize::new(0),
            reactions: Mutex::default(),
            redacted: Mutex::default(),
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
        if self.silent.is_some_and(|path| request.contains(path)) {
            loop {
                std::thread::park();
            }
        }
        for (endpoint, status, errcode) in [
            (self.forbidden, "403 Forbidden", "M_FORBIDDEN"),
            (self.missing, "404 Not Found", "M_NOT_FOUND"),
            (self.failing, "400 Bad Request", "M_UNKNOWN"),
        ] {
            if endpoint.is_some_and(|path| request.contains(path)) {
                return (status, json!({"errcode": errcode, "error": "canned"}));
            }
        }
        if self.unavailable.is_some_and(|path| request.contains(path)) {
            ("502 Bad Gateway", json!({}))
        } else if request.contains("/versions") {
            ("200 OK", json!({"versions": ["v1.11"]}))
        } else if request.contains("/sync") {
            ("200 OK", self.sync.lock().unwrap().clone())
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
            let room = request.split('/').find(|part| part.starts_with('!'));
            ("200 OK", json!({"room_id": room}))
        } else if request.contains("/rooms/!direct")
            && request.contains("/state/m.room.encryption")
            && self.encrypts
        {
            std::thread::sleep(self.state_after);
            ("200 OK", json!({"algorithm": "m.megolm.v1.aes-sha2"}))
        } else if request.contains("/members") {
            let mut chunk = vec![
                member("@canens:example.org", "join"),
                member("@alice:example.org", self.alice),
            ];
            chunk.extend(
                self.third
                    .map(|(user, membership)| member(user, membership)),
            );
            ("200 OK", json!({"chunk": chunk}))
        } else if request.starts_with("PUT") && request.contains("/account_data/m.direct") {
            *self.marked.lock().unwrap() = serde_json::from_slice(body).unwrap();
            ("200 OK", json!({}))
        } else if let Some((_, sent)) = request.split_once("/send/m.room.message/") {
            let id = sent.split(' ').next().unwrap().to_owned();
            self.transactions.lock().unwrap().push(id);
            let mut messages = self.messages.lock().unwrap();
            messages.push(serde_json::from_slice(body).unwrap());
            let id = format!("$message{}", messages.len());
            ("200 OK", json!({"event_id": id}))
        } else if request.contains("/send/m.reaction/") {
            let content = serde_json::from_slice(body).unwrap();
            self.reactions.lock().unwrap().push(content);
            ("200 OK", json!({"event_id": "$reaction"}))
        } else if let Some((_, redaction)) = request.split_once("/redact/") {
            let id = redaction.split('/').next().unwrap();
            let id = id.replace("%24", "$");
            self.redacted.lock().unwrap().push(id);
            ("200 OK", json!({"event_id": "$redaction"}))
        } else if request.contains("/send/m.room.encrypted/") {
            self.encrypted.fetch_add(1, Ordering::SeqCst);
            ("200 OK", json!({"event_id": "$encrypted"}))
        } else if request.contains("/keys/upload") {
            ("200 OK", json!({"one_time_key_counts": {}}))
        } else if request.contains("/keys/query") {
            let devices = json!({"@canens:example.org": {}, "@alice:example.org": {}});
            ("200 OK", json!({"device_keys": devices}))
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
        event("m.room.create", json!({"room_version": "11"})),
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

/// Sync answer with `first` and `second` as encrypted direct chats with Alice.
fn two_direct_chats(first: &str, second: &str) -> Value {
    let mut sync = direct_chat("join", first, true);
    let mut other = direct_chat("join", second, true);
    sync["rooms"]["join"][second] = other["rooms"]["join"][second].take();
    sync["account_data"]["events"][0]["content"] = json!({"@alice:example.org": [first, second]});
    sync
}

/// Adds a state event to `room` of a sync answer; a later event replaces an earlier one.
fn add_state(sync: &mut Value, room: &str, kind: &str, content: &Value) {
    let events = &mut sync["rooms"]["join"][room]["state"]["events"];
    events.as_array_mut().unwrap().push(json!({
        "type": kind,
        "event_id": format!("$later-{kind}"),
        "sender": "@alice:example.org",
        "state_key": "",
        "origin_server_ts": 2,
        "content": content,
    }));
}

/// Makes the sync answer count two members in `room`.
fn count_two_members(sync: &mut Value, room: &str) {
    sync["rooms"]["join"][room]["summary"] =
        json!({"m.joined_member_count": 2, "m.invited_member_count": 0});
}

/// Room of the chat with Alice that a new outbox chooses after one sync, and the homeserver.
async fn chosen(server: Homeserver) -> (Result<RoomKey, MatrixError>, Arc<Homeserver>) {
    let (client, server) = log_in(server).await;
    client.sync_once(SyncSettings::new()).await.unwrap();
    (Outbox::new(client).direct_room(&alice()).await, server)
}

/// Whether `room` is private after one sync.
async fn is_private(server: Homeserver, room: &str) -> Result<bool, MatrixError> {
    let (client, _) = log_in(server).await;
    client.sync_once(SyncSettings::new()).await.unwrap();
    let room = RoomKey::parse(room).unwrap();
    Outbox::new(client).is_private(&room).await
}

/// Whether the command that Alice sends in `!old:example.org` arrives as private.
async fn command_is_private(server: Homeserver) -> bool {
    received(server, "!login youtube").await.private
}

/// What arrives when Alice sends `body` in `!old:example.org`.
async fn received(server: Homeserver, body: &str) -> Incoming {
    let message = json!({
        "type": "m.room.message",
        "event_id": "$login",
        "sender": "@alice:example.org",
        "origin_server_ts": 4,
        "content": {"msgtype": "m.text", "body": body},
    });
    synced(server, &[message]).await.recv().await.unwrap()
}

/// What arrives from a sync with `events` in `!old:example.org` after Alice joined
/// it. The bot started at the time 2.
async fn synced(mut server: Homeserver, events: &[Value]) -> mpsc::Receiver<Incoming> {
    let mut timeline = vec![json!({
        "type": "m.room.member",
        "event_id": "$alice",
        "sender": "@alice:example.org",
        "state_key": "@alice:example.org",
        "origin_server_ts": 3,
        "content": {"membership": "join"},
    })];
    timeline.extend_from_slice(events);
    let sync = server.sync.get_mut().unwrap();
    sync["rooms"]["join"]["!old:example.org"]["timeline"]["events"] = json!(timeline);
    let (client, _) = log_in(server).await;
    let (tx, rx) = mpsc::channel(events.len());
    let filter = InboundFilter {
        bot: UserId::parse("@canens:example.org").unwrap(),
        started_at_ms: 2,
        admins: vec![alice()],
    };
    canens_matrix::spawn_inbound(&client, filter, Arc::new(|_| "!".to_owned()), tx);
    client.sync_once(SyncSettings::new()).await.unwrap();
    rx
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
        unavailable: Some("/members"),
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

fn view() -> TrackView {
    TrackView {
        title: "Example Song".to_owned(),
        artist: None,
        link: Some("https://example.org/v".to_owned()),
        source: "youtube",
        duration: None,
        is_live: false,
        requested_by: alice(),
    }
}

fn added() -> Rendered {
    render(&Reply::Added {
        playlist: None,
        first: Some(view()),
        count: 1,
        dropped: 0,
        reason: None,
        position: None,
    })
}

/// Outbox of a client that has synced the chat `!old:example.org`, and the homeserver.
async fn synced_chat(encrypted: bool) -> (Outbox, RoomKey, Arc<Homeserver>) {
    let sync = direct_chat("join", "!old:example.org", encrypted);
    let (client, server) = log_in(Homeserver::new("join", sync)).await;
    client.sync_once(SyncSettings::new()).await.unwrap();
    let id = RoomId::parse("!old:example.org").unwrap();
    client.get_room(&id).unwrap().sync_members().await.unwrap();
    // Without a sync that asks for the devices of the members the SDK waits 5 s for them.
    client.sync_once(SyncSettings::new()).await.unwrap();
    let room = RoomKey::parse("!old:example.org").unwrap();
    (Outbox::new(client), room, server)
}

#[tokio::test]
async fn reply_returns_the_id_of_its_text() {
    let (outbox, room, server) = synced_chat(false).await;
    let results = render(&Reply::Results(vec![view()]));
    for (reply, id) in [(&results, "$message1"), (&added(), "$message2")] {
        let sent = outbox.reply(&room, "$command", reply).await.unwrap();
        assert_eq!(sent.as_deref(), Some(id));
    }
    let messages = server.messages.lock().unwrap();
    for message in &*messages {
        assert_eq!(message["msgtype"], "m.notice");
        assert_eq!(message["m.mentions"], json!({}));
        assert_eq!(
            message["m.relates_to"]["m.in_reply_to"]["event_id"],
            "$command"
        );
    }
    assert_eq!(messages[0]["m.url_previews"], json!([]));
    assert_eq!(messages[1].get("m.url_previews"), None);
}

#[tokio::test]
async fn reply_without_text_has_no_id() {
    let (outbox, room, server) = synced_chat(false).await;
    let sent = outbox.reply(&room, "$command", &Rendered::default()).await;
    assert_eq!(sent.unwrap(), None);
    outbox
        .edit(&room, "$message1", &Rendered::default())
        .await
        .unwrap();
    assert_eq!(*server.messages.lock().unwrap(), Vec::<Value>::new());
}

#[tokio::test]
async fn refused_reply_and_edit_are_errors() {
    let (client, _server) = log_in(Homeserver {
        forbidden: Some("/send/"),
        ..Homeserver::new("join", direct_chat("join", "!old:example.org", false))
    })
    .await;
    client.sync_once(SyncSettings::new()).await.unwrap();
    let outbox = Outbox::new(client);
    let room = RoomKey::parse("!old:example.org").unwrap();
    let results = render(&Reply::Results(vec![view()]));
    for r in [&results, &added()] {
        let sent = outbox.reply(&room, "$command", r).await;
        assert!(sent.is_err(), "{sent:?}");
        let edited = outbox.edit(&room, "$message1", r).await;
        assert!(edited.is_err(), "{edited:?}");
    }
}

#[tokio::test]
async fn refused_reaction_is_an_error_after_the_text_is_sent() {
    let (client, server) = log_in(Homeserver {
        forbidden: Some("/send/m.reaction/"),
        ..Homeserver::new("join", direct_chat("join", "!old:example.org", false))
    })
    .await;
    client.sync_once(SyncSettings::new()).await.unwrap();
    let room = RoomKey::parse("!old:example.org").unwrap();
    let failed = render(&Reply::Failed("no".to_owned()));
    assert!(failed.reaction.is_some());
    let sent = Outbox::new(client).reply(&room, "$command", &failed).await;
    assert!(sent.is_err(), "{sent:?}");
    let messages = server.messages.lock().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["body"], failed.plain.unwrap());
}

#[tokio::test]
async fn notice_with_results_shows_no_previews() {
    let (outbox, room, server) = synced_chat(false).await;
    let results = render(&Reply::Results(vec![view()]));
    outbox.notice(&room, &results).await.unwrap();
    outbox.notice_once(&room, &results, "once").await.unwrap();
    let messages = server.messages.lock().unwrap();
    assert_eq!(messages.len(), 2);
    for message in &*messages {
        assert_eq!(message["m.url_previews"], json!([]));
    }
    assert_eq!(server.transactions.lock().unwrap()[1], "once");
}

#[tokio::test]
async fn edit_replaces_the_text_and_pings_nobody() {
    let (outbox, room, server) = synced_chat(false).await;
    outbox.edit(&room, "$message1", &added()).await.unwrap();
    assert_eq!(
        *server.messages.lock().unwrap(),
        [json!({
            "msgtype": "m.notice",
            "body": "* Added: Example Song <https://example.org/v>.",
            "format": "org.matrix.custom.html",
            "formatted_body": "* Added: <a href=\"https://example.org/v\">Example Song</a>.",
            "m.mentions": {},
            "m.relates_to": {"rel_type": "m.replace", "event_id": "$message1"},
            "m.new_content": {
                "msgtype": "m.notice",
                "body": "Added: Example Song <https://example.org/v>.",
                "format": "org.matrix.custom.html",
                "formatted_body": "Added: <a href=\"https://example.org/v\">Example Song</a>.",
                "m.mentions": {},
            },
        })]
    );
}

#[tokio::test]
async fn edit_into_results_shows_no_previews() {
    let (outbox, room, server) = synced_chat(false).await;
    let results = render(&Reply::Results(vec![view()]));
    outbox.edit(&room, "$message1", &results).await.unwrap();
    let messages = server.messages.lock().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["m.url_previews"], json!([]));
    assert_eq!(messages[0]["m.new_content"]["m.url_previews"], json!([]));
}

#[tokio::test]
async fn results_in_an_encrypted_chat_are_encrypted() {
    let (outbox, room, server) = synced_chat(true).await;
    let results = render(&Reply::Results(vec![view()]));
    let sent = outbox.reply(&room, "$command", &results).await.unwrap();
    assert_eq!(sent.as_deref(), Some("$encrypted"));
    assert_eq!(server.encrypted.load(Ordering::SeqCst), 1);
    assert_eq!(*server.messages.lock().unwrap(), Vec::<Value>::new());
}

#[tokio::test]
async fn chat_with_refused_members_is_replaced() {
    for (forbidden, missing) in [(Some("/members"), None), (None, Some("/members"))] {
        let (room, _) = chosen(Homeserver {
            forbidden,
            missing,
            ..Homeserver::new("join", direct_chat("join", "!old:example.org", true))
        })
        .await;
        assert_eq!(
            room.unwrap().as_str(),
            "!direct1:example.org",
            "missing: {missing:?}"
        );
    }
}

#[tokio::test]
async fn failing_members_of_one_chat_do_not_hide_another_chat() {
    // Both orders, since the SDK lists the rooms by its own order.
    for (bad, path, good) in [
        (
            "!a:example.org",
            "/rooms/!a:example.org/members",
            "!b:example.org",
        ),
        (
            "!b:example.org",
            "/rooms/!b:example.org/members",
            "!a:example.org",
        ),
    ] {
        for (forbidden, unavailable) in [(Some(path), None), (None, Some(path))] {
            let (room, server) = chosen(Homeserver {
                forbidden,
                unavailable,
                ..Homeserver::new("join", two_direct_chats(bad, good))
            })
            .await;
            assert_eq!(room.unwrap().as_str(), good, "refused: {forbidden:?}");
            assert_eq!(server.created.load(Ordering::SeqCst), 0);
        }
    }
}

/// Waits for the limit of 10 s in real time, once for all cases.
#[tokio::test]
async fn request_without_an_answer_ends_after_its_limit() {
    let old = "!old:example.org";
    let another_chat = |bad: &'static str, path: &'static str, good: &'static str| async move {
        let (room, server) = chosen(Homeserver {
            silent: Some(path),
            ..Homeserver::new("join", two_direct_chats(bad, good))
        })
        .await;
        assert_eq!(room.unwrap().as_str(), good);
        assert_eq!(server.created.load(Ordering::SeqCst), 0);
    };
    let no_other_chat = async {
        let (room, server) = chosen(Homeserver {
            silent: Some("/members"),
            ..Homeserver::new("join", direct_chat("join", old, true))
        })
        .await;
        assert!(matches!(room, Err(MatrixError::Sdk(_))), "{room:?}");
        assert_eq!(server.created.load(Ordering::SeqCst), 0);
    };
    let unknown_encryption = async {
        let (room, server) = chosen(Homeserver {
            silent: Some("/state/m.room.encryption"),
            ..Homeserver::new("invite", json!({"next_batch": "s1"}))
        })
        .await;
        assert!(matches!(room, Err(MatrixError::Sdk(_))), "{room:?}");
        assert_eq!(server.created.load(Ordering::SeqCst), 1);
    };
    let command = async {
        let private = command_is_private(Homeserver {
            silent: Some("/members"),
            ..Homeserver::new("join", direct_chat("join", old, true))
        })
        .await;
        assert!(!private);
    };
    let private_chat = async {
        let server = Homeserver {
            silent: Some("/members"),
            ..Homeserver::new("join", direct_chat("join", old, true))
        };
        let private = is_private(server, old).await;
        assert!(matches!(private, Err(MatrixError::Sdk(_))), "{private:?}");
    };
    let cases = async {
        tokio::join!(
            another_chat(
                "!a:example.org",
                "/rooms/!a:example.org/members",
                "!b:example.org"
            ),
            another_chat(
                "!b:example.org",
                "/rooms/!b:example.org/members",
                "!a:example.org"
            ),
            no_other_chat,
            unknown_encryption,
            command,
            private_chat,
        )
    };
    // Less than two limits: each room is looked at once.
    tokio::time::timeout(Duration::from_secs(18), Box::pin(cases))
        .await
        .unwrap();
}

/// Waits for the limit of 10 s in real time.
#[tokio::test]
async fn unavailable_mark_does_not_hold_back_the_chat() {
    let (client, _) = log_in(Homeserver {
        unavailable: Some("/account_data/m.direct"),
        ..Homeserver::new("invite", json!({}))
    })
    .await;
    let outbox = Outbox::new(client);
    // The watcher gives up on an admin after 60 s, and the message has to go out as well.
    let room = tokio::time::timeout(Duration::from_secs(30), outbox.direct_room(&alice())).await;
    assert_eq!(room.unwrap().unwrap().as_str(), "!direct1:example.org");
}

#[tokio::test]
async fn refused_join_of_a_created_chat_does_not_hide_another_chat() {
    let (client, server) = log_in(Homeserver {
        forbidden: Some("/rooms/!direct1:example.org/join"),
        ..Homeserver::new("invite", direct_chat("join", "!old:example.org", true))
    })
    .await;
    let outbox = Outbox::new(client.clone());
    outbox.direct_room(&alice()).await.unwrap_err();
    client.sync_once(SyncSettings::new()).await.unwrap();
    let room = outbox.direct_room(&alice()).await.unwrap();
    assert_eq!(room.as_str(), "!old:example.org");
    assert_eq!(server.created.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn created_chat_that_refuses_the_join_is_replaced() {
    let join = Some("/rooms/!direct1:example.org/join");
    for (forbidden, missing) in [(join, None), (None, join)] {
        let (client, server) = log_in(Homeserver {
            forbidden,
            missing,
            ..Homeserver::new("invite", json!({}))
        })
        .await;
        let outbox = Outbox::new(client);
        outbox.direct_room(&alice()).await.unwrap_err();
        let room = outbox.direct_room(&alice()).await.unwrap();
        assert_eq!(
            room.as_str(),
            "!direct2:example.org",
            "missing: {missing:?}"
        );
        assert_eq!(server.created.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn created_chat_whose_join_fails_is_not_replaced() {
    let (client, server) = log_in(Homeserver {
        failing: Some("/rooms/!direct1:example.org/join"),
        ..Homeserver::new("invite", json!({}))
    })
    .await;
    let outbox = Outbox::new(client);
    for _ in 0..2 {
        let room = outbox.direct_room(&alice()).await;
        assert!(matches!(room, Err(MatrixError::Sdk(_))), "{room:?}");
        assert_eq!(server.created.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn created_chat_without_its_mark_is_found_by_the_next_run() {
    let mut sync = direct_chat("join", "!direct1:example.org", true);
    sync["account_data"]["events"] = json!([]);
    let (client, server) = log_in(Homeserver {
        forbidden: Some("/account_data/m.direct"),
        ..Homeserver::new("invite", sync)
    })
    .await;
    let first = Outbox::new(client.clone())
        .direct_room(&alice())
        .await
        .unwrap();
    client.sync_once(SyncSettings::new()).await.unwrap();
    // Like the next run of the program, this outbox knows nothing of the created room.
    let next = Outbox::new(client).direct_room(&alice()).await.unwrap();
    assert_eq!(next, first);
    assert_eq!(server.created.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn created_chat_without_encryption_gets_no_message() {
    let sync = direct_chat("join", "!direct1:example.org", false);
    let (client, server) = log_in(Homeserver {
        encrypts: false,
        ..Homeserver::new("invite", sync)
    })
    .await;
    let outbox = Outbox::new(client.clone());
    let alert = Rendered {
        plain: Some("sign in again".to_owned()),
        ..Rendered::default()
    };
    for synced in [false, false, true] {
        if synced {
            client.sync_once(SyncSettings::new()).await.unwrap();
        }
        let room = outbox.direct_room(&alice()).await;
        if let Ok(room) = &room {
            outbox.notice(room, &alert).await.unwrap();
        }
        assert_eq!(*server.transactions.lock().unwrap(), Vec::<String>::new());
        let error = room.unwrap_err().to_string();
        assert!(error.contains("without encryption"), "{error}");
        assert_eq!(server.created.load(Ordering::SeqCst), 1);
    }
}

/// Logs in to `server`, whose sliding sync returns the next created room before its encryption
/// event. The next `sync_once` of the client brings the event.
async fn synced_too_early(server: Homeserver) -> (Client, Arc<Homeserver>) {
    let (client, server) = log_in(server).await;
    let room = direct(1);
    *server.sync.lock().unwrap() = json!({"pos": "1", "rooms": {&room: {"initial": true}}});
    let rooms = SlidingSyncList::builder("rooms")
        .required_state(vec![(StateEventType::RoomEncryption, String::new())]);
    let sync = client
        .sliding_sync("test")
        .unwrap()
        .version(Version::Native)
        .add_list(rooms)
        .build()
        .await
        .unwrap();
    sync.sync_once().await.unwrap();
    *server.sync.lock().unwrap() = direct_chat("join", &room, true);
    let id = RoomId::parse(room).unwrap();
    let state = client.get_room(&id).unwrap().encryption_state();
    assert!(matches!(state, EncryptionState::NotEncrypted), "{state:?}");
    (client, server)
}

#[tokio::test]
async fn created_chat_that_was_synced_too_early_gets_an_encrypted_message() {
    let (client, server) = synced_too_early(Homeserver::new("invite", json!({}))).await;
    let outbox = Outbox::new(client.clone());
    let alice = alice();
    let mut call = Box::pin(outbox.direct_room(&alice));
    let early = tokio::time::timeout(Duration::from_millis(300), &mut call).await;
    assert!(early.is_err(), "{early:?}");

    let (room, synced) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(5), call),
        client.sync_once(SyncSettings::new()),
    );
    synced.unwrap();
    let room = room.unwrap().unwrap();
    assert_eq!(room.as_str(), "!direct1:example.org");
    // Without a sync that asks for the devices of the members the SDK waits 5 s for them.
    let id = RoomId::parse(room.as_str()).unwrap();
    client.get_room(&id).unwrap().sync_members().await.unwrap();
    client.sync_once(SyncSettings::new()).await.unwrap();
    let alert = Rendered {
        plain: Some("sign in again".to_owned()),
        ..Rendered::default()
    };
    outbox.notice(&room, &alert).await.unwrap();
    assert_eq!(server.encrypted.load(Ordering::SeqCst), 1);
    assert_eq!(*server.transactions.lock().unwrap(), Vec::<String>::new());
    assert_eq!(server.created.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn created_chat_is_not_returned_after_a_sync_without_its_encryption() {
    let (client, server) = synced_too_early(Homeserver::new("invite", json!({}))).await;
    let outbox = Outbox::new(client.clone());
    let alice = alice();
    let mut call = Box::pin(outbox.direct_room(&alice));
    let early = tokio::time::timeout(Duration::from_millis(300), &mut call).await;
    assert!(early.is_err(), "{early:?}");

    let room = direct(1);
    *server.sync.lock().unwrap() = direct_chat("join", &room, false);
    client.sync_once(SyncSettings::new()).await.unwrap();
    let id = RoomId::parse(&room).unwrap();
    let state = client.get_room(&id).unwrap().encryption_state();
    assert!(!state.is_encrypted(), "{state:?}");
    let unencrypted = tokio::time::timeout(Duration::from_millis(300), &mut call).await;
    assert!(unencrypted.is_err(), "{unencrypted:?}");

    let mut sync = direct_chat("join", &room, true);
    // The SDK skips an answer whose token it already has.
    sync["next_batch"] = json!("s2");
    *server.sync.lock().unwrap() = sync;
    client.sync_once(SyncSettings::new()).await.unwrap();
    let found = tokio::time::timeout(Duration::from_secs(5), call).await;
    assert_eq!(found.unwrap().unwrap().as_str(), room);
    assert_eq!(server.created.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn encryption_synced_while_the_homeserver_is_asked_is_not_missed() {
    let (client, server) = synced_too_early(Homeserver {
        state_after: Duration::from_secs(1),
        ..Homeserver::new("invite", json!({}))
    })
    .await;
    let outbox = Outbox::new(client.clone());
    let alice = alice();
    let mut call = Box::pin(outbox.direct_room(&alice));
    let early = tokio::time::timeout(Duration::from_millis(300), &mut call).await;
    assert!(early.is_err(), "{early:?}");

    client.sync_once(SyncSettings::new()).await.unwrap();
    let room = tokio::time::timeout(Duration::from_secs(5), call).await;
    let room = room.expect("the update was missed").unwrap();
    assert_eq!(room.as_str(), "!direct1:example.org");
    assert_eq!(server.created.load(Ordering::SeqCst), 1);
}

/// Waits for the limit of 10 s in real time.
#[tokio::test]
async fn created_chat_whose_encryption_is_not_synced_is_tried_again() {
    let (client, server) = synced_too_early(Homeserver {
        state_after: Duration::from_secs(9),
        ..Homeserver::new("invite", json!({}))
    })
    .await;
    let outbox = Outbox::new(client.clone());
    // The request takes 9 s of the limit, so a second limit for the wait would end after 19 s.
    let first = tokio::time::timeout(Duration::from_secs(18), outbox.direct_room(&alice())).await;
    let error = first.unwrap().unwrap_err().to_string();
    assert!(error.contains("in time"), "{error}");
    assert_eq!(server.created.load(Ordering::SeqCst), 1);

    client.sync_once(SyncSettings::new()).await.unwrap();
    let second = outbox.direct_room(&alice()).await.unwrap();
    assert_eq!(second.as_str(), "!direct1:example.org");
    assert_eq!(server.created.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn synced_chat_without_encryption_on_the_homeserver_is_refused_at_once() {
    let (client, _) = synced_too_early(Homeserver {
        encrypts: false,
        ..Homeserver::new("invite", json!({}))
    })
    .await;
    let outbox = Outbox::new(client);
    let room = tokio::time::timeout(Duration::from_secs(5), outbox.direct_room(&alice())).await;
    let error = room.unwrap().unwrap_err().to_string();
    assert!(error.contains("without encryption"), "{error}");
}

#[tokio::test]
async fn failed_check_of_the_encryption_is_an_error() {
    let state = Some("/state/m.room.encryption");
    for (forbidden, failing) in [(state, None), (None, state)] {
        let (client, server) = synced_too_early(Homeserver {
            forbidden,
            failing,
            ..Homeserver::new("invite", json!({}))
        })
        .await;
        let outbox = Outbox::new(client);
        for _ in 0..2 {
            let alice = alice();
            let room = tokio::time::timeout(Duration::from_secs(5), outbox.direct_room(&alice));
            let error = room.await.unwrap().unwrap_err().to_string();
            assert!(error.contains("canned"), "{error}");
            assert_eq!(server.created.load(Ordering::SeqCst), 1);
        }
    }
}

#[tokio::test]
async fn created_chat_without_encryption_does_not_hide_another_chat() {
    let (client, server) = log_in(Homeserver {
        encrypts: false,
        ..Homeserver::new("invite", direct_chat("join", "!old:example.org", true))
    })
    .await;
    let outbox = Outbox::new(client.clone());
    outbox.direct_room(&alice()).await.unwrap_err();
    client.sync_once(SyncSettings::new()).await.unwrap();
    let room = outbox.direct_room(&alice()).await.unwrap();
    assert_eq!(room.as_str(), "!old:example.org");
    assert_eq!(server.created.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn missing_encryption_is_the_error_when_another_chat_fails_too() {
    let (client, server) = log_in(Homeserver {
        encrypts: false,
        failing: Some("/members"),
        ..Homeserver::new("invite", direct_chat("join", "!old:example.org", true))
    })
    .await;
    let outbox = Outbox::new(client.clone());
    outbox.direct_room(&alice()).await.unwrap_err();
    client.sync_once(SyncSettings::new()).await.unwrap();
    let error = outbox.direct_room(&alice()).await.unwrap_err().to_string();
    assert!(error.contains("without encryption"), "{error}");
    assert_eq!(server.created.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn chat_with_a_third_person_in_the_member_list_is_replaced() {
    for counted in [true, false] {
        let old = "!old:example.org";
        let mut sync = direct_chat("join", old, true);
        if counted {
            count_two_members(&mut sync, old);
        }
        let (room, _) = chosen(Homeserver {
            third: Some(("@mallory:example.net", "invite")),
            ..Homeserver::new("join", sync)
        })
        .await;
        assert_eq!(room.unwrap().as_str(), "!direct1:example.org", "{counted}");
    }
}

#[tokio::test]
async fn command_in_a_chat_with_a_third_person_is_not_private() {
    for (third, private) in [
        (None, true),
        (Some(("@mallory:example.net", "leave")), true),
        (Some(("@mallory:example.net", "join")), false),
    ] {
        for counted in [true, false] {
            let old = "!old:example.org";
            let mut sync = direct_chat("join", old, true);
            if counted {
                count_two_members(&mut sync, old);
            }
            let server = Homeserver {
                third,
                ..Homeserver::new("join", sync)
            };
            let command = command_is_private(server);
            let found = tokio::time::timeout(Duration::from_secs(10), command).await;
            assert_eq!(found.unwrap(), private, "{third:?}, counted: {counted}");
        }
    }
}

#[tokio::test]
async fn chat_with_a_third_person_is_not_private() {
    let old = "!old:example.org";
    for (third, private) in [
        (None, true),
        (Some(("@mallory:example.net", "invite")), false),
    ] {
        let server = Homeserver {
            third,
            ..Homeserver::new("join", direct_chat("join", old, true))
        };
        assert_eq!(is_private(server, old).await.unwrap(), private, "{third:?}");
    }
    let server = Homeserver::new("join", direct_chat("join", old, true));
    assert!(is_private(server, "!unknown:example.org").await.is_err());
}

#[tokio::test]
async fn command_in_an_ordinary_room_does_not_ask_for_the_members() {
    let command = command_is_private(Homeserver {
        silent: Some("/members"),
        ..Homeserver::new("join", direct_chat("join", "!old:example.org", false))
    });
    let private = tokio::time::timeout(Duration::from_secs(5), command).await;
    assert!(!private.unwrap());
}

#[tokio::test]
async fn number_is_not_checked_for_a_private_chat() {
    let chat = || Homeserver::new("join", direct_chat("join", "!old:example.org", true));
    assert!(command_is_private(chat()).await);
    let number = received(chat(), "2").await;
    assert_eq!(
        number.command,
        Ok(Command::Pick {
            number: 2,
            list: None
        })
    );
    assert!(!number.private);
}

/// Reaction with `key` to the message `$list`.
fn reaction(sender: &str, sent_at: u64, key: &str) -> Value {
    json!({
        "type": "m.reaction",
        "event_id": format!("$reaction{sent_at}"),
        "sender": sender,
        "origin_server_ts": sent_at,
        "content": {"m.relates_to": {
            "rel_type": "m.annotation",
            "event_id": "$list",
            "key": key,
        }},
    })
}

#[tokio::test]
async fn keycap_reaction_picks_from_the_message_it_is_on() {
    for (key, number) in [
        ("2\u{fe0f}\u{20e3}", 2),
        ("2\u{20e3}", 2),
        ("9\u{fe0f}\u{20e3}", 9),
    ] {
        // The members are not asked for: a pick needs no private room.
        let server = Homeserver {
            silent: Some("/members"),
            ..Homeserver::new("join", direct_chat("join", "!old:example.org", true))
        };
        let events = [reaction("@alice:example.org", 4, key)];
        let mut arrived = synced(server, &events).await;
        let pick = arrived.try_recv().unwrap();
        let command = Command::Pick {
            number,
            list: Some("$list".to_owned()),
        };
        assert_eq!(pick.command, Ok(command), "{key:?}");
        assert_eq!(pick.event_id, "$reaction4");
        assert_eq!(pick.room.as_str(), "!old:example.org");
        assert_eq!(pick.actor.user, alice());
        assert!(pick.actor.is_bot_admin);
        assert!(!pick.private);
    }
}

#[tokio::test]
async fn reaction_that_is_no_pick_does_not_arrive() {
    let alice = "@alice:example.org";
    let one = "1\u{fe0f}\u{20e3}";
    let bot = "@canens:example.org";
    let events = [
        json!({
            "type": "m.room.member",
            "event_id": "$canens",
            "sender": bot,
            "state_key": bot,
            "origin_server_ts": 3,
            "content": {"membership": "join"},
        }),
        reaction(bot, 4, one),
        reaction(alice, 1, one),
        reaction("@mallory:example.net", 5, one),
        reaction(alice, 6, "\u{1f44d}"),
        reaction(alice, 7, "0\u{fe0f}\u{20e3}"),
        reaction(alice, 8, "#\u{fe0f}\u{20e3}"),
        reaction(alice, 9, "10\u{fe0f}\u{20e3}"),
        reaction(alice, 10, "1"),
        reaction(alice, 11, "1\u{fe0f}"),
        reaction(alice, 12, "1\u{20e3}\u{fe0f}"),
        reaction(alice, 13, ""),
        reaction(alice, 14, one),
    ];
    let server = Homeserver::new("join", direct_chat("join", "!old:example.org", false));
    let mut arrived = synced(server, &events).await;
    assert_eq!(arrived.try_recv().unwrap().event_id, "$reaction14");
    assert!(arrived.try_recv().is_err());
}

#[tokio::test]
async fn reaction_goes_out_with_its_key_and_is_redacted_by_its_id() {
    let (outbox, room, server) = synced_chat(true).await;
    let key = "1\u{fe0f}\u{20e3}";
    let id = outbox.react(&room, "$list", key).await.unwrap();
    assert_eq!(id, "$reaction");
    let content = json!({"m.relates_to": {
        "rel_type": "m.annotation",
        "event_id": "$list",
        "key": key,
    }});
    assert_eq!(*server.reactions.lock().unwrap(), [content]);

    outbox.redact(&room, &id).await.unwrap();
    assert_eq!(*server.redacted.lock().unwrap(), ["$reaction"]);
}

#[tokio::test]
async fn refused_reaction_and_redaction_are_errors() {
    for endpoint in ["/send/m.reaction/", "/redact/"] {
        let (client, _server) = log_in(Homeserver {
            forbidden: Some(endpoint),
            ..Homeserver::new("join", direct_chat("join", "!old:example.org", false))
        })
        .await;
        client.sync_once(SyncSettings::new()).await.unwrap();
        let outbox = Outbox::new(client);
        let room = RoomKey::parse("!old:example.org").unwrap();
        let sent = outbox.react(&room, "$list", "1").await;
        assert_eq!(sent.is_err(), endpoint.contains("reaction"));
        let redacted = outbox.redact(&room, "$reaction").await;
        assert_eq!(redacted.is_err(), endpoint.contains("redact"));
    }
}

#[tokio::test]
async fn synced_chat_that_is_unfit_is_replaced() {
    let old = "!old:example.org";
    let cases = [
        ("m.room.join_rules", json!({"join_rule": "public"})),
        (
            "m.room.history_visibility",
            json!({"history_visibility": "shared"}),
        ),
        (
            "m.room.power_levels",
            json!({"users": {"@alice:example.org": 100}, "events_default": 50}),
        ),
        (
            "m.room.tombstone",
            json!({"body": "upgraded", "replacement_room": "!new:example.org"}),
        ),
    ];
    for (kind, content) in cases {
        let mut sync = direct_chat("join", old, true);
        add_state(&mut sync, old, kind, &content);
        let (room, _) = chosen(Homeserver::new("join", sync)).await;
        assert_eq!(room.unwrap().as_str(), "!direct1:example.org", "{kind}");
    }
}

#[tokio::test]
async fn synced_chat_that_counts_a_third_member_is_replaced() {
    let old = "!old:example.org";
    let mut sync = direct_chat("join", old, true);
    sync["rooms"]["join"][old]["summary"] =
        json!({"m.joined_member_count": 2, "m.invited_member_count": 1});
    let (room, _) = chosen(Homeserver::new("join", sync)).await;
    assert_eq!(room.unwrap().as_str(), "!direct1:example.org");
}

#[tokio::test]
async fn chat_that_the_user_created_serves_only_with_its_mark() {
    let old = "!old:example.org";
    for (marked, expected) in [(true, old), (false, "!direct1:example.org")] {
        let mut sync = direct_chat("join", old, true);
        sync["rooms"]["join"][old]["state"]["events"][0]["sender"] = json!("@alice:example.org");
        let levels = json!({"users": {"@alice:example.org": 100}});
        add_state(&mut sync, old, "m.room.power_levels", &levels);
        if !marked {
            sync["account_data"]["events"] = json!([]);
        }
        let (room, _) = chosen(Homeserver::new("join", sync)).await;
        assert_eq!(room.unwrap().as_str(), expected);
    }
}

#[tokio::test]
async fn unsynced_chat_of_another_run_is_replaced() {
    let old = "!old:example.org";
    let mut sync = direct_chat("join", old, true);
    sync["rooms"] = json!({});
    let (client, _) = log_in(Homeserver::new("join", sync)).await;
    let joined = client
        .join_room_by_id(&RoomId::parse(old).unwrap())
        .await
        .unwrap();
    client.sync_once(SyncSettings::new()).await.unwrap();
    assert!(!joined.is_state_partially_or_fully_synced());
    let room = Outbox::new(client).direct_room(&alice()).await.unwrap();
    assert_eq!(room.as_str(), "!direct1:example.org");
}

#[tokio::test]
async fn chat_with_a_second_creator_is_replaced() {
    let old = "!old:example.org";
    let mut sync = direct_chat("join", old, true);
    sync["rooms"]["join"][old]["state"]["events"][0]["content"] =
        json!({"room_version": "12", "additional_creators": ["@mallory:example.net"]});
    let (room, _) = chosen(Homeserver::new("join", sync)).await;
    assert_eq!(room.unwrap().as_str(), "!direct1:example.org");
}

#[tokio::test]
async fn chat_that_somebody_else_created_is_replaced() {
    let trap = "!trap:example.net";
    let invite = json!({
        "type": "m.room.member",
        "sender": "@mallory:example.net",
        "state_key": "@canens:example.org",
        "content": {"membership": "invite", "is_direct": true},
    });
    let sync = json!({
        "next_batch": "s0",
        "rooms": {"invite": {trap: {"invite_state": {"events": [invite]}}}},
    });
    let (client, server) = log_in(Homeserver {
        // Mallory invited Alice and the bot and left before the bot joined.
        third: Some(("@mallory:example.net", "leave")),
        ..Homeserver::new("invite", sync)
    })
    .await;
    let policy = InvitePolicy {
        admins: vec![alice()],
        allow_users: Vec::new(),
        allow_servers: vec!["example.net".to_owned()],
    };
    canens_matrix::spawn_invite_handler(&client, policy);
    client.sync_once(SyncSettings::new()).await.unwrap();
    let marked = async {
        while server.marked.lock().unwrap().is_null() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), marked)
        .await
        .unwrap();

    let mut joined = direct_chat("join", trap, true);
    joined["account_data"]["events"][0]["content"] = server.marked.lock().unwrap().clone();
    joined["rooms"]["join"][trap]["state"]["events"][0]["sender"] = json!("@mallory:example.net");
    *server.sync.lock().unwrap() = joined;
    client.sync_once(SyncSettings::new()).await.unwrap();
    let room = Outbox::new(client).direct_room(&alice()).await.unwrap();
    assert_eq!(room.as_str(), "!direct1:example.org");
}

#[tokio::test]
async fn partially_synced_chat_without_encryption_is_replaced() {
    let old = "!old:example.org";
    let mut sync = direct_chat("join", old, false);
    let mut state = sync["rooms"]["join"][old]["state"]["events"].take();
    state.as_array_mut().unwrap().push(json!({
        "type": "m.room.member",
        "sender": "@alice:example.org",
        "state_key": "@canens:example.org",
        "content": {"membership": "invite"},
    }));
    sync["rooms"] = json!({"invite": {old: {"invite_state": {"events": state}}}});
    let (client, _) = log_in(Homeserver::new("join", sync)).await;
    client.sync_once(SyncSettings::new()).await.unwrap();
    // Joining a known room leaves it partially synced, as the sliding sync of the bot does.
    let id = RoomId::parse(old).unwrap();
    let joined = client.join_room_by_id(&id).await.unwrap();
    assert!(joined.is_state_partially_or_fully_synced() && !joined.is_state_fully_synced());
    let room = Outbox::new(client).direct_room(&alice()).await.unwrap();
    assert_eq!(room.as_str(), "!direct1:example.org");
}

#[tokio::test]
async fn bot_opens_no_chat_with_itself() {
    let (client, server) = log_in(Homeserver::new("invite", json!({}))).await;
    let bot = UserId::parse("@canens:example.org").unwrap();
    let result = Outbox::new(client).direct_room(&bot).await;
    assert!(matches!(result, Err(MatrixError::Sdk(_))), "{result:?}");
    assert_eq!(server.created.load(Ordering::SeqCst), 0);
}
