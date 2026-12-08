// SPDX-License-Identifier: AGPL-3.0-or-later

//! Integration tests for the SQLite store.

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use canens_core::queue::Queue;
use canens_core::{Limits, Repeat, RoomKey, RoomSettings, Source, TrackRef, UserId};
use canens_store::{RoomState, Store, StoreError};
use time::OffsetDateTime;

fn track(n: usize) -> TrackRef {
    TrackRef {
        source: Source::Youtube,
        locator: format!("id{n}"),
        title: Some(format!("Title {n}")),
        artist: Some("Artist".into()),
        duration: Some(Duration::from_millis(1000 + n as u64)),
        is_live: false,
        original_url: None,
    }
}

fn tracks(n: usize) -> Vec<TrackRef> {
    (0..n).map(track).collect()
}

fn user(name: &str) -> UserId {
    UserId::parse(&format!("@{name}:example.org")).unwrap()
}

fn room(name: &str) -> RoomKey {
    RoomKey::parse(&format!("!{name}:example.org")).unwrap()
}

fn state(queue: Queue, playing: bool) -> RoomState {
    RoomState {
        queue,
        position: Duration::ZERO,
        volume: 100,
        settings: RoomSettings::default(),
        was_playing: playing,
    }
}

#[tokio::test]
async fn room_roundtrip_empty() {
    let store = Store::open_in_memory().await.unwrap();
    let key = room("a");
    assert!(store.load_room(&key).await.unwrap().is_none());
    let st = state(Queue::new(), false);
    store.save_room(&key, &st).await.unwrap();
    assert_eq!(store.load_room(&key).await.unwrap(), Some(st));
}

#[tokio::test]
async fn room_roundtrip_1000_entries_with_history_repeat_and_position() {
    let store = Store::open_in_memory().await.unwrap();
    let key = room("a");
    let mut queue = Queue::new();
    let limits = Limits::default();
    let now = OffsetDateTime::UNIX_EPOCH;
    for half in [tracks(500), tracks(500)] {
        let out = queue.push_back(half, &user("a"), now, &limits);
        assert_eq!(out.added.len(), 500);
    }
    for _ in 0..5 {
        queue.advance();
    }
    queue.set_repeat(Repeat::Queue);
    assert!(queue.history().count() > 0);
    let st = RoomState {
        queue,
        position: Duration::from_millis(123_456),
        volume: 150,
        settings: RoomSettings {
            prefix: Some("!m".into()),
            default_volume: Some(80),
            max_queue: Some(500),
            max_per_user: Some(10),
            max_track_duration: Some(Duration::from_secs(600)),
        },
        was_playing: true,
    };
    store.save_room(&key, &st).await.unwrap();
    store.save_room(&key, &st).await.unwrap(); // upsert
    assert_eq!(store.load_room(&key).await.unwrap(), Some(st));
}

#[tokio::test]
async fn resume_list_only_playing() {
    let store = Store::open_in_memory().await.unwrap();
    store
        .save_room(&room("a"), &state(Queue::new(), true))
        .await
        .unwrap();
    store
        .save_room(&room("b"), &state(Queue::new(), false))
        .await
        .unwrap();
    assert_eq!(store.rooms_to_resume().await.unwrap(), vec![room("a")]);
}

#[tokio::test]
async fn room_settings_lists_every_room() {
    let store = Store::open_in_memory().await.unwrap();
    let mut custom = state(Queue::new(), false);
    custom.settings.prefix = Some("?".into());
    store.save_room(&room("a"), &custom).await.unwrap();
    store
        .save_room(&room("b"), &state(Queue::new(), true))
        .await
        .unwrap();
    assert_eq!(
        store.room_settings().await.unwrap(),
        vec![
            (room("a"), custom.settings),
            (room("b"), RoomSettings::default())
        ]
    );
}

#[tokio::test]
async fn reopen_file_keeps_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("canens.db");
    let key = room("a");
    let mut st = state(Queue::new(), true);
    st.position = Duration::from_secs(42);
    st.volume = 35;
    {
        let store = Store::open(&path).await.unwrap();
        store.save_room(&key, &st).await.unwrap();
        store
            .save_playlist(&user("a"), "mix", &tracks(3))
            .await
            .unwrap();
    }
    let store = Store::open(&path).await.unwrap();
    assert_eq!(store.load_room(&key).await.unwrap(), Some(st));
    assert_eq!(
        store.load_playlist(&user("a"), "mix").await.unwrap(),
        Some(tracks(3))
    );
}

#[tokio::test]
async fn playlist_overwrite_by_name() {
    let store = Store::open_in_memory().await.unwrap();
    let owner = user("a");
    store
        .save_playlist(&owner, "mix", &tracks(5))
        .await
        .unwrap();
    store
        .save_playlist(&owner, " mix ", &tracks(2))
        .await
        .unwrap();
    assert_eq!(
        store.load_playlist(&owner, "mix").await.unwrap(),
        Some(tracks(2))
    );
    assert_eq!(
        store.list_playlists(&owner).await.unwrap(),
        vec![("mix".to_owned(), 2)]
    );
    assert!(store.delete_playlist(&owner, "mix").await.unwrap());
    assert!(!store.delete_playlist(&owner, "mix").await.unwrap());
    assert_eq!(store.load_playlist(&owner, "mix").await.unwrap(), None);
}

#[tokio::test]
async fn playlist_limit_501_tracks_rejected() {
    let store = Store::open_in_memory().await.unwrap();
    let owner = user("a");
    store
        .save_playlist(&owner, "ok", &tracks(500))
        .await
        .unwrap();
    let err = store
        .save_playlist(&owner, "big", &tracks(501))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::Limit { max: 500, .. }));
    assert_eq!(store.load_playlist(&owner, "big").await.unwrap(), None);
}

#[tokio::test]
async fn playlist_51st_rejected() {
    let store = Store::open_in_memory().await.unwrap();
    let owner = user("a");
    for i in 0..50 {
        store
            .save_playlist(&owner, &format!("p{i}"), &tracks(1))
            .await
            .unwrap();
    }
    let err = store
        .save_playlist(&owner, "p50", &tracks(1))
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::Limit { max: 50, .. }));
    // Overwriting an existing one is still fine.
    store.save_playlist(&owner, "p0", &tracks(2)).await.unwrap();
    assert_eq!(store.list_playlists(&owner).await.unwrap().len(), 50);
}

#[tokio::test]
async fn playlists_are_per_owner() {
    let store = Store::open_in_memory().await.unwrap();
    store
        .save_playlist(&user("a"), "mix", &tracks(1))
        .await
        .unwrap();
    store
        .save_playlist(&user("b"), "mix", &tracks(2))
        .await
        .unwrap();
    assert_eq!(
        store.load_playlist(&user("a"), "mix").await.unwrap(),
        Some(tracks(1))
    );
    assert_eq!(
        store.load_playlist(&user("b"), "mix").await.unwrap(),
        Some(tracks(2))
    );
    assert_eq!(store.list_playlists(&user("c")).await.unwrap().len(), 0);
}

#[tokio::test]
async fn playlist_name_validated() {
    let store = Store::open_in_memory().await.unwrap();
    let owner = user("a");
    for bad in ["", "   ", &"x".repeat(65)] {
        let err = store
            .save_playlist(&owner, bad, &tracks(1))
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::InvalidName), "{bad:?}");
    }
}

async fn file_store() -> (tempfile::TempDir, std::path::PathBuf, Store) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("canens.db");
    let store = Store::open(&path).await.unwrap();
    (dir, path, store)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_saves_same_owner_all_succeed() {
    let (_dir, _path, store) = file_store().await;
    let owner = user("a");
    let handles: Vec<_> = (0..20)
        .map(|i| {
            let (store, owner) = (store.clone(), owner.clone());
            tokio::spawn(async move {
                store
                    .save_playlist(&owner, &format!("list{i}"), &tracks(3))
                    .await
            })
        })
        .collect();
    for h in handles {
        h.await.unwrap().unwrap();
    }
    assert_eq!(store.list_playlists(&owner).await.unwrap().len(), 20);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_saves_respect_playlist_cap() {
    let (_dir, _path, store) = file_store().await;
    let owner = user("a");
    let handles: Vec<_> = (0..60)
        .map(|i| {
            let (store, owner) = (store.clone(), owner.clone());
            tokio::spawn(async move {
                store
                    .save_playlist(&owner, &format!("list{i}"), &tracks(1))
                    .await
            })
        })
        .collect();
    let (mut ok, mut limit) = (0, 0);
    for h in handles {
        match h.await.unwrap() {
            Ok(()) => ok += 1,
            Err(StoreError::Limit { .. }) => limit += 1,
            Err(e) => panic!("unexpected error: {e:?}"),
        }
    }
    assert_eq!((ok, limit), (50, 10));
    assert_eq!(store.list_playlists(&owner).await.unwrap().len(), 50);
}

#[tokio::test]
async fn corrupt_queue_json_is_a_json_error() {
    let (_dir, path, store) = file_store().await;
    let key = room("a");
    store
        .save_room(&key, &state(Queue::new(), false))
        .await
        .unwrap();
    let raw =
        sqlx::SqlitePool::connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&path))
            .await
            .unwrap();
    sqlx::query("UPDATE rooms SET queue_json = 'not json' WHERE room_id = ?")
        .bind(key.as_str())
        .execute(&raw)
        .await
        .unwrap();
    let err = store.load_room(&key).await.unwrap_err();
    assert!(matches!(err, StoreError::Json(_)), "{err:?}");
}
