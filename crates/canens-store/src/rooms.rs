// SPDX-License-Identifier: AGPL-3.0-or-later

use std::time::Duration;

use canens_core::{Queue, RoomKey, RoomSettings};
use sqlx::Row as _;

use crate::{Store, StoreError, now_rfc3339};

const MAX_VOLUME: u8 = 150;

/// Persisted state of one room.
#[derive(Debug, Clone, PartialEq)]
pub struct RoomState {
    pub queue: Queue,
    pub position: Duration,
    pub volume: u8,
    pub settings: RoomSettings,
    pub was_playing: bool,
}

impl Store {
    /// Loads the saved state of a room, if any.
    pub async fn load_room(&self, room: &RoomKey) -> Result<Option<RoomState>, StoreError> {
        let row = sqlx::query(
            "SELECT queue_json, position_ms, volume, settings_json, was_playing \
             FROM rooms WHERE room_id = ?",
        )
        .bind(room.as_str())
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let queue_json: String = row.try_get("queue_json")?;
        let settings_json: String = row.try_get("settings_json")?;
        let position_ms: i64 = row.try_get("position_ms")?;
        let volume: i64 = row.try_get("volume")?;
        let was_playing: i64 = row.try_get("was_playing")?;
        Ok(Some(RoomState {
            queue: serde_json::from_str(&queue_json)?,
            position: Duration::from_millis(
                u64::try_from(position_ms).map_err(|_| StoreError::Corrupt("position_ms"))?,
            ),
            volume: u8::try_from(volume)
                .ok()
                .filter(|v| *v <= MAX_VOLUME)
                .ok_or(StoreError::Corrupt("volume"))?,
            settings: serde_json::from_str(&settings_json)?,
            was_playing: was_playing != 0,
        }))
    }

    /// Saves (inserts or replaces) the state of a room in one transaction.
    pub async fn save_room(&self, room: &RoomKey, state: &RoomState) -> Result<(), StoreError> {
        let queue_json = serde_json::to_string(&state.queue)?;
        let settings_json = serde_json::to_string(&state.settings)?;
        let position_ms = i64::try_from(state.position.as_millis())
            .map_err(|_| StoreError::Corrupt("position_ms"))?;
        let updated_at = now_rfc3339()?;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::query(
            "INSERT INTO rooms \
             (room_id, queue_json, position_ms, volume, settings_json, was_playing, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?) \
             ON CONFLICT(room_id) DO UPDATE SET \
             queue_json = excluded.queue_json, position_ms = excluded.position_ms, \
             volume = excluded.volume, settings_json = excluded.settings_json, \
             was_playing = excluded.was_playing, updated_at = excluded.updated_at",
        )
        .bind(room.as_str())
        .bind(queue_json)
        .bind(position_ms)
        .bind(i64::from(state.volume))
        .bind(settings_json)
        .bind(i64::from(state.was_playing))
        .bind(updated_at)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Rooms that were playing when last saved.
    pub async fn rooms_to_resume(&self) -> Result<Vec<RoomKey>, StoreError> {
        let rows = sqlx::query("SELECT room_id FROM rooms WHERE was_playing = 1 ORDER BY room_id")
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                let id: String = row.try_get("room_id")?;
                RoomKey::parse(&id).map_err(|_| StoreError::Corrupt("room_id"))
            })
            .collect()
    }

    /// The settings of every saved room, for the command prefixes that must
    /// be known before the rooms' actors exist.
    pub async fn room_settings(&self) -> Result<Vec<(RoomKey, RoomSettings)>, StoreError> {
        let rows = sqlx::query("SELECT room_id, settings_json FROM rooms ORDER BY room_id")
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                let id: String = row.try_get("room_id")?;
                let json: String = row.try_get("settings_json")?;
                Ok((
                    RoomKey::parse(&id).map_err(|_| StoreError::Corrupt("room_id"))?,
                    serde_json::from_str(&json)?,
                ))
            })
            .collect()
    }
}
