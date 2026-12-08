// SPDX-License-Identifier: AGPL-3.0-or-later

use canens_core::{TrackRef, UserId};
use sqlx::Row as _;

use crate::{
    MAX_PLAYLIST_NAME_CHARS, MAX_PLAYLISTS_PER_OWNER, MAX_TRACKS_PER_PLAYLIST, Store, StoreError,
    now_rfc3339,
};

fn valid_name(name: &str) -> Result<&str, StoreError> {
    let name = name.trim();
    let len = name.chars().count();
    if (1..=MAX_PLAYLIST_NAME_CHARS).contains(&len) {
        Ok(name)
    } else {
        Err(StoreError::InvalidName)
    }
}

impl Store {
    /// Saves a playlist, replacing the tracks of an existing one with the same name.
    pub async fn save_playlist(
        &self,
        owner: &UserId,
        name: &str,
        tracks: &[TrackRef],
    ) -> Result<(), StoreError> {
        let name = valid_name(name)?;
        if tracks.len() > MAX_TRACKS_PER_PLAYLIST {
            return Err(StoreError::Limit {
                what: "tracks per playlist",
                max: MAX_TRACKS_PER_PLAYLIST,
            });
        }
        let json = tracks
            .iter()
            .map(serde_json::to_string)
            .collect::<Result<Vec<_>, _>>()?;
        let created_at = now_rfc3339()?;

        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let existing: Option<i64> =
            sqlx::query_scalar("SELECT id FROM playlists WHERE owner = ? AND name = ?")
                .bind(owner.as_str())
                .bind(name)
                .fetch_optional(&mut *tx)
                .await?;
        let id = if let Some(id) = existing {
            sqlx::query("DELETE FROM playlist_tracks WHERE playlist_id = ?")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            id
        } else {
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM playlists WHERE owner = ?")
                .bind(owner.as_str())
                .fetch_one(&mut *tx)
                .await?;
            if usize::try_from(count).unwrap_or(usize::MAX) >= MAX_PLAYLISTS_PER_OWNER {
                return Err(StoreError::Limit {
                    what: "playlists per user",
                    max: MAX_PLAYLISTS_PER_OWNER,
                });
            }
            sqlx::query_scalar(
                "INSERT INTO playlists (owner, name, created_at) VALUES (?, ?, ?) RETURNING id",
            )
            .bind(owner.as_str())
            .bind(name)
            .bind(created_at)
            .fetch_one(&mut *tx)
            .await?
        };
        for (pos, track_json) in (0_i64..).zip(json) {
            sqlx::query(
                "INSERT INTO playlist_tracks (playlist_id, pos, track_json) VALUES (?, ?, ?)",
            )
            .bind(id)
            .bind(pos)
            .bind(track_json)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Loads the tracks of a playlist, if it exists.
    pub async fn load_playlist(
        &self,
        owner: &UserId,
        name: &str,
    ) -> Result<Option<Vec<TrackRef>>, StoreError> {
        let name = name.trim();
        let id: Option<i64> =
            sqlx::query_scalar("SELECT id FROM playlists WHERE owner = ? AND name = ?")
                .bind(owner.as_str())
                .bind(name)
                .fetch_optional(&self.pool)
                .await?;
        let Some(id) = id else {
            return Ok(None);
        };
        let rows = sqlx::query(
            "SELECT track_json FROM playlist_tracks WHERE playlist_id = ? ORDER BY pos",
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await?;
        let tracks = rows
            .iter()
            .map(|row| {
                let json: String = row.try_get("track_json")?;
                Ok(serde_json::from_str(&json)?)
            })
            .collect::<Result<Vec<TrackRef>, StoreError>>()?;
        Ok(Some(tracks))
    }

    /// Lists the owner's playlists with their track counts, sorted by name.
    pub async fn list_playlists(&self, owner: &UserId) -> Result<Vec<(String, usize)>, StoreError> {
        let rows = sqlx::query(
            "SELECT p.name AS name, COUNT(t.pos) AS n FROM playlists p \
             LEFT JOIN playlist_tracks t ON t.playlist_id = p.id \
             WHERE p.owner = ? GROUP BY p.id ORDER BY p.name",
        )
        .bind(owner.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                let name: String = row.try_get("name")?;
                let n: i64 = row.try_get("n")?;
                Ok((
                    name,
                    usize::try_from(n).map_err(|_| StoreError::Corrupt("count"))?,
                ))
            })
            .collect()
    }

    /// Deletes a playlist; returns whether it existed.
    pub async fn delete_playlist(&self, owner: &UserId, name: &str) -> Result<bool, StoreError> {
        let result = sqlx::query("DELETE FROM playlists WHERE owner = ? AND name = ?")
            .bind(owner.as_str())
            .bind(name.trim())
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }
}
