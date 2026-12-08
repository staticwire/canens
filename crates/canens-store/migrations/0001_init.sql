-- SPDX-License-Identifier: AGPL-3.0-or-later

CREATE TABLE rooms (
    room_id       TEXT PRIMARY KEY NOT NULL,
    queue_json    TEXT NOT NULL,
    position_ms   INTEGER NOT NULL,
    volume        INTEGER NOT NULL CHECK (volume BETWEEN 0 AND 150),
    settings_json TEXT NOT NULL,
    was_playing   INTEGER NOT NULL CHECK (was_playing IN (0, 1)),
    updated_at    TEXT NOT NULL
);

CREATE TABLE playlists (
    id         INTEGER PRIMARY KEY,
    owner      TEXT NOT NULL,
    name       TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE (owner, name)
);

CREATE TABLE playlist_tracks (
    playlist_id INTEGER NOT NULL REFERENCES playlists (id) ON DELETE CASCADE,
    pos         INTEGER NOT NULL,
    track_json  TEXT NOT NULL,
    PRIMARY KEY (playlist_id, pos)
);
