// SPDX-License-Identifier: AGPL-3.0-or-later

//! Track and queue entry types.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::ids::UserId;

/// Where a track comes from.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Source {
    /// A `YouTube` video.
    Youtube,
    /// A direct HTTP(S) stream.
    Http,
    /// A track on a configured `OpenSubsonic` server.
    OpenSubsonic {
        /// Name of the configured server.
        server: String,
    },
}

impl Source {
    /// Stable lowercase name of the source kind.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Youtube => "youtube",
            Self::Http => "http",
            Self::OpenSubsonic { .. } => "opensubsonic",
        }
    }
}

/// A reference to a playable track.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackRef {
    /// Provider the track belongs to.
    pub source: Source,
    /// Provider-specific locator (video ID, stream URL, song ID).
    pub locator: String,
    /// Track title, if known.
    pub title: Option<String>,
    /// Track artist, if known.
    pub artist: Option<String>,
    /// Track length, if known; serialized as whole milliseconds.
    #[serde(default, with = "duration_millis")]
    pub duration: Option<Duration>,
    /// Whether the stream is live (no fixed duration).
    pub is_live: bool,
    /// The URL the user originally supplied, if any.
    pub original_url: Option<String>,
}

/// Queue entry identifier, monotonic within a room.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EntryId(pub u64);

/// A track waiting in (or taken from) a room queue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueEntry {
    /// Identifier of this entry.
    pub id: EntryId,
    /// The track itself.
    pub track: TrackRef,
    /// Who requested the track.
    pub requested_by: UserId,
    /// When it was requested.
    #[serde(with = "time::serde::rfc3339")]
    pub requested_at: OffsetDateTime,
}

/// Serde helper: `Option<Duration>` as optional whole milliseconds.
mod duration_millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[allow(clippy::ref_option)] // signature is dictated by `#[serde(with)]`
    pub fn serialize<S: Serializer>(value: &Option<Duration>, ser: S) -> Result<S::Ok, S::Error> {
        let millis = value
            .map(|d| u64::try_from(d.as_millis()).map_err(serde::ser::Error::custom))
            .transpose()?;
        millis.serialize(ser)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(de: D) -> Result<Option<Duration>, D::Error> {
        Ok(Option::<u64>::deserialize(de)?.map(Duration::from_millis))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UserId;
    use std::time::Duration;
    use time::OffsetDateTime;

    #[test]
    fn source_as_str() {
        assert_eq!(Source::Youtube.as_str(), "youtube");
        assert_eq!(Source::Http.as_str(), "http");
        let s = Source::OpenSubsonic {
            server: "music".into(),
        };
        assert_eq!(s.as_str(), "opensubsonic");
    }

    #[test]
    fn queue_entry_json_roundtrip_with_millis_duration() {
        let entry = QueueEntry {
            id: EntryId(7),
            track: TrackRef {
                source: Source::Youtube,
                locator: "abc".into(),
                title: Some("T".into()),
                artist: None,
                duration: Some(Duration::from_millis(1500)),
                is_live: false,
                original_url: None,
            },
            requested_by: UserId::parse("@a:example.org").unwrap(),
            requested_at: OffsetDateTime::UNIX_EPOCH,
        };
        let json = serde_json::to_value(&entry).unwrap();
        assert_eq!(json["track"]["duration"], 1500);
        assert_eq!(json["id"], 7);
        let back: QueueEntry = serde_json::from_value(json).unwrap();
        assert_eq!(back, entry);
    }
}
