// SPDX-License-Identifier: AGPL-3.0-or-later

//! Track and queue entry types.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::ids::UserId;

/// Where a track comes from.
///
/// Persisted as an internally tagged object, for example `{"kind":"youtube"}`
/// or `{"kind":"open_subsonic","server":"music"}`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Source {
    /// A `YouTube` video.
    Youtube,
    /// Track on a Bandcamp page.
    Bandcamp,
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
            Self::Bandcamp => "bandcamp",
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

/// Characters kept of a title or an artist.
const MAX_TEXT_CHARS: usize = 500;

/// Longest link kept and shown, in bytes. Lists of tracks have to fit into one
/// Matrix event, and a link counts twice there.
pub(crate) const MAX_LINK_BYTES: usize = 500;

/// Cuts a title or an artist from outside to a length that is safe to store.
#[must_use]
pub fn bounded_text(mut text: String) -> String {
    if let Some((end, _)) = text.char_indices().nth(MAX_TEXT_CHARS) {
        text.truncate(end);
    }
    text
}

impl TrackRef {
    /// The track with its texts cut and without a link that is too long to show.
    #[must_use]
    pub fn bounded(self) -> Self {
        Self {
            title: self.title.map(bounded_text),
            artist: self.artist.map(bounded_text),
            original_url: self.original_url.filter(|u| u.len() <= MAX_LINK_BYTES),
            ..self
        }
    }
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
        // Lengths come from other sites. An error here would keep the whole
        // room from being saved.
        let millis = value.map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        millis.serialize(ser)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(de: D) -> Result<Option<Duration>, D::Error> {
        Ok(Option::<u64>::deserialize(de)?.map(Duration::from_millis))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn link_is_kept_up_to_its_limit() {
        for bytes in [500, 501] {
            let link = "a".repeat(bytes);
            let track = TrackRef {
                source: Source::Http,
                locator: link.clone(),
                title: Some("Title".to_owned()),
                artist: None,
                duration: None,
                is_live: false,
                original_url: Some(link.clone()),
            };
            let kept = track.clone().bounded();
            assert_eq!(kept.original_url, (bytes == 500).then_some(link));
            assert_eq!((kept.locator, kept.title), (track.locator, track.title));
        }
    }
    use crate::UserId;
    use std::time::Duration;
    use time::OffsetDateTime;

    #[test]
    fn source_as_str() {
        assert_eq!(Source::Youtube.as_str(), "youtube");
        assert_eq!(Source::Bandcamp.as_str(), "bandcamp");
        assert_eq!(Source::Http.as_str(), "http");
        let s = Source::OpenSubsonic {
            server: "music".into(),
        };
        assert_eq!(s.as_str(), "opensubsonic");
    }

    #[test]
    fn source_json_is_internally_tagged_snake_case() {
        let cases = [
            (Source::Youtube, r#"{"kind":"youtube"}"#),
            (Source::Bandcamp, r#"{"kind":"bandcamp"}"#),
            (Source::Http, r#"{"kind":"http"}"#),
            (
                Source::OpenSubsonic {
                    server: "music".into(),
                },
                r#"{"kind":"open_subsonic","server":"music"}"#,
            ),
        ];
        for (source, json) in cases {
            assert_eq!(serde_json::to_string(&source).unwrap(), json);
            assert_eq!(serde_json::from_str::<Source>(json).unwrap(), source);
        }
    }

    /// Pins the persisted format of a queue entry; changing it breaks
    /// existing databases.
    #[test]
    fn queue_entry_golden_json() {
        let entry = QueueEntry {
            id: EntryId(3),
            track: TrackRef {
                source: Source::OpenSubsonic {
                    server: "music".into(),
                },
                locator: "song-1".into(),
                title: Some("Title".into()),
                artist: Some("Artist".into()),
                duration: Some(Duration::from_millis(201_500)),
                is_live: false,
                original_url: None,
            },
            requested_by: UserId::parse("@a:example.org").unwrap(),
            requested_at: OffsetDateTime::UNIX_EPOCH,
        };
        let golden = concat!(
            r#"{"id":3,"track":{"source":{"kind":"open_subsonic","server":"music"},"#,
            r#""locator":"song-1","title":"Title","artist":"Artist","duration":201500,"#,
            r#""is_live":false,"original_url":null},"requested_by":"@a:example.org","#,
            r#""requested_at":"1970-01-01T00:00:00Z"}"#,
        );
        assert_eq!(serde_json::to_string(&entry).unwrap(), golden);
        assert_eq!(serde_json::from_str::<QueueEntry>(golden).unwrap(), entry);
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

    #[test]
    fn length_past_the_stored_range_is_cut() {
        let track = TrackRef {
            source: Source::Bandcamp,
            locator: "abc".into(),
            title: None,
            artist: None,
            duration: Some(Duration::MAX),
            is_live: false,
            original_url: None,
        };
        let json = serde_json::to_string(&track).unwrap();
        let back: TrackRef = serde_json::from_str(&json).unwrap();
        assert_eq!(back.duration, Some(Duration::from_millis(u64::MAX)));
    }
}
