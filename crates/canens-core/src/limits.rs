// SPDX-License-Identifier: AGPL-3.0-or-later

//! Global limits, per-room settings and validation of room setting changes.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Maximum volume percentage.
const MAX_VOLUME: u8 = 150;
/// Maximum prefix length in characters.
const MAX_PREFIX_CHARS: usize = 3;

/// Global (operator-configured) limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    /// Maximum number of entries in a room queue.
    pub max_queue: usize,
    /// Maximum number of tracks taken from one playlist.
    pub max_from_playlist: usize,
    /// Maximum number of queued entries per user; `None` means unlimited.
    pub max_per_user: Option<usize>,
    /// Maximum track duration; `None` means unlimited.
    #[serde(with = "humantime_serde")]
    pub max_track_duration: Option<Duration>,
    /// Number of history entries kept per room.
    pub history: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_queue: 1000,
            max_from_playlist: 500,
            max_per_user: None,
            max_track_duration: None,
            history: 100,
        }
    }
}

/// Per-room overrides; `None` means "use the global value".
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RoomSettings {
    pub prefix: Option<String>,
    pub default_volume: Option<u8>,
    pub max_queue: Option<usize>,
    pub max_per_user: Option<usize>,
    #[serde(with = "humantime_serde")]
    pub max_track_duration: Option<Duration>,
}

/// Combines a global optional limit (`None` = unlimited) with a room value:
/// the room may only tighten the limit.
fn tighten<T: Ord + Copy>(global: Option<T>, room: Option<T>) -> Option<T> {
    match (global, room) {
        (Some(g), Some(r)) => Some(g.min(r)),
        (g, r) => g.or(r),
    }
}

impl Limits {
    /// Limits in force for a room: a room value applies only if it is not
    /// above the global one.
    #[must_use]
    pub fn effective(&self, room: &RoomSettings) -> Limits {
        Limits {
            max_queue: room
                .max_queue
                .map_or(self.max_queue, |r| r.min(self.max_queue)),
            max_per_user: tighten(self.max_per_user, room.max_per_user),
            max_track_duration: tighten(self.max_track_duration, room.max_track_duration),
            ..self.clone()
        }
    }
}

/// A validated change to one room setting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoomSettingChange {
    Prefix(String),
    Volume(u8),
    MaxQueue(usize),
    MaxPerUser(usize),
    MaxTrackDuration(Duration),
}

impl RoomSettingChange {
    /// Writes this change into `settings`.
    pub fn apply(self, settings: &mut RoomSettings) {
        match self {
            Self::Prefix(v) => settings.prefix = Some(v),
            Self::Volume(v) => settings.default_volume = Some(v),
            Self::MaxQueue(v) => settings.max_queue = Some(v),
            Self::MaxPerUser(v) => settings.max_per_user = Some(v),
            Self::MaxTrackDuration(v) => settings.max_track_duration = Some(v),
        }
    }
}

/// Why a room setting change was rejected.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SettingError {
    #[error("unknown setting `{0}`")]
    UnknownKey(String),
    #[error("prefix must be 1 to {MAX_PREFIX_CHARS} non-whitespace characters")]
    InvalidPrefix,
    #[error("volume must be a number from 0 to {MAX_VOLUME}")]
    InvalidVolume,
    #[error("`{0}` must be a positive whole number")]
    InvalidNumber(&'static str),
    #[error("duration must be `m:ss` or a number of seconds, and greater than zero")]
    InvalidDuration,
    #[error("`{key}` cannot exceed the global maximum of {max}")]
    AboveGlobal { key: &'static str, max: String },
}

fn parse_positive(key: &'static str, value: &str) -> Result<usize, SettingError> {
    match value.trim().parse::<usize>() {
        Ok(n) if n > 0 => Ok(n),
        _ => Err(SettingError::InvalidNumber(key)),
    }
}

fn parse_duration(value: &str) -> Result<Duration, SettingError> {
    let value = value.trim();
    let secs = if let Some((m, s)) = value.split_once(':') {
        let m: u64 = m.parse().map_err(|_| SettingError::InvalidDuration)?;
        let s: u64 = s.parse().map_err(|_| SettingError::InvalidDuration)?;
        if s >= 60 {
            return Err(SettingError::InvalidDuration);
        }
        m.checked_mul(60)
            .and_then(|m| m.checked_add(s))
            .ok_or(SettingError::InvalidDuration)?
    } else {
        value.parse().map_err(|_| SettingError::InvalidDuration)?
    };
    if secs == 0 {
        return Err(SettingError::InvalidDuration);
    }
    Ok(Duration::from_secs(secs))
}

fn format_duration(d: Duration) -> String {
    let s = d.as_secs();
    format!("{}:{:02}", s / 60, s % 60)
}

/// Parses and validates a room setting `key = value` against the global limits.
pub fn validate_setting(
    key: &str,
    value: &str,
    global: &Limits,
) -> Result<RoomSettingChange, SettingError> {
    match key {
        "prefix" => {
            let n = value.chars().count();
            if (1..=MAX_PREFIX_CHARS).contains(&n) && !value.chars().any(char::is_whitespace) {
                Ok(RoomSettingChange::Prefix(value.to_owned()))
            } else {
                Err(SettingError::InvalidPrefix)
            }
        }
        "volume" => match value.trim().parse::<u8>() {
            Ok(v) if v <= MAX_VOLUME => Ok(RoomSettingChange::Volume(v)),
            _ => Err(SettingError::InvalidVolume),
        },
        "max_queue" => {
            let n = parse_positive("max_queue", value)?;
            if n > global.max_queue {
                return Err(SettingError::AboveGlobal {
                    key: "max_queue",
                    max: global.max_queue.to_string(),
                });
            }
            Ok(RoomSettingChange::MaxQueue(n))
        }
        "max_per_user" => {
            let n = parse_positive("max_per_user", value)?;
            match global.max_per_user {
                Some(max) if n > max => Err(SettingError::AboveGlobal {
                    key: "max_per_user",
                    max: max.to_string(),
                }),
                _ => Ok(RoomSettingChange::MaxPerUser(n)),
            }
        }
        "max_track_duration" => {
            let d = parse_duration(value)?;
            match global.max_track_duration {
                Some(max) if d > max => Err(SettingError::AboveGlobal {
                    key: "max_track_duration",
                    max: format_duration(max),
                }),
                _ => Ok(RoomSettingChange::MaxTrackDuration(d)),
            }
        }
        other => Err(SettingError::UnknownKey(other.to_owned())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(s: u64) -> Duration {
        Duration::from_secs(s)
    }

    #[test]
    fn room_cannot_raise_global_queue_limit() {
        let room = RoomSettings {
            max_queue: Some(5000),
            ..RoomSettings::default()
        };
        assert_eq!(Limits::default().effective(&room).max_queue, 1000);
    }

    #[test]
    fn room_can_lower() {
        let room = RoomSettings {
            max_queue: Some(50),
            ..RoomSettings::default()
        };
        assert_eq!(Limits::default().effective(&room).max_queue, 50);
    }

    #[test]
    fn unset_global_per_user_allows_room_value() {
        let room = RoomSettings {
            max_per_user: Some(7),
            ..RoomSettings::default()
        };
        assert_eq!(Limits::default().effective(&room).max_per_user, Some(7));
    }

    #[test]
    fn set_global_per_user_caps_room_value() {
        let global = Limits {
            max_per_user: Some(10),
            ..Limits::default()
        };
        let room = RoomSettings {
            max_per_user: Some(20),
            ..RoomSettings::default()
        };
        assert_eq!(global.effective(&room).max_per_user, Some(10));
        assert_eq!(
            global.effective(&RoomSettings::default()).max_per_user,
            Some(10)
        );
    }

    #[test]
    fn duration_effective_uses_min() {
        let global = Limits {
            max_track_duration: Some(secs(600)),
            ..Limits::default()
        };
        let room = RoomSettings {
            max_track_duration: Some(secs(300)),
            ..RoomSettings::default()
        };
        assert_eq!(global.effective(&room).max_track_duration, Some(secs(300)));
        let room = RoomSettings {
            max_track_duration: Some(secs(900)),
            ..RoomSettings::default()
        };
        assert_eq!(global.effective(&room).max_track_duration, Some(secs(600)));
    }

    #[test]
    fn validate_rejects_volume_151() {
        assert!(validate_setting("volume", "151", &Limits::default()).is_err());
        assert_eq!(
            validate_setting("volume", "150", &Limits::default()),
            Ok(RoomSettingChange::Volume(150))
        );
    }

    #[test]
    fn validate_rejects_empty_prefix_and_4_chars() {
        let g = Limits::default();
        assert!(validate_setting("prefix", "", &g).is_err());
        assert!(validate_setting("prefix", "abcd", &g).is_err());
        assert!(validate_setting("prefix", "a b", &g).is_err());
        assert_eq!(
            validate_setting("prefix", "!", &g),
            Ok(RoomSettingChange::Prefix("!".into()))
        );
    }

    #[test]
    fn validate_parses_duration_7_30() {
        let g = Limits::default();
        assert_eq!(
            validate_setting("max_track_duration", "7:30", &g),
            Ok(RoomSettingChange::MaxTrackDuration(secs(450)))
        );
        assert_eq!(
            validate_setting("max_track_duration", "90", &g),
            Ok(RoomSettingChange::MaxTrackDuration(secs(90)))
        );
        assert!(validate_setting("max_track_duration", "7:75", &g).is_err());
        assert!(validate_setting("max_track_duration", "abc", &g).is_err());
    }

    #[test]
    fn validate_rejects_above_global() {
        let g = Limits {
            max_per_user: Some(10),
            max_track_duration: Some(secs(600)),
            ..Limits::default()
        };
        assert!(validate_setting("max_queue", "1001", &g).is_err());
        assert!(validate_setting("max_per_user", "11", &g).is_err());
        assert!(validate_setting("max_track_duration", "10:01", &g).is_err());
        assert!(validate_setting("max_per_user", "10", &g).is_ok());
        assert!(validate_setting("max_per_user", "11", &Limits::default()).is_ok());
    }

    #[test]
    fn validate_rejects_unknown_key_and_bad_numbers() {
        let g = Limits::default();
        assert!(validate_setting("nope", "1", &g).is_err());
        assert!(validate_setting("max_queue", "x", &g).is_err());
        assert!(validate_setting("max_queue", "0", &g).is_err());
    }

    #[test]
    fn apply_sets_matching_field() {
        let mut s = RoomSettings::default();
        RoomSettingChange::Volume(80).apply(&mut s);
        RoomSettingChange::Prefix("!".into()).apply(&mut s);
        RoomSettingChange::MaxQueue(5).apply(&mut s);
        RoomSettingChange::MaxPerUser(2).apply(&mut s);
        RoomSettingChange::MaxTrackDuration(secs(60)).apply(&mut s);
        assert_eq!(
            s,
            RoomSettings {
                prefix: Some("!".into()),
                default_volume: Some(80),
                max_queue: Some(5),
                max_per_user: Some(2),
                max_track_duration: Some(secs(60)),
            }
        );
    }

    #[test]
    fn limits_deserialize_from_toml_like_json_with_human_duration() {
        let l: Limits = serde_json::from_str(r#"{"max_track_duration":"7m 30s"}"#).unwrap();
        assert_eq!(l.max_track_duration, Some(secs(450)));
        assert_eq!(l.max_queue, 1000);
    }
}
