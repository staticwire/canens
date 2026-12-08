// SPDX-License-Identifier: AGPL-3.0-or-later

//! Matrix identifier newtypes.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Error returned when parsing an identifier fails.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IdError {
    /// The user ID is not of the form `@local:server`.
    #[error("invalid user id {0:?}: expected `@local:server`")]
    InvalidUserId(String),
    /// The room ID is not of the form `!opaque` or `!opaque:server`.
    #[error("invalid room id {0:?}: expected `!id` or `!id:server`")]
    InvalidRoomId(String),
}

/// A Matrix user ID such as `@alice:example.org`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct UserId(String);

impl UserId {
    /// Parses a user ID of the form `@local:server` with non-empty parts.
    pub fn parse(s: &str) -> Result<Self, IdError> {
        let valid = s
            .strip_prefix('@')
            .and_then(|rest| rest.split_once(':'))
            .is_some_and(|(local, server)| !local.is_empty() && !server.is_empty());
        if valid {
            Ok(Self(s.to_owned()))
        } else {
            Err(IdError::InvalidUserId(s.to_owned()))
        }
    }

    /// Returns the ID as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for UserId {
    type Error = IdError;

    fn try_from(s: String) -> Result<Self, IdError> {
        Self::parse(&s)
    }
}

impl From<UserId> for String {
    fn from(id: UserId) -> Self {
        id.0
    }
}

impl fmt::Display for UserId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A Matrix room ID. Room version 12 IDs have no server part, so only the
/// leading `!` and a non-empty remainder are required.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct RoomKey(String);

impl RoomKey {
    /// Parses a room ID starting with `!`.
    pub fn parse(s: &str) -> Result<Self, IdError> {
        match s.strip_prefix('!') {
            Some(rest) if !rest.is_empty() => Ok(Self(s.to_owned())),
            _ => Err(IdError::InvalidRoomId(s.to_owned())),
        }
    }

    /// Returns the ID as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for RoomKey {
    type Error = IdError;

    fn try_from(s: String) -> Result<Self, IdError> {
        Self::parse(&s)
    }
}

impl From<RoomKey> for String {
    fn from(key: RoomKey) -> Self {
        key.0
    }
}

impl fmt::Display for RoomKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_id_accepts_valid() {
        let id = UserId::parse("@a:example.org").unwrap();
        assert_eq!(id.as_str(), "@a:example.org");
        assert_eq!(id.to_string(), "@a:example.org");
    }

    #[test]
    fn user_id_rejects() {
        for bad in ["", "a:example.org", "@:example.org", "@a", "@a:"] {
            assert!(UserId::parse(bad).is_err(), "{bad:?} must be rejected");
        }
    }

    #[test]
    fn room_key_accepts_v12_without_server() {
        let key = RoomKey::parse("!abcDEF123").unwrap();
        assert_eq!(key.as_str(), "!abcDEF123");
        assert!(RoomKey::parse("!abc:example.org").is_ok());
    }

    #[test]
    fn room_key_rejects_missing_bang() {
        assert!(RoomKey::parse("abc:example.org").is_err());
        assert!(RoomKey::parse("!").is_err());
        assert!(RoomKey::parse("").is_err());
    }

    #[test]
    fn serde_is_transparent_string() {
        let id = UserId::parse("@a:example.org").unwrap();
        assert_eq!(serde_json::to_string(&id).unwrap(), "\"@a:example.org\"");
        let key = RoomKey::parse("!abc").unwrap();
        assert_eq!(serde_json::to_string(&key).unwrap(), "\"!abc\"");
    }

    #[test]
    fn deserialize_validates() {
        assert_eq!(
            serde_json::from_str::<UserId>("\"@a:example.org\"").unwrap(),
            UserId::parse("@a:example.org").unwrap()
        );
        assert_eq!(
            serde_json::from_str::<RoomKey>("\"!abc\"").unwrap(),
            RoomKey::parse("!abc").unwrap()
        );
        for bad in ["\"\"", "\"garbage\""] {
            assert!(serde_json::from_str::<UserId>(bad).is_err(), "{bad}");
            assert!(serde_json::from_str::<RoomKey>(bad).is_err(), "{bad}");
        }
    }
}
