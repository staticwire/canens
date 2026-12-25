// SPDX-License-Identifier: AGPL-3.0-or-later

//! Provider abstraction: turning user input into playable tracks and streams.

pub mod bandcamp;
pub mod http;
mod registry;
pub mod youtube;

use std::time::Duration;

use async_trait::async_trait;
use canens_core::{StreamSpec, TrackRef};
use url::Url;

pub use bandcamp::Bandcamp;
pub use http::Http;
pub use registry::Registry;

/// Limits applied while resolving a user-supplied URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveLimits {
    /// Maximum number of tracks to return.
    pub max_tracks: usize,
    /// Tracks longer than this are skipped.
    pub max_track_duration: Option<Duration>,
}

/// One entry of a resolved input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Item {
    /// A track that can be played right away.
    Ready(TrackRef),
    /// A track known only by metadata; it must be matched to a source later.
    Unresolved {
        /// Track title.
        title: String,
        /// Track artist, if known.
        artist: Option<String>,
        /// Track length, if known.
        duration: Option<Duration>,
    },
}

/// The result of resolving a URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    /// Playlist or album title, if the input was a collection.
    pub title: Option<String>,
    /// Resolved entries.
    pub items: Vec<Item>,
    /// Entries skipped because they exceed the duration limit.
    pub skipped_too_long: usize,
    /// Entries dropped because they exceed the track limit.
    pub truncated: usize,
}

/// Provider failure. Display texts are safe to show to users.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProviderError {
    /// No provider can handle the request.
    #[error("this input is not supported")]
    Unsupported,
    /// The requested item does not exist.
    #[error("nothing was found")]
    NotFound,
    /// The upstream service failed or refused the request.
    #[error("the source is unavailable: {0}")]
    Unavailable(String),
    /// `YouTube` asks to sign in, with a bot check or for the video.
    #[error("the source is unavailable: {}", youtube::SIGN_IN_REQUIRED)]
    SignInRequired,
    /// The provider did not answer in time.
    #[error("the source timed out")]
    Timeout,
    /// An internal failure.
    #[error("internal error: {0}")]
    Internal(String),
}

impl ProviderError {
    /// Fixed word for the variant, without the text of the error.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Unsupported => "unsupported",
            Self::NotFound => "not_found",
            Self::Unavailable(_) => "unavailable",
            Self::SignInRequired => "sign_in",
            Self::Timeout => "timeout",
            Self::Internal(_) => "internal",
        }
    }
}

/// Provider health as reported by [`Registry::health`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderHealth {
    /// The provider works.
    Healthy,
    /// The provider is failing; the text says why.
    Unhealthy(String),
}

/// A source of tracks.
#[async_trait]
pub trait Provider: Send + Sync {
    /// Stable identifier; equals `Source::as_str()` of the tracks it produces.
    fn id(&self) -> &'static str;
    /// Whether this provider handles the URL.
    fn matches(&self, input: &Url) -> bool;
    /// Resolves a URL into tracks.
    async fn resolve(&self, input: &Url, limits: &ResolveLimits)
    -> Result<Resolved, ProviderError>;
    /// Describes how to obtain the audio of a track.
    async fn stream(&self, track: &TrackRef) -> Result<StreamSpec, ProviderError>;
    /// Reports the provider's current health.
    async fn health(&self) -> ProviderHealth;
    /// Searches for tracks; unsupported by default.
    async fn search(&self, _query: &str, _limit: usize) -> Result<Vec<TrackRef>, ProviderError> {
        Err(ProviderError::Unsupported)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_kind_is_one_word_per_variant() {
        for (error, kind) in [
            (ProviderError::Unsupported, "unsupported"),
            (ProviderError::NotFound, "not_found"),
            (ProviderError::Unavailable("a".to_owned()), "unavailable"),
            (ProviderError::SignInRequired, "sign_in"),
            (ProviderError::Timeout, "timeout"),
            (ProviderError::Internal("b".to_owned()), "internal"),
        ] {
            assert_eq!(error.kind(), kind);
        }
    }
}
