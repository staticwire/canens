// SPDX-License-Identifier: AGPL-3.0-or-later

//! Transport-independent models of the bot's replies.

use std::time::Duration;

use crate::ids::UserId;
use crate::perms::RoomRules;
use crate::queue::{DropReason, Queue, Repeat};
use crate::track::{QueueEntry, TrackRef};

/// Longest title shown, in characters, before the ellipsis.
pub const MAX_TITLE_CHARS: usize = 200;

/// Entries per page of the queue listing.
pub const QUEUE_PAGE_SIZE: usize = 10;

/// Shown when a track has no usable title.
const UNKNOWN_TRACK: &str = "Unknown track";

/// Characters that are invisible or reorder text; treated like controls.
fn is_unsafe_char(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{061c}'
                | '\u{200b}'..='\u{200f}'
                | '\u{202a}'..='\u{202e}'
                | '\u{2066}'..='\u{2069}'
                | '\u{feff}'
        )
}

/// Makes an untrusted string safe for a single line of chat.
///
/// Control and bidirectional-override characters (newlines included) become
/// spaces, runs of whitespace collapse, and the text is cut to
/// [`MAX_TITLE_CHARS`] characters plus `…`. An empty result becomes
/// `Unknown track`.
#[must_use]
pub fn sanitize_title(s: &str) -> String {
    let cleaned: String = s
        .chars()
        .map(|c| if is_unsafe_char(c) { ' ' } else { c })
        .collect();
    let mut out = String::new();
    for word in cleaned.split_whitespace() {
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(word);
    }
    if out.is_empty() {
        return UNKNOWN_TRACK.to_owned();
    }
    if let Some((cut, _)) = out.char_indices().nth(MAX_TITLE_CHARS) {
        out.truncate(cut);
        out.push('…');
    }
    out
}

/// Longest message text shown, in characters, before the ellipsis.
pub const MAX_TEXT_CHARS: usize = 500;

/// Makes untrusted multi-line text safe for a chat message.
///
/// Unsafe characters are dropped, line breaks are kept (`\r\n` becomes
/// `\n`), and the text is cut to [`MAX_TEXT_CHARS`] characters plus `…`.
#[must_use]
pub fn sanitize_text(s: &str) -> String {
    let mut out = String::new();
    let mut count = 0;
    for line in s.lines() {
        if count > 0 {
            out.push('\n');
            count += 1;
        }
        for c in line.chars().filter(|c| !is_unsafe_char(*c)) {
            if count >= MAX_TEXT_CHARS {
                out.push('…');
                return out;
            }
            out.push(c);
            count += 1;
        }
    }
    out
}

/// A track as shown to users. Never carries the provider locator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackView {
    /// Sanitized title.
    pub title: String,
    /// Sanitized artist, if known.
    pub artist: Option<String>,
    /// The user-supplied `http(s)` URL, if any.
    pub link: Option<String>,
    /// Source kind name, e.g. `youtube`.
    pub source: &'static str,
    /// Track length, if known.
    pub duration: Option<Duration>,
    /// Whether the stream is live.
    pub is_live: bool,
    /// Who requested the track.
    pub requested_by: UserId,
}

impl TrackView {
    /// Builds the view of a queue entry.
    #[must_use]
    pub fn from_entry(e: &QueueEntry) -> Self {
        Self::new(&e.track, &e.requested_by)
    }

    /// Builds the view of a track that `user` requested.
    #[must_use]
    pub fn new(t: &TrackRef, user: &UserId) -> Self {
        let link = t
            .original_url
            .as_deref()
            .map(str::trim)
            .filter(|u| is_web_url(u))
            .map(str::to_owned);
        Self {
            title: sanitize_title(t.title.as_deref().unwrap_or_default()),
            artist: t
                .artist
                .as_deref()
                .map(sanitize_title)
                .filter(|a| a != UNKNOWN_TRACK),
            link,
            source: t.source.as_str(),
            duration: t.duration,
            is_live: t.is_live,
            requested_by: user.clone(),
        }
    }
}

/// Longest link shown, in bytes.
const MAX_LINK_BYTES: usize = 2000;

/// Accepts only `http://` and `https://` URLs with a host, no whitespace or
/// controls, and at most [`MAX_LINK_BYTES`] bytes.
fn is_web_url(u: &str) -> bool {
    if u.len() > MAX_LINK_BYTES || u.chars().any(|c| c.is_whitespace() || is_unsafe_char(c)) {
        return false;
    }
    let lower = u.to_ascii_lowercase();
    let Some(rest) = lower
        .strip_prefix("http://")
        .or_else(|| lower.strip_prefix("https://"))
    else {
        return false;
    };
    !rest
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default()
        .is_empty()
}

/// One page of the queue listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuePage {
    /// The playing track and its position.
    pub current: Option<(TrackView, Duration)>,
    /// Entries of this page with their 1-based queue numbers.
    pub entries: Vec<(usize, TrackView)>,
    /// This page, 1-based.
    pub page: usize,
    /// Number of pages, at least 1.
    pub pages: usize,
    /// Number of upcoming entries in total.
    pub total: usize,
    /// Total length of the upcoming entries; `None` if any is live or unknown.
    pub total_duration: Option<Duration>,
    /// The repeat mode.
    pub repeat: Repeat,
}

/// Builds the page `page` (1-based, clamped into range) of the queue.
#[must_use]
pub fn queue_page(queue: &Queue, position: Duration, page: usize) -> QueuePage {
    let total = queue.len_upcoming();
    let pages = total.div_ceil(QUEUE_PAGE_SIZE).max(1);
    let page = page.clamp(1, pages);
    let skip = (page - 1) * QUEUE_PAGE_SIZE;
    let entries = queue
        .upcoming()
        .enumerate()
        .skip(skip)
        .take(QUEUE_PAGE_SIZE)
        .map(|(i, e)| (i + 1, TrackView::from_entry(e)))
        .collect();
    let total_duration = queue.upcoming().try_fold(Duration::ZERO, |acc, e| {
        if e.track.is_live {
            None
        } else {
            e.track.duration.map(|d| acc.saturating_add(d))
        }
    });
    QueuePage {
        current: queue
            .current()
            .map(|e| (TrackView::from_entry(e), position)),
        entries,
        page,
        pages,
        total,
        total_duration,
        repeat: queue.repeat(),
    }
}

/// What the bot says back to a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    /// The command succeeded; shown as a reaction only.
    Done,
    /// The command failed, with a reason.
    Failed(String),
    /// Tracks were added to the queue.
    Added {
        /// Playlist name, if a playlist was added.
        playlist: Option<String>,
        /// The first added track.
        first: Option<TrackView>,
        /// Number of tracks added.
        count: usize,
        /// Number of tracks left out.
        dropped: usize,
        /// Why tracks were left out.
        reason: Option<DropReason>,
        /// Queue position of the first added track (1-based).
        position: Option<usize>,
    },
    /// A track that just started.
    Started(TrackView),
    /// The current track.
    NowPlaying {
        /// The track.
        track: TrackView,
        /// Playback position.
        at: Duration,
        /// Whether playback is paused.
        paused: bool,
        /// Current ICY stream title, if any.
        icy: Option<String>,
    },
    /// A queue page.
    Queue(QueuePage),
    /// Recently played tracks, oldest first.
    History(Vec<TrackView>),
    /// Tracks that a search found, numbered from 1.
    Results(Vec<TrackView>),
    /// The current volume in percent.
    Volume(u8),
    /// Room settings as key and value pairs.
    Settings(Vec<(String, String)>),
    /// Room permission rules.
    Rules(RoomRules),
    /// Rules as raw JSON of a state event.
    RulesJson {
        /// Event type of the state event.
        event_type: &'static str,
        /// Pretty-printed JSON content.
        json: String,
    },
    /// Personal playlists with their track counts.
    Playlists(Vec<(String, usize)>),
    /// Help text.
    Help(String),
    /// A plain informational message.
    Notice(String),
    /// Address of a sign-in page.
    SignIn {
        /// Name of the service, such as `YouTube`.
        service: String,
        /// Address of the page.
        url: String,
    },
}

#[cfg(test)]
mod tests {
    use time::OffsetDateTime;

    use super::*;
    use crate::limits::Limits;
    use crate::track::{EntryId, Source};

    fn user() -> UserId {
        UserId::parse("@a:example.org").unwrap()
    }

    fn track(locator: &str) -> TrackRef {
        TrackRef {
            source: Source::Youtube,
            locator: locator.to_owned(),
            title: Some(format!("T {locator}")),
            artist: None,
            duration: Some(Duration::from_secs(60)),
            is_live: false,
            original_url: None,
        }
    }

    #[test]
    fn sanitize_title_cases() {
        assert_eq!(sanitize_title("a\nb\r\nc\td\u{0}e"), "a b c d e");
        assert_eq!(sanitize_title("  a   b  "), "a b");
        assert_eq!(sanitize_title("a\u{202e}b"), "a b");
        let long = "x".repeat(5000);
        let cut = sanitize_title(&long);
        assert_eq!(cut.chars().count(), MAX_TITLE_CHARS + 1);
        assert!(cut.ends_with('…'));
        assert_eq!(sanitize_title(&"y".repeat(200)), "y".repeat(200));
        assert_eq!(sanitize_title(""), "Unknown track");
        assert_eq!(sanitize_title(" \n "), "Unknown track");
    }

    #[test]
    fn track_view_never_shows_locator() {
        let mut t = track("secret-id");
        t.title = None;
        t.original_url = Some("file:///etc".into());
        let e = QueueEntry {
            id: EntryId(1),
            track: t,
            requested_by: user(),
            requested_at: OffsetDateTime::UNIX_EPOCH,
        };
        let v = TrackView::from_entry(&e);
        assert_eq!(v.link, None);
        assert_eq!(v.title, "Unknown track");
        assert!(!format!("{v:?}").contains("secret-id"));

        let mut e2 = e.clone();
        e2.track.original_url = Some("https://example.org/v?x=1".into());
        assert_eq!(
            TrackView::from_entry(&e2).link.as_deref(),
            Some("https://example.org/v?x=1")
        );
        for bad in [
            "javascript:alert(1)",
            "https://",
            "http:///path",
            "https://?q=1",
            "https://a\u{202e}b.example",
        ] {
            e2.track.original_url = Some(bad.into());
            assert_eq!(TrackView::from_entry(&e2).link, None, "{bad}");
        }
        e2.track.original_url = Some(format!("https://example.org/{}", "a".repeat(2000)));
        assert_eq!(TrackView::from_entry(&e2).link, None);
        e2.track.original_url = Some(format!("https://example.org/{}", "a".repeat(1900)));
        assert!(TrackView::from_entry(&e2).link.is_some());
    }

    #[test]
    fn sanitize_text_cases() {
        assert_eq!(sanitize_text("a\u{202e}b\u{feff}c\u{61c}d"), "abcd");
        assert_eq!(sanitize_text("a\r\nb\nc\u{7}"), "a\nb\nc");
        let cut = sanitize_text(&"x".repeat(5000));
        assert_eq!(cut.chars().count(), MAX_TEXT_CHARS + 1);
        assert!(cut.ends_with('…'));
        assert_eq!(sanitize_text(&"y".repeat(500)), "y".repeat(500));
        assert_eq!(sanitize_title("a\u{feff}b\u{61c}c"), "a b c");
    }

    #[test]
    fn queue_page_math() {
        let mut q = Queue::new();
        let tracks: Vec<_> = (0..25).map(|i| track(&format!("t{i}"))).collect();
        q.push_back(
            tracks,
            &user(),
            OffsetDateTime::UNIX_EPOCH,
            &Limits::default(),
        );
        let p1 = queue_page(&q, Duration::from_secs(5), 1);
        assert_eq!((p1.pages, p1.total, p1.page), (3, 25, 1));
        assert_eq!(p1.entries.len(), 10);
        assert_eq!(p1.entries[0].0, 1);
        assert_eq!(p1.total_duration, Some(Duration::from_mins(25)));
        assert!(p1.current.is_none());
        let p9 = queue_page(&q, Duration::ZERO, 9);
        assert_eq!(p9.page, 3);
        assert_eq!(p9.entries.len(), 5);
        assert_eq!(p9.entries[0].0, 21);
        assert_eq!(p9.entries[4].0, 25);
        assert_eq!(queue_page(&q, Duration::ZERO, 0).page, 1);
        let empty = queue_page(&Queue::new(), Duration::ZERO, 1);
        assert_eq!((empty.pages, empty.total, empty.page), (1, 0, 1));
    }
}
