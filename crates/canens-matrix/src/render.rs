// SPDX-License-Identifier: AGPL-3.0-or-later

//! Turns bot replies into Matrix message text (plain and HTML).

use std::fmt::Write as _;
use std::time::Duration;

use canens_core::{
    DropReason, Effect, QueuePage, Repeat, Reply, RoomRules, Subject, TrackView, sanitize_text,
    sanitize_title,
};

/// Longest JSON of the texts of a list. An event holds 65,536 bytes, and
/// encryption adds a third.
const MAX_LIST_BYTES: usize = 47_000;

/// Characters of a user ID in a list.
const MAX_REQUESTER_CHARS: usize = 100;

/// A rendered reply, ready to be sent.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Rendered {
    /// Plain-text body; `None` for a reaction-only reply.
    pub plain: Option<String>,
    /// HTML body (`org.matrix.custom.html`), if different from plain text.
    pub html: Option<String>,
    /// Emoji reaction to put on the command message.
    pub reaction: Option<&'static str>,
    /// Whether clients show no previews of the links in the text.
    pub no_previews: bool,
}

/// Escapes text for an HTML body.
#[must_use]
pub(crate) fn escape_html(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

/// Formats a duration as `m:ss`, or `h:mm:ss` from one hour on.
#[must_use]
pub(crate) fn fmt_duration(d: Duration) -> String {
    let s = d.as_secs();
    let (h, m, s) = (s / 3600, s / 60 % 60, s % 60);
    if h > 0 {
        format!("{h}:{m:02}:{s:02}")
    } else {
        format!("{m}:{s:02}")
    }
}

/// Plain and HTML text built side by side, one line at a time.
#[derive(Default)]
struct Doc {
    plain: Vec<String>,
    html: Vec<String>,
}

impl Doc {
    /// Adds a line; `html` must already be escaped.
    fn line(&mut self, plain: String, html: String) {
        self.plain.push(plain);
        self.html.push(html);
    }

    /// Adds a line of untrusted text.
    fn text(&mut self, s: &str) {
        self.line(s.to_owned(), escape_html(s));
    }

    fn finish(self) -> Rendered {
        Rendered {
            plain: Some(self.plain.join("\n")),
            html: Some(self.html.join("<br>")),
            ..Rendered::default()
        }
    }
}

/// Renders a reply. [`Reply::Done`] is a reaction only; [`Reply::Failed`]
/// is a reaction plus text.
#[must_use]
pub fn render(reply: &Reply) -> Rendered {
    match reply {
        Reply::Done => Rendered {
            reaction: Some("✅"),
            ..Rendered::default()
        },
        Reply::Failed(msg) => {
            let msg = sanitize_text(msg);
            Rendered {
                html: Some(escape_html(&msg).replace('\n', "<br>")),
                plain: Some(msg),
                reaction: Some("❌"),
                ..Rendered::default()
            }
        }
        Reply::Added {
            playlist,
            first,
            count,
            dropped,
            reason,
            position,
        } => render_added(
            playlist.as_deref(),
            first.as_ref(),
            *count,
            *dropped,
            *reason,
            *position,
        ),
        Reply::Started(track) => render_started(track),
        Reply::NowPlaying {
            track,
            at,
            paused,
            icy,
        } => render_now_playing(track, *at, *paused, icy.as_deref()),
        Reply::Queue(page) => fitting(render_queue(page), || {
            let mut page = page.clone();
            let current = page.current.iter_mut().map(|(t, _)| t);
            for t in current.chain(page.entries.iter_mut().map(|(_, t)| t)) {
                t.link = None;
            }
            render_queue(&page)
        }),
        Reply::History(tracks) => fitting(render_history(tracks), || {
            let mut tracks = tracks.clone();
            for t in &mut tracks {
                t.link = None;
            }
            render_history(&tracks)
        }),
        Reply::Results(tracks) => render_results(tracks),
        Reply::Volume(v) => simple(&format!("Volume: {v}%")),
        Reply::Settings(pairs) => render_settings(pairs),
        Reply::Rules(rules) => render_rules(rules),
        Reply::RulesJson { event_type, json } => render_rules_json(event_type, json),
        Reply::Playlists(list) => render_playlists(list),
        Reply::Help(text) => {
            let mut r = simple(text);
            r.html = Some(format!("<pre>{}</pre>", escape_html(text)));
            r
        }
        Reply::Notice(text) => {
            let text = sanitize_text(text);
            Rendered {
                html: Some(escape_html(&text).replace('\n', "<br>")),
                plain: Some(text),
                ..Rendered::default()
            }
        }
        Reply::SignIn { service, url } => render_sign_in(service, url),
    }
}

/// `list`, or the same list without links when it does not fit into an event.
fn fitting(list: Rendered, without_links: impl FnOnce() -> Rendered) -> Rendered {
    let bytes = |text: &Option<String>| serde_json::to_string(text).map_or(usize::MAX, |t| t.len());
    if bytes(&list.plain).saturating_add(bytes(&list.html)) <= MAX_LIST_BYTES {
        list
    } else {
        without_links()
    }
}

fn render_sign_in(service: &str, url: &str) -> Rendered {
    let title = format!("Sign in to {service} within 15 minutes.");
    let mut d = Doc::default();
    d.line(title.clone(), format!("<b>{}</b>", escape_html(&title)));
    d.text("");
    let url_html = escape_html(url);
    d.line(
        url.to_owned(),
        format!("<a href=\"{url_html}\">{url_html}</a>"),
    );
    d.text("");
    d.text("The address is on the bot host.");
    d.finish()
}

fn simple(text: &str) -> Rendered {
    let mut d = Doc::default();
    d.text(text);
    d.finish()
}

fn title_with_artist(t: &TrackView) -> String {
    match &t.artist {
        Some(a) => format!("{} - {a}", t.title),
        None => t.title.clone(),
    }
}

fn track_plain(t: &TrackView) -> String {
    let mut s = title_with_artist(t);
    if let Some(l) = &t.link {
        let _ = write!(s, " <{l}>");
    }
    s
}

fn track_html(t: &TrackView) -> String {
    let title = match &t.link {
        Some(l) => format!(
            "<a href=\"{}\">{}</a>",
            escape_html(l),
            escape_html(&t.title)
        ),
        None => escape_html(&t.title),
    };
    match &t.artist {
        Some(a) => format!("{title} - {}", escape_html(a)),
        None => title,
    }
}

/// The user ID in a list, cut so that a full page fits into an event.
fn requester(t: &TrackView) -> String {
    let id = t.requested_by.as_str();
    match id.char_indices().nth(MAX_REQUESTER_CHARS) {
        Some((end, _)) => format!("{}…", &id[..end]),
        None => id.to_owned(),
    }
}

fn length(t: &TrackView) -> String {
    if t.is_live {
        "live".to_owned()
    } else {
        t.duration.map_or_else(|| "?".to_owned(), fmt_duration)
    }
}

fn progress(t: &TrackView, at: Duration) -> String {
    if t.is_live {
        "live".to_owned()
    } else {
        format!("{} / {}", fmt_duration(at), length(t))
    }
}

fn reason_text(r: DropReason) -> &'static str {
    match r {
        DropReason::QueueFull => "the queue is full",
        DropReason::PerUserLimit => "you reached your per-user limit",
        DropReason::PlaylistLimit => "the playlist limit was reached",
        DropReason::TooLong => "a track is too long",
    }
}

fn render_added(
    playlist: Option<&str>,
    first: Option<&TrackView>,
    count: usize,
    dropped: usize,
    reason: Option<DropReason>,
    position: Option<usize>,
) -> Rendered {
    let mut d = Doc::default();
    let at = position.map_or_else(String::new, |p| format!(" at position {p}"));
    match (playlist, first) {
        (Some(name), _) => {
            let name = sanitize_title(name);
            d.line(
                format!("Added {count} tracks from {name}{at}."),
                format!(
                    "Added {count} tracks from <b>{}</b>{at}.",
                    escape_html(&name)
                ),
            );
        }
        (None, Some(t)) if count <= 1 => d.line(
            format!("Added: {}{at}.", track_plain(t)),
            format!("Added: {}{at}.", track_html(t)),
        ),
        (None, Some(t)) => d.line(
            format!("Added {count} tracks, first: {}{at}.", track_plain(t)),
            format!("Added {count} tracks, first: {}{at}.", track_html(t)),
        ),
        (None, None) => d.text(&format!("Added {count} tracks{at}.")),
    }
    if dropped > 0 {
        let why = reason.map_or_else(String::new, |r| format!(": {}", reason_text(r)));
        d.text(&format!("{dropped} tracks were not added{why}."));
    }
    d.finish()
}

fn render_started(t: &TrackView) -> Rendered {
    let mut d = Doc::default();
    d.line(
        format!("Now playing: {}", track_plain(t)),
        format!("<b>Now playing:</b> {}", track_html(t)),
    );
    d.finish()
}

fn render_now_playing(t: &TrackView, at: Duration, paused: bool, icy: Option<&str>) -> Rendered {
    let mut d = Doc::default();
    let state = if paused { " (paused)" } else { "" };
    d.line(
        format!("Now playing{state}: {}", track_plain(t)),
        format!("<b>Now playing{state}:</b> {}", track_html(t)),
    );
    d.text(&format!(
        "Source: {}, requested by {}",
        t.source, t.requested_by
    ));
    d.text(&format!("Progress: {}", progress(t, at)));
    // A blank title sanitizes to the placeholder; show no line then.
    if let Some(icy) = icy.filter(|i| !sanitize_text(i).trim().is_empty()) {
        d.text(&format!("Stream title: {}", sanitize_title(icy)));
    }
    d.finish()
}

fn render_queue(p: &QueuePage) -> Rendered {
    let mut d = Doc::default();
    if let Some((t, at)) = &p.current {
        d.line(
            format!("Now playing: {} [{}]", track_plain(t), progress(t, *at)),
            format!(
                "<b>Now playing:</b> {} [{}]",
                track_html(t),
                escape_html(&progress(t, *at))
            ),
        );
    }
    if p.entries.is_empty() {
        d.text("The queue is empty.");
    } else {
        d.line(
            format!("Queue, page {} of {}:", p.page, p.pages),
            format!("<b>Queue, page {} of {}:</b>", p.page, p.pages),
        );
        for (n, t) in &p.entries {
            d.line(
                format!("{n}. {} [{}] ({})", track_plain(t), length(t), requester(t)),
                format!(
                    "{n}. {} [{}] ({})",
                    track_html(t),
                    escape_html(&length(t)),
                    escape_html(&requester(t))
                ),
            );
        }
        let total = p
            .total_duration
            .map_or_else(String::new, |t| format!(", {}", fmt_duration(t)));
        d.text(&format!("{} tracks{total}.", p.total));
    }
    let repeat = match p.repeat {
        Repeat::Off => None,
        Repeat::Track => Some("track"),
        Repeat::Queue => Some("queue"),
    };
    if let Some(r) = repeat {
        d.text(&format!("Repeat: {r}"));
    }
    d.finish()
}

fn render_rules(rules: &RoomRules) -> Rendered {
    let mut d = Doc::default();
    if rules.rules.is_empty() {
        d.text("No custom permission rules; defaults apply.");
    } else {
        d.line(
            "Permission rules:".into(),
            "<b>Permission rules:</b>".into(),
        );
        for r in &rules.rules {
            let effect = match r.effect {
                Effect::Allow => "allow",
                Effect::Deny => "deny",
            };
            let who = match &r.subject {
                Subject::User(u) => u.to_string(),
                Subject::MinPowerLevel(n) => format!("power level >= {n}"),
                Subject::Everyone => "everyone".to_owned(),
            };
            d.text(&format!("{} {effect} {who}", r.permission.as_str()));
        }
    }
    d.finish()
}

fn render_history(tracks: &[TrackView]) -> Rendered {
    let mut d = Doc::default();
    if tracks.is_empty() {
        d.text("Nothing has been played yet.");
    } else {
        d.line("Recently played:".into(), "<b>Recently played:</b>".into());
        for (i, t) in tracks.iter().enumerate() {
            d.line(
                format!("{}. {}", i + 1, track_plain(t)),
                format!("{}. {}", i + 1, track_html(t)),
            );
        }
    }
    d.finish()
}

fn render_results(tracks: &[TrackView]) -> Rendered {
    let mut d = Doc::default();
    d.line(
        "Pick a track by reaction or number within 2 minutes:".into(),
        "<b>Pick a track by reaction or number within 2 minutes:</b>".into(),
    );
    for (i, t) in tracks.iter().enumerate() {
        d.line(
            format!("{}. {} [{}]", i + 1, track_plain(t), length(t)),
            format!("{}. {} [{}]", i + 1, track_html(t), escape_html(&length(t))),
        );
    }
    Rendered {
        no_previews: true,
        ..d.finish()
    }
}

fn render_settings(pairs: &[(String, String)]) -> Rendered {
    let mut d = Doc::default();
    d.line("Room settings:".into(), "<b>Room settings:</b>".into());
    for (k, v) in pairs {
        let (k, v) = (sanitize_title(k), sanitize_title(v));
        d.line(
            format!("{k}: {v}"),
            format!("<code>{}</code>: {}", escape_html(&k), escape_html(&v)),
        );
    }
    d.finish()
}

fn render_rules_json(event_type: &str, json: &str) -> Rendered {
    // Newlines inside <pre> are literal, so no <br> here.
    Rendered {
        plain: Some(format!("State event {event_type}:\n{json}")),
        html: Some(format!(
            "State event {}:<pre><code>{}</code></pre>",
            escape_html(event_type),
            escape_html(json)
        )),
        ..Rendered::default()
    }
}

fn render_playlists(list: &[(String, usize)]) -> Rendered {
    let mut d = Doc::default();
    if list.is_empty() {
        d.text("You have no saved playlists.");
    } else {
        d.line("Your playlists:".into(), "<b>Your playlists:</b>".into());
        for (name, n) in list {
            let name = sanitize_title(name);
            d.line(
                format!("{name} ({n} tracks)"),
                format!("{} ({n} tracks)", escape_html(&name)),
            );
        }
    }
    d.finish()
}
