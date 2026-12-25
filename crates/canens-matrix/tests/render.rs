// SPDX-License-Identifier: AGPL-3.0-or-later

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use canens_core::{
    Queue, QueuePage, Repeat, Reply, RoomRules, Source, TrackRef, TrackView, UserId, queue_page,
};
use canens_matrix::{notice_content, render};

fn view(title: &str) -> TrackView {
    TrackView {
        title: title.to_owned(),
        artist: Some("A & B".into()),
        link: Some("https://example.org/a?x=1&y=\"2\"".into()),
        source: "youtube",
        duration: Some(Duration::from_secs(225)),
        is_live: false,
        requested_by: UserId::parse("@u:example.org").unwrap(),
    }
}

#[test]
fn render_escapes_hostile_titles() {
    let hostile = "<a href=\"https://evil\">x</a> & @room";
    let r = render(&Reply::NowPlaying {
        track: view(hostile),
        at: Duration::from_secs(83),
        paused: false,
        icy: Some("<b>icy</b> @room".into()),
    });
    let html = r.html.clone().unwrap();
    assert!(!html.contains("<a href=\"https://evil\""), "{html}");
    assert!(html.contains("&lt;a href=&quot;https://evil&quot;&gt;x&lt;/a&gt; &amp; @room"));
    assert!(html.contains("&lt;b&gt;icy&lt;/b&gt;"));
    assert!(html.contains("x=1&amp;y=&quot;2&quot;"));
    let plain = r.plain.clone().unwrap();
    assert!(plain.contains("1:23 / 3:45"), "{plain}");
    assert!(plain.contains("youtube") && plain.contains("@u:example.org"));
    // The sent content never mentions anyone, so `@room` pings nobody.
    let json = serde_json::to_value(notice_content(&r, None).unwrap()).unwrap();
    assert_eq!(json["m.mentions"], serde_json::json!({}));
}

#[test]
fn render_started_is_one_line() {
    let r = render(&Reply::Started(view("<b>x</b> & @room")));
    assert_eq!(
        r.plain.as_deref(),
        Some("Now playing: <b>x</b> & @room - A & B <https://example.org/a?x=1&y=\"2\">")
    );
    assert_eq!(
        r.html.as_deref(),
        Some(
            "<b>Now playing:</b> <a href=\"https://example.org/a?x=1&amp;y=&quot;2&quot;\">&lt;b&gt;x&lt;/b&gt; &amp; @room</a> - A &amp; B"
        )
    );
    assert_eq!(r.reaction, None);
}

#[test]
fn render_now_playing_keeps_its_lines() {
    let r = render(&Reply::NowPlaying {
        track: view("t"),
        at: Duration::from_secs(83),
        paused: false,
        icy: Some("s".into()),
    });
    assert_eq!(
        r.plain.as_deref(),
        Some(
            "Now playing: t - A & B <https://example.org/a?x=1&y=\"2\">\nSource: youtube, requested by @u:example.org\nProgress: 1:23 / 3:45\nStream title: s"
        )
    );
}

#[test]
fn render_done_is_reaction_only() {
    let r = render(&Reply::Done);
    assert_eq!((r.plain, r.html, r.reaction), (None, None, Some("✅")));
    let f = render(&Reply::Failed("nope".into()));
    assert_eq!(f.reaction, Some("❌"));
    assert_eq!(f.plain.as_deref(), Some("nope"));
}

#[test]
fn render_live_and_long_durations() {
    let mut t = view("s");
    t.is_live = true;
    let r = render(&Reply::NowPlaying {
        track: t,
        at: Duration::from_secs(5),
        paused: true,
        icy: None,
    });
    assert!(r.plain.unwrap().contains("Progress: live"));
    let long = render(&Reply::NowPlaying {
        track: TrackView {
            duration: Some(Duration::from_secs(3 * 3600 + 5)),
            ..view("l")
        },
        at: Duration::from_secs(3600),
        paused: false,
        icy: None,
    });
    assert!(long.plain.unwrap().contains("1:00:00 / 3:00:05"));
}

#[test]
fn render_sanitizes_failed_and_notice_text() {
    let long = "x".repeat(5000);
    for reply in [
        Reply::Failed(format!("bad \u{202e}word <b>\n{long}")),
        Reply::Notice(format!("bad \u{202e}word <b>\n{long}")),
    ] {
        let r = render(&reply);
        let plain = r.plain.unwrap();
        let html = r.html.unwrap();
        assert!(!plain.contains('\u{202e}') && !html.contains('\u{202e}'));
        assert!(plain.starts_with("bad word <b>\n"));
        assert!(plain.ends_with('…') && plain.chars().count() <= 501);
        assert!(html.contains("&lt;b&gt;<br>"));
    }
}

#[test]
fn render_skips_blank_icy_title() {
    let r = render(&Reply::NowPlaying {
        track: view("t"),
        at: Duration::from_secs(1),
        paused: false,
        icy: Some(" \u{202e}\n ".into()),
    });
    assert!(!r.plain.unwrap().contains("Stream title"));
}

#[test]
fn sign_in_puts_the_address_on_its_own_line() {
    let r = render(&Reply::SignIn {
        service: "YouTube".to_owned(),
        url: "http://127.0.0.1:23648/youtube/0123/".to_owned(),
    });
    assert_eq!(
        r.plain.as_deref(),
        Some(
            "Sign in to YouTube within 15 minutes.\n\nhttp://127.0.0.1:23648/youtube/0123/\n\nThe address is on the bot host."
        )
    );
    assert_eq!(
        r.html.as_deref(),
        Some(
            "<b>Sign in to YouTube within 15 minutes.</b><br><br><a href=\"http://127.0.0.1:23648/youtube/0123/\">http://127.0.0.1:23648/youtube/0123/</a><br><br>The address is on the bot host."
        )
    );
}

#[test]
fn results_are_numbered_with_their_length() {
    let live = TrackView {
        artist: None,
        duration: None,
        is_live: true,
        ..view("radio")
    };
    let unknown = TrackView {
        artist: None,
        link: None,
        duration: None,
        ..view("c")
    };
    let r = render(&Reply::Results(vec![view("<b>x</b>"), live, unknown]));
    assert_eq!(
        r.plain.as_deref(),
        Some(
            "Pick a track by reaction or number within 2 minutes:\n1. <b>x</b> - A & B <https://example.org/a?x=1&y=\"2\"> [3:45]\n2. radio <https://example.org/a?x=1&y=\"2\"> [live]\n3. c [?]"
        )
    );
    assert_eq!(
        r.html.as_deref(),
        Some(
            "<b>Pick a track by reaction or number within 2 minutes:</b><br>1. <a href=\"https://example.org/a?x=1&amp;y=&quot;2&quot;\">&lt;b&gt;x&lt;/b&gt;</a> - A &amp; B [3:45]<br>2. <a href=\"https://example.org/a?x=1&amp;y=&quot;2&quot;\">radio</a> [live]<br>3. c [?]"
        )
    );
    assert_eq!(r.reaction, None);
}

#[test]
fn list_with_long_texts_fits_into_an_event() {
    let link = |bytes: usize| format!("https://example.org/?{}", "&".repeat(bytes - 21));
    for bytes in [500, 501, 2000] {
        let track = TrackRef {
            source: Source::Http,
            locator: link(bytes),
            title: Some("\u{1f3b7}".repeat(300)),
            artist: Some("\u{1f3b7}".repeat(300)),
            duration: None,
            is_live: true,
            original_url: Some(link(bytes)),
        };
        let user = format!("@{}:example.org", "\"".repeat(242));
        let view = TrackView::new(&track, &UserId::parse(&user).unwrap());
        assert_eq!(view.link.is_some(), bytes <= 500);
        let queue = QueuePage {
            current: Some((view.clone(), Duration::ZERO)),
            entries: (1..=10).map(|n| (n, view.clone())).collect(),
            page: 1,
            pages: 1,
            total: 10,
            total_duration: None,
            repeat: Repeat::Off,
        };
        for reply in [
            Reply::Results(vec![view.clone(); 5]),
            Reply::Queue(queue),
            Reply::History(vec![view; 10]),
        ] {
            let content = notice_content(&render(&reply), None).unwrap();
            // Encryption adds a third, and an event holds 65,536 bytes.
            let size = serde_json::to_vec(&content).unwrap().len();
            assert!(size < 48_000, "{size} bytes of {reply:?}");
        }
    }
}

#[test]
fn normal_queue_and_history_keep_their_links() {
    let page = QueuePage {
        current: Some((view("t"), Duration::ZERO)),
        entries: (1..=10).map(|n| (n, view("t"))).collect(),
        ..queue_page(&Queue::new(), Duration::ZERO, 1)
    };
    for (reply, links) in [
        (Reply::Queue(page), 11),
        (Reply::History(vec![view("t"); 10]), 10),
    ] {
        let r = render(&reply);
        let count = |text: Option<String>| text.unwrap().matches("https://example.org/a").count();
        assert_eq!((count(r.plain), count(r.html)), (links, links));
    }
}

#[test]
fn only_results_show_no_link_previews() {
    assert!(render(&Reply::Results(vec![view("t")])).no_previews);
    for reply in [
        Reply::Done,
        Reply::Failed("f".into()),
        Reply::Added {
            playlist: None,
            first: Some(view("t")),
            count: 1,
            dropped: 0,
            reason: None,
            position: Some(1),
        },
        Reply::Started(view("t")),
        Reply::NowPlaying {
            track: view("t"),
            at: Duration::ZERO,
            paused: false,
            icy: None,
        },
        Reply::Queue(queue_page(&Queue::new(), Duration::ZERO, 1)),
        Reply::History(vec![view("t")]),
        Reply::Volume(50),
        Reply::Settings(vec![("k".into(), "v".into())]),
        Reply::Rules(RoomRules { rules: Vec::new() }),
        Reply::RulesJson {
            event_type: "org.example",
            json: "{}".into(),
        },
        Reply::Playlists(vec![("p".into(), 1)]),
        Reply::Help("h".into()),
        Reply::Notice("n".into()),
        Reply::SignIn {
            service: "s".into(),
            url: "http://127.0.0.1:23648/".into(),
        },
    ] {
        assert!(!render(&reply).no_previews, "{reply:?}");
    }
}
