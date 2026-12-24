// SPDX-License-Identifier: AGPL-3.0-or-later

//! Pure tests of message filtering and room state parsing.

#![allow(clippy::expect_used)]

use canens_core::command::ParseError;
use canens_core::{Command, RoomRules, UserId};
use canens_matrix::{
    InboundFilter, addressed, power_level, power_level_with_creators, rules_from_json,
};
use serde_json::json;

fn uid(s: &str) -> UserId {
    UserId::parse(s).expect("valid user id")
}

fn filter() -> InboundFilter {
    InboundFilter {
        bot: uid("@canens:example.org"),
        started_at_ms: 1_000,
        admins: vec![],
    }
}

fn run(body: &str, text: bool, edit: bool, sender: &str, ts: u64, mention: bool) -> bool {
    addressed(
        body,
        text,
        edit,
        &uid(sender),
        ts,
        mention,
        Some("Canens"),
        "!",
        &filter(),
    )
    .is_some()
}

#[test]
fn prefix_and_mention() {
    let f = filter();
    let alice = uid("@alice:example.org");
    let by_prefix = addressed("!play x", true, false, &alice, 2_000, false, None, "!", &f);
    assert!(matches!(by_prefix, Some(Ok(Command::Play { .. }))));
    let by_mention = addressed(
        "Canens: play x",
        true,
        false,
        &alice,
        2_000,
        true,
        Some("Canens"),
        "!",
        &f,
    );
    assert!(matches!(by_mention, Some(Ok(Command::Play { .. }))));
    let by_localpart = addressed(
        "canens: play x",
        true,
        false,
        &alice,
        2_000,
        true,
        None,
        "!",
        &f,
    );
    assert!(matches!(by_localpart, Some(Ok(Command::Play { .. }))));
    assert!(!run(
        "hello",
        true,
        false,
        "@alice:example.org",
        2_000,
        false
    ));
}

#[test]
fn ignores_own_notice_and_edits() {
    assert!(!run(
        "!play x",
        true,
        false,
        "@canens:example.org",
        2_000,
        false
    ));
    assert!(!run(
        "!play x",
        false,
        false,
        "@alice:example.org",
        2_000,
        false
    ));
    assert!(!run(
        "!play x",
        true,
        true,
        "@alice:example.org",
        2_000,
        false
    ));
    assert!(run(
        "!play x",
        true,
        false,
        "@alice:example.org",
        2_000,
        false
    ));
}

#[test]
fn ignores_events_before_start() {
    for ts in 0..100 {
        assert!(!run(
            "!play x",
            true,
            false,
            "@alice:example.org",
            ts,
            false
        ));
    }
    assert!(run(
        "!play x",
        true,
        false,
        "@alice:example.org",
        1_000,
        false
    ));
}

#[test]
fn mention_without_m_mentions_is_ignored() {
    assert!(!run(
        "canens: play x",
        true,
        false,
        "@alice:example.org",
        2_000,
        false
    ));
}

#[test]
fn power_level_from_users_and_default() {
    let content = json!({"users": {"@a:x.org": 100}, "users_default": 10});
    assert_eq!(power_level(&content, &uid("@a:x.org")), 100);
    assert_eq!(power_level(&content, &uid("@b:x.org")), 10);
    assert_eq!(power_level(&json!({}), &uid("@b:x.org")), 0);
}

#[test]
fn invalid_rules_fall_back_to_default() {
    assert_eq!(rules_from_json(None), RoomRules::default());
    assert_eq!(rules_from_json(Some("{not json")), RoomRules::default());
    assert_eq!(
        rules_from_json(Some(r#"{"rules": 5}"#)),
        RoomRules::default()
    );
    assert_eq!(
        rules_from_json(Some(r#"{"rules": []}"#)),
        RoomRules::default()
    );
}

#[test]
fn creators_of_v12_rooms_have_full_power() {
    let create = json!({"room_version": "12", "additional_creators": ["@co:x.org"]});
    let pl = json!({"users": {"@mod:x.org": 50}});
    let owner = uid("@owner:x.org");
    let lvl = |u: &str| power_level_with_creators(Some(&pl), Some(&create), Some(&owner), &uid(u));
    assert_eq!(lvl("@owner:x.org"), i64::MAX);
    assert_eq!(lvl("@co:x.org"), i64::MAX);
    assert_eq!(lvl("@mod:x.org"), 50);
    assert_eq!(lvl("@other:x.org"), 0);
}

#[test]
fn creator_of_v11_room_without_power_levels_has_100() {
    let create = json!({"room_version": "11"});
    let owner = uid("@owner:x.org");
    let lvl = |u: &str| power_level_with_creators(None, Some(&create), Some(&owner), &uid(u));
    assert_eq!(lvl("@owner:x.org"), 100);
    assert_eq!(lvl("@other:x.org"), 0);
    // A pre-v12 creator listed in power_levels uses that level.
    let pl = json!({"users": {"@owner:x.org": 75}});
    assert_eq!(
        power_level_with_creators(Some(&pl), Some(&create), Some(&owner), &owner),
        75
    );
}

#[test]
fn number_alone_picks_a_search_result() {
    let read = |body: &str, prefix: &str| {
        let alice = uid("@alice:example.org");
        addressed(
            body,
            true,
            false,
            &alice,
            2_000,
            false,
            None,
            prefix,
            &filter(),
        )
    };
    for (body, number) in [("1", 1), ("9", 9), (" 2\n", 2)] {
        assert_eq!(
            read(body, "!"),
            Some(Ok(Command::Pick { number, list: None })),
            "{body:?}"
        );
    }
    for body in [
        "0", "10", "12", "1 2", "2.", "-1", "2 please", "\u{662}", "",
    ] {
        assert_eq!(read(body, "!"), None, "{body:?}");
    }
    assert_eq!(read("2", "2"), Some(Err(ParseError::Empty)));
    assert!(matches!(read("!2", "!"), Some(Err(ParseError::Unknown(_)))));
}

#[test]
fn number_is_ignored_where_a_command_is() {
    let alice = "@alice:example.org";
    assert!(run("2", true, false, alice, 2_000, false));
    assert!(!run("2", false, false, alice, 2_000, false));
    assert!(!run("2", true, true, alice, 2_000, false));
    assert!(!run("2", true, false, alice, 999, false));
    assert!(!run("2", true, false, "@canens:example.org", 2_000, false));
}
