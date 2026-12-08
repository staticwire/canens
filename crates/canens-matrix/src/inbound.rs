// SPDX-License-Identifier: AGPL-3.0-or-later

//! Room messages: decide which ones address the bot and parse them.

use std::sync::Arc;

use canens_core::{
    Actor, Command, PERMS_EVENT_TYPE, ParseError, RoomKey, RoomRules, UserId, parse,
};
use matrix_sdk::event_handler::Ctx;
use matrix_sdk::ruma::events::StateEventType;
use matrix_sdk::ruma::events::room::member::MembershipState;
use matrix_sdk::ruma::events::room::message::{
    MessageType, OriginalSyncRoomMessageEvent, Relation,
};
use matrix_sdk::{Client, Room};
use tokio::sync::mpsc;

/// A parsed command with everything the router needs to authorise it.
#[derive(Debug, Clone)]
pub struct Incoming {
    /// The room the message came from.
    pub room: RoomKey,
    /// ID of the command event, for replies.
    pub event_id: String,
    /// The sender with their room power level.
    pub actor: Actor,
    /// Room rules from the state event; default when missing or invalid.
    pub rules: RoomRules,
    /// The parsed command or the reason it could not be parsed.
    pub command: Result<Command, ParseError>,
}

/// Static facts that decide which events the bot looks at.
#[derive(Debug, Clone)]
pub struct InboundFilter {
    /// The bot's own user ID.
    pub bot: UserId,
    /// Start time of the bot in milliseconds since the Unix epoch.
    pub started_at_ms: u64,
    /// Bot administrators.
    pub admins: Vec<UserId>,
}

/// Decides whether a message is addressed to the bot and parses it.
///
/// Returns `None` for non-text messages (including notices), the bot's own
/// messages, edits and events older than the bot's start. A mention is only
/// honoured when `m.mentions` names the bot (`mentions_bot`).
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn addressed(
    body: &str,
    msgtype_is_text: bool,
    is_edit: bool,
    sender: &UserId,
    ts_ms: u64,
    mentions_bot: bool,
    bot_display_name: Option<&str>,
    prefix: &str,
    f: &InboundFilter,
) -> Option<Result<Command, ParseError>> {
    if !msgtype_is_text || is_edit || *sender == f.bot || ts_ms < f.started_at_ms {
        return None;
    }
    let mention = mentions_bot.then(|| {
        bot_display_name
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| localpart(&f.bot))
    });
    parse(body, prefix, mention)
}

fn localpart(user: &UserId) -> &str {
    let s = user.as_str().trim_start_matches('@');
    s.split_once(':').map_or(s, |(local, _)| local)
}

/// Power level of `user` from the content of `m.room.power_levels`:
/// `users[user]`, else `users_default`, else 0.
#[must_use]
pub fn power_level(content: &serde_json::Value, user: &UserId) -> i64 {
    let level = |v: &serde_json::Value| {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()))
    };
    content
        .get("users")
        .and_then(|u| u.get(user.as_str()))
        .and_then(level)
        .or_else(|| content.get("users_default").and_then(level))
        .unwrap_or(0)
}

/// True for room versions whose creators have unlimited power: version 12
/// and later, and non-numeric (experimental) versions. A missing version
/// means room version 1.
fn creators_have_infinite_power(create: &serde_json::Value) -> bool {
    match create
        .get("room_version")
        .and_then(serde_json::Value::as_str)
    {
        None => false,
        Some(v) => v.parse::<u64>().map_or(true, |n| n >= 12),
    }
}

/// Power level of `user` with the room creator rules applied.
///
/// `pl` and `create` are the contents of `m.room.power_levels` and
/// `m.room.create`; `create_sender` is the sender of the create event. In
/// room version 12 and later the creator and `additional_creators` have
/// unlimited power (`i64::MAX`) and are not listed in `users`. Before that,
/// a room without `m.room.power_levels` gives its creator 100 and everyone
/// else 0. In all other cases this is [`power_level`].
#[must_use]
pub fn power_level_with_creators(
    pl: Option<&serde_json::Value>,
    create: Option<&serde_json::Value>,
    create_sender: Option<&UserId>,
    user: &UserId,
) -> i64 {
    let is_creator = create_sender == Some(user);
    if let Some(create) = create
        && creators_have_infinite_power(create)
    {
        let additional = create
            .get("additional_creators")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|a| a.iter().any(|v| v.as_str() == Some(user.as_str())));
        if is_creator || additional {
            return i64::MAX;
        }
    }
    match pl {
        Some(pl) => power_level(pl, user),
        None if is_creator => 100,
        None => 0,
    }
}

/// Parses the content of the permissions state event. Missing or invalid
/// JSON gives the default rules; the raw content is never logged.
#[must_use]
pub fn rules_from_json(raw: Option<&str>) -> RoomRules {
    let Some(raw) = raw else {
        return RoomRules::default();
    };
    serde_json::from_str(raw).unwrap_or_else(|e| {
        tracing::warn!(error = %e, "invalid room permission rules: using the defaults");
        RoomRules::default()
    })
}

/// A state event of the room as JSON (with `content` and `sender`), if
/// present. Store errors are logged without any event content.
async fn state_event(room: &Room, event_type: StateEventType) -> Option<serde_json::Value> {
    let raw = match room.get_state_event(event_type.clone(), "").await {
        Ok(raw) => raw?,
        Err(e) => {
            tracing::warn!(error = %e, event_type = %event_type, "cannot read room state");
            return None;
        }
    };
    let json = match &raw {
        matrix_sdk::deserialized_responses::RawAnySyncOrStrippedState::Sync(r) => {
            r.json().get().to_owned()
        }
        matrix_sdk::deserialized_responses::RawAnySyncOrStrippedState::Stripped(r) => {
            r.json().get().to_owned()
        }
    };
    serde_json::from_str(&json).ok()
}

/// Content of a state event of the room as JSON, if present.
async fn state_content(room: &Room, event_type: StateEventType) -> Option<serde_json::Value> {
    let mut value = state_event(room, event_type).await?;
    Some(value.get_mut("content")?.take())
}

#[derive(Clone)]
struct HandlerState {
    filter: InboundFilter,
    prefix_for: Arc<dyn Fn(&RoomKey) -> String + Send + Sync>,
    tx: mpsc::Sender<Incoming>,
}

/// Registers the message handler. Commands go to `tx`; when the channel is
/// full the handler waits, and when it is closed messages are dropped.
///
/// Call this once per client: the handler state is stored as event handler
/// context keyed by its type, so a second call replaces the first one's state.
pub fn spawn_inbound(
    client: &Client,
    f: InboundFilter,
    prefix_for: Arc<dyn Fn(&RoomKey) -> String + Send + Sync>,
    tx: mpsc::Sender<Incoming>,
) {
    client.add_event_handler_context(HandlerState {
        filter: f,
        prefix_for,
        tx,
    });
    client.add_event_handler(
        |ev: OriginalSyncRoomMessageEvent, room: Room, state: Ctx<HandlerState>| async move {
            handle(ev, room, &state.0).await;
        },
    );
}

async fn handle(ev: OriginalSyncRoomMessageEvent, room: Room, st: &HandlerState) {
    let MessageType::Text(text) = &ev.content.msgtype else {
        return;
    };
    let Ok(sender) = UserId::parse(ev.sender.as_str()) else {
        return;
    };
    let Ok(key) = RoomKey::parse(room.room_id().as_str()) else {
        return;
    };
    let is_edit = matches!(ev.content.relates_to, Some(Relation::Replacement(_)));
    let mentions_bot = ev.content.mentions.as_ref().is_some_and(|m| {
        m.user_ids
            .iter()
            .any(|u| u.as_str() == st.filter.bot.as_str())
    });
    let ts_ms: u64 = ev.origin_server_ts.get().into();
    let own_name = if mentions_bot {
        match st.filter.bot.as_str().try_into() {
            Ok(id) => room
                .get_member_no_sync(id)
                .await
                .ok()
                .flatten()
                .and_then(|m| m.display_name().map(str::to_owned)),
            Err(_) => None,
        }
    } else {
        None
    };
    let prefix = (st.prefix_for)(&key);
    let Some(command) = addressed(
        &text.body,
        true,
        is_edit,
        &sender,
        ts_ms,
        mentions_bot,
        own_name.as_deref(),
        &prefix,
        &st.filter,
    ) else {
        return;
    };

    let joined = match ev.sender.as_str().try_into() {
        Ok(id) => room
            .get_member_no_sync(id)
            .await
            .ok()
            .flatten()
            .is_some_and(|m| *m.membership() == MembershipState::Join),
        Err(_) => false,
    };
    if !joined {
        tracing::debug!("ignoring a command from a sender who is not a joined member");
        return;
    }

    let pl = state_content(&room, StateEventType::RoomPowerLevels).await;
    let create = state_event(&room, StateEventType::RoomCreate).await;
    let create_sender = create
        .as_ref()
        .and_then(|c| c.get("sender"))
        .and_then(serde_json::Value::as_str)
        .and_then(|s| UserId::parse(s).ok());
    let power = power_level_with_creators(
        pl.as_ref(),
        create.as_ref().and_then(|c| c.get("content")),
        create_sender.as_ref(),
        &sender,
    );
    let rules_raw = state_content(&room, StateEventType::from(PERMS_EVENT_TYPE))
        .await
        .map(|c| c.to_string());
    let incoming = Incoming {
        room: key,
        event_id: ev.event_id.to_string(),
        actor: Actor {
            is_bot_admin: st.filter.admins.contains(&sender),
            user: sender,
            power_level: power,
        },
        rules: rules_from_json(rules_raw.as_deref()),
        command,
    };
    // A closed channel means shutdown: drop the message. A full one makes
    // this handler, and with it the sync, wait: no command is dropped.
    let incoming = match st.tx.try_send(incoming) {
        Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => return,
        Err(mpsc::error::TrySendError::Full(incoming)) => incoming,
    };
    tracing::warn!("the command queue is full; the sync waits for the router");
    let _ = st.tx.send(incoming).await;
}
