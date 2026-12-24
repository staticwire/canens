// SPDX-License-Identifier: AGPL-3.0-or-later

//! Room messages: decide which ones address the bot and parse them.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use canens_core::{
    Actor, Command, PERMS_EVENT_TYPE, ParseError, RoomKey, RoomRules, UserId, parse,
};
use futures_util::StreamExt;
use matrix_sdk::event_handler::Ctx;
use matrix_sdk::ruma::events::reaction::OriginalSyncReactionEvent;
use matrix_sdk::ruma::events::room::encrypted::OriginalSyncRoomEncryptedEvent;
use matrix_sdk::ruma::events::room::history_visibility::HistoryVisibility;
use matrix_sdk::ruma::events::room::join_rules::JoinRule;
use matrix_sdk::ruma::events::room::member::MembershipState;
use matrix_sdk::ruma::events::room::message::{
    MessageType, OriginalSyncRoomMessageEvent, Relation,
};
use matrix_sdk::ruma::events::{
    AnySyncMessageLikeEvent, AnySyncTimelineEvent, StateEventType, SyncMessageLikeEvent,
};
use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId, RoomId};
use matrix_sdk::{Client, Room, RoomMemberships};
use tokio::sync::mpsc;

use crate::in_time;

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
    /// Nobody but the bot and the sender can read the room, now or later.
    /// Always false for [`Command::Pick`].
    pub private: bool,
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
/// honoured when `m.mentions` names the bot (`mentions_bot`). A message that is
/// only a digit from 1 to 9 needs neither: it is a [`Command::Pick`].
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
        .or_else(|| digit(body.trim()).map(|number| Ok(Command::Pick { number, list: None })))
}

/// The number that `text` is, if it is one digit from 1 to 9.
fn digit(text: &str) -> Option<usize> {
    match text.as_bytes() {
        [digit @ b'1'..=b'9'] => Some(usize::from(digit - b'0')),
        _ => None,
    }
}

/// The number of a keycap emoji from 1 to 9, with or without U+FE0F.
fn keycap(key: &str) -> Option<usize> {
    let key = key.strip_suffix('\u{20e3}')?;
    digit(key.strip_suffix('\u{fe0f}').unwrap_or(key))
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

/// Most events that wait for their room key at a time.
const PENDING_CAP: usize = 256;
/// How long an event waits for its room key.
const PENDING_TTL: Duration = Duration::from_secs(60);
/// Pause before the room key stream is opened again after it ended.
const KEYS_REOPEN_PAUSE: Duration = Duration::from_secs(5);

/// Encrypted events that could not be decrypted yet, oldest first. The set
/// holds at most [`PENDING_CAP`] entries, each for [`PENDING_TTL`].
#[derive(Debug, Default)]
struct PendingEvents {
    entries: VecDeque<(Instant, OwnedRoomId, OwnedEventId)>,
}

impl PendingEvents {
    fn expire(&mut self, now: Instant) {
        while self
            .entries
            .front()
            .is_some_and(|(at, ..)| now.saturating_duration_since(*at) >= PENDING_TTL)
        {
            self.entries.pop_front();
        }
    }

    /// Records an event; the oldest entry makes room when the set is full.
    fn insert(&mut self, now: Instant, room: OwnedRoomId, event: OwnedEventId) {
        self.expire(now);
        if self
            .entries
            .iter()
            .any(|(_, r, e)| *r == room && *e == event)
        {
            return;
        }
        if self.entries.len() >= PENDING_CAP {
            self.entries.pop_front();
        }
        self.entries.push_back((now, room, event));
    }

    /// The live entries of the rooms `wanted` accepts.
    fn in_rooms(
        &mut self,
        now: Instant,
        wanted: impl Fn(&RoomId) -> bool,
    ) -> Vec<(OwnedRoomId, OwnedEventId)> {
        self.expire(now);
        self.entries
            .iter()
            .filter(|(_, room, _)| wanted(room))
            .map(|(_, room, event)| (room.clone(), event.clone()))
            .collect()
    }

    fn remove(&mut self, room: &RoomId, event: &OwnedEventId) {
        self.entries.retain(|(_, r, e)| !(r == room && e == event));
    }
}

#[derive(Clone)]
struct HandlerState {
    pending: Arc<Mutex<PendingEvents>>,
    filter: InboundFilter,
    prefix_for: Arc<dyn Fn(&RoomKey) -> String + Send + Sync>,
    tx: mpsc::Sender<Incoming>,
}

/// Registers the handlers of messages and reactions. Commands go to `tx`;
/// when the channel is full the handlers wait, and when it is closed commands
/// are dropped.
///
/// Call this once per client: the handler state is stored as event handler
/// context keyed by its type, so a second call replaces the first one's state.
pub fn spawn_inbound(
    client: &Client,
    f: InboundFilter,
    prefix_for: Arc<dyn Fn(&RoomKey) -> String + Send + Sync>,
    tx: mpsc::Sender<Incoming>,
) {
    let state = HandlerState {
        pending: Arc::default(),
        filter: f,
        prefix_for,
        tx,
    };
    client.add_event_handler_context(state.clone());
    client.add_event_handler(
        |ev: OriginalSyncRoomMessageEvent, room: Room, state: Ctx<HandlerState>| async move {
            handle(ev, room, &state.0).await;
        },
    );
    client.add_event_handler(
        |ev: OriginalSyncReactionEvent, room: Room, state: Ctx<HandlerState>| async move {
            handle_reaction(ev, room, &state.0).await;
        },
    );
    // The SDK's redecryptor only updates the event cache; event handlers
    // never see an event again once it failed to decrypt. A command that
    // arrives before its room key is kept here and read again when keys come.
    client.add_event_handler(
        |ev: OriginalSyncRoomEncryptedEvent, room: Room, state: Ctx<HandlerState>| async move {
            tracing::debug!(event = %ev.event_id, "an event waits for its room key");
            state
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(Instant::now(), room.room_id().to_owned(), ev.event_id);
        },
    );
    tokio::spawn(retry_on_keys(client.clone(), state));
}

/// Reads the waiting events again each time room keys arrive.
async fn retry_on_keys(client: Client, st: HandlerState) {
    while !st.tx.is_closed() {
        if let Some(mut keys) = client.encryption().room_keys_received_stream().await {
            while let Some(batch) = keys.next().await {
                // A lagging stream lost some batches, so every room counts.
                let rooms: Option<Vec<OwnedRoomId>> = batch
                    .ok()
                    .map(|infos| infos.into_iter().map(|i| i.room_id).collect());
                let waiting = st
                    .pending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .in_rooms(Instant::now(), |room| {
                        rooms
                            .as_ref()
                            .is_none_or(|rooms| rooms.iter().any(|r| r == room))
                    });
                for (room_id, event_id) in waiting {
                    redeliver(&client, &st, &room_id, event_id).await;
                }
            }
        }
        // The stream ends when the crypto machine is replaced.
        tokio::time::sleep(KEYS_REOPEN_PAUSE).await;
    }
}

/// Fetches a waiting event and handles it as a message once it decrypts.
async fn redeliver(client: &Client, st: &HandlerState, room_id: &RoomId, event_id: OwnedEventId) {
    let Some(room) = client.get_room(room_id) else {
        return;
    };
    let event = match room.event(&event_id, None).await {
        Ok(event) => event,
        Err(e) => {
            tracing::debug!(event = %event_id, error = %e, "fetching a waiting event failed");
            return;
        }
    };
    let parsed = event.raw().deserialize();
    if matches!(
        parsed,
        Ok(AnySyncTimelineEvent::MessageLike(
            AnySyncMessageLikeEvent::RoomEncrypted(_)
        ))
    ) {
        tracing::debug!(event = %event_id, "a waiting event is still encrypted");
        return;
    }
    // Decrypted, whatever its type: it never needs another fetch.
    st.pending
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(room_id, &event_id);
    if let Ok(AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomMessage(
        SyncMessageLikeEvent::Original(message),
    ))) = parsed
    {
        handle(message, room, st).await;
    }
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
    tracing::debug!(event = %ev.event_id, sender = %ev.sender, "received a text message");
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
    queue(room, key, ev.event_id.to_string(), sender, command, st).await;
}

/// Reads a keycap reaction as a pick from the message that it is on.
async fn handle_reaction(ev: OriginalSyncReactionEvent, room: Room, st: &HandlerState) {
    let Ok(sender) = UserId::parse(ev.sender.as_str()) else {
        return;
    };
    let ts_ms: u64 = ev.origin_server_ts.get().into();
    if sender == st.filter.bot || ts_ms < st.filter.started_at_ms {
        return;
    }
    let annotation = ev.content.relates_to;
    let Some(number) = keycap(&annotation.key) else {
        return;
    };
    let Ok(key) = RoomKey::parse(room.room_id().as_str()) else {
        return;
    };
    let command = Command::Pick {
        number,
        list: Some(annotation.event_id.to_string()),
    };
    queue(room, key, ev.event_id.to_string(), sender, Ok(command), st).await;
}

/// Queues a command for the router if its sender is a joined member.
async fn queue(
    room: Room,
    key: RoomKey,
    event_id: String,
    sender: UserId,
    command: Result<Command, ParseError>,
    st: &HandlerState,
) {
    let joined = match sender.as_str().try_into() {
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
    // The sync waits for this handler. Any chat message can be a number, and
    // a pick does not depend on who reads the room.
    let private = !matches!(command, Ok(Command::Pick { .. }))
        && in_time(is_private(&room)).await.unwrap_or_else(|e| {
            tracing::warn!(error = %e, "cannot check who can read a room");
            false
        });
    let incoming = Incoming {
        room: key,
        event_id,
        actor: Actor {
            is_bot_admin: st.filter.admins.contains(&sender),
            user: sender,
            power_level: power,
        },
        rules: rules_from_json(rules_raw.as_deref()),
        private,
        command,
    };
    // A closed channel means shutdown: drop the message. A full one makes
    // this handler, and with it the sync, wait: no command is dropped.
    tracing::debug!(event = %incoming.event_id, "queued a command");
    let incoming = match st.tx.try_send(incoming) {
        Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => return,
        Err(mpsc::error::TrySendError::Full(incoming)) => incoming,
    };
    tracing::warn!("the command queue is full; the sync waits for the router");
    let _ = st.tx.send(incoming).await;
}

/// Nobody but the bot and the sender can read the room, now or later: no other member,
/// entry by invitation only, end-to-end encryption, and history hidden from later members.
pub(crate) async fn is_private(room: &Room) -> matrix_sdk::Result<bool> {
    let closed = room.active_members_count() <= 2
        && matches!(room.join_rule(), Some(JoinRule::Invite))
        && room.encryption_state().is_encrypted()
        && matches!(
            room.history_visibility(),
            Some(HistoryVisibility::Joined | HistoryVisibility::Invited)
        );
    // The count comes from the last sync and can be old or missing.
    Ok(closed && room.members(RoomMemberships::ACTIVE).await?.len() <= 2)
}

#[cfg(test)]
mod tests {
    use matrix_sdk::ruma::{event_id, room_id};

    use super::*;

    fn ids(n: usize) -> (OwnedRoomId, OwnedEventId) {
        (
            room_id!("!r:example.org").to_owned(),
            OwnedEventId::try_from(format!("$e{n}")).unwrap(),
        )
    }

    #[test]
    fn pending_events_are_capped_oldest_first() {
        let now = Instant::now();
        let mut pending = PendingEvents::default();
        for n in 0..=PENDING_CAP {
            let (room, event) = ids(n);
            pending.insert(now, room, event);
        }
        let all = pending.in_rooms(now, |_| true);
        assert_eq!(all.len(), PENDING_CAP);
        assert_eq!(all[0].1, ids(1).1);
        assert_eq!(all[PENDING_CAP - 1].1, ids(PENDING_CAP).1);
    }

    #[test]
    fn pending_events_expire() {
        let start = Instant::now();
        let mut pending = PendingEvents::default();
        let (room, old) = ids(1);
        pending.insert(start, room.clone(), old);
        let later = start + Duration::from_secs(59);
        pending.insert(later, room, ids(2).1);
        assert_eq!(pending.in_rooms(later, |_| true).len(), 2);
        let expired = start + PENDING_TTL;
        let left = pending.in_rooms(expired, |_| true);
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].1, ids(2).1);
    }

    #[test]
    fn pending_events_filter_dedupe_and_remove() {
        let now = Instant::now();
        let mut pending = PendingEvents::default();
        let (room, event) = ids(1);
        pending.insert(now, room.clone(), event.clone());
        pending.insert(now, room.clone(), event.clone());
        let other = room_id!("!other:example.org");
        pending.insert(now, other.to_owned(), event_id!("$x").to_owned());
        assert_eq!(pending.in_rooms(now, |r| r == room).len(), 1);
        pending.remove(&room, &event);
        assert_eq!(pending.in_rooms(now, |_| true).len(), 1);
    }
}
