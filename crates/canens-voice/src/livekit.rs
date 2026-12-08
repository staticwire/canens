// SPDX-License-Identifier: AGPL-3.0-or-later
//! [`VoiceTransport`] over matrix-rust-rtc: joins a room's Element Call and
//! publishes one stereo audio track into it.
//!
//! # Runtime
//!
//! Calls run on the caller's tokio runtime; there is no dedicated voice
//! thread. The `LiveKitCall::join` future, `LiveKitCall` itself and the
//! `NativeAudioSource` are all `Send` (checked by compiling a
//! `tokio::spawn(LiveKitCall::join(..))` and `Send + Sync` bounds against
//! matrix-rust-rtc v0.6.1), and the per-call driver task below is spawned
//! with `tokio::spawn`, so the compiler keeps checking it. A `LocalSet` would
//! only be needed if a future release stopped being `Send`.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use canens_audio::{AudioSink, Frame, SinkClosed};
use canens_core::RoomKey;
use livekit::options::TrackPublishOptions;
use livekit::prelude::{LocalAudioTrack, LocalTrack, RtcAudioSource, TrackSource};
use livekit::webrtc::audio_source::AudioSourceOptions;
use livekit::webrtc::audio_source::native::NativeAudioSource;
use matrix_rtc_call::{CallEnd, CallStatus};
use matrix_rtc_call_sdk::{LiveKitCall, LiveKitCallOptions, Participant, open_slot};
use matrix_rtc_core::SlotEncryption;
use matrix_rtc_core::compat::room_state::translate_state_memberships;
use matrix_rtc_core::compat::{MembershipFormat, STATE_MEMBER_EVENT_TYPE, StateMemberEvent};
use matrix_sdk::Client;
use matrix_sdk::deserialized_responses::RawAnySyncOrStrippedState;
use matrix_sdk::ruma::RoomId;
use matrix_sdk::ruma::events::StateEventType;
use serde_json::Value;
use tokio::sync::{broadcast, oneshot};
use tokio::task::JoinHandle;

use crate::convert::{NUM_CHANNELS, to_audio_frame};
use crate::{TimedSink, VoiceError, VoiceEvent, VoiceSession, VoiceTransport};

/// The `MatrixRTC` slot of a room's main call.
const SLOT_ID: &str = "m.call#room";
/// Name of the published audio track.
const TRACK_NAME: &str = "canens";
/// Sample rate of the published track.
const SAMPLE_RATE: u32 = 48_000;
/// Internal queue of the audio source, in milliseconds.
const SOURCE_QUEUE_MS: u32 = 1000;
/// Capacity of a session's event channel.
const EVENT_CAPACITY: usize = 16;
/// How long a whole join may take before it fails.
const JOIN_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a join waits for the previous call of the room to finish leaving.
const LEAVE_WAIT: Duration = Duration::from_secs(5);

/// How the bot's call membership is signalled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallFormat {
    /// Element Call's `org.matrix.msc3401.call.member` room state.
    RoomState,
    /// `MSC4143` sticky membership events.
    Msc,
}

impl From<CallFormat> for MembershipFormat {
    fn from(format: CallFormat) -> Self {
        match format {
            CallFormat::RoomState => Self::RoomState,
            CallFormat::Msc => Self::Msc,
        }
    }
}

/// Joins Matrix calls through matrix-rust-rtc and `LiveKit`.
#[derive(Debug, Clone)]
pub struct LiveKitTransport {
    client: Client,
    format: CallFormat,
    /// The driver task of each room's latest call; it ends once the call has
    /// left, so a new join can wait for it.
    drivers: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
}

impl LiveKitTransport {
    /// Uses `client`, which must be logged in and syncing.
    #[must_use]
    pub fn new(client: Client, format: CallFormat) -> Self {
        Self {
            client,
            format,
            drivers: Arc::default(),
        }
    }

    fn joined_room(&self, room: &RoomKey) -> Result<matrix_sdk::Room, VoiceError> {
        let room_id = RoomId::parse(room.as_str()).map_err(|_| VoiceError::NotInRoom)?;
        self.client
            .get_room(&room_id)
            .filter(|room| room.state() == matrix_sdk::RoomState::Joined)
            .ok_or(VoiceError::NotInRoom)
    }

    /// Waits, for a short time, until the room's previous call has left.
    async fn await_previous_leave(&self, room: &RoomKey) {
        let previous = self
            .drivers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(room.as_str());
        if let Some(previous) = previous
            && tokio::time::timeout(LEAVE_WAIT, previous).await.is_err()
        {
            tracing::warn!(room = room.as_str(), "the previous call is still leaving");
        }
    }

    /// The join itself, without a deadline.
    async fn join_call(&self, room: &RoomKey) -> Result<Box<dyn VoiceSession>, VoiceError> {
        let joined = self.joined_room(room)?;
        self.await_previous_leave(room).await;
        let own_user = self
            .client
            .user_id()
            .ok_or_else(|| VoiceError::Failed("the bot is not logged in".to_owned()))?
            .to_string();
        let options = LiveKitCallOptions {
            slot_id: SLOT_ID.to_owned(),
            auto_subscribe: false,
            format: self.format.into(),
            ..LiveKitCallOptions::default()
        };
        let call = match LiveKitCall::join(&joined, options.clone()).await {
            Ok(call) => call,
            Err(err) if self.format == CallFormat::Msc && slot_is_closed(&err.to_string()) => {
                self.start_call(&joined, room).await?;
                // The opened slot reaches the sync feeder a moment later.
                let mut attempt = 1;
                loop {
                    match LiveKitCall::join(&joined, options.clone()).await {
                        Ok(call) => break call,
                        Err(err)
                            if attempt < SLOT_JOIN_ATTEMPTS && slot_is_closed(&err.to_string()) =>
                        {
                            attempt += 1;
                            tokio::time::sleep(SLOT_JOIN_PAUSE).await;
                        }
                        Err(err) => {
                            tracing::warn!(room = room.as_str(), error = %err, "joining the call failed");
                            return Err(join_error(&err.to_string()));
                        }
                    }
                }
            }
            Err(err) => {
                tracing::warn!(room = room.as_str(), error = %err, "joining the call failed");
                return Err(join_error(&err.to_string()));
            }
        };

        let source = NativeAudioSource::new(
            AudioSourceOptions::default(),
            SAMPLE_RATE,
            NUM_CHANNELS,
            SOURCE_QUEUE_MS,
        );
        let track =
            LocalAudioTrack::create_audio_track(TRACK_NAME, RtcAudioSource::Native(source.clone()));
        let local = call.session().room().local_participant();
        let shared = Arc::new(Shared {
            open: AtomicBool::new(true),
            participants: AtomicUsize::new(count_others(&call.participants(), &own_user)),
            events: broadcast::channel(EVENT_CAPACITY).0,
        });
        let (leave_tx, leave_rx) = oneshot::channel();
        // From here on the driver owns the call, so a join that fails or is
        // cancelled still leaves: dropping the session ends the driver.
        let driver = tokio::spawn(drive(
            call,
            own_user,
            room.clone(),
            Arc::clone(&shared),
            leave_rx,
        ));
        self.drivers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(room.as_str().to_owned(), driver);
        let session = LiveKitSession {
            source,
            shared,
            leave: Some(leave_tx),
        };
        let published = local
            .publish_track(
                LocalTrack::Audio(track),
                TrackPublishOptions {
                    source: TrackSource::Microphone,
                    ..Default::default()
                },
            )
            .await;
        if let Err(err) = published {
            tracing::warn!(room = room.as_str(), error = %err, "publishing audio failed");
            if let Err(err) = Box::new(session).leave().await {
                tracing::warn!(room = room.as_str(), error = %err, "leaving after a failed publish");
            }
            return Err(VoiceError::Failed(
                "could not publish audio into the call".to_owned(),
            ));
        }
        Ok(Box::new(session))
    }

    /// Opens the room's call slot; the join that found it closed is retried.
    async fn start_call(
        &self,
        joined: &matrix_sdk::Room,
        room: &RoomKey,
    ) -> Result<(), VoiceError> {
        let encrypted = joined
            .latest_encryption_state()
            .await
            .map_err(|err| {
                tracing::warn!(room = room.as_str(), error = %err, "reading the encryption state failed");
                VoiceError::Failed("could not connect to the call".to_owned())
            })?
            .is_encrypted();
        let encryption = encrypted.then(|| SlotEncryption {
            encryption_type: "m.per_member".to_owned(),
            extra: std::collections::BTreeMap::default(),
        });
        open_slot(&self.client, room.as_str(), SLOT_ID, "m.call", encryption)
            .await
            .map_err(|err| {
                tracing::warn!(room = room.as_str(), error = %err, "opening the call failed");
                open_slot_error(&err.to_string())
            })
    }
}

#[async_trait]
impl VoiceTransport for LiveKitTransport {
    async fn join(&self, room: &RoomKey) -> Result<Box<dyn VoiceSession>, VoiceError> {
        tokio::time::timeout(JOIN_TIMEOUT, self.join_call(room))
            .await
            .unwrap_or_else(|_| {
                tracing::warn!(room = room.as_str(), "joining the call timed out");
                Err(VoiceError::Failed(
                    "could not connect to the call; try again later".to_owned(),
                ))
            })
    }

    async fn members_in_call(&self, room: &RoomKey) -> Option<usize> {
        if self.format == CallFormat::Msc {
            return None;
        }
        let joined = self.joined_room(room).ok()?;
        let own_user = self.client.user_id()?.to_string();
        let raw = joined
            .get_state_events(StateEventType::from(STATE_MEMBER_EVENT_TYPE))
            .await
            .map_err(|err| {
                tracing::warn!(room = room.as_str(), error = %err, "reading call members failed");
            })
            .ok()?;
        let events: Vec<Value> = raw
            .iter()
            .filter_map(|event| {
                let json = match event {
                    RawAnySyncOrStrippedState::Sync(raw) => raw.json().get(),
                    RawAnySyncOrStrippedState::Stripped(raw) => raw.json().get(),
                };
                serde_json::from_str(json).ok()
            })
            .collect();
        Some(count_call_members(&events, &own_user, now_ms()))
    }
}

/// State shared by a session and its driver task.
#[derive(Debug)]
struct Shared {
    /// Cleared once the call ended or was left; the sink then refuses frames.
    open: AtomicBool,
    participants: AtomicUsize,
    events: broadcast::Sender<VoiceEvent>,
}

type LeaveReply = oneshot::Sender<Result<(), VoiceError>>;

/// A joined call; the `LiveKitCall` itself lives in the driver task.
struct LiveKitSession {
    source: NativeAudioSource,
    shared: Arc<Shared>,
    leave: Option<oneshot::Sender<LeaveReply>>,
}

impl fmt::Debug for LiveKitSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LiveKitSession")
            .field("shared", &self.shared)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl VoiceSession for LiveKitSession {
    fn audio_sink(&self) -> Box<dyn AudioSink> {
        Box::new(TimedSink::new(LiveKitSink {
            source: self.source.clone(),
            shared: Arc::clone(&self.shared),
        }))
    }

    fn participants(&self) -> usize {
        self.shared.participants.load(Ordering::Relaxed)
    }

    fn events(&self) -> broadcast::Receiver<VoiceEvent> {
        self.shared.events.subscribe()
    }

    async fn leave(mut self: Box<Self>) -> Result<(), VoiceError> {
        let Some(leave) = self.leave.take() else {
            return Ok(());
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        if leave.send(reply_tx).is_err() {
            // The driver is gone, so the call already left.
            return Ok(());
        }
        reply_rx.await.unwrap_or(Ok(()))
    }
}

/// Feeds frames into the published track.
struct LiveKitSink {
    source: NativeAudioSource,
    shared: Arc<Shared>,
}

impl fmt::Debug for LiveKitSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LiveKitSink").finish_non_exhaustive()
    }
}

#[async_trait]
impl AudioSink for LiveKitSink {
    async fn send(&mut self, frame: Frame) -> Result<(), SinkClosed> {
        if !self.shared.open.load(Ordering::Relaxed) {
            return Err(SinkClosed);
        }
        self.source
            .capture_frame(&to_audio_frame(&frame))
            .await
            .map_err(|_| SinkClosed)
    }
}

/// Owns the call: reports roster and status changes, and leaves when the
/// session asks or is dropped.
async fn drive(
    mut call: LiveKitCall,
    own_user: String,
    room: RoomKey,
    shared: Arc<Shared>,
    mut leave_rx: oneshot::Receiver<LeaveReply>,
) {
    let mut roster = call.subscribe_participants();
    let mut status = call.subscribe_status();
    let mut live = true;
    if let CallStatus::Ended { reason } = &*status.borrow_and_update() {
        live = end(&shared, end_reason(reason));
    }
    roster.borrow_and_update();

    let reply = loop {
        tokio::select! {
            request = &mut leave_rx => break request.ok(),
            changed = roster.changed(), if live => {
                if changed.is_err() {
                    live = end(&shared, CONNECTION_LOST);
                    continue;
                }
                let n = count_others(&roster.borrow_and_update(), &own_user);
                if shared.participants.swap(n, Ordering::Relaxed) != n {
                    // Nobody listening is fine.
                    let _ = shared.events.send(VoiceEvent::Participants(n));
                }
            }
            changed = status.changed(), if live => {
                if changed.is_err() {
                    live = end(&shared, CONNECTION_LOST);
                } else if let CallStatus::Ended { reason } = &*status.borrow_and_update() {
                    live = end(&shared, end_reason(reason));
                }
            }
            event = call.events().recv(), if live => {
                if event.is_none() {
                    live = end(&shared, CONNECTION_LOST);
                }
            }
        }
    };

    // Leaving emits no event; the sink closes with it.
    shared.open.store(false, Ordering::Relaxed);
    let result = call.leave().await.map_err(|err| {
        tracing::warn!(room = room.as_str(), error = %err, "leaving the call failed");
        VoiceError::Failed("could not leave the call cleanly".to_owned())
    });
    if let Some(reply) = reply {
        // The session may have stopped waiting; nothing else to tell.
        let _ = reply.send(result);
    } else {
        tracing::debug!(room = room.as_str(), "session dropped; left the call");
    }
}

/// Joins tried after opening a slot, until its state is visible.
const SLOT_JOIN_ATTEMPTS: u32 = 3;
/// Pause between those joins.
const SLOT_JOIN_PAUSE: std::time::Duration = std::time::Duration::from_secs(1);

const CONNECTION_LOST: &str = "lost the connection to the call";

/// Closes the sink and reports the end; returns the new liveness (`false`).
fn end(shared: &Shared, reason: &str) -> bool {
    shared.open.store(false, Ordering::Relaxed);
    let _ = shared.events.send(VoiceEvent::Ended {
        reason: reason.to_owned(),
    });
    false
}

/// A user-safe description of why the call ended.
fn end_reason(end: &CallEnd) -> &'static str {
    match end {
        CallEnd::SlotClosed => "the call was closed",
        CallEnd::ConnectionClosed { .. } => CONNECTION_LOST,
        _ => "the call ended",
    }
}

/// Participants other than the bot (any of its devices).
fn count_others(participants: &[Participant], own_user: &str) -> usize {
    participants
        .iter()
        .filter(|p| !p.is_local && p.user_id != own_user)
        .count()
}

/// Maps the text of a failed `LiveKitCall::join` to a user-safe error.
///
/// matrix-rust-rtc flattens most failures into strings, so the Matrix error
/// code in the text is all there is to go on. A homeserver that refuses
/// delayed events also answers `M_FORBIDDEN`, but upstream degrades that
/// case instead of failing, and its text names delayed events.
fn join_error(text: &str) -> VoiceError {
    if text.contains("M_FORBIDDEN") && !text.contains("delayed event") {
        VoiceError::Forbidden
    } else if text.contains("advertises no usable")
        || text.contains("publishes on no LiveKit focus")
    {
        VoiceError::NoFocus
    } else if text.contains("is not open in this room") {
        VoiceError::Failed("no call is open in this room".to_owned())
    } else {
        VoiceError::Failed("could not connect to the call".to_owned())
    }
}

/// Whether the text of a failed join says the room's slot is closed.
fn slot_is_closed(text: &str) -> bool {
    text.contains("is not open in this room")
}

/// Maps the text of a failed `open_slot` to a user-safe error.
fn open_slot_error(text: &str) -> VoiceError {
    if text.contains("M_FORBIDDEN") {
        VoiceError::SlotForbidden
    } else {
        VoiceError::Failed("could not open a call in this room".to_owned())
    }
}

/// Counts live room-state call memberships of users other than `own_user` in
/// the room's main call; `events` are whole `org.matrix.msc3401.call.member`
/// state events.
///
/// Expiry, leaves (empty content) and malformed memberships follow
/// matrix-rust-rtc's own reading of the format.
fn count_call_members(events: &[Value], own_user: &str, now_ms: u64) -> usize {
    let events: Vec<StateMemberEvent> = events.iter().filter_map(state_member_event).collect();
    translate_state_memberships(&events, now_ms)
        .iter()
        .filter(|m| m.sender != own_user)
        .filter(|m| m.content.get("slot_id").and_then(Value::as_str) == Some(SLOT_ID))
        .count()
}

/// The fields of a raw state event that the upstream translation needs.
fn state_member_event(event: &Value) -> Option<StateMemberEvent> {
    let text = |key: &str| event.get(key).and_then(Value::as_str).map(str::to_owned);
    Some(StateMemberEvent {
        event_id: text("event_id"),
        sender: text("sender")?,
        state_key: text("state_key")?,
        origin_server_ts: event.get("origin_server_ts").and_then(Value::as_u64)?,
        content: event.get("content")?.clone(),
    })
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const NOW: u64 = 1_800_000_000_000;
    const BOT: &str = "@canens:example.org";

    fn member(sender: &str, device: &str, content: &Value) -> Value {
        json!({
            "type": STATE_MEMBER_EVENT_TYPE,
            "event_id": format!("$ev-{sender}-{device}"),
            "sender": sender,
            "state_key": format!("_{sender}_{device}_m.call"),
            "origin_server_ts": NOW - 60_000,
            "content": content,
        })
    }

    fn join(device: &str) -> Value {
        json!({
            "application": "m.call",
            "call_id": "",
            "scope": "m.room",
            "device_id": device,
            "created_ts": NOW - 60_000,
            "expires": 3_600_000,
            "focus_active": { "type": "livekit", "focus_selection": "oldest_membership" },
            "foci_preferred": [{
                "type": "livekit",
                "livekit_alias": "!room:example.org",
                "livekit_service_url": "https://livekit.example.org"
            }],
        })
    }

    #[test]
    fn call_member_counting() {
        let mut expired = join("OLD");
        expired["created_ts"] = json!(NOW - 7_200_000);
        let events = [
            member("@alice:example.org", "A1", &join("A1")),
            member("@alice:example.org", "A2", &join("A2")),
            member("@bob:example.org", "B1", &json!({})),
            member("@carol:example.org", "OLD", &expired),
            member(BOT, "BOTDEV", &join("BOTDEV")),
            member("@dave:example.org", "D1", &join("D1")),
        ];

        assert_eq!(count_call_members(&events, BOT, NOW), 3);
    }

    #[test]
    fn call_member_counting_ignores_other_calls_and_junk() {
        let mut other_call = join("E1");
        other_call["call_id"] = json!("standup");
        let events = [
            member("@erin:example.org", "E1", &other_call),
            json!({ "type": STATE_MEMBER_EVENT_TYPE, "content": join("X") }),
            json!("not an object"),
        ];

        assert_eq!(count_call_members(&events, BOT, NOW), 0);
        assert_eq!(count_call_members(&[], BOT, NOW), 0);
    }

    #[test]
    fn forbidden_maps_to_voice_error() {
        let forbidden = "the join was refused: the server returned an error: \
                         [403 / M_FORBIDDEN] You don't have permission to post that to the room. \
                         user_level (0) < send_level (50)";
        assert!(matches!(join_error(forbidden), VoiceError::Forbidden));
        let signalling = format!("MatrixRTC signalling failed: {forbidden}");
        assert!(matches!(join_error(&signalling), VoiceError::Forbidden));
    }

    #[test]
    fn missing_focus_maps_to_no_focus() {
        for text in [
            "MatrixRTC signalling failed: the homeserver advertises no usable livekit transport",
            "MatrixRTC signalling failed: the homeserver advertises no usable m.livekit transport",
            "MatrixRTC signalling failed: the joined call publishes on no LiveKit focus",
        ] {
            assert!(matches!(join_error(text), VoiceError::NoFocus), "{text}");
        }
    }

    #[test]
    fn other_join_errors_stay_user_safe() {
        let text = "token exchange with https://livekit.example.org/sfu/get failed: \
                    401 token=secret";
        let VoiceError::Failed(message) = join_error(text) else {
            panic!("expected Failed");
        };
        assert_eq!(message, "could not connect to the call");
        assert!(!message.contains("http"));
        assert!(!message.contains("secret"));
        // A refused delayed event is not a power-level problem.
        let delayed = "delayed events not supported by the homeserver: \
                       [403 / M_FORBIDDEN] Sending delayed events has been disallowed";
        assert!(matches!(join_error(delayed), VoiceError::Failed(_)));
    }

    #[test]
    fn open_slot_errors_map_to_voice_errors() {
        let forbidden = "MatrixRTC signalling failed: the server returned an error: \
                         [403 / M_FORBIDDEN] You don't have permission to post that to the room.";
        assert!(matches!(
            open_slot_error(forbidden),
            VoiceError::SlotForbidden
        ));
        let other = "MatrixRTC signalling failed: timed out https://hs.example.org token=secret";
        let VoiceError::Failed(message) = open_slot_error(other) else {
            panic!("expected Failed");
        };
        assert!(!message.contains("secret"));
        assert!(slot_is_closed(
            "slot 'm.call#room' is not open in this room"
        ));
        assert!(!slot_is_closed("M_FORBIDDEN"));
    }

    #[test]
    fn end_reasons_are_user_safe() {
        assert_eq!(end_reason(&CallEnd::SlotClosed), "the call was closed");
        assert_eq!(end_reason(&CallEnd::Left), "the call ended");
    }
}
