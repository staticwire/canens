// SPDX-License-Identifier: AGPL-3.0-or-later

//! The listener of the end-to-end test: a second Matrix account that creates
//! the encrypted room, joins the call as a participant that subscribes to
//! others, and measures the audio the bot publishes.

use std::collections::VecDeque;
use std::f64::consts::PI;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use futures_util::StreamExt;
use matrix_rtc_call_sdk::{CallEvent, LiveKitCall, LiveKitCallOptions};
use matrix_rtc_core::compat::MembershipFormat;
use matrix_rtc_transport::MediaStreamKind;
use matrix_sdk::encryption::EncryptionSettings;
use matrix_sdk::ruma::api::client::room::create_room::v3::Request as CreateRoomRequest;
use matrix_sdk::ruma::events::InitialStateEvent;
use matrix_sdk::ruma::events::room::history_visibility::{
    HistoryVisibility, RoomHistoryVisibilityEventContent,
};
use matrix_sdk::ruma::events::room::message::{
    MessageType, OriginalSyncRoomMessageEvent, RoomMessageEventContent,
};
use matrix_sdk::ruma::{OwnedUserId, UserId};
use matrix_sdk::{Client, Room, RoomMemberships};
use matrix_sdk_ui::sync_service::SyncService;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::{Instant, sleep, timeout, timeout_at};

/// The slot of a room's main call.
const SLOT_ID: &str = "m.call#room";
/// Length of the audio window the tone is measured over.
pub const WINDOW: Duration = Duration::from_secs(3);
/// How often the window is measured while audio arrives.
const MEASURE_EVERY: Duration = Duration::from_millis(500);
/// Longest wait for the bot's stream to start.
const STREAM_WAIT: Duration = Duration::from_secs(60);
/// Longest wait for a clean window of tone once the stream runs.
const TONE_WAIT: Duration = Duration::from_secs(45);
/// Longest wait for a member to show up in the roster after its stream began.
const ROSTER_WAIT: Duration = Duration::from_secs(5);
/// Longest silence of the frame stream before the track is fetched again.
const STALL: Duration = Duration::from_secs(5);
/// Power at 440 Hz must exceed power at 1000 Hz at least this many times.
pub const MIN_RATIO: f64 = 10.0;
/// Power at 440 Hz below this (full scale 1.0) is silence, not a tone.
const MIN_TONE_POWER: f64 = 1e-4;

/// Normalised power of `freq` in `samples` (Goertzel): a sine of amplitude
/// `a` at `freq` gives about `a * a / 4`, silence gives 0.
#[must_use]
pub fn goertzel_power(samples: &[f32], rate: u32, freq: f64) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    let coeff = 2.0 * (2.0 * PI * freq / f64::from(rate)).cos();
    let (mut s1, mut s2) = (0.0_f64, 0.0_f64);
    for &x in samples {
        let s0 = f64::from(x) + coeff * s1 - s2;
        s2 = s1;
        s1 = s0;
    }
    let power = s1 * s1 + s2 * s2 - coeff * s1 * s2;
    let n = samples.len() as f64;
    power / (n * n)
}

/// What a measured window of audio contains.
#[derive(Debug, Clone, Copy)]
pub struct Tone {
    pub at_440: f64,
    pub at_1000: f64,
}

impl Tone {
    /// Measures `samples` (mono, full scale 1.0).
    #[must_use]
    pub fn of(samples: &[f32], rate: u32) -> Self {
        Self {
            at_440: goertzel_power(samples, rate, 440.0),
            at_1000: goertzel_power(samples, rate, 1000.0),
        }
    }

    /// Whether this is the bot's 440 Hz tone: audible and `MIN_RATIO` times
    /// stronger than the reference frequency.
    #[must_use]
    pub fn is_tone(&self) -> bool {
        self.at_440 > MIN_TONE_POWER && self.at_440 >= MIN_RATIO * self.at_1000
    }
}

/// A logged-in, syncing account.
pub struct Listener {
    client: Client,
    _sync: SyncService,
}

impl Listener {
    /// Logs `user` in, bootstraps cross-signing and starts syncing.
    pub async fn login(homeserver: &str, user: &str, password: &str) -> Result<Self> {
        let client = Client::builder()
            .homeserver_url(homeserver)
            .with_encryption_settings(EncryptionSettings {
                auto_enable_cross_signing: true,
                ..EncryptionSettings::default()
            })
            .build()
            .await
            .context("building the listener client")?;
        client
            .matrix_auth()
            .login_username(user, password)
            .initial_device_display_name("canens e2e listener")
            .send()
            .await
            .context("logging the listener in")?;
        // MSC4153: media keys are accepted from cross-signed devices only.
        client
            .encryption()
            .wait_for_e2ee_initialization_tasks()
            .await;
        let sync = SyncService::builder(client.clone())
            .build()
            .await
            .context("building the sync service")?;
        sync.start().await;
        Ok(Self {
            client,
            _sync: sync,
        })
    }

    /// Creates an encrypted room and invites `bot`; no call slot is opened.
    pub async fn create_room(&self, bot: &UserId) -> Result<Room> {
        let mut request = CreateRoomRequest::new();
        request.invite = vec![bot.to_owned()];
        request.initial_state = vec![
            InitialStateEvent::with_empty_state_key(RoomHistoryVisibilityEventContent::new(
                HistoryVisibility::Shared,
            ))
            .to_raw_any(),
        ];
        let room = self
            .client
            .create_room(request)
            .await
            .context("creating the room")?;
        room.enable_encryption()
            .await
            .context("enabling encryption")?;
        Ok(room)
    }

    /// Waits until `user` has joined `room`.
    pub async fn wait_for_member(
        &self,
        room: &Room,
        user: &UserId,
        within: Duration,
    ) -> Result<()> {
        let deadline = Instant::now() + within;
        loop {
            let members = room.members(RoomMemberships::JOIN).await?;
            if members.iter().any(|m| m.user_id() == user) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("{user} did not join the room within {within:?}");
            }
            sleep(Duration::from_millis(500)).await;
        }
    }

    /// Starts collecting the notices that other users send to `room`.
    pub fn watch_notices(&self, room: &Room) -> Notices {
        let (tx, rx) = unbounded_channel();
        let own = self.client.user_id().map(ToOwned::to_owned);
        room.add_event_handler(move |event: OriginalSyncRoomMessageEvent| {
            let tx = tx.clone();
            let own = own.clone();
            async move {
                if let MessageType::Notice(notice) = event.content.msgtype
                    && own.as_deref() != Some(event.sender.as_ref())
                {
                    // The test may have stopped listening.
                    let _ = tx.send(notice.body);
                }
            }
        });
        Notices(rx)
    }

    /// Sends a plain text message.
    pub async fn say(&self, room: &Room, text: &str) -> Result<()> {
        room.send(RoomMessageEventContent::text_plain(text))
            .await
            .with_context(|| format!("sending {text:?}"))?;
        Ok(())
    }
}

/// Notices of a room, in the order they arrived.
pub struct Notices(UnboundedReceiver<String>);

impl Notices {
    /// Waits for a notice whose text is `text`.
    pub async fn wait_for(&mut self, text: &str, within: Duration) -> Result<()> {
        let deadline = Instant::now() + within;
        loop {
            match timeout_at(deadline, self.0.recv()).await {
                Err(_) => bail!("no notice {text:?} within {within:?}"),
                Ok(None) => bail!("the room stopped delivering messages"),
                Ok(Some(body)) if body == text => return Ok(()),
                Ok(Some(_)) => {}
            }
        }
    }
}

/// A joined call that subscribes to the media of the others.
pub struct Call {
    call: LiveKitCall,
    events: tokio::sync::broadcast::Receiver<CallEvent>,
}

impl Call {
    /// Joins the main call of `room` in the room-state format with
    /// `auto_subscribe: true`; the call is already open when the bot is in it.
    pub async fn join(room: &Room) -> Result<Self> {
        let call = LiveKitCall::join(
            room,
            LiveKitCallOptions {
                slot_id: SLOT_ID.to_owned(),
                auto_subscribe: true,
                format: MembershipFormat::RoomState,
                ..LiveKitCallOptions::default()
            },
        )
        .await
        .context("joining the call")?;
        let events = call.subscribe_call_events();
        Ok(Self { call, events })
    }

    /// Waits for a microphone stream of another member and returns the
    /// member and its user.
    pub async fn wait_for_stream(&mut self) -> Result<(String, OwnedUserId)> {
        let deadline = Instant::now() + STREAM_WAIT;
        loop {
            let event = match timeout_at(deadline, self.events.recv()).await {
                Err(_) => bail!("no stream started within {STREAM_WAIT:?}"),
                Ok(Err(RecvError::Lagged(_))) => continue,
                Ok(Err(RecvError::Closed)) => bail!("the call ended before a stream started"),
                Ok(Ok(event)) => event,
            };
            let CallEvent::StreamStarted {
                member_id,
                kind: MediaStreamKind::Microphone,
            } = event
            else {
                continue;
            };
            let Some(peer) = self.find_remote(&member_id).await else {
                continue;
            };
            let user = UserId::parse(&peer.user_id).context("parsing the streaming user")?;
            return Ok((member_id, user));
        }
    }

    /// The roster entry of `member_id`, which may trail the stream event.
    async fn find_remote(&self, member_id: &str) -> Option<matrix_rtc_call_sdk::Participant> {
        let deadline = Instant::now() + ROSTER_WAIT;
        loop {
            let found = self
                .call
                .participants()
                .into_iter()
                .find(|p| p.member_id == member_id && !p.is_local);
            if found.is_some() || Instant::now() >= deadline {
                return found;
            }
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Collects the audio of `member` until a `WINDOW` of it carries the
    /// 440 Hz tone, and returns that measurement.
    pub async fn hear_tone(&self, member: &str) -> Result<Tone> {
        let deadline = Instant::now() + TONE_WAIT;
        let mut window: VecDeque<f32> = VecDeque::new();
        let mut since_check = 0_usize;
        let mut last = None;
        while Instant::now() < deadline {
            let Some(track) = self.call.remote_track(member, MediaStreamKind::Microphone) else {
                sleep(Duration::from_millis(250)).await;
                continue;
            };
            let mut frames = track
                .audio_frames()
                .ok_or_else(|| anyhow!("the microphone track has no audio frames"))?;
            // A stalled or ended stream is fetched again.
            while let Ok(Some(frame)) = timeout(STALL, frames.next()).await {
                let rate = frame.sample_rate;
                let channels = frame.num_channels.max(1) as usize;
                let before = window.len();
                window.extend(frame.data.chunks(channels).map(|c| {
                    c.iter().map(|&s| f32::from(s) / 32768.0).sum::<f32>() / channels as f32
                }));
                since_check += window.len() - before;
                let need = (WINDOW.as_secs_f64() * f64::from(rate)) as usize;
                while window.len() > need {
                    window.pop_front();
                }
                let every = (MEASURE_EVERY.as_secs_f64() * f64::from(rate)) as usize;
                if window.len() == need && since_check >= every {
                    since_check = 0;
                    let tone = Tone::of(window.make_contiguous(), rate);
                    if tone.is_tone() {
                        return Ok(tone);
                    }
                    last = Some(tone);
                }
                if Instant::now() >= deadline {
                    break;
                }
            }
            sleep(Duration::from_millis(250)).await;
        }
        bail!("no {WINDOW:?} window of the 440 Hz tone arrived; last measurement {last:?}")
    }

    /// Waits until the member `member` has left the call.
    pub async fn wait_until_gone(&mut self, member: &str, within: Duration) -> Result<()> {
        let deadline = Instant::now() + within;
        loop {
            if !self
                .call
                .participants()
                .iter()
                .any(|p| p.member_id == member)
            {
                return Ok(());
            }
            match timeout_at(deadline, self.events.recv()).await {
                Err(_) => bail!("the bot was still in the call after {within:?}"),
                Ok(Err(RecvError::Closed)) => bail!("the call ended before the bot left"),
                Ok(Ok(CallEvent::ParticipantLeft { member_id, .. })) if member_id == member => {
                    return Ok(());
                }
                Ok(_) => {}
            }
        }
    }

    /// Hangs up.
    pub async fn leave(self) -> Result<()> {
        self.call.leave().await.context("leaving the call")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sine(freq: f64, amp: f64, rate: u32, seconds: f64) -> Vec<f32> {
        let n = (f64::from(rate) * seconds) as usize;
        (0..n)
            .map(|i| (amp * (2.0 * PI * freq * i as f64 / f64::from(rate)).sin()) as f32)
            .collect()
    }

    #[test]
    fn a_sine_is_strong_at_its_own_frequency_only() {
        let samples = sine(440.0, 0.5, 48_000, 3.0);
        let tone = Tone::of(&samples, 48_000);
        assert!((tone.at_440 - 0.0625).abs() < 0.001, "{tone:?}");
        assert!(tone.at_440 >= MIN_RATIO * tone.at_1000, "{tone:?}");
        assert!(tone.is_tone());
    }

    #[test]
    fn another_frequency_is_not_the_tone() {
        let tone = Tone::of(&sine(1000.0, 0.5, 48_000, 3.0), 48_000);
        assert!(!tone.is_tone(), "{tone:?}");
    }

    #[test]
    fn silence_and_nothing_are_not_the_tone() {
        assert!(!Tone::of(&vec![0.0; 144_000], 48_000).is_tone());
        assert!(!Tone::of(&[], 48_000).is_tone());
    }
}
