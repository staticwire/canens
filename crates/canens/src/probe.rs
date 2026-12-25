// SPDX-License-Identifier: AGPL-3.0-or-later

//! `canens probe`: resolves a link with the configured providers and plays
//! its first track for a few seconds through the real playback driver into a
//! sink that only measures levels. No audio is output or stored.

use std::fmt::Write as _;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use canens::config;
use canens::sources::{self, RegistrySource};
use canens_audio::{AudioSink, Driver, DriverEvent, FRAME_SAMPLES, Frame, SinkClosed};
use canens_core::{EntryId, PlayerEffect, PlayerInput, QueueEntry, Source, TrackRef, UserId};
use canens_providers::youtube::{MAX_AVAILABLE_WAIT, SIGN_IN_REQUIRED};
use canens_providers::{Item, ProviderError};
use time::OffsetDateTime;
use tokio::io::AsyncWriteExt as _;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until};
use url::Url;

/// Exit status when a bot check refused the probe; the link and the
/// code paths behind it were not tested.
pub const EXIT_BOT_CHECK: u8 = 3;

/// The source refused the probe with a bot check (it asks to sign in), so
/// nothing was played; this says nothing about whether playback works.
#[derive(Debug)]
pub struct BotCheck;

impl std::fmt::Display for BotCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(SIGN_IN_REQUIRED)
    }
}

impl std::error::Error for BotCheck {}

/// Default probe length in seconds.
pub const DEFAULT_SECONDS: u32 = 5;
/// Longest probe in seconds.
pub const MAX_SECONDS: u32 = 60;
/// Frames per second of audio (10 ms frames).
const FRAMES_PER_SECOND: u32 = 100;
/// Share of the expected frames that must arrive, in percent.
const MIN_FRAMES_PERCENT: u32 = 90;
/// The audio must be louder than this RMS level.
const MIN_RMS_DBFS: f64 = -60.0;
/// Full scale of a signed 16-bit sample.
const FULL_SCALE: f64 = 32_768.0;
/// Requester recorded on the probe's queue entry; never sent anywhere.
const PROBE_USER: &str = "@probe:localhost";

/// Levels measured by [`LevelSink`].
#[derive(Debug, Default, Clone, Copy)]
struct Levels {
    frames: u32,
    peak: i32,
    sum_squares: f64,
}

impl Levels {
    fn add(&mut self, frame: &Frame) {
        for &sample in frame.0.as_ref() {
            let s = i32::from(sample);
            self.peak = self.peak.max(s.abs());
            self.sum_squares += f64::from(s) * f64::from(s);
        }
        self.frames += 1;
    }

    fn peak_dbfs(&self) -> f64 {
        dbfs(f64::from(self.peak))
    }

    fn rms_dbfs(&self) -> f64 {
        let samples = f64::from(self.frames) * f64::from(u32::try_from(FRAME_SAMPLES).unwrap_or(0));
        if samples == 0.0 {
            return f64::NEG_INFINITY;
        }
        dbfs((self.sum_squares / samples).sqrt())
    }
}

fn dbfs(amplitude: f64) -> f64 {
    if amplitude <= 0.0 {
        f64::NEG_INFINITY
    } else {
        20.0 * (amplitude / FULL_SCALE).log10()
    }
}

fn format_db(value: f64) -> String {
    if value.is_finite() {
        format!("{value:.1} dBFS")
    } else {
        "-inf dBFS".to_owned()
    }
}

/// An audio sink that discards frames after measuring them. It measures at
/// most `target` frames and wakes `done` when it has them.
struct LevelSink {
    levels: Arc<Mutex<Levels>>,
    target: u32,
    done: Arc<Notify>,
}

#[async_trait]
impl AudioSink for LevelSink {
    async fn send(&mut self, frame: Frame) -> Result<(), SinkClosed> {
        let mut levels = self.levels.lock().unwrap_or_else(PoisonError::into_inner);
        if levels.frames < self.target {
            levels.add(&frame);
            if levels.frames == self.target {
                self.done.notify_one();
            }
        }
        Ok(())
    }
}

/// How playback ended.
enum Outcome {
    /// The sink received every expected frame.
    Complete,
    Ended,
    Failed(String),
    TimedOut(Duration),
    DriverGone,
}

/// Runs the probe; an error means the link does not play properly.
pub async fn run(config_path: &Path, input: &str, seconds: u32) -> Result<()> {
    let cfg =
        config::load_sources_from_process(Some(config_path)).context("loading configuration")?;
    let url = Url::parse(input).map_err(|_| anyhow!("not a valid URL"))?;
    let registry = Arc::new(sources::registry(&cfg));
    let provider = registry
        .find(&url)
        .ok_or_else(|| anyhow!("no enabled source handles this link"))?;

    let resolved = registry
        .resolve(&url, &sources::resolve_limits(&cfg))
        .await
        .map_err(|e| match e {
            ProviderError::SignInRequired => anyhow::Error::new(BotCheck),
            e => anyhow!("resolving failed: {e}"),
        })?;
    let Some(track) = first_ready(&resolved.items) else {
        bail!("the link has no playable tracks");
    };

    let mut out = String::new();
    let _ = writeln!(out, "provider:  {}", provider.id());
    if let Some(title) = &resolved.title {
        let _ = writeln!(out, "playlist:  {title}");
    }
    let _ = writeln!(out, "tracks:    {}", resolved.items.len());
    let _ = writeln!(out, "truncated: {}", resolved.truncated);
    describe_track(&mut out, &track);
    print(&out).await?;

    let expected = expected_frames(seconds, &track);
    let levels = Arc::new(Mutex::new(Levels::default()));
    let done = Arc::new(Notify::new());
    let sink = LevelSink {
        levels: Arc::clone(&levels),
        target: expected,
        done: Arc::clone(&done),
    };
    let budget = budget(&cfg, &track.source, seconds);
    let outcome = play(&cfg, registry, track, Box::new(sink), &done, budget).await?;

    let levels = *levels.lock().unwrap_or_else(PoisonError::into_inner);
    let mut out = String::new();
    let _ = writeln!(
        out,
        "frames:    {}/{expected} ({:.2} s)",
        levels.frames,
        f64::from(levels.frames) / f64::from(FRAMES_PER_SECOND)
    );
    let _ = writeln!(out, "peak:      {}", format_db(levels.peak_dbfs()));
    let _ = writeln!(out, "RMS:       {}", format_db(levels.rms_dbfs()));
    print(&out).await?;

    verdict(&levels, expected, &outcome)
}

/// Enough for the stream lookup, the first audio, the probe itself (in real
/// time for live streams) and one stall.
fn budget(cfg: &config::SourcesConfig, source: &Source, seconds: u32) -> Duration {
    let lookup = match source {
        Source::Youtube => cfg.youtube.stream_timeout + MAX_AVAILABLE_WAIT,
        _ => sources::HTTP_RESOLVE_TIMEOUT,
    };
    lookup
        + cfg.audio.start_timeout
        + cfg.audio.stall_timeout
        + Duration::from_secs(u64::from(seconds))
}

/// First track with a source. Albums can start with tracks that have no audio.
fn first_ready(items: &[Item]) -> Option<TrackRef> {
    items.iter().find_map(|item| match item {
        Item::Ready(track) => Some(track.clone()),
        Item::Unresolved { .. } => None,
    })
}

fn describe_track(out: &mut String, track: &TrackRef) {
    let unknown = "-";
    let _ = writeln!(
        out,
        "title:     {}",
        track.title.as_deref().unwrap_or(unknown)
    );
    let _ = writeln!(
        out,
        "artist:    {}",
        track.artist.as_deref().unwrap_or(unknown)
    );
    let duration = track
        .duration
        .map_or_else(|| unknown.to_owned(), format_duration);
    let _ = writeln!(out, "duration:  {duration}");
    let _ = writeln!(
        out,
        "live:      {}",
        if track.is_live { "yes" } else { "no" }
    );
}

fn format_duration(d: Duration) -> String {
    let secs = d.as_secs();
    let (h, m, s) = (secs / 3600, secs / 60 % 60, secs % 60);
    if h > 0 {
        format!("{h}:{m:02}:{s:02}")
    } else {
        format!("{m}:{s:02}")
    }
}

async fn print(text: &str) -> Result<()> {
    let mut stdout = tokio::io::stdout();
    stdout
        .write_all(text.as_bytes())
        .await
        .context("writing to stdout")?;
    stdout.flush().await.context("writing to stdout")
}

/// Plays `track` through a playback driver into `sink` until the sink has
/// its frames, the track ends or fails, or `budget` runs out.
async fn play(
    cfg: &config::SourcesConfig,
    registry: Arc<canens_providers::Registry>,
    track: TrackRef,
    sink: Box<dyn AudioSink>,
    done: &Notify,
    budget: Duration,
) -> Result<Outcome> {
    let entry = QueueEntry {
        id: EntryId(1),
        track,
        requested_by: UserId::parse(PROBE_USER).map_err(|e| anyhow!("{e}"))?,
        requested_at: OffsetDateTime::now_utc(),
    };
    let id = entry.id;
    let source = Arc::new(RegistrySource(registry));
    let (handle, mut events) = Driver::spawn(sources::driver_config(cfg), source, sink);
    handle.apply(vec![PlayerEffect::Start {
        entry,
        from: Duration::ZERO,
    }]);

    let deadline = Instant::now() + budget;
    let outcome = loop {
        tokio::select! {
            () = done.notified() => break Outcome::Complete,
            () = sleep_until(deadline) => break Outcome::TimedOut(budget),
            event = events.recv() => match event {
                Some(DriverEvent::Input(PlayerInput::Ended { entry })) if entry == id => {
                    break Outcome::Ended;
                }
                Some(DriverEvent::Input(PlayerInput::Failed { entry, reason })) if entry == id => {
                    break Outcome::Failed(reason);
                }
                Some(DriverEvent::SinkClosed { entry }) if entry == id => {
                    break Outcome::Failed("voice disconnected".to_owned());
                }
                Some(DriverEvent::IcyTitle { title, .. }) => {
                    print(&format!("now:       {title}\n")).await?;
                }
                Some(_) => {}
                None => break Outcome::DriverGone,
            },
        }
    };
    // The driver must not wait on a full event channel while it shuts down.
    drop(events);
    handle.shutdown().await;
    Ok(outcome)
}

/// Frames the probe waits for: `seconds` of audio, or the whole track when
/// it is known to be shorter (rounded up to whole frames).
fn expected_frames(seconds: u32, track: &TrackRef) -> u32 {
    let wanted = seconds * FRAMES_PER_SECOND;
    let Some(duration) = track.duration.filter(|d| !track.is_live && !d.is_zero()) else {
        return wanted;
    };
    let frame_ms = u128::from(1000 / FRAMES_PER_SECOND);
    let frames = duration.as_millis().div_ceil(frame_ms);
    u32::try_from(frames).map_or(wanted, |frames| frames.min(wanted))
}

/// Exit status of the probe: enough frames and audible audio.
fn verdict(levels: &Levels, expected: u32, outcome: &Outcome) -> Result<()> {
    let got = f64::from(levels.frames) / f64::from(FRAMES_PER_SECOND);
    let wanted = f64::from(expected) / f64::from(FRAMES_PER_SECOND);
    if u64::from(levels.frames) * 100 < u64::from(expected) * u64::from(MIN_FRAMES_PERCENT) {
        match outcome {
            Outcome::Failed(reason) if reason.contains(SIGN_IN_REQUIRED) => {
                return Err(anyhow::Error::new(BotCheck));
            }
            Outcome::Failed(reason) => bail!("playback failed after {got:.2} s: {reason}"),
            Outcome::Ended => bail!("the track ended after {got:.2} s of the {wanted:.0} s probe"),
            Outcome::TimedOut(budget) => bail!(
                "only {got:.2} s of audio arrived within {} s",
                budget.as_secs()
            ),
            Outcome::DriverGone => bail!("the playback driver stopped after {got:.2} s"),
            Outcome::Complete => bail!("only {got:.2} s of the {wanted:.0} s probe arrived"),
        }
    }
    let rms = levels.rms_dbfs();
    if rms.is_nan() || rms <= MIN_RMS_DBFS {
        bail!(
            "the audio is silent: RMS {} is not above {MIN_RMS_DBFS:.0} dBFS",
            format_db(rms)
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(value: i16) -> Frame {
        Frame(Box::new([value; FRAME_SAMPLES]))
    }

    #[test]
    fn budget_covers_the_wait_for_a_youtube_address() {
        let cfg = config::load_sources(None, &std::collections::HashMap::new()).unwrap();
        let play = cfg.audio.start_timeout + cfg.audio.stall_timeout + Duration::from_secs(5);
        assert_eq!(
            budget(&cfg, &Source::Youtube, 5),
            cfg.youtube.stream_timeout + Duration::from_mins(1) + play
        );
        assert_eq!(
            budget(&cfg, &Source::Http, 5),
            sources::HTTP_RESOLVE_TIMEOUT + play
        );
    }

    #[test]
    fn levels_of_a_square_wave() {
        let mut levels = Levels::default();
        levels.add(&frame(16_384));
        levels.add(&frame(-16_384));
        assert_eq!(levels.frames, 2);
        assert!((levels.peak_dbfs() - -6.02).abs() < 0.01);
        assert!((levels.rms_dbfs() - -6.02).abs() < 0.01);
    }

    #[test]
    fn silence_is_minus_infinity() {
        let mut levels = Levels::default();
        assert_eq!(levels.rms_dbfs(), f64::NEG_INFINITY);
        levels.add(&frame(0));
        assert_eq!(levels.peak_dbfs(), f64::NEG_INFINITY);
        assert_eq!(format_db(levels.rms_dbfs()), "-inf dBFS");
    }

    #[test]
    fn verdict_needs_enough_frames_and_level() {
        let mut loud = Levels::default();
        for _ in 0..90 {
            loud.add(&frame(1000));
        }
        assert!(verdict(&loud, 100, &Outcome::Complete).is_ok());
        let err = verdict(&loud, 101, &Outcome::Ended).unwrap_err();
        assert!(err.to_string().contains("ended"), "{err}");
        let err = verdict(&loud, 200, &Outcome::Failed("the stream stalled".into())).unwrap_err();
        assert!(err.to_string().contains("the stream stalled"), "{err}");
        let bot_check = Outcome::Failed(ProviderError::SignInRequired.to_string());
        let err = verdict(&loud, 200, &bot_check).unwrap_err();
        assert!(err.downcast_ref::<BotCheck>().is_some(), "{err}");
        assert_eq!(err.to_string(), SIGN_IN_REQUIRED);

        let mut quiet = Levels::default();
        for _ in 0..100 {
            quiet.add(&frame(10));
        }
        let err = verdict(&quiet, 100, &Outcome::Complete).unwrap_err();
        assert!(err.to_string().contains("silent"), "{err}");
    }

    #[tokio::test]
    async fn level_sink_stops_measuring_at_target() {
        let levels = Arc::new(Mutex::new(Levels::default()));
        let done = Arc::new(Notify::new());
        let mut sink = LevelSink {
            levels: Arc::clone(&levels),
            target: 2,
            done: Arc::clone(&done),
        };
        for _ in 0..3 {
            sink.send(frame(1)).await.unwrap();
        }
        done.notified().await;
        assert_eq!(levels.lock().unwrap().frames, 2);
    }

    fn track(duration: Option<Duration>, is_live: bool) -> TrackRef {
        TrackRef {
            source: canens_core::Source::Http,
            locator: "https://radio.example.org/".to_owned(),
            title: None,
            artist: None,
            duration,
            is_live,
            original_url: None,
        }
    }

    #[test]
    fn expected_frames_are_capped_by_a_short_track() {
        let secs = Duration::from_secs;
        assert_eq!(expected_frames(10, &track(None, false)), 1000);
        assert_eq!(expected_frames(10, &track(Some(secs(212)), false)), 1000);
        assert_eq!(expected_frames(10, &track(Some(secs(6)), false)), 600);
        // Rounded up to whole frames, so a full play always passes.
        assert_eq!(
            expected_frames(10, &track(Some(Duration::from_millis(6_201)), false)),
            621
        );
        // A live stream's duration says nothing about what can be played.
        assert_eq!(expected_frames(10, &track(Some(secs(6)), true)), 1000);
        assert_eq!(
            expected_frames(10, &track(Some(Duration::ZERO), false)),
            1000
        );
    }

    #[test]
    fn first_ready_passes_over_tracks_without_a_source() {
        let silent = Item::Unresolved {
            title: "Silent".to_owned(),
            artist: None,
            duration: None,
        };
        let wanted = track(None, true);
        let items = [
            silent.clone(),
            Item::Ready(wanted.clone()),
            Item::Ready(track(None, false)),
        ];
        assert_eq!(first_ready(&items), Some(wanted));
        assert_eq!(first_ready(&[silent]), None);
    }

    #[test]
    fn durations_are_formatted() {
        assert_eq!(format_duration(Duration::from_secs(19)), "0:19");
        assert_eq!(format_duration(Duration::from_secs(3725)), "1:02:05");
    }
}
