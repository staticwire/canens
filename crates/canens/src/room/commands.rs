// SPDX-License-Identifier: AGPL-3.0-or-later

//! What each chat command does to a room.

use std::time::Duration;

use canens_core::{
    Actor, Command, PERMS_EVENT_TYPE, PermOp, PlayerError, PlayerInput, PlayerState,
    QUEUE_PAGE_SIZE, RemoveSpec, Reply, RoomRules, SettingError, TrackRef, TrackView, UserId,
    check, help, parse_perm_args, queue_page, required, sanitize_title, validate_setting,
};
use canens_providers::ResolveLimits;
use canens_store::StoreError;

use super::actor::RoomActor;
use super::ports::RulesWriteError;
use super::resolver::{Job, Placement, Request};

/// Turns a player result into a reply.
fn done_or(result: Result<(), PlayerError>) -> Reply {
    match result {
        Ok(()) => Reply::Done,
        Err(e) => Reply::Failed(e.to_string()),
    }
}

/// A store failure as users see it; details go to the log.
fn store_failure(e: &StoreError, what: &str) -> Reply {
    match e {
        StoreError::Limit { .. } | StoreError::InvalidName => Reply::Failed(e.to_string()),
        _ => {
            tracing::warn!(error = %e, "{what} failed");
            Reply::Failed(format!("{what} failed; try again later"))
        }
    }
}

fn format_duration(d: Duration) -> String {
    let s = d.as_secs();
    format!("{}:{:02}", s / 60, s % 60)
}

/// The stricter of two optional limits (`None` = unlimited).
fn stricter(a: Option<Duration>, b: Option<Duration>) -> Option<Duration> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

impl RoomActor {
    /// Runs one chat command and answers it.
    pub(super) async fn command(
        &mut self,
        event_id: &str,
        actor: &Actor,
        rules: &RoomRules,
        command: Command,
    ) {
        let need = match required(&command, &self.queue, &actor.user) {
            Ok(need) => need,
            Err(e) => {
                self.reply(event_id, Reply::Failed(e.to_string())).await;
                return;
            }
        };
        if let Err(denied) = check(actor, &need, rules) {
            self.reply(event_id, Reply::Failed(denied.to_string()))
                .await;
            return;
        }
        if let Some(reply) = self.execute(event_id, actor, rules, command).await {
            self.reply(event_id, reply).await;
        }
    }

    /// Carries out a permitted command. `None` means the answer comes later.
    async fn execute(
        &mut self,
        event_id: &str,
        actor: &Actor,
        rules: &RoomRules,
        command: Command,
    ) -> Option<Reply> {
        let reply = match command {
            Command::Play(input) => {
                return self
                    .enqueue(event_id, actor, Placement::Back, Request::Link(input))
                    .await;
            }
            Command::PlayNext(input) => {
                return self
                    .enqueue(event_id, actor, Placement::Next, Request::Link(input))
                    .await;
            }
            Command::PlayNow(input) => {
                return self
                    .enqueue(event_id, actor, Placement::Now, Request::Link(input))
                    .await;
            }
            Command::Load(name) => {
                let request = Request::Playlist {
                    owner: actor.user.clone(),
                    name,
                };
                return self
                    .enqueue(event_id, actor, Placement::Back, request)
                    .await;
            }
            Command::Pause => done_or(self.feed(PlayerInput::Pause).await),
            Command::Resume => done_or(self.feed(PlayerInput::Resume).await),
            Command::Seek(to) => done_or(self.feed(PlayerInput::Seek(to)).await),
            Command::Skip(_)
            | Command::Previous
            | Command::Queue(_)
            | Command::Remove(_)
            | Command::Move(..)
            | Command::Swap(..)
            | Command::Shuffle
            | Command::Reverse
            | Command::Clear
            | Command::Repeat(_)
            | Command::History => self.queue_command(command).await,
            Command::Stop => {
                // Stop never fails.
                let _ = self.feed(PlayerInput::Stop).await;
                self.queue.stop();
                self.icy = None;
                self.leave_call().await;
                Reply::Done
            }
            Command::Join => self.join().await,
            Command::Leave => {
                if self.in_call() {
                    self.leave_call().await;
                    // Without a driver there is nothing to carry out.
                    let _ = self.player.handle(&mut self.queue, PlayerInput::Stop);
                    Reply::Done
                } else {
                    Reply::Failed("the bot is not in a call".to_owned())
                }
            }
            Command::Volume(None) => Reply::Volume(self.player.volume()),
            Command::Volume(Some(v)) => done_or(self.feed(PlayerInput::SetVolume(v)).await),
            Command::NowPlaying => self.now_playing(),
            Command::Save(name) => self.save(&actor.user, &name).await,
            Command::Playlists => match self.deps.store.list_playlists(&actor.user).await {
                Ok(list) => Reply::Playlists(list),
                Err(e) => store_failure(&e, "listing playlists"),
            },
            Command::DelPlaylist(name) => {
                match self.deps.store.delete_playlist(&actor.user, &name).await {
                    Ok(true) => Reply::Done,
                    Ok(false) => Reply::Failed(format!(
                        "you have no playlist named \"{}\"",
                        sanitize_title(&name)
                    )),
                    Err(e) => store_failure(&e, "deleting the playlist"),
                }
            }
            Command::Settings(key, value) => self.settings(key, value),
            Command::Perm(args) => self.perm(rules, &args).await,
            Command::Help(topic) => Reply::Help(help(topic.as_deref(), &self.prefix())),
        };
        Some(reply)
    }

    /// Commands that show or change the queue.
    async fn queue_command(&mut self, command: Command) -> Reply {
        match command {
            Command::Skip(None) => {
                self.queue.skip_current();
                self.queue_changed().await
            }
            Command::Skip(Some(pos)) => match self.queue.skip_to(pos) {
                Ok(()) => self.queue_changed().await,
                Err(e) => Reply::Failed(e.to_string()),
            },
            Command::Previous => match self.queue.previous() {
                Ok(()) => self.queue_changed().await,
                Err(e) => Reply::Failed(e.to_string()),
            },
            Command::Queue(page) => Reply::Queue(queue_page(
                &self.queue,
                self.player.position(),
                page.unwrap_or(1),
            )),
            Command::Remove(spec) => self.remove(spec).await,
            Command::Move(from, to) => match self.queue.move_entry(from, to) {
                Ok(()) => self.queue_changed().await,
                Err(e) => Reply::Failed(e.to_string()),
            },
            Command::Swap(a, b) => match self.queue.swap(a, b) {
                Ok(()) => self.queue_changed().await,
                Err(e) => Reply::Failed(e.to_string()),
            },
            Command::Shuffle => {
                self.queue.shuffle(&mut rand::rng());
                self.queue_changed().await
            }
            Command::Reverse => {
                self.queue.reverse();
                self.queue_changed().await
            }
            Command::Clear => {
                self.queue.clear();
                self.queue_changed().await
            }
            Command::Repeat(mode) => {
                self.queue.set_repeat(mode);
                Reply::Done
            }
            Command::History => {
                let skip = self.queue.history().count().saturating_sub(QUEUE_PAGE_SIZE);
                Reply::History(
                    self.queue
                        .history()
                        .skip(skip)
                        .map(TrackView::from_entry)
                        .collect(),
                )
            }
            _ => Reply::Failed("this command does not change the queue".to_owned()),
        }
    }

    /// Hands a link or playlist to the resolver; the reply follows when it
    /// is resolved.
    async fn enqueue(
        &mut self,
        event_id: &str,
        actor: &Actor,
        placement: Placement,
        request: Request,
    ) -> Option<Reply> {
        if let Err(e) = self.ensure_call().await {
            return Some(Reply::Failed(e));
        }
        let effective = self.deps.limits.effective(&self.settings);
        let job = Job {
            event_id: event_id.to_owned(),
            user: actor.user.clone(),
            placement,
            request,
            limits: ResolveLimits {
                max_tracks: self
                    .deps
                    .resolve
                    .max_tracks
                    .min(effective.max_from_playlist),
                max_track_duration: stricter(
                    self.deps.resolve.max_track_duration,
                    effective.max_track_duration,
                ),
            },
        };
        if self.resolver.jobs.send(job).is_err() {
            tracing::error!(room = %self.room.as_str(), "the resolver task is gone");
            return Some(Reply::Failed(
                "the bot cannot resolve links right now".to_owned(),
            ));
        }
        None
    }

    /// Lets the player react to a changed queue.
    async fn queue_changed(&mut self) -> Reply {
        done_or(self.feed(PlayerInput::QueueChanged).await)
    }

    async fn join(&mut self) -> Reply {
        if let Err(e) = self.ensure_call().await {
            return Reply::Failed(e);
        }
        let has_tracks = self.queue.current().is_some() || self.queue.len_upcoming() > 0;
        if has_tracks && *self.player.state() == PlayerState::Idle {
            // Play never fails.
            let _ = self.feed(PlayerInput::Play).await;
        }
        Reply::Done
    }

    fn now_playing(&self) -> Reply {
        let Some(entry) = self.queue.current() else {
            return Reply::Failed(PlayerError::NothingPlaying.to_string());
        };
        Reply::NowPlaying {
            track: TrackView::from_entry(entry),
            at: self.player.position(),
            paused: self.paused(),
            icy: self.current_icy(),
        }
    }

    async fn remove(&mut self, spec: RemoveSpec) -> Reply {
        let removed = match spec {
            RemoveSpec::Pos(pos) => self.queue.remove_positions(pos, pos),
            RemoveSpec::Range(from, to) => self.queue.remove_positions(from, to),
            RemoveSpec::User(user) => Ok(self.queue.remove_by_user(&user)),
            RemoveSpec::Dupes => Ok(self.queue.remove_dupes()),
        };
        match removed {
            Ok(removed) if removed.is_empty() => {
                Reply::Failed("no tracks matched; nothing was removed".to_owned())
            }
            Ok(removed) => {
                let n = removed.len();
                if let Reply::Failed(e) = self.queue_changed().await {
                    return Reply::Failed(e);
                }
                let noun = if n == 1 { "track" } else { "tracks" };
                Reply::Notice(format!("Removed {n} {noun}."))
            }
            Err(e) => Reply::Failed(e.to_string()),
        }
    }

    async fn save(&self, owner: &UserId, name: &str) -> Reply {
        let tracks: Vec<TrackRef> = self
            .queue
            .current()
            .into_iter()
            .chain(self.queue.upcoming())
            .map(|e| e.track.clone())
            .collect();
        if tracks.is_empty() {
            return Reply::Failed("the queue is empty; there is nothing to save".to_owned());
        }
        match self.deps.store.save_playlist(owner, name, &tracks).await {
            Ok(()) => Reply::Notice(format!(
                "Saved {} tracks as \"{}\".",
                tracks.len(),
                sanitize_title(name)
            )),
            Err(e) => store_failure(&e, "saving the playlist"),
        }
    }

    /// The command prefix in force in this room.
    fn prefix(&self) -> String {
        self.settings
            .prefix
            .clone()
            .unwrap_or_else(|| self.deps.playback.prefix.clone())
    }

    fn settings_pairs(&self) -> Vec<(String, String)> {
        let effective = self.deps.limits.effective(&self.settings);
        let unlimited = || "unlimited".to_owned();
        vec![
            ("prefix".to_owned(), self.prefix()),
            (
                "volume".to_owned(),
                self.settings
                    .default_volume
                    .unwrap_or(self.deps.playback.default_volume)
                    .to_string(),
            ),
            ("max_queue".to_owned(), effective.max_queue.to_string()),
            (
                "max_per_user".to_owned(),
                effective
                    .max_per_user
                    .map_or_else(unlimited, |n| n.to_string()),
            ),
            (
                "max_track_duration".to_owned(),
                effective
                    .max_track_duration
                    .map_or_else(unlimited, format_duration),
            ),
        ]
    }

    fn settings(&mut self, key: Option<String>, value: Option<String>) -> Reply {
        match (key, value) {
            (Some(key), Some(value)) => match validate_setting(&key, &value, &self.deps.limits) {
                Ok(change) => {
                    change.apply(&mut self.settings);
                    self.settings_tx.send_replace(self.settings.clone());
                    Reply::Done
                }
                Err(e) => Reply::Failed(e.to_string()),
            },
            (Some(key), None) => {
                let pairs: Vec<_> = self
                    .settings_pairs()
                    .into_iter()
                    .filter(|(k, _)| *k == key)
                    .collect();
                if pairs.is_empty() {
                    Reply::Failed(SettingError::UnknownKey(key).to_string())
                } else {
                    Reply::Settings(pairs)
                }
            }
            (None, _) => Reply::Settings(self.settings_pairs()),
        }
    }

    async fn perm(&self, rules: &RoomRules, args: &[String]) -> Reply {
        let op = match parse_perm_args(args) {
            Ok(op) => op,
            Err(e) => return Reply::Failed(e.to_string()),
        };
        if op == PermOp::Show {
            return Reply::Rules(rules.clone());
        }
        let mut updated = rules.clone();
        updated.apply(&op);
        match self.deps.chat.set_rules(&self.room, &updated).await {
            Ok(()) => Reply::Done,
            Err(RulesWriteError::Forbidden) => match serde_json::to_string_pretty(&updated) {
                Ok(json) => Reply::RulesJson {
                    event_type: PERMS_EVENT_TYPE,
                    json,
                },
                Err(e) => {
                    tracing::error!(error = %e, "could not serialize room rules");
                    Reply::Failed(RulesWriteError::Forbidden.to_string())
                }
            },
            Err(e @ RulesWriteError::Other(_)) => Reply::Failed(e.to_string()),
        }
    }
}
