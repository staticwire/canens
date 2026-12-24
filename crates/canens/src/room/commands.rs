// SPDX-License-Identifier: AGPL-3.0-or-later

//! What each chat command does to a room.

use std::sync::Arc;
use std::time::Duration;

use canens_core::{
    Actor, Command, LoginService, Need, PERMS_EVENT_TYPE, PermOp, Permission, PlayerError,
    PlayerInput, PlayerState, QUEUE_PAGE_SIZE, RemoveSpec, Repeat, Reply, RoomRules, SettingError,
    TrackRef, TrackView, UserId, check, help, parse_perm_args, queue_page, required,
    sanitize_title, validate_setting,
};
use canens_providers::ResolveLimits;
use canens_store::StoreError;
use tokio::sync::mpsc::error::TrySendError;
use tokio::time::Instant;

use super::actor::RoomActor;
use super::ports::RulesWriteError;
use super::resolver::{Job, Placement, Request, TOO_MANY_JOBS, parse_link};

/// Longest text of a search, in characters.
const MAX_SEARCH_CHARS: usize = 200;

/// The commands that show or change the queue.
enum QueueOp {
    Skip(Option<usize>),
    Previous,
    Show(Option<usize>),
    Remove(RemoveSpec),
    Move(usize, usize),
    Swap(usize, usize),
    Shuffle,
    Reverse,
    Clear,
    Repeat(Repeat),
    History,
}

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
        private: bool,
        received: Instant,
    ) {
        let mut reacted_to = None;
        if let Command::Pick { number, list } = &command {
            if !self.offers(&actor.user, *number, list.as_deref(), received) {
                tracing::debug!(room = %self.room.as_str(), "ignored a pick of nothing");
                return;
            }
            reacted_to.clone_from(list);
        }
        let need = match required(&command, &self.queue, &actor.user) {
            Ok(need) => need,
            Err(e) => {
                self.answer(event_id, reacted_to, Reply::Failed(e.to_string()))
                    .await;
                return;
            }
        };
        if let Err(denied) = check(actor, &need, rules) {
            // Whoever may not sign the bot in gets no answer, so the command stays unseen.
            if !matches!(command, Command::Login(_)) {
                self.answer(event_id, reacted_to, Reply::Failed(denied.to_string()))
                    .await;
            }
            return;
        }
        if let Some(reply) = self.execute(event_id, actor, rules, command, private).await {
            self.answer(event_id, reacted_to, reply).await;
        }
    }

    /// Answers a command. Clients cannot show a reply to a reaction, so the
    /// answer goes under the message `reacted_to`, which must get no cross.
    async fn answer(&self, event_id: &str, reacted_to: Option<String>, reply: Reply) {
        match (reacted_to, reply) {
            (Some(list), Reply::Failed(text)) => self.reply(&list, Reply::Notice(text)).await,
            (Some(list), reply) => self.reply(&list, reply).await,
            (None, reply) => self.reply(event_id, reply).await,
        };
    }

    /// Carries out a permitted command. `None` means the answer comes later.
    async fn execute(
        &mut self,
        event_id: &str,
        actor: &Actor,
        rules: &RoomRules,
        command: Command,
        private: bool,
    ) -> Option<Reply> {
        let reply = match command {
            Command::Play(input) => {
                return self
                    .play(event_id, actor, rules, Placement::Back, input)
                    .await;
            }
            Command::PlayNext(input) => {
                return self
                    .play(event_id, actor, rules, Placement::Next, input)
                    .await;
            }
            Command::PlayNow(input) => {
                return self
                    .play(event_id, actor, rules, Placement::Now, input)
                    .await;
            }
            Command::Pick { number, .. } => {
                return self.pick(event_id, actor, rules, number).await;
            }
            Command::Load(name) => {
                let request = Request::Playlist {
                    owner: actor.user.clone(),
                    name,
                };
                return self
                    .enqueue(event_id, actor, rules, Placement::Back, request)
                    .await;
            }
            Command::Pause => done_or(self.feed(PlayerInput::Pause).await),
            Command::Resume => {
                // After leaving on its own the bot comes back to resume.
                if !self.in_call()
                    && self.paused()
                    && let Err(e) = self.join_for(actor, rules).await
                {
                    return Some(Reply::Failed(e));
                }
                done_or(self.feed(PlayerInput::Resume).await)
            }
            Command::Seek(to) => done_or(self.feed(PlayerInput::Seek(to)).await),
            Command::Skip(pos) => self.queue_command(QueueOp::Skip(pos)).await,
            Command::Previous => self.queue_command(QueueOp::Previous).await,
            Command::Queue(page) => self.queue_command(QueueOp::Show(page)).await,
            Command::Remove(spec) => self.queue_command(QueueOp::Remove(spec)).await,
            Command::Move(from, to) => self.queue_command(QueueOp::Move(from, to)).await,
            Command::Swap(a, b) => self.queue_command(QueueOp::Swap(a, b)).await,
            Command::Shuffle => self.queue_command(QueueOp::Shuffle).await,
            Command::Reverse => self.queue_command(QueueOp::Reverse).await,
            Command::Clear => self.queue_command(QueueOp::Clear).await,
            Command::Repeat(mode) => self.queue_command(QueueOp::Repeat(mode)).await,
            Command::History => self.queue_command(QueueOp::History).await,
            Command::Stop => {
                // Stop never fails.
                let _ = self.feed(PlayerInput::Stop).await;
                self.queue.stop();
                self.icy = None;
                // Links still being resolved belong to the cleared queue.
                self.generation = self.generation.wrapping_add(1);
                self.leave_call().await;
                Reply::Done
            }
            Command::Join => self.join().await,
            Command::Leave => {
                if self.in_call() {
                    self.generation = self.generation.wrapping_add(1);
                    self.exit_call().await;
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
                Ok(list) => Reply::Playlists(
                    list.into_iter()
                        .map(|(name, n)| (sanitize_title(&name), n))
                        .collect(),
                ),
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
            Command::Login(service) => self.login(service, private).await,
        };
        Some(reply)
    }

    /// Starts the sign-in to `service` and answers with the address of its page. The address
    /// goes only to a room where nobody but the bot and the sender can read it.
    async fn login(&self, service: Option<LoginService>, private: bool) -> Reply {
        let elsewhere =
            || Reply::Notice("Send this command to me in an encrypted direct chat.".to_owned());
        if !private {
            return elsewhere();
        }
        let Some(LoginService::Youtube) = service else {
            return Reply::Failed("name the service: youtube".to_owned());
        };
        let Some(youtube) = &self.deps.youtube else {
            return Reply::Failed("the YouTube sign-in is off".to_owned());
        };
        match youtube
            .start(
                self.room.clone(),
                self.prefix(),
                Arc::clone(&self.deps.chat),
            )
            .await
        {
            // Somebody can be invited while the browser starts.
            Ok(_) if !self.deps.chat.is_private(&self.room).await => elsewhere(),
            Ok(url) => Reply::SignIn {
                service: "YouTube".to_owned(),
                url,
            },
            Err(why) => Reply::Failed(format!("cannot start the YouTube sign-in: {why}")),
        }
    }

    /// Commands that show or change the queue.
    async fn queue_command(&mut self, op: QueueOp) -> Reply {
        match op {
            QueueOp::Skip(None) => {
                self.queue.skip_current();
                self.skip_changed().await
            }
            QueueOp::Skip(Some(pos)) => match self.queue.skip_to(pos) {
                Ok(()) => self.skip_changed().await,
                Err(e) => Reply::Failed(e.to_string()),
            },
            QueueOp::Previous => match self.queue.previous() {
                Ok(()) => self.queue_changed().await,
                Err(e) => Reply::Failed(e.to_string()),
            },
            QueueOp::Show(page) => Reply::Queue(queue_page(
                &self.queue,
                self.player.position(),
                page.unwrap_or(1),
            )),
            QueueOp::Remove(spec) => self.remove(spec).await,
            QueueOp::Move(from, to) => match self.queue.move_entry(from, to) {
                Ok(()) => self.queue_changed().await,
                Err(e) => Reply::Failed(e.to_string()),
            },
            QueueOp::Swap(a, b) => match self.queue.swap(a, b) {
                Ok(()) => self.queue_changed().await,
                Err(e) => Reply::Failed(e.to_string()),
            },
            QueueOp::Shuffle => {
                self.queue.shuffle(&mut rand::rng());
                self.queue_changed().await
            }
            QueueOp::Reverse => {
                self.queue.reverse();
                self.queue_changed().await
            }
            QueueOp::Clear => {
                self.queue.clear();
                self.queue_changed().await
            }
            QueueOp::Repeat(mode) => {
                self.queue.set_repeat(mode);
                Reply::Done
            }
            QueueOp::History => {
                let skip = self.queue.history().count().saturating_sub(QUEUE_PAGE_SIZE);
                Reply::History(
                    self.queue
                        .history()
                        .skip(skip)
                        .map(TrackView::from_entry)
                        .collect(),
                )
            }
        }
    }

    /// Queues one link, or searches when the input is no link.
    async fn play(
        &mut self,
        event_id: &str,
        actor: &Actor,
        rules: &RoomRules,
        placement: Placement,
        input: String,
    ) -> Option<Reply> {
        let request = if let Some(url) = parse_link(&input) {
            Request::Link(url)
        } else if input.contains("://") {
            let text = "only http and https links can be played";
            return Some(Reply::Failed(text.to_owned()));
        } else if input.chars().count() > MAX_SEARCH_CHARS {
            return Some(Reply::Failed("the search text is too long".to_owned()));
        } else {
            Request::Search(input)
        };
        self.enqueue(event_id, actor, rules, placement, request)
            .await
    }

    /// Checks that the bot is in the call already or the actor may make it join.
    fn may_join(&self, actor: &Actor, rules: &RoomRules) -> Result<(), String> {
        if self.in_call() {
            return Ok(());
        }
        check(actor, &Need::Perm(Permission::SessionJoin), rules)
            .map_err(|denied| denied.to_string())
    }

    /// Joins the call for a command that needs one.
    async fn join_for(&mut self, actor: &Actor, rules: &RoomRules) -> Result<bool, String> {
        self.may_join(actor, rules)?;
        self.ensure_call().await
    }

    /// Hands a request to the resolver; the answer follows when it is done.
    /// Everything but a search brings the bot into the call.
    pub(super) async fn enqueue(
        &mut self,
        event_id: &str,
        actor: &Actor,
        rules: &RoomRules,
        placement: Placement,
        request: Request,
    ) -> Option<Reply> {
        let joined = if matches!(request, Request::Search(_)) {
            self.may_join(actor, rules).map(|()| false)
        } else {
            self.join_for(actor, rules).await
        };
        match joined {
            Ok(true) => self.joined_by = Some(event_id.to_owned()),
            Ok(false) => {}
            Err(e) => return Some(Reply::Failed(e)),
        }
        let effective = self.deps.limits.effective(&self.settings);
        let job = Job {
            generation: self.generation,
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
        match self.resolver.jobs.try_send(job) {
            Ok(()) => None,
            Err(TrySendError::Full(_)) => {
                self.go_on_after(event_id).await;
                Some(Reply::Failed(TOO_MANY_JOBS.to_owned()))
            }
            Err(TrySendError::Closed(_)) => {
                tracing::error!(room = %self.room.as_str(), "the resolver task is gone");
                Some(Reply::Failed(
                    "the bot cannot resolve links right now".to_owned(),
                ))
            }
        }
    }

    /// Lets the player react to a changed queue.
    async fn queue_changed(&mut self) -> Reply {
        done_or(self.feed(PlayerInput::QueueChanged).await)
    }

    /// Lets the player react to a skip; a halted player starts the new
    /// current track.
    async fn skip_changed(&mut self) -> Reply {
        if self.in_call() && *self.player.state() == PlayerState::Halted {
            // Play never fails.
            let _ = self.feed(PlayerInput::Play).await;
            return Reply::Done;
        }
        self.queue_changed().await
    }

    pub(super) async fn join(&mut self) -> Reply {
        let joined = match self.ensure_call().await {
            Ok(joined) => joined,
            Err(e) => return Reply::Failed(e),
        };
        if joined && self.paused() {
            // Joining again continues what the last exit paused.
            let _ = self.feed(PlayerInput::Resume).await;
        }
        let has_tracks = self.queue.current().is_some() || self.queue.len_upcoming() > 0;
        if has_tracks && matches!(self.player.state(), PlayerState::Idle | PlayerState::Halted) {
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
