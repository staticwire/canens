// SPDX-License-Identifier: AGPL-3.0-or-later

//! The supervisor of room actors: starts them on first use, brings them
//! back after a restart and restarts the ones that crash.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::pending;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use canens_core::{Command, Reply, RoomKey, RoomSettings};
use canens_matrix::Incoming;
use canens_store::{RoomState, Store};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::ports::{Chat, RoomDeps, RoomMetrics};
use super::{Resume, RoomHandle, RoomMsg, spawn_room};

/// How often a room in a call saves its playback position.
pub const SAVE_EVERY: Duration = Duration::from_secs(10);
/// Most restarts of one room within [`RESTART_WINDOW`]; one more crash
/// turns the room off.
pub const MAX_RESTARTS: usize = 3;
/// The period in which restarts are counted.
pub const RESTART_WINDOW: Duration = Duration::from_secs(600);

/// Text posted when a room's actor crashed and was restarted.
const RESTARTED: &str = "Playback in this room crashed and was restarted; the queue is kept.";
/// Text posted when a crashed room's saved state could not be read.
const UNREADABLE: &str = "Playback in this room crashed and its saved state could not be read; \
     it is off until the bot restarts.";
/// Text posted when a room's actor crashed too often.
const KEEPS_CRASHING: &str =
    "Playback in this room keeps crashing and is off until the bot restarts.";
/// Reply to commands for a room that is off.
const ROOM_OFF: &str = "playback in this room is off until the bot restarts";
/// Reply when a room's command channel is full.
const BUSY: &str = "this room is busy; try again in a moment";
/// How long `shutdown` waits for the actors in all.
const SHUTDOWN_WAIT: Duration = Duration::from_secs(7);
/// Reply when the actor stopped while a command was on its way.
const JUST_STOPPED: &str = "playback in this room just stopped; try again in a moment";

/// Makes the dependencies of each room actor.
///
/// Everything in [`RoomDeps`] is shared between rooms (`Arc`s, a store
/// handle, limits), so the factory holds one prototype and `for_room` hands
/// out a clone of it.
#[derive(Debug, Clone)]
pub struct RoomDepsFactory {
    deps: RoomDeps,
}

impl RoomDepsFactory {
    /// A factory that hands out clones of `deps`.
    #[must_use]
    pub fn new(deps: RoomDeps) -> Self {
        Self { deps }
    }

    /// The store the rooms are saved in.
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.deps.store
    }

    /// The chat the rooms talk in.
    #[must_use]
    pub fn chat(&self) -> Arc<dyn Chat> {
        Arc::clone(&self.deps.chat)
    }

    /// The metric handles of the rooms.
    #[must_use]
    pub fn metrics(&self) -> &RoomMetrics {
        &self.deps.metrics
    }

    /// The command prefix of rooms that set none.
    #[must_use]
    pub fn default_prefix(&self) -> &str {
        &self.deps.playback.prefix
    }

    /// Dependencies for a new room actor.
    #[must_use]
    pub fn for_room(&self) -> RoomDeps {
        self.deps.clone()
    }
}

/// A room actor that ended; hand it to [`Router::handle_exit`].
pub struct Exit {
    room: RoomKey,
    /// Which start of the room's actor ended; older ones are ignored.
    epoch: u64,
    panicked: bool,
}

/// A running actor of one room.
struct Slot {
    handle: RoomHandle,
    /// Waits for the actor and reports its end to the router.
    watcher: JoinHandle<()>,
    epoch: u64,
}

/// Settings of every room that has an actor, read without waiting.
type Settings = Arc<RwLock<HashMap<RoomKey, watch::Receiver<RoomSettings>>>>;

/// The custom command prefix of each room that has one, as far as known.
/// It outlives the room's actor, so the prefix is known after a restart and
/// while the actor is not running.
type Prefixes = Arc<RwLock<HashMap<RoomKey, String>>>;

/// Runs one actor for each room that has seen a command.
///
/// # Intended loop
///
/// The router is driven by one task, which owns it:
///
/// ```ignore
/// router.preload_settings().await; // prefixes known before the first message
/// router.resume_all().await;       // before the first dispatch
/// // start the inbound stream with router.prefix_for()
/// loop {
///     tokio::select! {
///         Some(msg) = inbound.recv() => router.dispatch(msg).await,
///         exit = router.next_exit() => router.handle_exit(exit).await,
///         () = &mut stop => break,
///     }
/// }
/// router.shutdown().await;
/// ```
///
/// `next_exit` only waits for a message, so dropping it in a `select!` loses
/// nothing; `handle_exit` does the awaiting work.
pub struct Router {
    factory: RoomDepsFactory,
    slots: HashMap<RoomKey, Slot>,
    settings: Settings,
    prefixes: Prefixes,
    /// When each room's actor crashed lately.
    crashes: HashMap<RoomKey, VecDeque<Instant>>,
    /// Rooms that crashed too often.
    off: HashSet<RoomKey>,
    next_epoch: u64,
    exits_tx: mpsc::UnboundedSender<Exit>,
    exits_rx: mpsc::UnboundedReceiver<Exit>,
}

impl std::fmt::Debug for Router {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Router")
            .field("rooms", &self.slots.len())
            .field("off", &self.off.len())
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for Slot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Slot")
            .field("epoch", &self.epoch)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for Exit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Exit")
            .field("epoch", &self.epoch)
            .field("panicked", &self.panicked)
            .finish_non_exhaustive()
    }
}

impl Router {
    /// A router without rooms.
    #[must_use]
    pub fn new(deps: RoomDepsFactory) -> Self {
        let (exits_tx, exits_rx) = mpsc::unbounded_channel();
        Self {
            factory: deps,
            slots: HashMap::new(),
            settings: Arc::default(),
            prefixes: Arc::default(),
            crashes: HashMap::new(),
            off: HashSet::new(),
            next_epoch: 0,
            exits_tx,
            exits_rx,
        }
    }

    /// Hands a command to its room, starting the room's actor from the
    /// saved state on first use. A command that did not parse is answered
    /// right away, without starting an actor. The number of a search result
    /// starts no actor either, and gets no answer when its room cannot take it.
    pub async fn dispatch(&mut self, msg: Incoming) {
        let received = Instant::now();
        self.handle_exits().await;
        let Incoming {
            room,
            event_id,
            actor,
            rules,
            command,
            private,
        } = msg;
        tracing::debug!(room = %room.as_str(), event = %event_id, "dispatching a command");
        let command = match command {
            Ok(command) => command,
            Err(e) => {
                self.say_failed(&room, &event_id, &e.to_string());
                return;
            }
        };
        let pick = matches!(command, Command::Pick(_));
        if pick && !self.slots.contains_key(&room) {
            tracing::debug!(room = %room.as_str(), "dropped a number for a room without an actor");
            return;
        }
        if self.off.contains(&room) {
            self.say_failed(&room, &event_id, ROOM_OFF);
            return;
        }
        if !self.slots.contains_key(&room) {
            let state = self.load(&room).await;
            self.start(&room, state, Resume::No);
        }
        let Some(slot) = self.slots.get(&room) else {
            return;
        };
        // Never waits: a room that does not keep up must not stall the rest.
        let sent = slot.handle.tx.try_send(RoomMsg::Command {
            event_id: event_id.clone(),
            actor,
            rules,
            command,
            private,
            received,
        });
        let refusal = match sent {
            Ok(()) => return,
            Err(TrySendError::Full(_)) => BUSY,
            // The actor ended after the lookup; its exit is handled next time.
            Err(TrySendError::Closed(_)) => JUST_STOPPED,
        };
        if pick {
            tracing::debug!(room = %room.as_str(), "dropped a number: {refusal}");
        } else {
            self.say_failed(&room, &event_id, refusal);
        }
    }

    /// Starts the actors of the rooms that were in a call when the bot last
    /// stopped. Each rejoins its call if members are still in it. Returns
    /// how many actors were started.
    pub async fn resume_all(&mut self) -> usize {
        let rooms = match self.factory.store().rooms_to_resume().await {
            Ok(rooms) => rooms,
            Err(e) => {
                tracing::error!(error = %e, "could not list the rooms to resume");
                return 0;
            }
        };
        let mut started = 0;
        for room in rooms {
            if self.slots.contains_key(&room) || self.off.contains(&room) {
                continue;
            }
            let state = self.load(&room).await;
            self.start(&room, state, Resume::Restart);
            started += 1;
        }
        started
    }

    /// Reads the settings of every saved room, so that their custom prefixes
    /// are known before any actor runs. Call it before the inbound stream
    /// starts; returns how many rooms have a custom prefix.
    pub async fn preload_settings(&self) -> usize {
        match self.factory.store().room_settings().await {
            Ok(rooms) => {
                for (room, settings) in rooms {
                    self.cache_prefix(&room, settings.prefix);
                }
                self.prefixes
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .len()
            }
            Err(e) => {
                tracing::error!(error = %e, "could not read the room settings");
                0
            }
        }
    }

    /// The command prefix of each room: its own setting, else the default.
    /// Never waits. A running actor's setting counts first, then the last one
    /// known for the room (see [`Router::preload_settings`]).
    #[must_use]
    pub fn prefix_for(&self) -> Arc<dyn Fn(&RoomKey) -> String + Send + Sync> {
        let settings = Arc::clone(&self.settings);
        let prefixes = Arc::clone(&self.prefixes);
        let default = self.factory.default_prefix().to_owned();
        Arc::new(move |room| {
            let live = settings
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .get(room)
                .map(|rx| rx.borrow().prefix.clone());
            live.unwrap_or_else(|| {
                prefixes
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(room)
                    .cloned()
            })
            .unwrap_or_else(|| default.clone())
        })
    }

    /// Waits until an actor ends. Safe to drop in a `select!`: it only
    /// receives, so an exit is never lost. Pass the result to
    /// [`Router::handle_exit`].
    pub async fn next_exit(&mut self) -> Exit {
        match self.exits_rx.recv().await {
            Some(exit) => exit,
            // The router holds a sender itself, so this never happens.
            None => pending().await,
        }
    }

    /// Deals with an ended actor: a crashed one is restarted from its saved
    /// state, unless the room crashed more than [`MAX_RESTARTS`] times within
    /// [`RESTART_WINDOW`]; then it stays off.
    pub async fn handle_exit(&mut self, exit: Exit) {
        self.exited(exit).await;
    }

    /// Stops every actor: each leaves its call and saves, keeping
    /// `was_playing` as it was, so the rooms come back after a restart.
    pub async fn shutdown(self) {
        let Self { slots, .. } = self;
        let deadline = Instant::now() + SHUTDOWN_WAIT;
        for (room, slot) in &slots {
            // An actor that is gone needs no message.
            let sent = tokio::time::timeout_at(deadline, slot.handle.tx.send(RoomMsg::Shutdown));
            if sent.await.is_err() {
                tracing::warn!(room = %room.as_str(), "could not tell the room to stop");
            }
        }
        for (room, slot) in slots {
            if tokio::time::timeout_at(deadline, slot.watcher)
                .await
                .is_err()
            {
                tracing::warn!(room = %room.as_str(), "the room did not stop in time");
            }
        }
    }

    async fn handle_exits(&mut self) {
        while let Ok(exit) = self.exits_rx.try_recv() {
            self.exited(exit).await;
        }
    }

    async fn exited(&mut self, exit: Exit) {
        let Exit {
            room,
            epoch,
            panicked,
        } = exit;
        if self.slots.get(&room).is_none_or(|slot| slot.epoch != epoch) {
            return;
        }
        self.slots.remove(&room);
        self.forget(&room);
        if !panicked {
            // It stopped by itself; the next command starts it again.
            return;
        }
        tracing::error!(room = %room.as_str(), "the room actor crashed");
        self.factory.metrics().actor_restarts.inc();
        let now = Instant::now();
        let crashes = self.crashes.entry(room.clone()).or_default();
        crashes.push_back(now);
        while crashes
            .front()
            .is_some_and(|at| now.duration_since(*at) > RESTART_WINDOW)
        {
            crashes.pop_front();
        }
        let chat = self.factory.chat();
        if crashes.len() > MAX_RESTARTS {
            self.off.insert(room.clone());
            chat.notice(&room, Reply::Notice(KEEPS_CRASHING.to_owned()))
                .await;
            return;
        }
        // The saved state is the truth; an unreadable one means no restart.
        match self.factory.store().load_room(&room).await {
            Ok(state) => {
                self.start(&room, state, Resume::Crash);
                chat.notice(&room, Reply::Notice(RESTARTED.to_owned()))
                    .await;
            }
            Err(e) => {
                tracing::error!(room = %room.as_str(), error = %e, "could not load the room");
                self.off.insert(room.clone());
                chat.notice(&room, Reply::Notice(UNREADABLE.to_owned()))
                    .await;
            }
        }
    }

    async fn load(&self, room: &RoomKey) -> Option<RoomState> {
        match self.factory.store().load_room(room).await {
            Ok(state) => state,
            Err(e) => {
                tracing::error!(room = %room.as_str(), error = %e, "could not load the room");
                None
            }
        }
    }

    fn start(&mut self, room: &RoomKey, state: Option<RoomState>, resume: Resume) {
        if let Some(state) = &state {
            self.cache_prefix(room, state.settings.prefix.clone());
        }
        let (handle, task) = spawn_room(room.clone(), state, self.factory.for_room(), resume);
        self.next_epoch += 1;
        let epoch = self.next_epoch;
        let tx = self.exits_tx.clone();
        let key = room.clone();
        let watcher = tokio::spawn(async move {
            let panicked = matches!(task.await, Err(e) if e.is_panic());
            // The router may be gone already.
            let _ = tx.send(Exit {
                room: key,
                epoch,
                panicked,
            });
        });
        self.settings
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(room.clone(), handle.settings.clone());
        self.slots.insert(
            room.clone(),
            Slot {
                handle,
                watcher,
                epoch,
            },
        );
    }

    /// Drops the live settings of a room that has no actor, keeping its
    /// last prefix.
    fn forget(&self, room: &RoomKey) {
        let gone = self
            .settings
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(room);
        if let Some(rx) = gone {
            let prefix = rx.borrow().prefix.clone();
            self.cache_prefix(room, prefix);
        }
    }

    /// Remembers the room's custom prefix, or that it has none.
    fn cache_prefix(&self, room: &RoomKey, prefix: Option<String>) {
        let mut prefixes = self
            .prefixes
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        match prefix {
            Some(prefix) => prefixes.insert(room.clone(), prefix),
            None => prefixes.remove(room),
        };
    }

    /// Answers a command the router refuses. The reply goes out on its own
    /// task, so a slow chat never stalls the dispatch loop.
    fn say_failed(&self, room: &RoomKey, event_id: &str, text: &str) {
        let chat = self.factory.chat();
        let (room, event_id) = (room.clone(), event_id.to_owned());
        let reply = Reply::Failed(text.to_owned());
        tokio::spawn(async move { chat.reply(&room, &event_id, reply).await });
    }
}
