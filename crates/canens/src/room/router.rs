// SPDX-License-Identifier: AGPL-3.0-or-later

//! The supervisor of room actors: starts them on first use, brings them
//! back after a restart and restarts the ones that crash.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use canens_core::{Reply, RoomKey, RoomSettings};
use canens_matrix::Incoming;
use canens_store::RoomState;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::ports::RoomDeps;
use super::{RoomHandle, RoomMsg, spawn_room};

/// How often a room in a call saves its playback position.
pub const SAVE_EVERY: Duration = Duration::from_secs(10);
/// Most restarts of one room within [`RESTART_WINDOW`]; one more crash
/// turns the room off.
pub const MAX_RESTARTS: usize = 3;
/// The period in which restarts are counted.
pub const RESTART_WINDOW: Duration = Duration::from_secs(600);

/// Text posted when a room's actor crashed and was restarted.
const RESTARTED: &str = "Playback in this room crashed and was restarted; the queue is kept.";
/// Text posted when a room's actor crashed too often.
const KEEPS_CRASHING: &str =
    "Playback in this room keeps crashing and is off until the bot restarts.";
/// Reply to commands for a room that is off.
const ROOM_OFF: &str = "playback in this room is off until the bot restarts";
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

    /// Dependencies for a new room actor.
    #[must_use]
    pub fn for_room(&self) -> RoomDeps {
        self.deps.clone()
    }
}

/// A room actor that ended.
struct Exit {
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

/// Runs one actor for each room that has seen a command.
pub struct Router {
    factory: RoomDepsFactory,
    slots: HashMap<RoomKey, Slot>,
    settings: Settings,
    /// When each room's actor crashed lately.
    crashes: HashMap<RoomKey, VecDeque<Instant>>,
    /// Rooms that crashed too often.
    off: std::collections::HashSet<RoomKey>,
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
            crashes: HashMap::new(),
            off: std::collections::HashSet::new(),
            next_epoch: 0,
            exits_tx,
            exits_rx,
        }
    }

    /// Hands a command to its room, starting the room's actor from the
    /// saved state on first use. A command that did not parse is answered
    /// right away, without starting an actor.
    pub async fn dispatch(&mut self, msg: Incoming) {
        self.handle_exits().await;
        let Incoming {
            room,
            event_id,
            actor,
            rules,
            command,
        } = msg;
        let command = match command {
            Ok(command) => command,
            Err(e) => {
                let chat = self.factory.for_room().chat;
                chat.reply(&room, &event_id, Reply::Failed(e.to_string()))
                    .await;
                return;
            }
        };
        if self.off.contains(&room) {
            self.say_failed(&room, &event_id, ROOM_OFF).await;
            return;
        }
        if !self.slots.contains_key(&room) {
            let state = self.load(&room).await;
            self.start(&room, state, false);
        }
        let Some(slot) = self.slots.get(&room) else {
            return;
        };
        let sent = slot
            .handle
            .tx
            .send(RoomMsg::Command {
                event_id: event_id.clone(),
                actor,
                rules,
                command,
            })
            .await;
        if sent.is_err() {
            // The actor ended after the lookup; its exit is handled next time.
            self.say_failed(&room, &event_id, JUST_STOPPED).await;
        }
    }

    /// Starts the actors of the rooms that were in a call when the bot last
    /// stopped. Each rejoins its call if members are still in it. Returns
    /// how many actors were started.
    pub async fn resume_all(&mut self) -> usize {
        let rooms = match self.factory.deps.store.rooms_to_resume().await {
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
            self.start(&room, state, true);
            started += 1;
        }
        started
    }

    /// The command prefix of each room: its own setting, else the default.
    /// Never waits; rooms without an actor use the default.
    #[must_use]
    pub fn prefix_for(&self) -> Arc<dyn Fn(&RoomKey) -> String + Send + Sync> {
        let settings = Arc::clone(&self.settings);
        let default = self.factory.deps.playback.prefix.clone();
        Arc::new(move |room| {
            settings
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .get(room)
                .and_then(|rx| rx.borrow().prefix.clone())
                .unwrap_or_else(|| default.clone())
        })
    }

    /// Waits until an actor ends and deals with it: a crashed actor is
    /// restarted from its saved state, unless the room crashed more than
    /// [`MAX_RESTARTS`] times within [`RESTART_WINDOW`]; then it stays off.
    /// Run this next to the dispatch loop.
    pub async fn supervise(&mut self) {
        if let Some(exit) = self.exits_rx.recv().await {
            self.exited(exit).await;
        }
    }

    /// Stops every actor: each leaves its call and saves, keeping
    /// `was_playing` as it was, so the rooms come back after a restart.
    pub async fn shutdown(self) {
        let Self { slots, .. } = self;
        for slot in slots.values() {
            // An actor that is gone needs no message.
            let _ = slot.handle.tx.send(RoomMsg::Shutdown).await;
        }
        for slot in slots.into_values() {
            let _ = slot.watcher.await;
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
        self.factory.deps.metrics.actor_restarts.inc();
        let now = Instant::now();
        let crashes = self.crashes.entry(room.clone()).or_default();
        crashes.push_back(now);
        while crashes
            .front()
            .is_some_and(|at| now.duration_since(*at) > RESTART_WINDOW)
        {
            crashes.pop_front();
        }
        let chat = self.factory.for_room().chat;
        if crashes.len() > MAX_RESTARTS {
            self.off.insert(room.clone());
            chat.notice(&room, Reply::Notice(KEEPS_CRASHING.to_owned()))
                .await;
            return;
        }
        // The saved state is the truth; an unreadable one means no restart.
        match self.factory.deps.store.load_room(&room).await {
            Ok(state) => {
                self.start(&room, state, true);
                chat.notice(&room, Reply::Notice(RESTARTED.to_owned()))
                    .await;
            }
            Err(e) => {
                tracing::error!(room = %room.as_str(), error = %e, "could not load the room");
                self.off.insert(room.clone());
                chat.notice(&room, Reply::Notice(KEEPS_CRASHING.to_owned()))
                    .await;
            }
        }
    }

    async fn load(&self, room: &RoomKey) -> Option<RoomState> {
        match self.factory.deps.store.load_room(room).await {
            Ok(state) => state,
            Err(e) => {
                tracing::error!(room = %room.as_str(), error = %e, "could not load the room");
                None
            }
        }
    }

    fn start(&mut self, room: &RoomKey, state: Option<RoomState>, resume: bool) {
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

    /// Drops the settings of a room that has no actor.
    fn forget(&self, room: &RoomKey) {
        self.settings
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(room);
    }

    async fn say_failed(&self, room: &RoomKey, event_id: &str, text: &str) {
        self.factory
            .deps
            .chat
            .reply(room, event_id, Reply::Failed(text.to_owned()))
            .await;
    }
}
