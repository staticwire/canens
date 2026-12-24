// SPDX-License-Identifier: AGPL-3.0-or-later

//! Lists of search results and the numbers that pick from them.

use std::time::Duration;

use canens_core::{Actor, Need, Permission, Reply, RoomRules, TrackRef, TrackView, UserId, check};
use tokio::time::Instant;

use super::actor::RoomActor;
use super::resolver::{Placement, Request};

/// How long a list of results waits for a number.
const LIST_LIFETIME: Duration = Duration::from_secs(120);

/// Results of a search that wait for the number of the person who searched.
#[derive(Debug)]
pub(super) struct OpenList {
    /// ID of the message that shows the results.
    event_id: String,
    placement: Placement,
    tracks: Vec<TrackRef>,
    posted: Instant,
    pub(super) deadline: Instant,
}

impl OpenList {
    /// The result with this number, counted from 1.
    fn track(&self, number: usize) -> Option<&TrackRef> {
        self.tracks.get(number.checked_sub(1)?)
    }
}

impl RoomActor {
    /// Whether `user` has an open list with a result of this number. Messages
    /// received before the list was posted do not refer to it.
    pub(super) fn offers(&self, user: &UserId, number: usize, received: Instant) -> bool {
        self.lists
            .get(user)
            .is_some_and(|list| list.posted <= received && list.track(number).is_some())
    }

    /// Queues the result `number` of the actor's list. The list stays open
    /// when the pick is refused.
    pub(super) async fn pick(
        &mut self,
        event_id: &str,
        actor: &Actor,
        rules: &RoomRules,
        number: usize,
    ) -> Option<Reply> {
        let list = self.lists.get(&actor.user)?;
        let placement = list.placement;
        // The sender can have lost this permission since the search.
        if placement != Placement::Back
            && let Err(denied) = check(actor, &Need::Perm(Permission::QueueManageAll), rules)
        {
            return Some(Reply::Failed(denied.to_string()));
        }
        let request = Request::Found {
            list: list.event_id.clone(),
            track: list.track(number)?.clone(),
        };
        let refused = self
            .enqueue(event_id, actor, rules, placement, request)
            .await;
        if refused.is_none() {
            self.lists.remove(&actor.user);
        }
        refused
    }

    /// Posts search results and opens the list in place of the user's older one.
    pub(super) async fn show_results(
        &mut self,
        event_id: &str,
        user: UserId,
        placement: Placement,
        tracks: Vec<TrackRef>,
    ) {
        let views = tracks.iter().map(|t| TrackView::new(t, &user)).collect();
        let Some(list) = self.reply(event_id, Reply::Results(views)).await else {
            return;
        };
        let posted = Instant::now();
        let list = OpenList {
            event_id: list,
            placement,
            tracks,
            posted,
            deadline: posted + LIST_LIFETIME,
        };
        if let Some(older) = self.lists.insert(user, list) {
            self.say_expired(&older.event_id).await;
        }
    }

    /// Closes the lists whose time is over.
    pub(super) async fn expire_lists(&mut self) {
        let now = Instant::now();
        let over: Vec<OpenList> = self
            .lists
            .extract_if(|_, list| list.deadline <= now)
            .map(|(_, list)| list)
            .collect();
        for list in over {
            self.say_expired(&list.event_id).await;
        }
    }

    /// Replaces the text of a list that takes no number any more.
    pub(super) async fn say_expired(&self, list: &str) {
        let reply = Reply::Notice("The search expired.".to_owned());
        self.deps.chat.edit(&self.room, list, reply).await;
    }
}
