// SPDX-License-Identifier: AGPL-3.0-or-later

//! Lists of search results and the picks from them.

use std::sync::Arc;
use std::time::Duration;

use canens_core::{
    Actor, Need, Permission, Reply, RoomKey, RoomRules, TrackRef, TrackView, UserId, check,
};
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::actor::RoomActor;
use super::ports::Chat;
use super::resolver::{Placement, Request};

/// How long a list of results waits for a pick.
const LIST_LIFETIME: Duration = Duration::from_secs(120);

/// Results of a search that wait for the pick of the person who searched.
#[derive(Debug)]
pub(super) struct OpenList {
    /// ID of the message that shows the results.
    event_id: String,
    placement: Placement,
    tracks: Vec<TrackRef>,
    posted: Instant,
    pub(super) deadline: Instant,
    /// Tells the task of the reactions that the list is closed.
    closed: oneshot::Sender<()>,
}

impl OpenList {
    /// The result with this number, counted from 1.
    fn track(&self, number: usize) -> Option<&TrackRef> {
        self.tracks.get(number.checked_sub(1)?)
    }

    /// Has the bot's reactions taken away. Returns the ID of the message.
    fn close(self) -> String {
        // Nobody listens only when the task crashed, which is logged.
        let _ = self.closed.send(());
        self.event_id
    }
}

/// Puts the numbers up to `count` as reactions on the message `list`, and
/// redacts them once the list is closed.
async fn react(
    chat: Arc<dyn Chat>,
    room: RoomKey,
    list: String,
    count: usize,
    closed: oneshot::Receiver<()>,
) {
    let mut sent = Vec::new();
    for number in 1..=count {
        if !closed.is_empty() {
            break;
        }
        // Clients add a press to this reaction only if the key is the same.
        let key = format!("{number}\u{fe0f}\u{20e3}");
        // Never cut short: a reaction without a known ID would stay.
        let Some(id) = chat.react(&room, &list, &key).await else {
            break;
        };
        sent.push(id);
    }
    // The sender is dropped when the actor ends, and the reactions stay then.
    if closed.await.is_ok() {
        for id in sent {
            chat.redact(&room, &id).await;
        }
    }
}

impl RoomActor {
    /// Whether `user` has an open list with a result of this number. Reactions
    /// name their list in `named`; messages received before the list was posted
    /// do not refer to it.
    pub(super) fn offers(
        &self,
        user: &UserId,
        number: usize,
        named: Option<&str>,
        received: Instant,
    ) -> bool {
        self.lists.get(user).is_some_and(|list| {
            named.map_or(list.posted <= received, |id| id == list.event_id)
                && list.track(number).is_some()
        })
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
        if refused.is_none()
            && let Some(list) = self.lists.remove(&actor.user)
        {
            list.close();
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
        let (closed, closed_rx) = oneshot::channel();
        self.reactions.spawn(react(
            Arc::clone(&self.deps.chat),
            self.room.clone(),
            list.clone(),
            tracks.len(),
            closed_rx,
        ));
        let list = OpenList {
            event_id: list,
            placement,
            tracks,
            posted,
            deadline: posted + LIST_LIFETIME,
            closed,
        };
        if let Some(older) = self.lists.insert(user, list) {
            self.say_expired(&older.close()).await;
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
            self.say_expired(&list.close()).await;
        }
    }

    /// Replaces the text of a list that takes no pick any more.
    pub(super) async fn say_expired(&self, list: &str) {
        let reply = Reply::Notice("The search expired.".to_owned());
        self.deps.chat.edit(&self.room, list, reply).await;
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use tokio::sync::mpsc;

    use super::super::ports::RulesWriteError;
    use super::*;

    /// Chat that reports the keys of reactions and the IDs of redacted events.
    struct Reporting(mpsc::UnboundedSender<String>);

    #[async_trait]
    impl Chat for Reporting {
        async fn reply(&self, _room: &RoomKey, _to_event: &str, reply: Reply) -> Option<String> {
            panic!("unexpected reply {reply:?}");
        }

        async fn edit(&self, _room: &RoomKey, event: &str, reply: Reply) {
            panic!("unexpected edit of {event} into {reply:?}");
        }

        async fn notice(&self, _room: &RoomKey, reply: Reply) {
            panic!("unexpected notice {reply:?}");
        }

        async fn react(&self, _room: &RoomKey, _event: &str, key: &str) -> Option<String> {
            self.0.send(key.to_owned()).unwrap();
            Some(format!("$reaction{key}"))
        }

        async fn redact(&self, _room: &RoomKey, event: &str) {
            self.0.send(event.to_owned()).unwrap();
        }

        async fn is_private(&self, _room: &RoomKey) -> bool {
            panic!("unexpected check for a private room");
        }

        async fn set_rules(
            &self,
            _room: &RoomKey,
            rules: &RoomRules,
        ) -> Result<(), RulesWriteError> {
            panic!("unexpected rules {rules:?}");
        }
    }

    #[tokio::test]
    async fn sent_reactions_go_with_the_list_but_not_with_the_actor() {
        const ONE: &str = "1\u{fe0f}\u{20e3}";
        const TWO: &str = "2\u{fe0f}\u{20e3}";
        for (list_closes, redacted) in [
            (
                true,
                vec![format!("$reaction{ONE}"), format!("$reaction{TWO}")],
            ),
            (false, vec![]),
        ] {
            let (tx, mut seen) = mpsc::unbounded_channel();
            let (closed, closed_rx) = oneshot::channel();
            let room = RoomKey::parse("!room:example.org").unwrap();
            let task = tokio::spawn(react(
                Arc::new(Reporting(tx)),
                room,
                "$list".to_owned(),
                2,
                closed_rx,
            ));
            for key in [ONE, TWO] {
                let next = tokio::time::timeout(Duration::from_secs(5), seen.recv());
                assert_eq!(next.await.unwrap().unwrap(), key);
            }
            if list_closes {
                closed.send(()).unwrap();
            } else {
                drop(closed);
            }
            let ended = tokio::time::timeout(Duration::from_secs(5), task);
            ended.await.unwrap().unwrap();
            let mut ids = Vec::new();
            while let Some(id) = seen.recv().await {
                ids.push(id);
            }
            assert_eq!(ids, redacted, "list closes: {list_closes}");
        }
    }
}
