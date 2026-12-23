// SPDX-License-Identifier: AGPL-3.0-or-later

//! Sending bot messages, reactions and the permissions state event.

use std::collections::HashMap;
use std::sync::Arc;

use canens_core::{PERMS_EVENT_TYPE, RoomKey, RoomRules, UserId};
use matrix_sdk::ruma::events::Mentions;
use matrix_sdk::ruma::events::reaction::ReactionEventContent;
use matrix_sdk::ruma::events::relation::{Annotation, InReplyTo, Reply};
use matrix_sdk::ruma::events::room::message::{Relation, RoomMessageEventContent};
use matrix_sdk::ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId};
use matrix_sdk::{Client, Room};
use tokio::sync::Mutex;

use crate::inbound::is_private;
use crate::render::Rendered;
use crate::{MatrixError, in_time, sdk_err};

/// Sends rendered replies into rooms.
#[derive(Clone)]
pub struct Outbox {
    pub(crate) client: Client,
    /// Direct rooms that this process created, by user.
    pub(crate) created: Arc<Mutex<HashMap<UserId, OwnedRoomId>>>,
}

impl std::fmt::Debug for Outbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Outbox").finish_non_exhaustive()
    }
}

/// Builds an `m.notice` for `plain` and optional HTML, optionally as a reply.
///
/// The content always carries an empty `m.mentions`, which under intentional
/// mentions (MSC3952) suppresses every ping, including `@room` in the text.
/// Returns `None` when the reply has no text.
#[must_use]
pub fn notice_content(
    r: &Rendered,
    reply_to: Option<OwnedEventId>,
) -> Option<RoomMessageEventContent> {
    let plain = r.plain.as_ref()?;
    let mut content = match &r.html {
        Some(html) => RoomMessageEventContent::notice_html(plain.clone(), html.clone()),
        None => RoomMessageEventContent::notice_plain(plain.clone()),
    };
    content.mentions = Some(Mentions::new());
    if let Some(id) = reply_to {
        content.relates_to = Some(Relation::Reply(Reply::new(InReplyTo::new(id))));
    }
    Some(content)
}

impl Outbox {
    /// Creates an outbox on top of a logged-in client.
    #[must_use]
    pub fn new(client: Client) -> Self {
        Self {
            client,
            created: Arc::default(),
        }
    }

    fn room(&self, key: &RoomKey) -> Result<Room, MatrixError> {
        let id: OwnedRoomId = RoomId::parse(key.as_str()).map_err(sdk_err)?;
        self.client
            .get_room(&id)
            .ok_or_else(|| sdk_err("the bot is not in this room"))
    }

    /// Answers the command event `to_event`: a reaction and/or a notice reply.
    pub async fn reply(
        &self,
        room: &RoomKey,
        to_event: &str,
        r: &Rendered,
    ) -> Result<(), MatrixError> {
        let room = self.room(room)?;
        let event_id = EventId::parse(to_event).map_err(sdk_err)?;
        // Attempt both; a failed reaction must not suppress the text.
        let text = match notice_content(r, Some(event_id.clone())) {
            Some(content) => room.send(content).await.map(drop).map_err(sdk_err),
            None => Ok(()),
        };
        let reaction = match r.reaction {
            Some(emoji) => {
                let annotation = Annotation::new(event_id, emoji.to_owned());
                room.send(ReactionEventContent::new(annotation))
                    .await
                    .map(drop)
                    .map_err(sdk_err)
            }
            None => Ok(()),
        };
        text.and(reaction)
    }

    /// Whether nobody but the bot and one user can read `room`, now or later.
    pub async fn is_private(&self, room: &RoomKey) -> Result<bool, MatrixError> {
        in_time(is_private(&self.room(room)?)).await
    }

    /// Sends a notice that does not answer a particular event.
    pub async fn notice(&self, room: &RoomKey, r: &Rendered) -> Result<(), MatrixError> {
        let room = self.room(room)?;
        if let Some(content) = notice_content(r, None) {
            room.send(content).await.map_err(sdk_err)?;
        }
        Ok(())
    }

    /// Same as [`Self::notice`] under a transaction ID of the caller: a homeserver that has the
    /// message drops one that repeats the ID.
    pub async fn notice_once(
        &self,
        room: &RoomKey,
        r: &Rendered,
        transaction_id: &str,
    ) -> Result<(), MatrixError> {
        let room = self.room(room)?;
        if let Some(content) = notice_content(r, None) {
            room.send(content)
                .with_transaction_id(transaction_id.into())
                .await
                .map_err(sdk_err)?;
        }
        Ok(())
    }

    /// Writes the room rules into the permissions state event.
    ///
    /// A homeserver refusal (`M_FORBIDDEN`, the bot lacks the power level to
    /// send state) is reported as [`MatrixError::Forbidden`].
    pub async fn set_rules(&self, room: &RoomKey, rules: &RoomRules) -> Result<(), MatrixError> {
        let room = self.room(room)?;
        let content = serde_json::value::to_raw_value(rules).map_err(sdk_err)?;
        match room
            .send_state_event_raw(PERMS_EVENT_TYPE, "", content)
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => {
                if matches!(
                    e.client_api_error_kind(),
                    Some(matrix_sdk::ruma::api::error::ErrorKind::Forbidden)
                ) {
                    Err(MatrixError::Forbidden)
                } else {
                    Err(sdk_err(e))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notice_has_empty_mentions_and_reply_relation() {
        let r = Rendered {
            plain: Some("@room hi".into()),
            html: Some("@room hi".into()),
            reaction: None,
        };
        let id = EventId::parse("$abc:example.org").unwrap();
        let c = notice_content(&r, Some(id)).unwrap();
        let json = serde_json::to_value(&c).unwrap();
        assert_eq!(json["msgtype"], "m.notice");
        assert_eq!(json["m.mentions"], serde_json::json!({}));
        assert_eq!(
            json["m.relates_to"]["m.in_reply_to"]["event_id"],
            "$abc:example.org"
        );
        assert_eq!(json["format"], "org.matrix.custom.html");
        assert!(notice_content(&Rendered::default(), None).is_none());
    }
}
