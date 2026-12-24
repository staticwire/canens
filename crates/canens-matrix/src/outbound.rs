// SPDX-License-Identifier: AGPL-3.0-or-later

//! Sending bot messages, reactions and the permissions state event.

use std::collections::HashMap;
use std::sync::Arc;

use canens_core::{PERMS_EVENT_TYPE, RoomKey, RoomRules, UserId};
use matrix_sdk::ruma::events::Mentions;
use matrix_sdk::ruma::events::reaction::ReactionEventContent;
use matrix_sdk::ruma::events::relation::{Annotation, InReplyTo, Reply};
use matrix_sdk::ruma::events::room::message::{
    Relation, ReplacementMetadata, RoomMessageEventContent,
};
use matrix_sdk::ruma::{
    EventId, OwnedEventId, OwnedRoomId, OwnedTransactionId, RoomId, TransactionId,
};
use matrix_sdk::{Client, Room};
use serde_json::{Value, json};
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

/// Adds an empty list of link previews (MSC4095), so clients show none.
fn without_previews(content: &RoomMessageEventContent) -> Result<Value, MatrixError> {
    let mut content = serde_json::to_value(content).map_err(sdk_err)?;
    // Clients read an edited message from its new content.
    if let Some(new_content) = content.get_mut("m.new_content") {
        new_content["m.url_previews"] = json!([]);
    }
    content["m.url_previews"] = json!([]);
    Ok(content)
}

/// Sends `content`, built from `r`, and returns the ID of the event.
async fn send(
    room: &Room,
    r: &Rendered,
    content: RoomMessageEventContent,
    transaction_id: OwnedTransactionId,
) -> Result<OwnedEventId, MatrixError> {
    let sent = if r.no_previews {
        room.send_raw("m.room.message", without_previews(&content)?)
            .with_transaction_id(&transaction_id)
            .await
    } else {
        room.send(content).with_transaction_id(transaction_id).await
    };
    Ok(sent.map_err(sdk_err)?.response.event_id)
}

/// Puts the reaction `key` on `event_id` and returns the ID of the reaction.
async fn annotate(
    room: &Room,
    event_id: OwnedEventId,
    key: &str,
) -> Result<OwnedEventId, MatrixError> {
    let annotation = Annotation::new(event_id, key.to_owned());
    let sent = room.send(ReactionEventContent::new(annotation)).await;
    Ok(sent.map_err(sdk_err)?.response.event_id)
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
    /// Returns the event ID of the notice, `None` when the reply has no text.
    pub async fn reply(
        &self,
        room: &RoomKey,
        to_event: &str,
        r: &Rendered,
    ) -> Result<Option<String>, MatrixError> {
        let room = self.room(room)?;
        let event_id = EventId::parse(to_event).map_err(sdk_err)?;
        // Attempt both; a failed reaction must not suppress the text.
        let text = match notice_content(r, Some(event_id.clone())) {
            Some(content) => send(&room, r, content, TransactionId::new())
                .await
                .map(|id| Some(id.to_string())),
            None => Ok(None),
        };
        let reaction = match r.reaction {
            Some(emoji) => annotate(&room, event_id, emoji).await.map(drop),
            None => Ok(()),
        };
        let id = text?;
        reaction.map(|()| id)
    }

    /// Replaces the text of the earlier message `event_id` of the bot; a
    /// reaction in `r` is not sent.
    pub async fn edit(
        &self,
        room: &RoomKey,
        event_id: &str,
        r: &Rendered,
    ) -> Result<(), MatrixError> {
        let room = self.room(room)?;
        let event_id = EventId::parse(event_id).map_err(sdk_err)?;
        if let Some(content) = notice_content(r, None) {
            let edit = content.make_replacement(ReplacementMetadata::new(event_id, None));
            send(&room, r, edit, TransactionId::new()).await?;
        }
        Ok(())
    }

    /// Puts the reaction `key` on `event_id`. Returns the event ID of the reaction.
    pub async fn react(
        &self,
        room: &RoomKey,
        event_id: &str,
        key: &str,
    ) -> Result<String, MatrixError> {
        let event_id = EventId::parse(event_id).map_err(sdk_err)?;
        let id = annotate(&self.room(room)?, event_id, key).await?;
        Ok(id.to_string())
    }

    /// Redacts the event `event_id` of the bot.
    pub async fn redact(&self, room: &RoomKey, event_id: &str) -> Result<(), MatrixError> {
        let event_id = EventId::parse(event_id).map_err(sdk_err)?;
        let redacted = self.room(room)?.redact(&event_id, None, None).await;
        redacted.map(drop).map_err(sdk_err)
    }

    /// Whether nobody but the bot and one user can read `room`, now or later.
    pub async fn is_private(&self, room: &RoomKey) -> Result<bool, MatrixError> {
        in_time(is_private(&self.room(room)?)).await
    }

    /// Sends a notice that does not answer a particular event.
    pub async fn notice(&self, room: &RoomKey, r: &Rendered) -> Result<(), MatrixError> {
        let room = self.room(room)?;
        if let Some(content) = notice_content(r, None) {
            send(&room, r, content, TransactionId::new()).await?;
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
            send(&room, r, content, transaction_id.into()).await?;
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
            ..Rendered::default()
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
