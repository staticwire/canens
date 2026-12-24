// SPDX-License-Identifier: AGPL-3.0-or-later

//! The room chat on top of the Matrix outbox.

use async_trait::async_trait;
use canens_core::{Reply, RoomKey, RoomRules};
use canens_matrix::{MatrixError, Outbox, render};

use super::ports::{Chat, RulesWriteError};

/// Sends room replies as Matrix messages. Failures are logged and dropped:
/// a reply that cannot be sent must not stop the room.
#[derive(Debug, Clone)]
pub struct MatrixChat(pub Outbox);

#[async_trait]
impl Chat for MatrixChat {
    async fn reply(&self, room: &RoomKey, to_event: &str, reply: Reply) -> Option<String> {
        self.0
            .reply(room, to_event, &render(&reply))
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(room = %room.as_str(), error = %e, "sending a reply failed");
                None
            })
    }

    async fn edit(&self, room: &RoomKey, event: &str, reply: Reply) {
        if let Err(e) = self.0.edit(room, event, &render(&reply)).await {
            tracing::warn!(room = %room.as_str(), error = %e, "editing a message failed");
        }
    }

    async fn notice(&self, room: &RoomKey, reply: Reply) {
        if let Err(e) = self.0.notice(room, &render(&reply)).await {
            tracing::warn!(room = %room.as_str(), error = %e, "sending a notice failed");
        }
    }

    async fn react(&self, room: &RoomKey, event: &str, key: &str) -> Option<String> {
        self.0
            .react(room, event, key)
            .await
            .inspect_err(
                |e| tracing::warn!(room = %room.as_str(), error = %e, "sending a reaction failed"),
            )
            .ok()
    }

    async fn redact(&self, room: &RoomKey, event: &str) {
        if let Err(e) = self.0.redact(room, event).await {
            tracing::warn!(room = %room.as_str(), error = %e, "redacting an event failed");
        }
    }

    async fn is_private(&self, room: &RoomKey) -> bool {
        self.0.is_private(room).await.unwrap_or_else(|e| {
            tracing::warn!(room = %room.as_str(), error = %e, "cannot check who can read a room");
            false
        })
    }

    async fn set_rules(&self, room: &RoomKey, rules: &RoomRules) -> Result<(), RulesWriteError> {
        match self.0.set_rules(room, rules).await {
            Ok(()) => Ok(()),
            Err(MatrixError::Forbidden) => Err(RulesWriteError::Forbidden),
            Err(e) => {
                tracing::warn!(room = %room.as_str(), error = %e, "writing the rules failed");
                Err(RulesWriteError::Other(
                    "the homeserver refused the change".to_owned(),
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::http::{StatusCode, Uri};
    use matrix_sdk::authentication::matrix::MatrixSession;
    use matrix_sdk::config::SyncSettings;
    use matrix_sdk::{SessionMeta, SessionTokens};
    use serde_json::{Value, json};
    use tokio::sync::mpsc;

    use super::*;

    /// Chat of a client that is in no room.
    async fn chat() -> MatrixChat {
        let client = canens_matrix::Client::builder()
            .homeserver_url("http://127.0.0.1:9")
            .build()
            .await
            .unwrap();
        MatrixChat(Outbox::new(client))
    }

    /// Chat of a client that is in `!room:example.org`, and the messages,
    /// reactions and redactions that its homeserver took.
    async fn joined_chat() -> (MatrixChat, mpsc::UnboundedReceiver<Value>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let app = Router::new().fallback(move |uri: Uri, body: String| {
            let path = uri.path();
            let (status, answer) = if path.ends_with("/versions") {
                (StatusCode::OK, json!({"versions": ["v1.11"]}))
            } else if path.ends_with("/sync") {
                let rooms = json!({"join": {"!room:example.org": {}}});
                (StatusCode::OK, json!({"next_batch": "s1", "rooms": rooms}))
            } else if path.contains("/send/m.room.message/") {
                tx.send(serde_json::from_str(&body).unwrap()).unwrap();
                (StatusCode::OK, json!({"event_id": "$sent"}))
            } else if path.contains("/send/m.reaction/") {
                tx.send(serde_json::from_str(&body).unwrap()).unwrap();
                (StatusCode::OK, json!({"event_id": "$reaction"}))
            } else if let Some((_, redaction)) = path.split_once("/redact/") {
                let id = redaction.split('/').next().unwrap();
                let id = id.replace("%24", "$");
                tx.send(json!({"redacts": id})).unwrap();
                (StatusCode::OK, json!({"event_id": "$redaction"}))
            } else {
                let error = json!({"errcode": "M_NOT_FOUND", "error": "not found"});
                (StatusCode::NOT_FOUND, error)
            };
            async move { (status, answer.to_string()) }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let client = canens_matrix::Client::builder()
            .homeserver_url(url)
            .build()
            .await
            .unwrap();
        client
            .restore_session(MatrixSession {
                meta: SessionMeta {
                    user_id: "@canens:example.org".try_into().unwrap(),
                    device_id: "TEST".into(),
                },
                tokens: SessionTokens {
                    access_token: "token".to_owned(),
                    refresh_token: None,
                },
            })
            .await
            .unwrap();
        client.sync_once(SyncSettings::new()).await.unwrap();
        (MatrixChat(Outbox::new(client)), rx)
    }

    #[tokio::test]
    async fn room_that_cannot_be_checked_is_not_private() {
        let room = RoomKey::parse("!unknown:example.org").unwrap();
        assert!(!chat().await.is_private(&room).await);
    }

    #[tokio::test]
    async fn failed_reply_has_no_id() {
        let room = RoomKey::parse("!unknown:example.org").unwrap();
        let reply = Reply::Notice("hi".to_owned());
        assert_eq!(chat().await.reply(&room, "$command", reply).await, None);
    }

    #[tokio::test]
    async fn failed_reaction_has_no_id() {
        let room = RoomKey::parse("!unknown:example.org").unwrap();
        assert_eq!(chat().await.react(&room, "$list", "1").await, None);
    }

    #[tokio::test]
    async fn sent_reply_has_the_id_of_the_homeserver() {
        let (chat, mut sent) = joined_chat().await;
        let room = RoomKey::parse("!room:example.org").unwrap();
        let reply = Reply::Notice("hi".to_owned());
        let id = chat.reply(&room, "$command", reply).await;
        assert_eq!(id.as_deref(), Some("$sent"));
        assert_eq!(sent.try_recv().unwrap()["body"], "hi");
    }

    #[tokio::test]
    async fn edit_replaces_the_message() {
        let (chat, mut sent) = joined_chat().await;
        let room = RoomKey::parse("!room:example.org").unwrap();
        let reply = Reply::Notice("new".to_owned());
        chat.edit(&room, "$sent", reply).await;
        let message = sent.try_recv().unwrap();
        assert_eq!(
            message["m.relates_to"],
            json!({"rel_type": "m.replace", "event_id": "$sent"})
        );
        assert_eq!(message["m.new_content"]["body"], "new");
    }

    #[tokio::test]
    async fn failed_edit_is_dropped() {
        let (chat, mut sent) = joined_chat().await;
        let room = RoomKey::parse("!unknown:example.org").unwrap();
        let reply = Reply::Notice("new".to_owned());
        chat.edit(&room, "$sent", reply).await;
        assert!(sent.try_recv().is_err());
    }

    #[tokio::test]
    async fn sent_reaction_has_the_id_of_the_homeserver() {
        let (chat, mut sent) = joined_chat().await;
        let room = RoomKey::parse("!room:example.org").unwrap();
        let id = chat.react(&room, "$list", "1").await;
        assert_eq!(id.as_deref(), Some("$reaction"));
        assert_eq!(
            sent.try_recv().unwrap()["m.relates_to"],
            json!({"rel_type": "m.annotation", "event_id": "$list", "key": "1"})
        );
    }

    #[tokio::test]
    async fn redaction_names_the_event() {
        let (chat, mut sent) = joined_chat().await;
        let room = RoomKey::parse("!room:example.org").unwrap();
        chat.redact(&room, "$reaction").await;
        assert_eq!(sent.try_recv().unwrap(), json!({"redacts": "$reaction"}));
    }

    #[tokio::test]
    async fn failed_redaction_is_dropped() {
        let (chat, mut sent) = joined_chat().await;
        let room = RoomKey::parse("!unknown:example.org").unwrap();
        chat.redact(&room, "$reaction").await;
        assert!(sent.try_recv().is_err());
    }
}
