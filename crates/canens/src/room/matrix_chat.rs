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
    async fn reply(&self, room: &RoomKey, to_event: &str, reply: Reply) {
        if let Err(e) = self.0.reply(room, to_event, &render(&reply)).await {
            tracing::warn!(room = %room.as_str(), error = %e, "sending a reply failed");
        }
    }

    async fn notice(&self, room: &RoomKey, reply: Reply) {
        if let Err(e) = self.0.notice(room, &render(&reply)).await {
            tracing::warn!(room = %room.as_str(), error = %e, "sending a notice failed");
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
    use super::*;

    #[tokio::test]
    async fn room_that_cannot_be_checked_is_not_private() {
        let client = canens_matrix::Client::builder()
            .homeserver_url("http://127.0.0.1:9")
            .build()
            .await
            .unwrap();
        let room = RoomKey::parse("!unknown:example.org").unwrap();
        assert!(!MatrixChat(Outbox::new(client)).is_private(&room).await);
    }
}
