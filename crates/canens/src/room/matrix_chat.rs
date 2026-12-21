// SPDX-License-Identifier: AGPL-3.0-or-later

//! The room chat on top of the Matrix outbox.

use async_trait::async_trait;
use canens_core::{Reply, RoomKey, RoomRules, UserId};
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

    async fn direct(&self, user: &UserId, reply: Reply) -> bool {
        match self.0.direct(user.as_str(), &render(&reply)).await {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!(error = %e, "sending a direct message failed");
                false
            }
        }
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
