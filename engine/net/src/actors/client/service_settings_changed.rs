/*
 * Copyright (c) 2022-2025 Niko Bonnieure, Par le Peuple, NextGraph.org developers
 * All rights reserved.
 * Licensed under the Apache License, Version 2.0
 * <LICENSE-APACHE2 or http://www.apache.org/licenses/LICENSE-2.0>
 * or the MIT license <LICENSE-MIT or http://opensource.org/licenses/MIT>,
 * at your option. All files in the project carrying such
 * notice may not be copied, modified, or distributed except
 * according to those terms.
 */

use std::sync::Arc;
use async_std::sync::Mutex;

use ng_repo::errors::*;
use ng_repo::types::OverlayId;
use ng_repo::log::*;

use crate::app_protocol::ServiceUserStatus;
use crate::broker::BROKER;
use crate::connection::NoiseFSM;
use crate::types::*;
use crate::utils::spawn_and_log_error;
use crate::{actor::*, types::ProtocolMessage};

impl ServiceSettingsChangedReq {
    pub fn get_actor(&self, id: i64) -> Box<dyn EActor> {
        Actor::<ServiceSettingsChangedReq, ServiceUserStatus>::new_responder(id)
    }
}

impl TryFrom<ProtocolMessage> for ServiceSettingsChangedReq {
    type Error = ProtocolError;
    fn try_from(msg: ProtocolMessage) -> Result<Self, Self::Error> {
        let req: ClientRequestContentV0 = msg.try_into()?;
        if let ClientRequestContentV0::ServiceSettingsChangedReq(a) = req {
            Ok(a)
        } else {
            log_debug!("INVALID {:?}", req);
            Err(ProtocolError::InvalidValue)
        }
    }
}

impl From<ServiceSettingsChangedReq> for ProtocolMessage {
    fn from(msg: ServiceSettingsChangedReq) -> ProtocolMessage {
        ProtocolMessage::from_client_request_v0(
            ClientRequestContentV0::ServiceSettingsChangedReq(msg),
            OverlayId::nil(),
        )
    }
}

impl TryFrom<ProtocolMessage> for ServiceUserStatus {
    type Error = ProtocolError;
    fn try_from(msg: ProtocolMessage) -> Result<Self, Self::Error> {
        let res: ClientResponseContentV0 = msg.try_into()?;
        if let ClientResponseContentV0::ServiceUserStatus(a) = res {
            Ok(a)
        } else {
            log_debug!("INVALID {:?}", res);
            Err(ProtocolError::InvalidValue)
        }
    }
}

impl From<ServiceUserStatus> for ProtocolMessage {
    fn from(status: ServiceUserStatus) -> ProtocolMessage {
        ClientResponseContentV0::ServiceUserStatus(status).into()
    }
}

impl Actor<'_, ServiceSettingsChangedReq, ServiceUserStatus> {}

#[async_trait::async_trait]
impl EActor for Actor<'_, ServiceSettingsChangedReq, ServiceUserStatus> {
    async fn respond(
        &mut self,
        msg: ProtocolMessage,
        fsm: Arc<Mutex<NoiseFSM>>,
    ) -> Result<(), ProtocolError> {
        let req = ServiceSettingsChangedReq::try_from(msg)?;
        let user_id = fsm.lock().await.user_id()?;
        let id = self.id();
        // The plugin can take a while, do not block the read loop:
        spawn_and_log_error(async move {
            let sb = { BROKER.read().await.get_server_broker()? };
            let res = sb
                .read()
                .await
                .service_plugin_settings_changed(&req.service_name, &user_id)
                .await;
            let reply: ProtocolMessage = match res {
                Ok(status) => status.into(),
                Err(e) => {
                    let reply: ClientResponse = e.into();
                    reply.into()
                }
            };
            fsm.lock().await.send_in_reply_to(reply, id).await?;
            Ok(())
        });
        Ok(())
    }
}
