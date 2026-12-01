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

use crate::broker::BROKER;
use crate::connection::NoiseFSM;
use crate::types::*;
use crate::utils::spawn_and_log_error;
use crate::{actor::*, types::ProtocolMessage};

impl ServiceSetActivatedReq {
    pub fn get_actor(&self, id: i64) -> Box<dyn EActor> {
        Actor::<ServiceSetActivatedReq, ()>::new_responder(id)
    }
}

impl TryFrom<ProtocolMessage> for ServiceSetActivatedReq {
    type Error = ProtocolError;
    fn try_from(msg: ProtocolMessage) -> Result<Self, Self::Error> {
        let req: ClientRequestContentV0 = msg.try_into()?;
        if let ClientRequestContentV0::ServiceSetActivatedReq(a) = req {
            Ok(a)
        } else {
            log_debug!("INVALID {:?}", req);
            Err(ProtocolError::InvalidValue)
        }
    }
}

impl From<ServiceSetActivatedReq> for ProtocolMessage {
    fn from(msg: ServiceSetActivatedReq) -> ProtocolMessage {
        ProtocolMessage::from_client_request_v0(
            ClientRequestContentV0::ServiceSetActivatedReq(msg),
            OverlayId::nil(),
        )
    }
}

impl Actor<'_, ServiceSetActivatedReq, ()> {}

#[async_trait::async_trait]
impl EActor for Actor<'_, ServiceSetActivatedReq, ()> {
    async fn respond(
        &mut self,
        msg: ProtocolMessage,
        fsm: Arc<Mutex<NoiseFSM>>,
    ) -> Result<(), ProtocolError> {
        let req = ServiceSetActivatedReq::try_from(msg)?;
        let user_id = fsm.lock().await.user_id()?;
        let sb = { BROKER.read().await.get_server_broker()? };
        // Done within the read loop (preserve messages ordering)
        let res =
            // With creds, that's an activation; Without, a deactivation:
            match req.creds {
                Some(creds) =>
                    sb.read().await.service_plugin_activate_for_user(
                        &req.service_name, &user_id, &creds.into()).await,
                None =>
                    sb.read().await.service_plugin_deactivate_for_user(
                        &req.service_name, &user_id).await
            };
        // Out of the read loop because the plugin can take a while to answer:
        let id = self.id();
        let service_name = req.service_name;
        spawn_and_log_error(async move {
            // If that actually changed the status, notify the plugin:
            if let Ok(true) = res {
                if let Err(e) = sb
                    .read()
                    .await
                    .service_plugin_user_state_changed(&service_name, &user_id)
                    .await
                {
                    // The change is stored anyway, so just log, wtv.
                    log_err!("Plugin of {service_name} failed for user {user_id}: {e:?}");
                }
            }
            let reply: Result<(), ServerError> = res.map(|_| ());
            fsm.lock().await.send_in_reply_to(reply.into(), id).await?;
            Ok(())
        });
        Ok(())
    }
}
