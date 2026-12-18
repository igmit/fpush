use crate::config::fpush_config::FpushConfig;
use crate::xmpp::error_messages::send_wait_iq_reason_old_prosody;
use crate::{
    error::{Error, Result},
    xmpp::error_messages::{send_ack_iq, send_error_iq, send_error_policy_iq, send_error_wait_iq},
};
use fpush_push::{
    FpushPushArc, PushRequestError, PushRequestResult, WakeScope, ACCOUNT_HINT_OPTION,
    ACCOUNT_WAKE_FEATURE,
};

use base64::{engine::general_purpose::STANDARD, Engine};
use futures::{SinkExt, StreamExt};
use log::{debug, error, info, warn};

use tokio::sync::mpsc;
use tokio_xmpp::connect::{DnsConfig, TcpServerConnector};
use tokio_xmpp::Component;
use xmpp::agent::Element;
use xmpp_parsers::disco::DiscoInfoResult;
use xmpp_parsers::{iq::Iq, jid::Jid, pubsub::PubSub};

pub(crate) async fn init_component_connection(
    config: &FpushConfig,
) -> Result<Component<TcpServerConnector>> {
    let component = Component::new_plaintext(
        config.component().component_hostname(),
        config.component().component_key(),
        DnsConfig::no_srv(
            config.component().server_hostname(),
            *config.component().server_port(),
        ),
    )
    .await?;

    Ok(component)
}

#[inline(always)]
pub(crate) async fn message_loop_main_thread(
    mut conn: tokio_xmpp::Component<TcpServerConnector>,
    push_modules: FpushPushArc,
) {
    // #[cfg(feature = "random_delay_before_push")]
    //let mut rng = rand::thread_rng();

    let (out_sender, mut out_recv) = mpsc::channel::<Iq>(3000);
    loop {
        tokio::select! {
            xmpp_msg = out_recv.recv() => {
                if let Some(msg) = xmpp_msg {
                    if let Err(e) = conn.send(msg.into()).await {
                        error!("Could not reply iq: {}", e);
                    }
                } else {
                    error!("Connection closed");
                    return;
                }
            }
            xmpp_poll = conn.next() => {
                match xmpp_poll {
                    Some(stanza) => {
                        dispatch_xmpp_msg_to_thread(&out_sender, push_modules.clone(), stanza);
                    },
                    None => {
                        error!("The stream was closed, opening new connection");
                        return;
                    }
                }
            },
            else => {
                error!("Main loop error: Closing");
                return;
            }
        };
    }
    // TODO: batch out iq's together send every xxxms out
}

#[inline(always)]
fn dispatch_xmpp_msg_to_thread(
    conn: &mpsc::Sender<Iq>,
    push_modules: FpushPushArc,
    stanza: Element,
) {
    let conn_to_master = conn.clone();
    tokio::spawn(async move {
        handle_iq(&conn_to_master, push_modules, stanza).await;
    });
}

#[inline(always)]
async fn handle_iq(conn: &mpsc::Sender<Iq>, push_modules: FpushPushArc, stanza: Element) {
    // parse message
    match Iq::try_from(stanza) {
        Err(e) => {
            debug!("Could not parse stanza: {}", e);
        }
        Ok(iq) => {
            let (to, from, iq_payload) = match (iq.to, iq.from, iq.payload) {
                (Some(to), Some(from), xmpp_parsers::iq::IqType::Set(iq_payload)) => {
                    (to, from, iq_payload)
                }
                (Some(to), Some(from), xmpp_parsers::iq::IqType::Get(iq_payload)) => {
                    if iq_payload.name() == "query" {
                        // handle disco
                        if xmpp_parsers::disco::DiscoInfoQuery::try_from(iq_payload).is_err() {
                            send_error_iq(conn, &iq.id, from, to).await;
                            return;
                        }
                        info!("Handling disco info request from: {}", from);
                        // handle disco
                        let mut features =
                            vec![xmpp_parsers::disco::Feature::new("urn:xmpp:serverinfo:0")];
                        if push_modules.supports_account_scoped_wakes() {
                            features.push(xmpp_parsers::disco::Feature::new(ACCOUNT_WAKE_FEATURE));
                        }
                        for module in push_modules.voip_modules(from.domain().as_str()) {
                            features.push(xmpp_parsers::disco::Feature::new(format!(
                                "urn:mpjabber:push:voip:0#{module}"
                            )));
                        }
                        let disco_info_result = DiscoInfoResult {
                            node: None,
                            identities: vec![],
                            features,
                            extensions: vec![],
                        };
                        if let Err(e) = conn
                            .send(
                                Iq::from_result(iq.id.to_owned(), Some(disco_info_result))
                                    .with_from(to)
                                    .with_to(from),
                            )
                            .await
                        {
                            error!(
                                "Could not forward disco info result iq to main handler: {}",
                                e
                            );
                        }
                    } else if iq_payload.name() == "ping" {
                        info!("Received ping from {}", from);
                        send_ack_iq(conn, &iq.id, from, to).await;
                    } else {
                        send_error_iq(conn, &iq.id, from, to).await;
                    }
                    return;
                }
                (Some(to), Some(from), _) => {
                    info!("Received unhandled iq from {}", from);
                    send_error_iq(conn, &iq.id, from, to).await;
                    return;
                }
                (_, None, _) => {
                    warn!("Received iq without from");
                    return;
                }
                (_, _, _) => {
                    return;
                }
            };
            let call = voip_invitation(&from, &iq_payload);
            let (module_id, token, scope) = match parse_push_target(iq_payload) {
                Ok(target) => target,
                Err(e) => {
                    warn!(
                        "Could not retrieve token or module_id: {} source: {}",
                        e, from
                    );
                    send_wait_iq_reason_old_prosody(conn, &iq.id, from, to).await;
                    return;
                }
            };
            debug!("Selected push_module {} for JID {}", module_id, from);
            if let Some((device, iv, encrypted)) = call {
                if let Some(result) = push_modules
                    .try_voip(&module_id, from.domain().as_str(), &device, &iv, &encrypted)
                    .await
                {
                    handle_push_result(conn, &module_id, "", &result, from, to, iq.id).await;
                    return;
                }
            }
            // handle_push_request
            let push_result = push_modules
                .push_scoped(&module_id, token.clone(), scope)
                .await;
            handle_push_result(conn, &module_id, &token, &push_result, from, to, iq.id).await
        }
    }
}

async fn handle_push_result(
    conn: &mpsc::Sender<Iq>,
    module_id: &str,
    token: &str,
    push_result: &PushRequestResult<()>,
    from: Jid,
    to: Jid,
    iq_id: String,
) {
    match push_result {
        Ok(()) => send_ack_iq(conn, &iq_id, from, to).await,
        Err(PushRequestError::TokenRatelimited) => {
            // Some admins did not understood the wait_iq -> we know send an ack
            send_ack_iq(conn, &iq_id, from, to).await
        }
        Err(PushRequestError::TokenBlocked) => {
            warn!(
                "{}: Received push request from blocked token {} from {}",
                module_id, token, from
            );
            send_error_policy_iq(conn, &iq_id, from, to).await;
        }
        // XMPP servers disable push for the device on any error that is not of
        // type wait, so only errors caused by the token itself may use cancel.
        Err(PushRequestError::Internal) => {
            warn!(
                "{}: Incountered internal push error for token {} from {}",
                module_id, token, from
            );
            send_error_wait_iq(conn, &iq_id, from, to).await;
        }
        Err(PushRequestError::UnknownPushModule) => {
            error!(
                "{}: Unknown push module requested for token {} from {}",
                module_id, token, from
            );
            send_error_wait_iq(conn, &iq_id, from, to).await;
        }
    }
}

// Inspect only the Tigase JMI marker. Ordinary encrypted notifications,
// priority tags and unrecognized payloads keep the normal alert path.
fn voip_invitation(from: &Jid, root: &Element) -> Option<(String, String, String)> {
    if from.node().is_some() || from.resource().is_some() {
        return None;
    }
    const PS: &str = "http://jabber.org/protocol/pubsub";
    const FORM: &str = "jabber:x:data";
    let publish = root.get_child("publish", PS)?;
    let item = publish.get_child("item", PS)?;
    if publish.children().count() != 1 || item.children().count() != 1 {
        return None;
    }
    let notification = item.get_child("notification", "urn:xmpp:push:0")?;
    let mut envelopes = notification
        .children()
        .filter(|e| e.is("encrypted", "tigase:push:encrypt:0"));
    let envelope = envelopes.next()?;
    if envelopes.next().is_some() || envelope.attr("type")? != "voip" {
        return None;
    }
    let iv = envelope.attr("iv")?;
    let encrypted = envelope.text();
    if iv.len() != 16
        || STANDARD.decode(iv).ok()?.len() != 12
        || encrypted.len() > 4096
        || STANDARD.decode(&encrypted).ok()?.len() <= 16
    {
        return None;
    }
    let form = root
        .get_child("publish-options", PS)?
        .get_child("x", FORM)?;
    let mut fields = form
        .children()
        .filter(|e| e.is("field", FORM) && e.attr("var") == Some("mpjabber#voip-token"));
    let field = fields.next()?;
    if fields.next().is_some() || field.children().count() != 1 {
        return None;
    }
    let token = field.get_child("value", FORM)?.text();
    if !(64..=512).contains(&token.len())
        || token.len() % 2 != 0
        || !token.bytes().all(|c| c.is_ascii_hexdigit())
        || publish.attr("node")?.eq_ignore_ascii_case(&token)
    {
        return None;
    }
    Some((token, iv.to_owned(), encrypted))
}

#[inline(always)]
fn parse_push_target(iq_payload: Element) -> Result<(String, String, WakeScope)> {
    if let Ok(pubsub) = PubSub::try_from(iq_payload) {
        match pubsub {
            PubSub::Publish {
                publish: pubsub_payload,
                publish_options: None,
            } => Ok((
                "default".to_string(),
                pubsub_payload.node.0,
                WakeScope::default(),
            )),
            PubSub::Publish {
                publish: pubsub_payload,
                publish_options: Some(publish_options),
            } => {
                let mut module = None;
                let mut hint_seen = false;
                let mut scope = WakeScope::default();
                if let Some(form) = publish_options.form {
                    if form.fields.len() > 5 {
                        return Err(Error::PubSubToManyPublishOptions);
                    }
                    for field in form.fields {
                        match field.var.as_deref() {
                            Some("pushModule") if module.is_none() => {
                                module = field.values.into_iter().next();
                            }
                            Some("mpjabber#voip-token") => {}
                            Some(ACCOUNT_HINT_OPTION) => {
                                scope = if !hint_seen && field.values.len() == 1 {
                                    WakeScope::from_account_hint(
                                        field.values.into_iter().next().unwrap(),
                                    )
                                } else {
                                    WakeScope::default()
                                };
                                hint_seen = true;
                            }
                            // Legacy parsing stopped as soon as it found the module.
                            _ if module.is_some() => {}
                            _ => {
                                return Err(Error::PubSubInvalidPushModuleConfiguration);
                            }
                        }
                    }
                }
                Ok((
                    module.unwrap_or_else(|| "default".to_owned()),
                    pubsub_payload.node.0,
                    scope,
                ))
            }
            _ => Err(Error::PubSubNonPublish),
        }
    } else {
        Err(Error::PubSubInvalidFormat)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ACCOUNT: &str = "11111111-1111-1111-1111-111111111111";
    const ACCOUNT_FIELD: &str =
        "<field var='mpjabber#fcm-account'><value>11111111-1111-1111-1111-111111111111</value></field>";
    const MODULE_FIELD: &str = "<field var='pushModule'><value>fcm</value></field>";

    fn publish_with_fields(fields: &str) -> Element {
        format!(
            "<pubsub xmlns='http://jabber.org/protocol/pubsub'>\
             <publish node='token'><item><notification xmlns='urn:xmpp:push:0'/></item></publish>\
             <publish-options><x xmlns='jabber:x:data' type='submit'>\
             <field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/pubsub#publish-options</value></field>\
             {fields}</x></publish-options></pubsub>"
        ).parse().unwrap()
    }

    #[test]
    fn only_a_tagged_tigase_call_with_a_distinct_token_is_routed_to_voip() {
        let token = "ab".repeat(32);
        let field = format!("<field var='mpjabber#voip-token'><value>{token}</value></field>");
        let domain: Jid = "example.test".parse().unwrap();
        let xml = format!("<pubsub xmlns='http://jabber.org/protocol/pubsub'>
            <publish node='messages'><item><notification xmlns='urn:xmpp:push:0'>
                <encrypted xmlns='tigase:push:encrypt:0' type='voip' iv='AAAAAAAAAAAAAAAA'>AAAAAAAAAAAAAAAAAAAAAAAA</encrypted>
            </notification></item></publish>
            <publish-options><x xmlns='jabber:x:data' type='submit'>{field}{MODULE_FIELD}</x></publish-options>
            </pubsub>");
        let stanza: Element = xml.parse().unwrap();
        for sender in [
            "user@example.test",
            "user@example.test/app",
            "example.test/resource",
        ] {
            assert!(voip_invitation(&sender.parse().unwrap(), &stanza).is_none());
        }
        assert_eq!(voip_invitation(&domain, &stanza).unwrap().0, token);
        assert_eq!(parse_push_target(stanza).unwrap().1, "messages");
        for bad in [
            xml.replace("type='voip'", ""),
            xml.replace("tigase:", "other:"),
            xml.replace("iv='A", "iv='!"),
            xml.replace(&field, ""),
            xml.replace(&field, &field.repeat(2)),
            xml.replace("messages", &token),
            xml.replace("messages", &token.to_ascii_uppercase()),
        ] {
            assert!(voip_invitation(&domain, &bad.parse().unwrap()).is_none());
        }
    }

    #[test]
    fn account_and_module_options_are_order_independent() {
        for fields in [
            format!("{MODULE_FIELD}{ACCOUNT_FIELD}"),
            format!("{ACCOUNT_FIELD}{MODULE_FIELD}"),
        ] {
            let (module, token, scope) = parse_push_target(publish_with_fields(&fields)).unwrap();
            assert_eq!(module, "fcm");
            assert_eq!(token, "token");
            assert_eq!(scope.account_list().as_deref(), Some(ACCOUNT));
        }
    }

    #[test]
    fn missing_malformed_or_ambiguous_hint_is_generic() {
        let invalid = "<field var='mpjabber#fcm-account'><value>alice@example.test</value></field>";
        let multiple = "<field var='mpjabber#fcm-account'><value>11111111-1111-1111-1111-111111111111</value><value>22222222-2222-2222-2222-222222222222</value></field>";
        for hints in [
            "".to_owned(),
            invalid.to_owned(),
            multiple.to_owned(),
            format!("{ACCOUNT_FIELD}{ACCOUNT_FIELD}"),
        ] {
            let (module, token, scope) =
                parse_push_target(publish_with_fields(&format!("{MODULE_FIELD}{hints}"))).unwrap();
            assert_eq!((module.as_str(), token.as_str()), ("fcm", "token"));
            assert_eq!(scope, WakeScope::default());
        }
    }

    #[test]
    fn preserves_legacy_module_and_unexpected_option_rules() {
        let unexpected = "<field var='unexpected'><value>something</value></field>";
        assert!(
            parse_push_target(publish_with_fields(&format!("{unexpected}{MODULE_FIELD}"))).is_err()
        );
        assert_eq!(
            parse_push_target(publish_with_fields(&format!("{MODULE_FIELD}{unexpected}")))
                .unwrap()
                .0,
            "fcm"
        );
        let (module, token, scope) = parse_push_target(publish_with_fields("")).unwrap();
        assert_eq!((module.as_str(), token.as_str()), ("default", "token"));
        assert_eq!(scope, WakeScope::default());
    }
}
