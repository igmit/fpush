use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use a2::{
    request::payload::PayloadLike, Client, ClientConfig, DefaultNotificationBuilder,
    NotificationBuilder, NotificationOptions, Priority, PushType,
};
use fpush_traits::push::{PushError, PushResult, PushTrait};

use async_trait::async_trait;
use log::{debug, error};
use serde_json::Value;

use crate::AppleApnsConfig;
pub struct FpushApns {
    apns: a2::client::Client,
    topic: String,
    voip_domains: Vec<String>,
    additional_data: Option<HashMap<String, Value>>,
}

impl FpushApns {
    pub fn allows_voip(&self, domain: &str) -> bool {
        self.voip_domains.iter().any(|entry| entry == domain)
    }

    pub async fn send_voip(&self, token: &str, iv: &str, encrypted: &str) -> PushResult<()> {
        let topic = format!("{}.voip", self.topic);
        let payload = call_payload(&topic, token, iv, encrypted)?;
        let code = match self.apns.send(payload).await {
            Ok(response) | Err(a2::Error::ResponseError(response)) => response.code,
            Err(_) => {
                error!("VoIP push transport failed");
                return Err(PushError::PushEndpointTmp);
            }
        };
        if code == 200 {
            log::info!("APNs accepted VoIP push");
        } else {
            error!("APNs rejected VoIP push (HTTP {code})");
        }
        response_code_to_push_error(code)
    }

    fn open_cert(filename: &str) -> PushResult<std::fs::File> {
        if let Ok(file) = std::fs::File::open(filename) {
            Ok(file)
        } else {
            Err(PushError::CertLoading)
        }
    }

    pub fn init(apns_config: &AppleApnsConfig) -> PushResult<Self> {
        let mut certificate = FpushApns::open_cert(apns_config.cert_file_path())?;

        let mut client_config = ClientConfig::new(apns_config.endpoint());
        client_config.pool_idle_timeout_secs = Some(apns_config.pool_idle_timeout());
        client_config.request_timeout_secs = Some(apns_config.request_timeout());

        match Client::certificate(&mut certificate, apns_config.cert_password(), client_config) {
            Ok(apns_conn) => {
                let wrapped_conn = Self {
                    apns: apns_conn,
                    topic: apns_config.topic().to_string(),
                    voip_domains: apns_config.voip_domains.clone(),
                    additional_data: apns_config.additional_data().clone(),
                };
                Ok(wrapped_conn)
            }
            Err(a2::error::Error::ReadError(e)) => {
                error!("Could not read apns: {}", e);
                Err(PushError::PushEndpointPersistent)
            }
            Err(e) => {
                error!("Problem initializing apple config: {}", e);
                Err(PushError::PushEndpointTmp)
            }
        }
    }
}

#[async_trait]
impl PushTrait for FpushApns {
    #[inline(always)]
    async fn send(&self, token: String) -> PushResult<()> {
        let notification_builder = DefaultNotificationBuilder::new()
            .set_title("New Message")
            .set_body("New Message?")
            .set_mutable_content()
            .set_sound("default");
        let mut payload = notification_builder.build(
            &token,
            NotificationOptions {
                apns_priority: Some(Priority::High),
                apns_topic: Some(&self.topic),
                apns_expiration: Some(
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_secs()
                        + 4 * 7 * 24 * 3600,
                ),
                apns_push_type: Some(PushType::Alert),
                ..Default::default()
            },
        );
        match &self.additional_data {
            None => {}
            Some(additional_data) => {
                for (key, value) in additional_data {
                    payload.add_custom_data(key, value).unwrap();
                }
            }
        }
        log::debug!(
            "Payload send to apple: {}",
            payload.clone().to_json_string().unwrap()
        );
        match self.apns.send(payload).await {
            Ok(response) => {
                debug!(
                    "Got response {} from apple for token {}",
                    response.code, token
                );
                response_code_to_push_error(response.code)
            }
            Err(e) => {
                error!("Could not send apns message to apple: {}", e);
                if let a2::Error::ResponseError(response) = e {
                    return response_code_to_push_error(response.code);
                }
                Err(PushError::PushEndpointTmp)
            }
        }
    }
}

fn call_payload<'a>(
    topic: &'a str,
    token: &'a str,
    iv: &str,
    encrypted: &str,
) -> PushResult<a2::request::payload::Payload<'a>> {
    let mut payload = DefaultNotificationBuilder::new().build(
        token,
        NotificationOptions {
            apns_priority: Some(Priority::High),
            apns_topic: Some(topic),
            apns_expiration: Some(0),
            apns_push_type: Some(PushType::Voip),
            ..Default::default()
        },
    );
    payload
        .add_custom_data("iv", &iv)
        .map_err(|_| PushError::PushEndpointPersistent)?;
    payload
        .add_custom_data("encrypted", &encrypted)
        .map_err(|_| PushError::PushEndpointPersistent)?;
    Ok(payload)
}

#[test]
fn voip_payload_is_immediate_and_has_no_message_alert() {
    let payload = call_payload("app.test.voip", "device", "nonce", "ciphertext").unwrap();
    assert!(matches!(
        payload.options.apns_push_type,
        Some(PushType::Voip)
    ));
    assert_eq!(payload.options.apns_expiration, Some(0));
    assert_eq!(payload.options.apns_topic, Some("app.test.voip"));
    let json = serde_json::to_value(&payload).unwrap();
    assert_eq!(json["encrypted"], "ciphertext");
    assert_eq!(json["iv"], "nonce");
    assert!(json["aps"].get("alert").is_none());
}

fn response_code_to_push_error(response_code: u16) -> PushResult<()> {
    match response_code {
        200 => Ok(()),
        400 => Err(PushError::PushEndpointPersistent),
        403 => Err(PushError::PushEndpointPersistent),
        405 => Err(PushError::PushEndpointPersistent),
        410 => Err(PushError::TokenBlocked),
        429 => Err(PushError::TokenRateLimited),
        500 => Err(PushError::PushEndpointTmp),
        503 => Err(PushError::PushEndpointTmp),
        ecode => {
            error!("Received unhandled error code from apple apns: {}", ecode);
            Err(PushError::Unknown(ecode))
        }
    }
}
