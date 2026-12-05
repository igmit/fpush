use std::{collections::HashMap, path::Path};

use fpush_traits::push::{PushError, PushResult, PushTrait};
use fpush_traits::wake::{WakeScope, ACCOUNTS_DATA_KEY};

use async_trait::async_trait;
use google_fcm1::{
    api::{AndroidConfig, Message, SendMessageRequest},
    hyper_rustls, hyper_util, yup_oauth2, FirebaseCloudMessaging,
};
use log::{error, warn};

use serde::Deserialize;

use crate::config::GoogleFcmConfig;
pub struct FpushFcm {
    fcm_conn: FirebaseCloudMessaging<
        hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
    >,
    fcm_parent: String,
}

impl FpushFcm {
    async fn load_oauth2_app_secret(fcm_config: &GoogleFcmConfig) -> yup_oauth2::ServiceAccountKey {
        match yup_oauth2::read_service_account_key(Path::new(fcm_config.fcm_secret_path())).await {
            Ok(s) => s,
            Err(e) => panic!(
                "Could not read fcm config file at {} reason: {}",
                fcm_config.fcm_secret_path(),
                e
            ),
        }
    }

    pub async fn init(fcm_config: &GoogleFcmConfig) -> PushResult<Self> {
        let fcm_secret = Self::load_oauth2_app_secret(fcm_config).await;

        // create login auth object
        let auth = match yup_oauth2::ServiceAccountAuthenticator::builder(fcm_secret.clone())
            .build()
            .await
        {
            Ok(auth) => auth,
            Err(e) => {
                error!("Could not load fcm DeviceFlowAuthenticator: {}", e);
                return Err(PushError::CertLoading);
            }
        };

        let hyper_client =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                .build(
                    hyper_rustls::HttpsConnectorBuilder::new()
                        .with_native_roots()
                        .unwrap()
                        .https_only()
                        .enable_http2()
                        .build(),
                );
        let fcm_conn = FirebaseCloudMessaging::new(hyper_client, auth);
        Ok(Self {
            fcm_conn,
            fcm_parent: format!("projects/{}", fcm_secret.project_id.unwrap()),
        })
    }
}

#[derive(Debug, Deserialize)]
struct FcmErrorResponse {
    error: FcmErrorDetails,
}

#[derive(Debug, Deserialize)]
struct FcmErrorDetails {
    code: u16,
    #[serde(default)]
    details: Vec<FcmErrorDetail>,
    #[allow(dead_code)]
    #[serde(default)]
    message: String,
    #[allow(dead_code)]
    #[serde(default)]
    status: String,
}

// Only the google.firebase.fcm.v1.FcmError entry has an errorCode, other
// detail types (e.g. google.rpc.BadRequest) can come along with it.
#[derive(Debug, Deserialize)]
struct FcmErrorDetail {
    #[serde(rename = "@type", default)]
    type_url: String,
    #[serde(rename = "errorCode", default)]
    error_code: Option<FcmErrorCode>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum FcmErrorCode {
    UnspecifiedError,
    InvalidArgument,
    Unregistered,
    SenderIdMismatch,
    QuotaExceeded,
    Unavailable,
    Internal,
    ThirdPartyAuthError,
    #[serde(other)]
    Other,
}

// Only errors caused by the token itself may block it. Outages, quota and our
// own credentials are temporary and must not get the token blocked.
fn map_fcm_error(error: &FcmErrorDetails) -> PushError {
    let fcm_code = error
        .details
        .iter()
        .filter(|detail| detail.type_url == "type.googleapis.com/google.firebase.fcm.v1.FcmError")
        .find_map(|detail| detail.error_code.as_ref());
    match fcm_code {
        Some(FcmErrorCode::Unregistered) | Some(FcmErrorCode::SenderIdMismatch) => {
            PushError::TokenBlocked
        }
        Some(FcmErrorCode::QuotaExceeded) => PushError::TokenRateLimited,
        Some(FcmErrorCode::Unavailable)
        | Some(FcmErrorCode::Internal)
        | Some(FcmErrorCode::ThirdPartyAuthError) => PushError::PushEndpointTmp,
        _ => match error.code {
            429 => PushError::TokenRateLimited,
            401 | 403 | 404 | 500..=599 => PushError::PushEndpointTmp,
            code => PushError::Unknown(code),
        },
    }
}

#[async_trait]
impl PushTrait for FpushFcm {
    #[inline(always)]
    async fn send(&self, token: String) -> PushResult<()> {
        self.send_scoped(token, WakeScope::default()).await
    }
}

impl FpushFcm {
    pub async fn send_scoped(&self, token: String, scope: WakeScope) -> PushResult<()> {
        let req = SendMessageRequest {
            message: Some(create_push_message(token, scope)),
            validate_only: None,
        };

        let fcm_result = self
            .fcm_conn
            .projects()
            .messages_send(req, &self.fcm_parent)
            .doit()
            .await;
        match fcm_result {
            Err(google_fcm1::Error::BadRequest(error_body)) => {
                warn!("FCM returned {}", error_body);
                match serde_json::from_value::<FcmErrorResponse>(error_body) {
                    Ok(body) => Err(map_fcm_error(&body.error)),
                    Err(e) => {
                        error!("Could not parse fcm response: {}", e);
                        Err(PushError::PushEndpointTmp)
                    }
                }
            }
            Err(e) => {
                warn!("FCM returned {}", e);
                Err(PushError::PushEndpointTmp)
            }
            Ok(_) => Ok(()),
        }
    }
}

#[inline(always)]
fn create_push_message(token: String, scope: WakeScope) -> Message {
    let (data, collapse_key) = match scope.account_list() {
        Some(accounts) => (
            HashMap::from([(ACCOUNTS_DATA_KEY.to_owned(), accounts)]),
            None,
        ),
        // A generic wake covers the whole installation. Scoped wakes can
        // cover different accounts, so FCM must deliver each independently.
        None => (HashMap::new(), Some("fpush".to_owned())),
    };
    Message {
        data: Some(data),
        token: Some(token),
        android: Some(AndroidConfig {
            priority: Some("NORMAL".to_string()),
            collapse_key,
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_message_is_normal_priority_and_collapsible() {
        let msg = serde_json::to_value(create_push_message(
            "token".to_string(),
            WakeScope::default(),
        ))
        .unwrap();
        assert_eq!(msg["token"], "token");
        assert_eq!(msg["android"]["priority"], "NORMAL");
        assert_eq!(msg["android"]["collapseKey"], "fpush");
        assert_eq!(msg["data"], serde_json::json!({}));
        assert!(msg["notification"].is_null());
    }

    #[test]
    fn scoped_message_includes_all_hints_and_cannot_replace_other_wakes() {
        const FIRST: &str = "11111111-1111-1111-1111-111111111111";
        const SECOND: &str = "22222222-2222-2222-2222-222222222222";
        let mut scope = WakeScope::from_account_hint(FIRST.to_owned());
        scope.merge(WakeScope::from_account_hint(SECOND.to_owned()));
        let mut msg = serde_json::to_value(create_push_message("token".to_owned(), scope)).unwrap();
        // The FCM client strips null properties before serializing the request.
        google_fcm1::common::remove_json_null_values(&mut msg);
        assert_eq!(msg["data"][ACCOUNTS_DATA_KEY], format!("{FIRST},{SECOND}"));
        assert_eq!(msg["android"]["priority"], "NORMAL");
        assert!(msg["android"].get("collapseKey").is_none());
    }

    fn fcm_error(body: serde_json::Value) -> PushError {
        map_fcm_error(
            &serde_json::from_value::<FcmErrorResponse>(body)
                .unwrap()
                .error,
        )
    }

    #[test]
    fn unregistered_token_is_blocked() {
        let err = fcm_error(serde_json::json!({"error": {
            "code": 404, "message": "Requested entity was not found.", "status": "NOT_FOUND",
            "details": [{"@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError",
                         "errorCode": "UNREGISTERED"}]}}));
        assert!(matches!(err, PushError::TokenBlocked));
    }

    #[test]
    fn not_found_without_a_token_error_is_temporary() {
        let err = fcm_error(serde_json::json!({"error": {"code": 404}}));
        assert!(matches!(err, PushError::PushEndpointTmp));

        let err = fcm_error(serde_json::json!({"error": {
            "code": 404, "message": "Project not found.", "status": "NOT_FOUND",
            "details": [{"@type": "type.googleapis.com/google.rpc.ResourceInfo",
                         "resourceType": "firebase.googleapis.com/Project"}]}}));
        assert!(matches!(err, PushError::PushEndpointTmp));
    }

    #[test]
    fn token_error_code_from_an_unrelated_detail_is_ignored() {
        let err = fcm_error(serde_json::json!({"error": {
            "code": 404, "status": "NOT_FOUND",
            "details": [{"@type": "type.googleapis.com/google.rpc.ErrorInfo",
                         "errorCode": "UNREGISTERED"}]}}));
        assert!(matches!(err, PushError::PushEndpointTmp));
    }

    #[test]
    fn unavailable_is_temporary() {
        let err = fcm_error(serde_json::json!({"error": {
            "code": 503, "message": "The service is currently unavailable.", "status": "UNAVAILABLE",
            "details": [{"@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError",
                         "errorCode": "UNAVAILABLE"}]}}));
        assert!(matches!(err, PushError::PushEndpointTmp));
    }

    #[test]
    fn other_detail_types_and_unknown_codes() {
        let err = fcm_error(serde_json::json!({"error": {
            "code": 500, "message": "Internal error.", "status": "INTERNAL",
            "details": [{"@type": "type.googleapis.com/google.rpc.BadRequest", "fieldViolations": []},
                        {"@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError",
                         "errorCode": "NOT_A_REAL_CODE"}]}}));
        assert!(matches!(err, PushError::PushEndpointTmp));
    }

    #[test]
    fn falls_back_to_http_status() {
        let err = fcm_error(serde_json::json!({"error": {
            "code": 503, "message": "", "status": "UNAVAILABLE"}}));
        assert!(matches!(err, PushError::PushEndpointTmp));
        let err = fcm_error(serde_json::json!({"error": {
            "code": 400, "message": "", "status": "INVALID_ARGUMENT"}}));
        assert!(matches!(err, PushError::Unknown(400)));
    }
}
