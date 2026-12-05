use crate::error::{PushRequestError, PushRequestResult};

use crate::push_module::PushModuleEnum;
use fpush_tokenblocker::BlockReason;
use fpush_traits::push::PushError;
use fpush_traits::wake::WakeScope;

use log::{info, warn};

#[inline(always)]
pub async fn handle_push_request(
    push_module: &PushModuleEnum,
    token: String,
) -> PushRequestResult<()> {
    handle_scoped_push_request(push_module, token, WakeScope::default()).await
}

fn check_blocklist(push_module: &PushModuleEnum, token: &str) -> PushRequestResult<()> {
    match push_module.blocklist().blocked_reason(token) {
        Some(BlockReason::InvalidToken) => Err(PushRequestError::TokenBlocked),
        // the token may be fine, so this must not end up as a permanent error
        Some(BlockReason::PushError) => Err(PushRequestError::Internal),
        None => Ok(()),
    }
}

pub(crate) async fn handle_scoped_push_request(
    push_module: &PushModuleEnum,
    token: String,
    scope: WakeScope,
) -> PushRequestResult<()> {
    check_blocklist(push_module, &token)?;
    let Some(mut dispatch) = push_module.ratelimit().lookup(&token, scope).await else {
        info!(
            "{}: Ignoring push request for token {} due to ratelimit",
            push_module.identifier(),
            token,
        );
        return Err(PushRequestError::TokenRatelimited);
    };
    if push_module.is_fcm() {
        // An earlier in-flight send may have invalidated this token while we waited.
        check_blocklist(push_module, &token)?;
    }
    let result = push_module
        .send(token.to_string(), dispatch.take_scope())
        .await;
    dispatch.complete(&result);
    match result {
        Ok(()) => {
            info!(
                "{}: Send push message to token {}",
                push_module.identifier(),
                token
            );
            Ok(())
        }
        Err(PushError::TokenBlocked) => {
            info!(
                "{}: Received push request from blocked token {}",
                push_module.identifier(),
                token,
            );
            push_module.blocklist().block_invalid_token(token);
            Err(PushRequestError::TokenBlocked)
        }
        Err(PushError::TokenRateLimited) => Err(PushRequestError::TokenRatelimited),
        Err(PushError::PushEndpointTmp | PushError::PushEndpointPersistent) => {
            Err(PushRequestError::Internal)
        }
        Err(e) => {
            warn!(
                "{}: Blocking token {} due to error: {}",
                push_module.identifier(),
                token,
                e
            );
            push_module
                .blocklist()
                .block_after_unhandled_push_error(token);
            Err(PushRequestError::Internal)
        }
    }
}
