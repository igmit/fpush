use std::sync::Arc;

use crate::error::Result;
#[cfg(feature = "enable_fcm_support")]
use crate::fcm_rate_limit::{FcmRateLimit, FcmWake};
use fpush_ratelimit::{FpushTokenRateLimit, RatelimitSettings};
use fpush_tokenblocker::BlacklistSettings;
use fpush_tokenblocker::FpushBlocklist;

use fpush_traits::push::{PushError, PushResult};

use dashmap::DashMap;
use fpush_traits::push::PushTrait;
use fpush_traits::wake::WakeScope;

pub type PushModuleMapArc = Arc<DashMap<String, Arc<PushModuleEnum>>>;

#[derive(Clone)]
pub(crate) enum TokenRateLimit {
    Standard(Arc<FpushTokenRateLimit>),
    #[cfg(feature = "enable_fcm_support")]
    Fcm(Arc<FcmRateLimit>),
}

pub(crate) enum WakeDispatch<'a> {
    Standard(&'a FpushTokenRateLimit, &'a str),
    #[cfg(feature = "enable_fcm_support")]
    Fcm(FcmWake<'a>),
}

impl WakeDispatch<'_> {
    pub(crate) fn take_scope(&mut self) -> WakeScope {
        match self {
            Self::Standard(..) => WakeScope::default(),
            #[cfg(feature = "enable_fcm_support")]
            Self::Fcm(wake) => std::mem::take(&mut wake.scope),
        }
    }

    pub(crate) fn complete(self, result: &PushResult<()>) {
        match self {
            Self::Standard(limit, token) => {
                if matches!(result, Err(PushError::TokenRateLimited)) {
                    limit.hard_ratelimit(token.to_owned());
                }
            }
            #[cfg(feature = "enable_fcm_support")]
            Self::Fcm(wake) => wake.complete(result),
        }
    }
}

impl TokenRateLimit {
    fn standard(config: &RatelimitSettings) -> Self {
        Self::Standard(Arc::new(FpushTokenRateLimit::new(config)))
    }

    pub(crate) async fn lookup<'a>(
        &'a self,
        token: &'a str,
        scope: WakeScope,
    ) -> Option<WakeDispatch<'a>> {
        match self {
            Self::Standard(limit) => limit
                .lookup_ratelimit(token.to_owned())
                .await
                .then_some(WakeDispatch::Standard(limit, token)),
            #[cfg(feature = "enable_fcm_support")]
            Self::Fcm(limit) => limit.lookup(token, scope).await.map(WakeDispatch::Fcm),
        }
    }

    fn supports_account_scoped_wakes(&self) -> bool {
        match self {
            Self::Standard(_) => false,
            #[cfg(feature = "enable_fcm_support")]
            Self::Fcm(limit) => limit.is_enabled(),
        }
    }

    fn cleanup(&self) {
        match self {
            Self::Standard(limit) => limit.cleanup(),
            #[cfg(feature = "enable_fcm_support")]
            Self::Fcm(limit) => limit.cleanup(),
        }
    }
}

pub enum PushModuleEnum {
    #[cfg(feature = "enable_apns_support")]
    Apple(PushModule<fpush_apns::FpushApns>),
    #[cfg(feature = "enable_fcm_support")]
    Google(PushModule<fpush_fcm::FpushFcm>),
    #[cfg(feature = "enable_demo_support")]
    Demo(PushModule<fpush_demopush::FpushDemoPush>),
}

impl PushModuleEnum {
    /// dispatch
    #[inline(always)]
    pub async fn send(&self, token: String, scope: WakeScope) -> PushResult<()> {
        match self {
            #[cfg(feature = "enable_apns_support")]
            PushModuleEnum::Apple(push_module) => push_module.send(token).await,
            #[cfg(feature = "enable_fcm_support")]
            PushModuleEnum::Google(push_module) => push_module.push.send_scoped(token, scope).await,
            #[cfg(feature = "enable_demo_support")]
            PushModuleEnum::Demo(push_module) => push_module.send(token).await,
        }
    }

    pub(crate) fn supports_account_scoped_wakes(&self) -> bool {
        self.ratelimit().supports_account_scoped_wakes()
    }

    pub(crate) fn is_fcm(&self) -> bool {
        match self {
            #[cfg(feature = "enable_fcm_support")]
            Self::Google(_) => true,
            #[cfg(feature = "enable_apns_support")]
            Self::Apple(_) => false,
            #[cfg(feature = "enable_demo_support")]
            Self::Demo(_) => false,
        }
    }

    #[inline(always)]
    pub fn blocklist(&self) -> &Arc<FpushBlocklist> {
        match self {
            #[cfg(feature = "enable_apns_support")]
            PushModuleEnum::Apple(push_module) => push_module.blocklist(),
            #[cfg(feature = "enable_fcm_support")]
            PushModuleEnum::Google(push_module) => push_module.blocklist(),
            #[cfg(feature = "enable_demo_support")]
            PushModuleEnum::Demo(push_module) => push_module.blocklist(),
        }
    }

    #[inline(always)]
    pub(crate) fn ratelimit(&self) -> &TokenRateLimit {
        match self {
            #[cfg(feature = "enable_apns_support")]
            PushModuleEnum::Apple(push_module) => push_module.ratelimit(),
            #[cfg(feature = "enable_fcm_support")]
            PushModuleEnum::Google(push_module) => push_module.ratelimit(),
            #[cfg(feature = "enable_demo_support")]
            PushModuleEnum::Demo(push_module) => push_module.ratelimit(),
        }
    }

    #[inline(always)]
    pub fn identifier(&self) -> &str {
        match self {
            #[cfg(feature = "enable_apns_support")]
            PushModuleEnum::Apple(push_module) => push_module.identifier(),
            #[cfg(feature = "enable_fcm_support")]
            PushModuleEnum::Google(push_module) => push_module.identifier(),
            #[cfg(feature = "enable_demo_support")]
            PushModuleEnum::Demo(push_module) => push_module.identifier(),
        }
    }
}

pub struct PushModule<T>
where
    T: PushTrait,
{
    blocklist: Arc<FpushBlocklist>,
    token_ratelimit: TokenRateLimit,
    pub(crate) push: Arc<T>,
    identifier: String,
}

#[cfg(feature = "enable_apns_support")]
impl PushModule<fpush_apns::FpushApns> {
    pub(crate) fn new_apple_module(
        identifier: String,
        apns_conf: &fpush_apns::AppleApnsConfig,
        blocklist_config: &BlacklistSettings,
        ratelimit_config: &RatelimitSettings,
        guard: Arc<fpush_apns::ApnsGuard>,
    ) -> Result<PushModule<fpush_apns::FpushApns>> {
        let apple_push = fpush_apns::FpushApns::with_guard(apns_conf, guard)?;
        Self::new(
            identifier,
            blocklist_config,
            TokenRateLimit::standard(ratelimit_config),
            Arc::new(apple_push),
        )
    }
}

#[cfg(feature = "enable_fcm_support")]
impl PushModule<fpush_fcm::FpushFcm> {
    pub(crate) async fn new_fcm_module(
        identifier: String,
        fcm_conf: &fpush_fcm::GoogleFcmConfig,
        blocklist_config: &BlacklistSettings,
        ratelimit_config: &RatelimitSettings,
    ) -> Result<PushModule<fpush_fcm::FpushFcm>> {
        let fcm_push = fpush_fcm::FpushFcm::init(fcm_conf).await?;
        Self::new(
            identifier,
            blocklist_config,
            TokenRateLimit::Fcm(Arc::new(FcmRateLimit::new(ratelimit_config))),
            Arc::new(fcm_push),
        )
    }
}

#[cfg(feature = "enable_demo_support")]
impl PushModule<fpush_demopush::FpushDemoPush> {
    pub(crate) async fn new_demo_module(
        identifier: String,
        blocklist_config: &BlacklistSettings,
        ratelimit_config: &RatelimitSettings,
    ) -> Result<PushModule<fpush_demopush::FpushDemoPush>> {
        let demo_module = fpush_demopush::FpushDemoPush::init()?;
        Self::new(
            identifier,
            blocklist_config,
            TokenRateLimit::standard(ratelimit_config),
            Arc::new(demo_module),
        )
    }
}

impl<T> PushModule<T>
where
    T: PushTrait,
{
    /// Create new push module of type <T>
    pub(crate) fn new(
        identifier: String,
        blocklist_config: &BlacklistSettings,
        token_ratelimit: TokenRateLimit,
        push: Arc<T>,
    ) -> Result<Self> {
        let blocklist = fpush_tokenblocker::FpushBlocklist::new(blocklist_config);

        let module = Self {
            blocklist: Arc::new(blocklist),
            token_ratelimit,
            push,
            identifier,
        };
        module.spawn_blocklist_cleanup();
        module.spawn_token_cleanup();

        Ok(module)
    }

    /// trigger push event got provided token
    #[inline(always)]
    async fn send(&self, token: String) -> PushResult<()> {
        self.push.send(token).await
    }

    fn spawn_blocklist_cleanup(&self) {
        let blocklist = self.blocklist.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(60));
            loop {
                interval.tick().await;
                blocklist.cleanup();
            }
        });
    }

    fn spawn_token_cleanup(&self) {
        let token_ratelimit = self.token_ratelimit.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(300));
            loop {
                interval.tick().await;
                token_ratelimit.cleanup();
            }
        });
    }

    #[inline(always)]
    pub fn blocklist(&self) -> &Arc<FpushBlocklist> {
        &self.blocklist
    }

    #[inline(always)]
    fn ratelimit(&self) -> &TokenRateLimit {
        &self.token_ratelimit
    }

    #[inline(always)]
    pub fn identifier(&self) -> &str {
        &self.identifier
    }
}

#[cfg(all(test, feature = "enable_fcm_support"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn legacy_transports_ignore_account_hints() {
        let limiter = TokenRateLimit::standard(&RatelimitSettings {
            enabled: false,
            ..Default::default()
        });
        let wake = WakeScope::from_account_hint("11111111-1111-1111-1111-111111111111".to_owned());
        let mut dispatch = limiter.lookup("legacy-token", wake).await.unwrap();
        assert_eq!(dispatch.take_scope(), WakeScope::default());
        dispatch.complete(&Ok(()));
    }
}
