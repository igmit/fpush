use fpush_traits::push::{PushError, PushResult};
use lru_cache::LruCache;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::num::{NonZeroU16, NonZeroU32};
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ApnsLimits {
    max_concurrent_requests: NonZeroU16,
    voip_per_device_per_minute: NonZeroU16,
    voip_per_domain_per_second: NonZeroU16,
    voip_duplicate_seconds: NonZeroU32,
    voip_invalid_token_seconds: NonZeroU32,
    voip_cooldown_seconds: NonZeroU32,
}

impl Default for ApnsLimits {
    fn default() -> Self {
        Self {
            max_concurrent_requests: 100.try_into().unwrap(),
            voip_per_device_per_minute: 5.try_into().unwrap(),
            voip_per_domain_per_second: 30.try_into().unwrap(),
            voip_duplicate_seconds: 60.try_into().unwrap(),
            voip_invalid_token_seconds: 86400.try_into().unwrap(),
            voip_cooldown_seconds: 60.try_into().unwrap(),
        }
    }
}

// One guard per gateway, including all Apple modules and the default alias.
// Only hashes of tokens and encrypted invitations enter the caches.
pub struct ApnsGuard {
    settings: ApnsLimits,
    slots: Semaphore,
    state: Mutex<State>,
}

type Device = [u8; 32];
type Invitation = (Device, [u8; 32]);
type Window = VecDeque<Instant>;
const SECOND: Duration = Duration::from_secs(1);
const MINUTE: Duration = Duration::from_secs(60);
const MAX_ENTRIES: usize = 65_536;

struct State {
    domains: HashMap<String, Window>,
    devices: HashMap<Device, Window>,
    // None reserves an in-flight send. Only APNs acceptance starts the TTL.
    invitations: HashMap<Invitation, Option<Instant>>,
    blocked: LruCache<Device, Instant>,
    next_cleanup: Option<Instant>,
}

fn expire(window: &mut Window, now: Instant, period: Duration) {
    while window
        .front()
        .is_some_and(|t| now.duration_since(*t) >= period)
    {
        window.pop_front();
    }
}

impl State {
    fn cleanup(&mut self, now: Instant) {
        if self.next_cleanup.is_some_and(|next| now < next) {
            return;
        }
        self.next_cleanup = Some(now + Duration::from_secs(5));
        self.domains.retain(|_, window| {
            expire(window, now, SECOND);
            !window.is_empty()
        });
        self.devices.retain(|_, window| {
            expire(window, now, MINUTE);
            !window.is_empty()
        });
        self.invitations
            .retain(|_, until| until.is_none_or(|t| t > now));
    }
}

impl ApnsGuard {
    pub fn new(settings: ApnsLimits) -> Self {
        Self {
            slots: Semaphore::new(settings.max_concurrent_requests.get() as usize),
            settings,
            state: Mutex::new(State {
                domains: HashMap::new(),
                devices: HashMap::new(),
                invitations: HashMap::new(),
                blocked: LruCache::new(MAX_ENTRIES),
                next_cleanup: None,
            }),
        }
    }

    pub(crate) fn slot(&self) -> PushResult<SemaphorePermit<'_>> {
        self.slots
            .try_acquire()
            .map_err(|_| PushError::PushEndpointTmp)
    }

    pub(crate) fn admit(
        &self,
        domain: &str,
        topic: &str,
        sandbox: bool,
        token: &str,
        iv: &str,
        ciphertext: &str,
    ) -> PushResult<CallPermit<'_>> {
        let device = Sha256::new()
            .chain_update([sandbox as u8])
            .chain_update(topic)
            .chain_update([0])
            .chain_update(token.to_ascii_lowercase())
            .finalize()
            .into();
        // The wire IV is always 16 base64 characters. A re-encryption of
        // the same call has to be identified by the phone after decryption.
        let key = (
            device,
            Sha256::new()
                .chain_update(iv)
                .chain_update(ciphertext)
                .finalize()
                .into(),
        );
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        state.cleanup(now);
        if state
            .blocked
            .get_mut(&device)
            .is_some_and(|until| *until > now)
        {
            log::debug!("Suppressed VoIP push from {domain} during token cooldown");
            return Err(PushError::TokenRateLimited);
        }
        if state
            .invitations
            .get(&key)
            .is_some_and(|expiry| expiry.is_none_or(|t| t > now))
        {
            log::debug!("Suppressed duplicate VoIP push from {domain}");
            return Err(PushError::TokenRateLimited);
        }

        if let Some(window) = state.domains.get_mut(domain) {
            expire(window, now, SECOND);
            if window.len() >= self.settings.voip_per_domain_per_second.get() as usize {
                log::debug!("VoIP domain limit reached for {domain}");
                return Err(PushError::TokenRateLimited);
            }
        }
        if let Some(window) = state.devices.get_mut(&device) {
            expire(window, now, MINUTE);
            if window.len() >= self.settings.voip_per_device_per_minute.get() as usize {
                log::debug!("VoIP device limit reached for a push from {domain}");
                return Err(PushError::TokenRateLimited);
            }
        }
        if (state.invitations.len() >= MAX_ENTRIES && !state.invitations.contains_key(&key))
            || (state.devices.len() >= MAX_ENTRIES && !state.devices.contains_key(&device))
        {
            return Err(PushError::PushEndpointTmp);
        }
        // Never queue a stale invitation. Reserve both rolling budgets and
        // the duplicate key atomically, without holding the mutex across I/O.
        let slot = self.slot()?;
        state
            .domains
            .entry(domain.to_owned())
            .or_default()
            .push_back(now);
        state.devices.entry(device).or_default().push_back(now);
        state.invitations.insert(key, None);
        Ok(CallPermit {
            guard: self,
            _slot: slot,
            key,
            accepted: false,
        })
    }
}

pub(crate) struct CallPermit<'a> {
    guard: &'a ApnsGuard,
    _slot: SemaphorePermit<'a>,
    key: Invitation,
    accepted: bool,
}

impl CallPermit<'_> {
    pub(crate) fn finish(mut self, result: &PushResult<()>) {
        let settings = self.guard.settings;
        let mut state = self.guard.state.lock().unwrap();
        let now = Instant::now();
        let seconds = match result {
            Ok(()) => {
                let until = now + Duration::from_secs(settings.voip_duplicate_seconds.get().into());
                state.invitations.insert(self.key, Some(until));
                self.accepted = true;
                return;
            }
            Err(PushError::TokenBlocked) => settings.voip_invalid_token_seconds,
            Err(PushError::TokenRateLimited) => settings.voip_cooldown_seconds,
            _ => return,
        };
        let until = now + Duration::from_secs(seconds.get().into());
        if let Some(previous) = state.blocked.get_mut(&self.key.0) {
            *previous = (*previous).max(until);
        } else {
            state.blocked.insert(self.key.0, until);
        }
    }
}

impl Drop for CallPermit<'_> {
    fn drop(&mut self) {
        // Cancellation and transport errors must allow a retry. The failed
        // attempt still counts toward both budgets.
        if !self.accepted {
            self.guard
                .state
                .lock()
                .unwrap()
                .invitations
                .remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::time::advance;

    fn guard(settings: serde_json::Value) -> ApnsGuard {
        ApnsGuard::new(serde_json::from_value(settings).unwrap())
    }

    fn call<'a>(
        g: &'a ApnsGuard,
        domain: &str,
        token: &str,
        data: &str,
    ) -> PushResult<CallPermit<'a>> {
        g.admit(domain, "app", false, token, "iv", data)
    }

    #[test]
    fn settings_are_optional_but_invalid_limits_fail_startup() {
        let limits = guard(json!({"voipPerDomainPerSecond": 7}));
        assert_eq!(limits.slots.available_permits(), 100);
        assert_eq!(limits.settings.voip_per_domain_per_second.get(), 7);
        assert_eq!(limits.settings.voip_per_device_per_minute.get(), 5);
        for bad in [
            json!({"maxConcurrentRequests": 0}),
            json!({"voipDuplicateSeconds": -1}),
            json!({"voipPerDevicePerMinute": 65536}),
            json!({"voipPerDomain": 9}),
        ] {
            assert!(serde_json::from_value::<ApnsLimits>(bad).is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn device_budget_rolls_across_domains_and_token_case() {
        let g = guard(json!({"voipPerDevicePerMinute": 2}));
        call(&g, "one", "ab", "1").unwrap().finish(&Ok(()));
        advance(SECOND).await;
        call(&g, "two", "AB", "2").unwrap().finish(&Ok(()));
        advance(MINUTE - SECOND - Duration::from_millis(1)).await;
        assert!(matches!(
            call(&g, "one", "Ab", "3"),
            Err(PushError::TokenRateLimited)
        ));
        call(&g, "one", "cd", "3").unwrap();
        advance(Duration::from_millis(1)).await;
        call(&g, "one", "ab", "3").unwrap().finish(&Ok(()));
        assert!(call(&g, "two", "ab", "4").is_err());
        advance(SECOND).await;
        call(&g, "two", "ab", "4").unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn domain_budgets_are_isolated_and_denials_do_not_spend_device_budget() {
        let g = guard(json!({"voipPerDomainPerSecond":1, "voipPerDevicePerMinute":1}));
        call(&g, "one", "ab", "1").unwrap();
        advance(Duration::from_millis(999)).await;
        assert!(matches!(
            call(&g, "one", "cd", "2"),
            Err(PushError::TokenRateLimited)
        ));
        call(&g, "two", "cd", "2").unwrap();
        advance(Duration::from_millis(1)).await;
        call(&g, "one", "ef", "3").unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn messages_and_calls_share_capacity_without_queuing_or_leaking_permits() {
        let g = guard(json!({"maxConcurrentRequests":1, "voipPerDomainPerSecond":2}));
        let message = g.slot().unwrap();
        assert!(matches!(
            call(&g, "a", "ab", "1"),
            Err(PushError::PushEndpointTmp)
        ));
        drop(message);
        let pending = call(&g, "a", "ab", "1").unwrap();
        assert!(g.slot().is_err());
        assert!(matches!(
            call(&g, "a", "cd", "2"),
            Err(PushError::PushEndpointTmp)
        ));
        drop(pending);
        call(&g, "a", "ab", "1").unwrap().finish(&Ok(()));
        drop(g.slot().unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn duplicate_ttl_starts_at_acceptance_and_is_scoped_to_device_and_envelope() {
        let g = guard(json!({"voipDuplicateSeconds":2}));
        let first = call(&g, "a", "ab", "1").unwrap();
        advance(MINUTE).await;
        assert!(call(&g, "b", "AB", "1").is_err());
        first.finish(&Ok(()));
        advance(SECOND).await;
        assert!(call(&g, "a", "ab", "1").is_err());
        call(&g, "a", "cd", "1").unwrap();
        call(&g, "a", "ab", "2").unwrap();
        g.admit("a", "app", false, "ab", "new-iv", "1").unwrap();
        advance(SECOND).await;
        call(&g, "a", "ab", "1").unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn transient_error_allows_retry_but_still_counts_the_attempt() {
        let g = guard(json!({"voipPerDevicePerMinute":2}));
        call(&g, "a", "ab", "1")
            .unwrap()
            .finish(&Err(PushError::PushEndpointTmp));
        call(&g, "a", "ab", "1")
            .unwrap()
            .finish(&Err(PushError::PushEndpointPersistent));
        assert!(call(&g, "a", "ab", "1").is_err());
        advance(MINUTE).await;
        call(&g, "a", "ab", "1").unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_token_isolated_from_replacement_environment_topic_and_message_slot() {
        let g = guard(json!({"voipInvalidTokenSeconds":90, "voipCooldownSeconds":2}));
        let bad = call(&g, "a", "ab", "1").unwrap();
        let slow = call(&g, "a", "ab", "2").unwrap();
        bad.finish(&Err(PushError::TokenBlocked));
        slow.finish(&Err(PushError::TokenRateLimited));
        advance(Duration::from_secs(89)).await;
        assert!(call(&g, "b", "AB", "3").is_err());
        call(&g, "a", "cd", "1").unwrap();
        g.admit("a", "app", true, "ab", "iv", "1").unwrap();
        g.admit("a", "other", false, "ab", "iv", "1").unwrap();
        drop(g.slot().unwrap());
        advance(SECOND).await;
        call(&g, "a", "ab", "3").unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn apple_throttle_has_its_own_cooldown() {
        let g = guard(json!({"voipCooldownSeconds":3}));
        call(&g, "a", "ab", "1")
            .unwrap()
            .finish(&Err(PushError::TokenRateLimited));
        advance(SECOND * 2).await;
        assert!(call(&g, "a", "ab", "2").is_err());
        advance(SECOND).await;
        call(&g, "a", "ab", "2").unwrap();
    }

    #[test]
    fn concurrent_publishers_cannot_overbook_or_send_a_duplicate() {
        use std::{sync::Barrier, thread};

        for (same_payload, same_device, expected) in
            [(true, true, 1), (false, true, 3), (false, false, 6)]
        {
            let g = guard(json!({"maxConcurrentRequests":6,"voipPerDevicePerMinute":3}));
            let start = Barrier::new(16);
            let held = thread::scope(|scope| {
                let jobs: Vec<_> = (0..16)
                    .map(|i| {
                        let g = &g;
                        let start = &start;
                        scope.spawn(move || {
                            let token = if same_device {
                                "AB".to_string()
                            } else {
                                i.to_string()
                            };
                            let payload = if same_payload {
                                "same".to_string()
                            } else {
                                i.to_string()
                            };
                            start.wait();
                            call(g, "a", &token, &payload).ok()
                        })
                    })
                    .collect();
                jobs.into_iter()
                    .filter_map(|j| j.join().unwrap())
                    .collect::<Vec<_>>()
            });
            assert_eq!(held.len(), expected);
            drop(held);
            assert_eq!(g.slots.available_permits(), 6);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stale_window_and_duplicate_entries_are_reclaimed() {
        let g = guard(json!({}));
        for i in 0..1000 {
            call(&g, "one", &i.to_string(), "1")
                .unwrap()
                .finish(&Ok(()));
            if i % 25 == 24 {
                advance(SECOND).await;
            }
        }
        advance(MINUTE).await;
        let _pending = call(&g, "two", "new", "1").unwrap();
        let state = g.state.lock().unwrap();
        assert_eq!(state.domains.len(), 1);
        assert_eq!(state.devices.len(), 1);
        assert_eq!(state.invitations.len(), 1);
    }
}
