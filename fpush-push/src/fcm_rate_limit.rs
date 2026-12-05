use dashmap::DashMap;
use fpush_ratelimit::RatelimitSettings;
use fpush_traits::push::{PushError, PushResult};
use fpush_traits::wake::WakeScope;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::{sleep_until, Instant};

pub(crate) struct FcmRateLimit {
    tokens: DashMap<String, TokenState>,
    interval: Duration,
    hard_interval: Duration,
    cleanup_interval: Duration,
    enabled: bool,
    reservation_counter: AtomicU64,
}

struct TokenState {
    next_send: Instant,
    blocked_until: Instant,
    needs_full_sync: bool,
    in_flight: usize,
    pending: Option<PendingWake>,
}

impl TokenState {
    fn admit(&mut self, scope: WakeScope) -> WakeScope {
        // A previous delivery might still fail. An already due wake can
        // cover that work without waiting for the earlier HTTP response.
        let full_sync = std::mem::take(&mut self.needs_full_sync) || self.in_flight != 0;
        self.in_flight += 1;
        if full_sync {
            WakeScope::default()
        } else {
            scope
        }
    }
}

struct PendingWake {
    reservation: u64,
    scope: WakeScope,
}

struct PendingTimer<'a> {
    rate: &'a FcmRateLimit,
    token: &'a str,
    reservation: u64,
}

impl Drop for PendingTimer<'_> {
    fn drop(&mut self) {
        if let Some(mut state) = self.rate.tokens.get_mut(self.token) {
            if state
                .pending
                .as_ref()
                .is_some_and(|wake| wake.reservation == self.reservation)
            {
                state.pending = None;
                state.needs_full_sync = true;
            }
        }
    }
}

pub(crate) struct FcmWake<'a> {
    rate: Option<&'a FcmRateLimit>,
    token: &'a str,
    pub(crate) scope: WakeScope,
}

impl FcmWake<'_> {
    pub(crate) fn complete(mut self, result: &PushResult<()>) {
        if let Some(rate) = self.rate.take() {
            rate.complete(self.token, Some(result), Instant::now());
        }
    }
}

impl Drop for FcmWake<'_> {
    fn drop(&mut self) {
        if let Some(rate) = self.rate {
            rate.complete(self.token, None, Instant::now());
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum WakeDecision {
    Send(WakeScope),
    Schedule(Instant, u64),
    CoalescedOrLimited,
}

impl FcmRateLimit {
    pub(crate) fn new(settings: &RatelimitSettings) -> Self {
        Self {
            tokens: DashMap::new(),
            interval: settings.ratelimit_time(),
            hard_interval: settings.hard_ratelimit_time(),
            cleanup_interval: settings.ratelimit_cleanup_interval(),
            enabled: settings.is_enabled(),
            reservation_counter: AtomicU64::new(0),
        }
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) async fn lookup<'a>(
        &'a self,
        token: &'a str,
        scope: WakeScope,
    ) -> Option<FcmWake<'a>> {
        let scope = match self.submit(token, scope, Instant::now()) {
            WakeDecision::Send(scope) => Some(scope),
            WakeDecision::Schedule(deadline, reservation) => {
                let _timer = PendingTimer {
                    rate: self,
                    token,
                    reservation,
                };
                sleep_until(deadline).await;
                self.take_pending(token, reservation, Instant::now())
            }
            WakeDecision::CoalescedOrLimited => None,
        }?;
        Some(FcmWake {
            rate: self.enabled.then_some(self),
            token,
            scope,
        })
    }

    fn submit(&self, token: &str, scope: WakeScope, now: Instant) -> WakeDecision {
        if !self.enabled {
            return WakeDecision::Send(WakeScope::default());
        }
        if !(64..=512).contains(&token.len()) {
            return WakeDecision::CoalescedOrLimited;
        }

        let mut state = self
            .tokens
            .entry(token.to_owned())
            .or_insert_with(|| TokenState {
                next_send: now,
                blocked_until: now,
                needs_full_sync: false,
                in_flight: 0,
                pending: None,
            });
        if now < state.blocked_until {
            return WakeDecision::CoalescedOrLimited;
        }
        // The reserved sender drains under this same lock. A request at the
        // boundary merges into the pending wake or creates the next one.
        if let Some(pending) = &mut state.pending {
            pending.scope.merge(scope);
            return WakeDecision::CoalescedOrLimited;
        }
        if now >= state.next_send {
            state.next_send = now + self.interval;
            return WakeDecision::Send(state.admit(scope));
        }

        let reservation = self.reservation_counter.fetch_add(1, Ordering::Relaxed);
        state.pending = Some(PendingWake { reservation, scope });
        WakeDecision::Schedule(state.next_send, reservation)
    }

    fn take_pending(&self, token: &str, reservation: u64, now: Instant) -> Option<WakeScope> {
        let mut state = self.tokens.get_mut(token)?;
        if state.pending.as_ref()?.reservation != reservation || now < state.next_send {
            return None;
        }
        let pending = state.pending.take()?;
        state.next_send = now + self.interval;
        Some(state.admit(pending.scope))
    }

    fn complete(&self, token: &str, result: Option<&PushResult<()>>, now: Instant) {
        if let Some(mut state) = self.tokens.get_mut(token) {
            state.in_flight -= 1;
            match result {
                Some(Ok(()) | Err(PushError::TokenBlocked)) => {}
                Some(Err(PushError::TokenRateLimited)) => {
                    state.blocked_until = now + self.hard_interval;
                    state.next_send = state.blocked_until + self.interval;
                    state.needs_full_sync = true;
                    state.pending = None;
                }
                _ => state.needs_full_sync = true,
            }
        }
    }

    pub(crate) fn cleanup(&self) {
        let now = Instant::now();
        self.tokens.retain(|_, state| {
            state.in_flight != 0
                || state.pending.is_some()
                || now.saturating_duration_since(state.next_send) <= self.cleanup_interval
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN: &str = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789ab";
    const ALICE: &str = "11111111-1111-1111-1111-111111111111";
    const BOB: &str = "22222222-2222-2222-2222-222222222222";

    fn scope(hint: &str) -> WakeScope {
        WakeScope::from_account_hint(hint.to_owned())
    }

    fn fixture() -> FcmRateLimit {
        FcmRateLimit::new(&RatelimitSettings {
            ratelimit_time: Duration::from_secs(5),
            hard_ratelimit_time: Duration::from_secs(10),
            ..Default::default()
        })
    }

    #[test]
    fn accounts_sharing_a_token_use_one_trailing_send() {
        let rate = fixture();
        let start = Instant::now();
        let boundary = start + Duration::from_secs(5);
        assert_eq!(
            rate.submit(TOKEN, scope(ALICE), start),
            WakeDecision::Send(scope(ALICE))
        );
        rate.complete(TOKEN, Some(&Ok(())), start);
        let WakeDecision::Schedule(deadline, reservation) =
            rate.submit(TOKEN, scope(ALICE), start + Duration::from_secs(1))
        else {
            panic!("no trailing send")
        };
        assert_eq!(deadline, boundary);
        assert_eq!(
            rate.submit(TOKEN, scope(BOB), boundary),
            WakeDecision::CoalescedOrLimited
        );
        let combined = rate.take_pending(TOKEN, reservation, boundary).unwrap();
        assert_eq!(combined.account_list(), Some(format!("{ALICE},{BOB}")));
        assert!(rate.take_pending(TOKEN, reservation, boundary).is_none());
        assert!(matches!(
            rate.submit(TOKEN, scope(BOB), boundary),
            WakeDecision::Schedule(_, _)
        ));
    }

    #[test]
    fn generic_wake_covers_all_contributors_regardless_of_order() {
        for generic_first in [true, false] {
            let rate = fixture();
            let start = Instant::now();
            rate.submit(TOKEN, scope(ALICE), start);
            rate.complete(TOKEN, Some(&Ok(())), start);
            let (first, second) = if generic_first {
                (WakeScope::default(), scope(BOB))
            } else {
                (scope(BOB), WakeScope::default())
            };
            let now = start + Duration::from_secs(1);
            let WakeDecision::Schedule(deadline, reservation) = rate.submit(TOKEN, first, now)
            else {
                panic!("no trailing send")
            };
            assert_eq!(
                rate.submit(TOKEN, second, now),
                WakeDecision::CoalescedOrLimited
            );
            assert_eq!(
                rate.take_pending(TOKEN, reservation, deadline),
                Some(WakeScope::default())
            );
        }
    }

    #[test]
    fn hard_rate_limit_discards_pending_wake_and_rejects_stale_timer() {
        let rate = fixture();
        let start = Instant::now();
        rate.submit(TOKEN, scope(ALICE), start);
        let before_block = start + Duration::from_secs(1);
        let WakeDecision::Schedule(deadline, stale_reservation) =
            rate.submit(TOKEN, scope(ALICE), before_block)
        else {
            panic!("no trailing send")
        };
        rate.complete(TOKEN, Some(&Err(PushError::TokenRateLimited)), before_block);
        assert_eq!(
            rate.submit(TOKEN, scope(BOB), deadline),
            WakeDecision::CoalescedOrLimited
        );
        let after_block = before_block + Duration::from_secs(10);
        let WakeDecision::Schedule(new_deadline, reservation) =
            rate.submit(TOKEN, scope(BOB), after_block)
        else {
            panic!("no trailing send after block")
        };
        assert!(rate
            .take_pending(TOKEN, stale_reservation, new_deadline)
            .is_none());
        assert_eq!(
            rate.take_pending(TOKEN, reservation, new_deadline),
            Some(WakeScope::default())
        );
    }

    #[test]
    fn next_send_covers_any_accounts_from_a_failed_push() {
        let rate = fixture();
        let start = Instant::now();
        assert_eq!(
            rate.submit(TOKEN, scope(ALICE), start),
            WakeDecision::Send(scope(ALICE))
        );
        let WakeDecision::Schedule(deadline, reservation) =
            rate.submit(TOKEN, scope(BOB), start + Duration::from_secs(1))
        else {
            panic!("no trailing send")
        };
        rate.complete(TOKEN, Some(&Err(PushError::PushEndpointTmp)), deadline);
        assert_eq!(
            rate.take_pending(TOKEN, reservation, deadline),
            Some(WakeScope::default())
        );
        rate.complete(TOKEN, Some(&Ok(())), deadline);

        assert_eq!(
            rate.submit(TOKEN, scope(BOB), deadline + Duration::from_secs(5)),
            WakeDecision::Send(scope(BOB))
        );
    }

    #[test]
    fn a_trailing_wake_covers_accounts_from_an_unresolved_send() {
        let rate = fixture();
        let start = Instant::now();
        assert_eq!(
            rate.submit(TOKEN, scope(ALICE), start),
            WakeDecision::Send(scope(ALICE))
        );
        let WakeDecision::Schedule(deadline, reservation) =
            rate.submit(TOKEN, scope(BOB), start + Duration::from_secs(1))
        else {
            panic!("no trailing send")
        };
        assert_eq!(
            rate.take_pending(TOKEN, reservation, deadline),
            Some(WakeScope::default())
        );

        rate.complete(TOKEN, Some(&Ok(())), deadline);
        rate.complete(TOKEN, Some(&Err(PushError::PushEndpointTmp)), deadline);
        let next = deadline + Duration::from_secs(5);
        assert_eq!(
            rate.submit(TOKEN, scope(BOB), next),
            WakeDecision::Send(WakeScope::default())
        );
        rate.complete(TOKEN, Some(&Ok(())), next);
        assert_eq!(
            rate.submit(TOKEN, scope(BOB), next + Duration::from_secs(5)),
            WakeDecision::Send(scope(BOB))
        );
    }

    #[test]
    fn hard_limit_preserves_other_in_flight_sends() {
        let rate = fixture();
        let start = Instant::now();
        rate.submit(TOKEN, scope(ALICE), start);
        let boundary = start + Duration::from_secs(5);
        assert_eq!(
            rate.submit(TOKEN, scope(BOB), boundary),
            WakeDecision::Send(WakeScope::default())
        );
        rate.complete(TOKEN, Some(&Err(PushError::TokenRateLimited)), boundary);
        assert_eq!(rate.tokens.get(TOKEN).unwrap().in_flight, 1);
        rate.complete(TOKEN, Some(&Ok(())), boundary);
        assert_eq!(rate.tokens.get(TOKEN).unwrap().in_flight, 0);
        let after_block = boundary + Duration::from_secs(15);
        assert_eq!(
            rate.submit(TOKEN, scope(BOB), after_block),
            WakeDecision::Send(WakeScope::default())
        );
    }

    #[tokio::test]
    async fn disabled_rate_limit_remains_stateless_and_sends_generic_wakes() {
        let rate = FcmRateLimit::new(&RatelimitSettings {
            enabled: false,
            ..Default::default()
        });
        assert!(!rate.is_enabled());
        let wake = rate.lookup(TOKEN, scope(ALICE)).await.unwrap();
        assert_eq!(wake.scope, WakeScope::default());
        wake.complete(&Err(PushError::TokenRateLimited));
        assert_eq!(
            rate.lookup(TOKEN, scope(BOB)).await.unwrap().scope,
            WakeScope::default()
        );
        assert!(rate.tokens.is_empty());
    }

    #[tokio::test]
    async fn dropping_an_admitted_wake_releases_in_flight_state_and_requires_recapture() {
        let rate = fixture();
        let wake = rate.lookup(TOKEN, scope(ALICE)).await.unwrap();
        assert_eq!(rate.tokens.get(TOKEN).unwrap().in_flight, 1);
        drop(wake);
        let state = rate.tokens.get(TOKEN).unwrap();
        assert_eq!(state.in_flight, 0);
        assert!(state.needs_full_sync);
    }

    #[test]
    fn concurrent_initial_submissions_reserve_only_one_immediate_send() {
        let rate = fixture();
        let start = Instant::now();
        let barrier = std::sync::Barrier::new(2);
        let (first, second) = std::thread::scope(|threads| {
            let first = threads.spawn(|| {
                barrier.wait();
                rate.submit(TOKEN, scope(ALICE), start)
            });
            let second = threads.spawn(|| {
                barrier.wait();
                rate.submit(TOKEN, scope(BOB), start)
            });
            (first.join().unwrap(), second.join().unwrap())
        });
        assert!(matches!(
            (first, second),
            (WakeDecision::Send(_), WakeDecision::Schedule(_, _))
                | (WakeDecision::Schedule(_, _), WakeDecision::Send(_))
        ));
    }
}
