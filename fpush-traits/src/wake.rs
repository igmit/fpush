use std::collections::BTreeSet;

pub const ACCOUNT_WAKE_FEATURE: &str = "urn:mpjabber:push:fcm-account:0";
pub const ACCOUNT_HINT_OPTION: &str = "mpjabber#fcm-account";
pub const ACCOUNTS_DATA_KEY: &str = "mpjabber_accounts";
const MAX_ACCOUNTS: usize = 32;

/// A generic wake covers the entire installation and absorbs any scoped wake.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct WakeScope(Option<BTreeSet<String>>);

impl WakeScope {
    pub fn from_account_hint(hint: String) -> Self {
        let valid = hint.len() == 36
            && hint.bytes().enumerate().all(|(index, ch)| {
                if matches!(index, 8 | 13 | 18 | 23) {
                    ch == b'-'
                } else {
                    ch.is_ascii_digit() || (b'a'..=b'f').contains(&ch)
                }
            });
        if valid {
            Self(Some(BTreeSet::from([hint])))
        } else {
            Self::default()
        }
    }

    pub fn merge(&mut self, other: Self) {
        if let (Some(accounts), Some(incoming)) = (&mut self.0, other.0) {
            accounts.extend(incoming);
            if accounts.len() <= MAX_ACCOUNTS {
                return;
            }
        }
        self.0 = None;
    }

    pub fn account_list(self) -> Option<String> {
        self.0
            .map(|accounts| accounts.into_iter().collect::<Vec<_>>().join(","))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_hints_are_opaque_lowercase_uuids() {
        for invalid in [
            "alice@example.test",
            "AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA",
            "aaaaaaaa_aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa,",
        ] {
            assert_eq!(
                WakeScope::from_account_hint(invalid.into()),
                WakeScope::default()
            );
        }
    }

    #[test]
    fn merge_uses_a_bounded_set_and_generic_dominates() {
        let scope = |account| {
            WakeScope::from_account_hint(format!("{account:08x}-0000-0000-0000-000000000000"))
        };
        let mut wake = scope(0);
        wake.merge(scope(0));
        for account in 1..MAX_ACCOUNTS {
            wake.merge(scope(account));
        }
        assert_eq!(wake.0.as_ref().unwrap().len(), MAX_ACCOUNTS);
        wake.merge(scope(MAX_ACCOUNTS));
        wake.merge(scope(0));
        assert_eq!(wake, WakeScope::default());
        let mut wake = scope(1);
        wake.merge(WakeScope::default());
        assert_eq!(wake, WakeScope::default());
    }
}
