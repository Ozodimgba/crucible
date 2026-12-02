//! Which snapshot accounts to keep.

use std::collections::{HashMap, HashSet};

use solana_pubkey::Pubkey;
use solana_sdk_ids::{bpf_loader_upgradeable, stake, vote};

use super::KeyList;
use crate::format::{account_file::StoredAccount, keys::is_key_source};

/// How the upgradeable loader marks program code.
const PROGRAM_CODE_TAG: [u8; 4] = 3u32.to_le_bytes();

/// Why an account is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Keep {
    /// On the key list.
    Listed,
    /// Any account could be owned by it.
    Program,
    /// The code of an upgradeable program.
    ProgramCode,
    /// A lookup table.
    KeySource,
    /// Agave needs all of these to load a bank.
    StakeOrVote,
}

/// `None` means drop it.
fn keep(account: &StoredAccount, key_list: &HashSet<Pubkey>) -> Option<Keep> {
    if key_list.contains(&account.key) {
        Some(Keep::Listed)
    } else if account.executable {
        Some(Keep::Program)
    } else if account.owner == bpf_loader_upgradeable::ID
        && account.data.starts_with(&PROGRAM_CODE_TAG)
    {
        Some(Keep::ProgramCode)
    } else if is_key_source(account) {
        Some(Keep::KeySource)
    } else if account.owner == stake::ID || account.owner == vote::ID {
        Some(Keep::StakeOrVote)
    } else {
        None
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Count {
    pub accounts: u64,
    pub data_bytes: u64,
}

impl Count {
    fn add(&mut self, account: &StoredAccount) {
        self.accounts += 1;
        self.data_bytes += account.data.len() as u64;
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FilterTally {
    pub listed: Count,
    pub programs: Count,
    pub program_code: Count,
    pub key_sources: Count,
    pub stake_and_vote: Count,
    pub dropped: Count,
}

impl FilterTally {
    fn add(&mut self, account: &StoredAccount, kept: Option<Keep>) {
        let count = match kept {
            Some(Keep::Listed) => &mut self.listed,
            Some(Keep::Program) => &mut self.programs,
            Some(Keep::ProgramCode) => &mut self.program_code,
            Some(Keep::KeySource) => &mut self.key_sources,
            Some(Keep::StakeOrVote) => &mut self.stake_and_vote,
            None => &mut self.dropped,
        };
        count.add(account);
    }
}

/// Keeps the accounts a run needs, and counts what it kept and dropped.
pub struct AccountFilter<'a> {
    key_list: &'a KeyList,
    pub tally: FilterTally,
    pub kept: AccountSet,
}

impl<'a> AccountFilter<'a> {
    pub fn new(key_list: &'a KeyList) -> Self {
        Self {
            key_list,
            tally: FilterTally::default(),
            kept: AccountSet::default(),
        }
    }

    /// Take one copy of an account, written in `slot`.
    pub fn offer(&mut self, slot: u64, account: &StoredAccount) {
        let reason = keep(account, &self.key_list.keys);
        self.tally.add(account, reason);
        self.kept.offer(slot, account, reason.is_some());
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeptAccount {
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: Vec<u8>,
}

impl KeptAccount {
    pub fn as_stored(&self, key: Pubkey) -> StoredAccount<'_> {
        StoredAccount {
            key,
            lamports: self.lamports,
            rent_epoch: self.rent_epoch,
            owner: self.owner,
            executable: self.executable,
            data: &self.data,
        }
    }
}

/// The validator behind a vote account.
///
/// Validators are paid block fees, but no transaction names them.
/// A vote account starts with a 4-byte version, then the validator's key.
pub fn vote_identity(owner: &Pubkey, data: &[u8]) -> Option<Pubkey> {
    if *owner != vote::ID {
        return None;
    }
    let key = Pubkey::new_from_array(data.get(4..36)?.try_into().ok()?);
    (key != Pubkey::default()).then_some(key)
}

struct Entry {
    /// When this copy was written.
    slot: u64,
    /// `None` means closed. Boxed to keep closed entries small.
    account: Option<Box<KeptAccount>>,
}

/// The accounts kept from a snapshot.
///
/// An account can appear in both archives, in any order. The newest copy wins,
/// and a closed account stays closed.
#[derive(Default)]
pub struct AccountSet {
    entries: HashMap<Pubkey, Entry>,
}

impl AccountSet {
    /// Offer one copy of an account. `keep` says whether the filter wants it.
    ///
    /// Offer unwanted copies too: they can replace an older one we kept.
    /// Closed accounts are remembered only if wanted. There are too many.
    pub fn offer(&mut self, slot: u64, account: &StoredAccount, keep: bool) {
        let known = self.entries.get(&account.key);
        if known.is_some_and(|entry| entry.slot > slot) {
            return;
        }
        if !keep && known.is_none() {
            // This is almost every account.
            return;
        }
        // No lamports means closed.
        let closed = account.lamports == 0;
        let kept = (keep && !closed).then(|| {
            Box::new(KeptAccount {
                lamports: account.lamports,
                rent_epoch: account.rent_epoch,
                owner: account.owner,
                executable: account.executable,
                data: account.data.to_vec(),
            })
        });
        self.entries.insert(
            account.key,
            Entry {
                slot,
                account: kept,
            },
        );
    }

    pub fn get(&self, key: &Pubkey) -> Option<&KeptAccount> {
        self.entries.get(key)?.account.as_deref()
    }

    pub fn len(&self) -> usize {
        self.accounts().count()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn data_bytes(&self) -> u64 {
        self.accounts()
            .map(|(_, account)| account.data.len() as u64)
            .sum()
    }

    /// How many closed accounts are remembered.
    pub fn closed(&self) -> usize {
        self.entries.len() - self.len()
    }

    pub fn vote_identities(&self) -> HashSet<Pubkey> {
        self.accounts()
            .filter_map(|(_, account)| vote_identity(&account.owner, &account.data))
            .collect()
    }

    pub fn stored(&self) -> impl Iterator<Item = StoredAccount<'_>> {
        self.accounts()
            .map(|(key, account)| account.as_stored(*key))
    }

    /// In no particular order.
    pub fn accounts(&self) -> impl Iterator<Item = (&Pubkey, &KeptAccount)> {
        self.entries
            .iter()
            .filter_map(|(key, entry)| Some((key, entry.account.as_deref()?)))
    }
}

#[cfg(test)]
mod filter_tests {
    use solana_sdk_ids::address_lookup_table;

    use super::*;

    fn account<'a>(
        key: Pubkey,
        owner: Pubkey,
        executable: bool,
        data: &'a [u8],
    ) -> StoredAccount<'a> {
        StoredAccount {
            key,
            lamports: 1,
            rent_epoch: u64::MAX,
            owner,
            executable,
            data,
        }
    }

    #[test]
    fn keeps_what_the_design_says_and_drops_the_rest() {
        let listed = Pubkey::new_unique();
        let key_list = HashSet::from([listed]);
        let someone = Pubkey::new_unique();
        let mut code = PROGRAM_CODE_TAG.to_vec();
        code.extend([0u8; 100]);
        // A buffer, not program code.
        let buffer = 1u32.to_le_bytes();

        let cases = [
            (account(listed, someone, false, &[]), Some(Keep::Listed)),
            (account(someone, someone, true, &[]), Some(Keep::Program)),
            (
                account(someone, bpf_loader_upgradeable::ID, false, &code),
                Some(Keep::ProgramCode),
            ),
            (
                account(someone, bpf_loader_upgradeable::ID, false, &buffer),
                None,
            ),
            (
                account(someone, address_lookup_table::ID, false, &[0; 56]),
                Some(Keep::KeySource),
            ),
            (
                account(someone, stake::ID, false, &[0; 200]),
                Some(Keep::StakeOrVote),
            ),
            (
                account(someone, vote::ID, false, &[0; 100]),
                Some(Keep::StakeOrVote),
            ),
            (account(someone, someone, false, &[0; 165]), None),
        ];

        let mut tally = FilterTally::default();
        for (account, expected) in &cases {
            let kept = keep(account, &key_list);
            assert_eq!(kept, *expected);
            tally.add(account, kept);
        }

        let list = KeyList {
            keys: key_list,
            ..KeyList::default()
        };
        let mut filter = AccountFilter::new(&list);
        for (account, _) in &cases {
            filter.offer(1, account);
        }
        assert_eq!(filter.tally, tally);
        assert!(filter.kept.get(&listed).is_some());

        assert_eq!(tally.listed.accounts, 1);
        assert_eq!(tally.programs.accounts, 1);
        assert_eq!(
            tally.program_code,
            Count {
                accounts: 1,
                data_bytes: 104
            }
        );
        assert_eq!(
            tally.key_sources,
            Count {
                accounts: 1,
                data_bytes: 56
            }
        );
        assert_eq!(
            tally.dropped,
            Count {
                accounts: 2,
                data_bytes: 169
            }
        );
    }
}

#[cfg(test)]
mod account_set_tests {
    use super::*;

    fn copy(key: Pubkey, lamports: u64) -> StoredAccount<'static> {
        StoredAccount {
            key,
            lamports,
            rent_epoch: u64::MAX,
            owner: Pubkey::default(),
            executable: false,
            data: &[1, 2, 3],
        }
    }

    fn lamports(set: &AccountSet, key: &Pubkey) -> Option<u64> {
        set.accounts()
            .find(|(k, _)| *k == key)
            .map(|(_, account)| account.lamports)
    }

    /// An account changed, one closed and one untouched.
    /// `incremental_first` flips the reading order.
    fn full_and_incremental(incremental_first: bool) {
        let (changed, closed, untouched) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        let full = [
            (1_000, copy(changed, 5)),
            (1_000, copy(closed, 9)),
            (1_000, copy(untouched, 3)),
        ];
        let incremental = [(1_020, copy(changed, 7)), (1_030, copy(closed, 0))];

        let mut set = AccountSet::default();
        let order: Vec<_> = if incremental_first {
            incremental.iter().chain(&full).collect()
        } else {
            full.iter().chain(&incremental).collect()
        };
        for (slot, account) in order {
            set.offer(*slot, account, true);
        }

        assert_eq!(lamports(&set, &changed), Some(7));
        assert_eq!(lamports(&set, &closed), None);
        assert_eq!(lamports(&set, &untouched), Some(3));
        assert_eq!(set.len(), 2);
        assert_eq!(set.closed(), 1);
        assert_eq!(set.data_bytes(), 6);
    }

    #[test]
    fn newest_copy_wins_when_the_full_archive_is_read_first() {
        full_and_incremental(false);
    }

    #[test]
    fn newest_copy_wins_when_the_incremental_archive_is_read_first() {
        full_and_incremental(true);
    }

    #[test]
    fn a_later_copy_in_the_same_slot_wins() {
        let key = Pubkey::new_unique();
        let mut set = AccountSet::default();
        set.offer(10, &copy(key, 1), true);
        set.offer(10, &copy(key, 2), true);
        assert_eq!(lamports(&set, &key), Some(2));
    }

    #[test]
    fn accounts_we_do_not_want_take_no_room() {
        let mut set = AccountSet::default();
        for _ in 0..1_000 {
            set.offer(10, &copy(Pubkey::new_unique(), 5), false);
        }
        assert!(set.is_empty());
        assert_eq!(set.closed(), 0);
    }

    #[test]
    fn finds_the_validator_a_vote_account_votes_for() {
        let validator = Pubkey::new_unique();
        let mut data = vec![0u8; 100];
        data[..4].copy_from_slice(&2u32.to_le_bytes());
        data[4..36].copy_from_slice(validator.as_ref());

        assert_eq!(vote_identity(&vote::ID, &data), Some(validator));
        assert_eq!(vote_identity(&Pubkey::new_unique(), &data), None);
        assert_eq!(vote_identity(&vote::ID, &[0u8; 100]), None);
        assert_eq!(vote_identity(&vote::ID, &[0u8; 8]), None);
    }

    #[test]
    fn closed_accounts_we_do_not_want_take_no_room() {
        let mut set = AccountSet::default();
        for _ in 0..1_000 {
            set.offer(10, &copy(Pubkey::new_unique(), 0), false);
        }
        assert_eq!(set.closed(), 0);
    }

    #[test]
    fn a_newer_copy_we_do_not_want_replaces_an_older_one_we_kept() {
        let key = Pubkey::new_unique();
        let mut set = AccountSet::default();
        set.offer(10, &copy(key, 5), true);
        // Later the filter drops it.
        set.offer(20, &copy(key, 5), false);
        assert_eq!(lamports(&set, &key), None);
        // The old copy must not come back.
        set.offer(10, &copy(key, 5), true);
        assert_eq!(lamports(&set, &key), None);
    }
}
