//! Works out which accounts a run needs from the snapshot.
//!
//! [`BlockKeys`] is what one block's transactions name, and [`KeyList`] is the
//! whole list for a run.
//!
//! Every transaction version writes some keys out in full, and Agave reads
//! those the same way for all versions. Version 0 can also name a key as
//! "entry N of lookup table X", where the table is an account on chain.
//! Those are [`PendingKeys`] until the tables are read from the snapshot.
//! Everything ingest knows about lookup tables is in this file.

use std::{
    collections::{HashMap, HashSet},
    fmt,
};

use agave_feature_set::{FEATURE_NAMES, replace_spl_token_with_p_token};
use agave_reserved_account_keys::ReservedAccountKeys;
use agave_votor_messages::migration::GENESIS_CERTIFICATE_ACCOUNT;
use solana_address_lookup_table_interface::state::AddressLookupTable;
use solana_builtins::BUILTINS;
use solana_entry::entry::Entry;
use solana_message::{VersionedMessage, v0};
use solana_pubkey::Pubkey;
use solana_runtime::static_ids::STATIC_IDS;
use solana_sdk_ids::address_lookup_table;
use solana_sdk_ids::incinerator;

use super::{AccountSet, Run, StoredAccount};

/// The account keys a run needs from the snapshot.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct KeyList {
    /// Every key the run's transactions write out in full, plus the keys the
    /// runtime always needs.
    pub keys: HashSet<Pubkey>,
    /// How many of `keys` came from transactions.
    pub transaction_keys: usize,
    /// Keys the transactions name some other way. They are not in `keys` yet.
    /// Working them out needs accounts from the snapshot.
    pub pending: PendingKeys,
}

impl KeyList {
    /// Only the keys the runtime always needs, with no transactions.
    pub fn runtime_only() -> Self {
        Self {
            keys: runtime_keys().collect(),
            ..Self::default()
        }
    }

    pub fn for_run(run: &Run) -> Self {
        let mut list = Self::default();
        for block in &run.blocks {
            list.keys.extend(&block.keys.keys);
            list.pending.merge(&block.keys.pending);
        }
        // The accounts pending keys are read from are needed by name too.
        list.keys.extend(list.pending.sources());
        list.transaction_keys = list.keys.len();
        list.keys.extend(runtime_keys());
        list
    }
}

/// Keys the runtime needs whatever the transactions are. These are the same
/// lists Agave's snapshot minimizer uses, so they follow the Agave version we build with.
fn runtime_keys() -> impl Iterator<Item = Pubkey> {
    // Every feature flag, switched on or not.
    let features = FEATURE_NAMES.keys();
    // Sysvars, builtin programs and other keys transactions may not write to.
    let reserved = ReservedAccountKeys::all_keys_iter();
    // The token programs and the native mint.
    let token = STATIC_IDS.iter();
    features
        .chain(reserved)
        .chain(token)
        .copied()
        .chain(alpenglow_accounts())
        .chain(other_runtime_accounts())
}

/// Other accounts the runtime reads by a fixed address, found by searching
/// Agave's code. Like the Alpenglow ones, no transaction names them.
fn other_runtime_accounts() -> impl Iterator<Item = Pubkey> {
    // Fees that are burned are added to this account.
    let incinerator = incinerator::ID;
    // When a feature turns a builtin program into an ordinary one, the runtime
    // reads the new program from a buffer at a fixed address. This only
    // happens on the slot the feature switches on, but if a run crosses it,
    // the buffer must be there.
    let migration_buffers = BUILTINS
        .iter()
        .flat_map(|builtin| {
            let buffer = builtin
                .core_bpf_migration_config
                .as_ref()
                .map(|config| config.source_buffer_address);
            [Some(builtin.program_id), buffer]
        })
        .flatten();
    let token_buffer = replace_spl_token_with_p_token::PTOKEN_PROGRAM_BUFFER;
    [incinerator, token_buffer]
        .into_iter()
        .chain(migration_buffers)
}

/// Accounts Alpenglow keeps at fixed addresses. The runtime reads them on its
/// own, so no transaction names them, and they are on none of the lists above.
/// Without them Agave gets the chain's state wrong and refuses the blocks.
///
/// Agave does not make these addresses public, except the first. They are
/// worked out here the same way Agave does: from a word, under the Alpenglow
/// feature's address. If Agave adds another, it has to be added here too.
///
/// Checked against Agave 4.4.2: these are every address it works out under
/// the Alpenglow feature, in any of its crates.
fn alpenglow_accounts() -> impl Iterator<Item = Pubkey> {
    const SEEDS: [&[u8]; 3] = [
        // The chain's clock, in nanoseconds.
        b"alpenclock",
        b"reward_epoch_delegated_stakes",
        b"vote_reward_account",
    ];
    // Tells Agave the chain has finished moving to Alpenglow.
    let genesis_certificate = *GENESIS_CERTIFICATE_ACCOUNT;
    let derived = SEEDS
        .into_iter()
        .map(|seed| Pubkey::find_program_address(&[seed], &agave_feature_set::alpenglow::id()).0);
    std::iter::once(genesis_certificate).chain(derived)
}

/// The account keys one block's transactions list.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct BlockKeys {
    pub transactions: usize,
    /// Keys written out in full inside the transactions.
    pub keys: HashSet<Pubkey>,
    /// Keys the transactions name some other way. Working them out needs the snapshot.
    pub pending: PendingKeys,
}

impl BlockKeys {
    pub fn collect(entries: &[Entry]) -> Self {
        let mut block = Self::default();
        for transaction in entries.iter().flat_map(|entry| &entry.transactions) {
            block.transactions += 1;
            collect_message(&transaction.message, &mut block.keys, &mut block.pending);
        }
        block
    }
}

/// Keys that transactions name in a way we can't read off the transaction.
/// They can only be worked out with accounts from the snapshot.
///
/// Printing it gives a few words on what is pending.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PendingKeys {
    /// The lookup table entries used, by table.
    tables: HashMap<Pubkey, Entries>,
}

impl PendingKeys {
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    /// The accounts the pending keys are read from.
    pub fn sources(&self) -> impl Iterator<Item = &Pubkey> {
        self.tables.keys()
    }

    pub fn merge(&mut self, other: &Self) {
        for (table, entries) in &other.tables {
            self.tables.entry(*table).or_default().merge(entries);
        }
    }
}

impl fmt::Display for PendingKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let entries: usize = self.tables.values().map(Entries::len).sum();
        write!(
            f,
            "{entries} keys named through {} lookup tables",
            self.tables.len()
        )
    }
}

/// The keys worked out from the snapshot.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Resolved {
    pub keys: HashSet<Pubkey>,
    /// How many pending keys could not be worked out.
    pub unresolved: usize,
}

/// Read one transaction's message, whatever its version. Keys written out in full go into `keys`.
/// Anything that needs the snapshot goes into `pending`.
fn collect_message(
    message: &VersionedMessage,
    keys: &mut HashSet<Pubkey>,
    pending: &mut PendingKeys,
) {
    keys.extend(message.static_account_keys());
    // Every version is listed, so a new one in Agave stops this compiling
    // until someone decides whether it names keys some other way.
    match message {
        VersionedMessage::Legacy(_) | VersionedMessage::V1(_) => {}
        VersionedMessage::V0(message) => collect_lookups(message, pending),
    }
}

/// Is this snapshot account needed to work out pending keys?
/// Every lookup table is. A transaction can point into any of them.
pub fn is_key_source(account: &StoredAccount) -> bool {
    account.owner == address_lookup_table::ID
}

/// Work out every pending key, using the lookup tables kept from the snapshot.
pub fn resolve_pending(pending: &PendingKeys, accounts: &AccountSet) -> Resolved {
    resolve_pending_with(pending, |key| {
        accounts.get(key).map(|account| account.data.clone())
    })
}

/// The same, reading each table's data through `table_data`.
pub fn resolve_pending_with(
    pending: &PendingKeys,
    table_data: impl Fn(&Pubkey) -> Option<Vec<u8>>,
) -> Resolved {
    let mut resolved = Resolved::default();
    for (table_key, entries) in &pending.tables {
        let data = table_data(table_key);
        let table = data
            .as_deref()
            .and_then(|data| AddressLookupTable::deserialize(data).ok());
        let Some(table) = table else {
            // We don't hold the table, or can't read it. All its entries are lost.
            resolved.unresolved += entries.len();
            continue;
        };
        for entry in entries.iter() {
            match table.addresses.get(usize::from(entry)) {
                Some(key) => {
                    resolved.keys.insert(*key);
                }
                // Past the end. The table grew after the snapshot was taken.
                None => resolved.unresolved += 1,
            }
        }
    }
    resolved
}

/// Note the lookup table entries a version 0 message uses.
fn collect_lookups(message: &v0::Message, pending: &mut PendingKeys) {
    for lookup in &message.address_table_lookups {
        let entries = pending.tables.entry(lookup.account_key).or_default();
        for &entry in lookup
            .writable_indexes
            .iter()
            .chain(&lookup.readonly_indexes)
        {
            entries.insert(entry);
        }
    }
}

/// Which entries of one lookup table are used. A table has at most 256
/// entries, so this is one bit per entry. That takes no extra memory and joins quickly.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Entries([u64; 4]);

impl Entries {
    fn insert(&mut self, entry: u8) {
        self.0[usize::from(entry / 64)] |= 1 << (entry % 64);
    }

    fn merge(&mut self, other: &Self) {
        for (ours, theirs) in self.0.iter_mut().zip(other.0) {
            *ours |= theirs;
        }
    }

    fn len(&self) -> usize {
        self.0.iter().map(|bits| bits.count_ones() as usize).sum()
    }

    fn iter(&self) -> impl Iterator<Item = u8> {
        (0..=u8::MAX).filter(|&entry| self.0[usize::from(entry / 64)] & (1 << (entry % 64)) != 0)
    }
}

#[cfg(test)]
mod key_list_tests {
    use super::*;
    use crate::ingest::Block;

    fn block(keys: &[Pubkey]) -> Block {
        Block {
            slot: 1,
            parent_slot: 0,
            shreds: Vec::new(),
            votes: Default::default(),
            keys: BlockKeys {
                transactions: 1,
                keys: keys.iter().copied().collect(),
                pending: PendingKeys::default(),
            },
            recovered_shreds: 0,
        }
    }

    #[test]
    fn joins_the_keys_of_every_block_and_adds_the_runtime_keys() {
        let (alice, bob, carol) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        let run = Run {
            snapshot_slot: 0,
            blocks: vec![block(&[alice, bob]), block(&[bob, carol])],
        };

        let list = KeyList::for_run(&run);

        // Bob is in both blocks but counted once.
        assert_eq!(list.transaction_keys, 3);
        assert!(
            [alice, bob, carol]
                .iter()
                .all(|key| list.keys.contains(key))
        );

        // One key from each runtime group.
        let feature = FEATURE_NAMES.keys().next().unwrap();
        let reserved = ReservedAccountKeys::all_keys_iter().next().unwrap();
        let token = STATIC_IDS.first().unwrap();
        assert!(
            [feature, reserved, token]
                .iter()
                .all(|key| list.keys.contains(key))
        );
        let runtime: HashSet<Pubkey> = runtime_keys().collect();
        assert_eq!(list.keys.len(), 3 + runtime.len());
    }

    #[test]
    fn a_run_with_no_transactions_still_needs_the_runtime_keys() {
        let run = Run {
            snapshot_slot: 0,
            blocks: vec![block(&[])],
        };
        let list = KeyList::for_run(&run);
        assert_eq!(list.transaction_keys, 0);
        assert!(list.keys.len() > 100);
        assert_eq!(list.keys, KeyList::runtime_only().keys);
        assert!(list.keys.contains(&*GENESIS_CERTIFICATE_ACCOUNT));
        // The clock account. Its address is the one Agave works out.
        let clock =
            Pubkey::find_program_address(&[b"alpenclock"], &agave_feature_set::alpenglow::id()).0;
        assert!(list.keys.contains(&clock));
        assert!(list.keys.contains(&incinerator::ID));
        assert!(
            list.keys
                .contains(&replace_spl_token_with_p_token::PTOKEN_PROGRAM_BUFFER)
        );
    }
}

#[cfg(test)]
mod block_keys_tests {
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_message::{
        VersionedMessage,
        v0::{Message, MessageAddressTableLookup},
    };
    use solana_signer::Signer;
    use solana_transaction::versioned::VersionedTransaction;

    use super::*;

    fn entry(transactions: Vec<VersionedTransaction>) -> Entry {
        Entry {
            num_hashes: 1,
            hash: Hash::new_unique(),
            transactions,
        }
    }

    /// A legacy transaction.
    fn transfer(payer: &Keypair, to: Pubkey) -> VersionedTransaction {
        solana_system_transaction::transfer(payer, &to, 1, Hash::new_unique()).into()
    }

    /// A version 0 transaction that writes `payer` out and names two more keys through `table`.
    fn with_lookups(payer: Pubkey, table: Pubkey) -> VersionedTransaction {
        let message = Message {
            account_keys: vec![payer],
            address_table_lookups: vec![MessageAddressTableLookup {
                account_key: table,
                writable_indexes: vec![0],
                readonly_indexes: vec![1],
            }],
            ..Message::default()
        };
        VersionedTransaction {
            signatures: vec![Default::default()],
            message: VersionedMessage::V0(message),
        }
    }

    #[test]
    fn counts_each_written_key_once() {
        let payer = Keypair::new();
        let (alice, bob) = (Pubkey::new_unique(), Pubkey::new_unique());
        let entries = [
            entry(vec![transfer(&payer, alice), transfer(&payer, bob)]),
            entry(vec![]),
            entry(vec![transfer(&payer, alice)]),
        ];

        let block = BlockKeys::collect(&entries);

        assert_eq!(block.transactions, 3);
        // The payer, alice, bob and the system program.
        assert_eq!(block.keys.len(), 4);
        assert!(block.keys.contains(&payer.pubkey()));
        assert!(block.pending.is_empty());
    }

    #[test]
    fn mixes_versions_in_one_block() {
        let payer = Keypair::new();
        let (alice, table) = (Pubkey::new_unique(), Pubkey::new_unique());
        let entries = [entry(vec![
            transfer(&payer, alice),
            with_lookups(payer.pubkey(), table),
        ])];

        let block = BlockKeys::collect(&entries);

        assert_eq!(block.transactions, 2);
        // The payer, alice and the system program. The table's keys are not known yet.
        assert_eq!(block.keys.len(), 3);
        assert_eq!(
            block.pending.to_string(),
            "2 keys named through 1 lookup tables"
        );
    }
}

#[cfg(test)]
mod pending_tests {
    use solana_message::v0::{Message, MessageAddressTableLookup};

    use super::*;

    fn lookups(tables: &[(Pubkey, &[u8])]) -> PendingKeys {
        let mut lookups = PendingKeys::default();
        for (table, entries) in tables {
            let set = lookups.tables.entry(*table).or_default();
            entries.iter().for_each(|&entry| set.insert(entry));
        }
        lookups
    }

    /// The data of a lookup table account holding `keys`.
    fn table_data(keys: &[Pubkey]) -> Vec<u8> {
        // 56 bytes of header. The first number says "this is a lookup table".
        let mut data = vec![0u8; 56];
        data[0] = 1;
        for key in keys {
            data.extend_from_slice(key.as_ref());
        }
        data
    }

    fn set_with_table(table_key: Pubkey, data: &[u8]) -> AccountSet {
        let mut set = AccountSet::default();
        let account = StoredAccount {
            key: table_key,
            lamports: 1,
            rent_epoch: u64::MAX,
            owner: address_lookup_table::ID,
            executable: false,
            data,
        };
        assert!(is_key_source(&account));
        set.offer(100, &account, true);
        set
    }

    fn message(table: Pubkey, writable: &[u8], readonly: &[u8]) -> Message {
        Message {
            address_table_lookups: vec![MessageAddressTableLookup {
                account_key: table,
                writable_indexes: writable.to_vec(),
                readonly_indexes: readonly.to_vec(),
            }],
            ..Message::default()
        }
    }

    #[test]
    fn entries_hold_every_number_once() {
        let mut entries = Entries::default();
        for entry in [0, 63, 64, 200, 255, 63] {
            entries.insert(entry);
        }
        assert_eq!(
            entries.iter().collect::<Vec<_>>(),
            vec![0, 63, 64, 200, 255]
        );
        assert_eq!(entries.len(), 5);
    }

    #[test]
    fn collects_the_table_entries_used() {
        let (table_a, table_b) = (Pubkey::new_unique(), Pubkey::new_unique());
        let mut pending = PendingKeys::default();

        collect_lookups(&message(table_a, &[0, 1], &[7]), &mut pending);
        collect_lookups(&message(table_a, &[1], &[]), &mut pending);
        collect_lookups(&message(table_b, &[], &[4, 5]), &mut pending);

        // Entry 1 of table A is used twice but held once.
        assert_eq!(
            pending,
            lookups(&[(table_a, &[0, 1, 7]), (table_b, &[4, 5])])
        );
        assert_eq!(pending.to_string(), "5 keys named through 2 lookup tables");
    }

    #[test]
    fn merging_joins_the_entries_of_each_table() {
        let (table_a, table_b) = (Pubkey::new_unique(), Pubkey::new_unique());
        let mut pending = lookups(&[(table_a, &[0, 1])]);
        pending.merge(&lookups(&[(table_a, &[1, 2]), (table_b, &[9])]));
        assert_eq!(pending, lookups(&[(table_a, &[0, 1, 2]), (table_b, &[9])]));
    }

    #[test]
    fn finds_the_keys_the_entries_mean() {
        let keys: Vec<Pubkey> = (0..5).map(|_| Pubkey::new_unique()).collect();
        let table = Pubkey::new_unique();
        let set = set_with_table(table, &table_data(&keys));

        let resolved = resolve_pending(&lookups(&[(table, &[0, 3, 4])]), &set);

        assert_eq!(resolved.keys, HashSet::from([keys[0], keys[3], keys[4]]));
        assert_eq!(resolved.unresolved, 0);
    }

    #[test]
    fn counts_entries_past_the_end_of_the_table() {
        let keys = [Pubkey::new_unique(), Pubkey::new_unique()];
        let table = Pubkey::new_unique();
        let set = set_with_table(table, &table_data(&keys));

        let resolved = resolve_pending(&lookups(&[(table, &[1, 2, 200])]), &set);

        assert_eq!(resolved.keys, HashSet::from([keys[1]]));
        assert_eq!(resolved.unresolved, 2);
    }

    #[test]
    fn counts_the_entries_of_tables_we_do_not_hold_or_cannot_read() {
        let (absent, broken) = (Pubkey::new_unique(), Pubkey::new_unique());
        let set = set_with_table(broken, &[1, 2, 3]);

        let resolved = resolve_pending(&lookups(&[(absent, &[0, 1]), (broken, &[0])]), &set);

        assert!(resolved.keys.is_empty());
        assert_eq!(resolved.unresolved, 3);
    }
}
