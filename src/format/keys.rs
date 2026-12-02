//! Which accounts a block's transactions name.
//!
//! Most keys are written out in full. Version 0 transactions can also say
//! "entry N of lookup table X". Those are [`PendingKeys`] until the table is read.
//! Only this file knows about lookup tables.

use std::{
    collections::{HashMap, HashSet},
    fmt,
};

use solana_address_lookup_table_interface::state::AddressLookupTable;
use solana_entry::entry::Entry;
use solana_message::{VersionedMessage, v0};
use solana_pubkey::Pubkey;
use solana_sdk_ids::address_lookup_table;

use crate::format::account_file::StoredAccount;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct BlockKeys {
    pub transactions: usize,
    /// Keys written out in full.
    pub keys: HashSet<Pubkey>,
    pub pending: PendingKeys,
}

impl BlockKeys {
    pub fn collect(entries: &[Entry]) -> Self {
        let mut block = Self::default();
        for transaction in entries.iter().flat_map(|entry| &entry.transactions) {
            block.transactions += 1;
            block.add(&transaction.message);
        }
        block
    }

    /// Sort one transaction's keys into written out and pending.
    fn add(&mut self, message: &VersionedMessage) {
        self.keys.extend(message.static_account_keys());
        // Every version is listed, so a new one stops this compiling.
        match message {
            VersionedMessage::Legacy(_) | VersionedMessage::V1(_) => {}
            VersionedMessage::V0(message) => self.pending.add_lookups(message),
        }
    }
}

/// Keys named through lookup tables, not worked out yet.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PendingKeys {
    /// The entries used, by table.
    tables: HashMap<Pubkey, Entries>,
}

impl PendingKeys {
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    /// The lookup tables to read.
    pub fn sources(&self) -> impl Iterator<Item = &Pubkey> {
        self.tables.keys()
    }

    pub fn merge(&mut self, other: &Self) {
        for (table, entries) in &other.tables {
            self.tables.entry(*table).or_default().merge(entries);
        }
    }

    fn add_lookups(&mut self, message: &v0::Message) {
        for lookup in &message.address_table_lookups {
            let entries = self.tables.entry(lookup.account_key).or_default();
            for &entry in lookup
                .writable_indexes
                .iter()
                .chain(&lookup.readonly_indexes)
            {
                entries.insert(entry);
            }
        }
    }

    /// Work out the pending keys. `table_data` gives a table's data.
    pub fn resolve(&self, table_data: impl Fn(&Pubkey) -> Option<Vec<u8>>) -> Resolved {
        let mut resolved = Resolved::default();
        for (table_key, entries) in &self.tables {
            let data = table_data(table_key);
            let table = data
                .as_deref()
                .and_then(|data| AddressLookupTable::deserialize(data).ok());
            let Some(table) = table else {
                // A table we can't read loses all its entries.
                resolved.unresolved += entries.len();
                continue;
            };
            for entry in entries.iter() {
                match table.addresses.get(usize::from(entry)) {
                    Some(key) => {
                        resolved.keys.insert(*key);
                    }
                    // The table grew after the snapshot.
                    None => resolved.unresolved += 1,
                }
            }
        }
        resolved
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

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Resolved {
    pub keys: HashSet<Pubkey>,
    /// How many could not be worked out.
    pub unresolved: usize,
}

/// Is it a lookup table? A transaction can point into any of them.
pub fn is_key_source(account: &StoredAccount) -> bool {
    account.owner == address_lookup_table::ID
}

/// The entries used in one lookup table, one bit each. A table has at most 256.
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

    fn transfer(payer: &Keypair, to: Pubkey) -> VersionedTransaction {
        solana_system_transaction::transfer(payer, &to, 1, Hash::new_unique()).into()
    }

    /// Writes `payer` out, and names two keys through `table`.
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
        // The payer, alice and the system program.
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

    fn table_data(keys: &[Pubkey]) -> Vec<u8> {
        // A 56-byte header. The 1 means "lookup table".
        let mut data = vec![0u8; 56];
        data[0] = 1;
        for key in keys {
            data.extend_from_slice(key.as_ref());
        }
        data
    }

    fn only_table<'a>(
        table_key: Pubkey,
        data: &'a [u8],
    ) -> impl Fn(&Pubkey) -> Option<Vec<u8>> + 'a {
        move |key| (*key == table_key).then(|| data.to_vec())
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

        pending.add_lookups(&message(table_a, &[0, 1], &[7]));
        pending.add_lookups(&message(table_a, &[1], &[]));
        pending.add_lookups(&message(table_b, &[], &[4, 5]));

        // Entry 1 of table A counts once.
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

        let resolved =
            lookups(&[(table, &[0, 3, 4])]).resolve(only_table(table, &table_data(&keys)));

        assert_eq!(resolved.keys, HashSet::from([keys[0], keys[3], keys[4]]));
        assert_eq!(resolved.unresolved, 0);
    }

    #[test]
    fn counts_entries_past_the_end_of_the_table() {
        let keys = [Pubkey::new_unique(), Pubkey::new_unique()];
        let table = Pubkey::new_unique();

        let resolved =
            lookups(&[(table, &[1, 2, 200])]).resolve(only_table(table, &table_data(&keys)));

        assert_eq!(resolved.keys, HashSet::from([keys[1]]));
        assert_eq!(resolved.unresolved, 2);
    }

    #[test]
    fn counts_the_entries_of_tables_we_do_not_hold_or_cannot_read() {
        let (absent, broken) = (Pubkey::new_unique(), Pubkey::new_unique());

        let resolved =
            lookups(&[(absent, &[0, 1]), (broken, &[0])]).resolve(only_table(broken, &[1, 2, 3]));

        assert!(resolved.keys.is_empty());
        assert_eq!(resolved.unresolved, 3);
    }
}
