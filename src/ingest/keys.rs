//! Collects the account keys a block's transactions list.

use std::collections::HashSet;

use solana_entry::entry::Entry;
use solana_pubkey::Pubkey;

/// The account keys one block's transactions list.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct BlockKeys {
    pub transactions: usize,
    /// Keys written out in full inside the transactions.
    pub static_keys: HashSet<Pubkey>,
    /// Lookup tables the transactions point into.
    pub lookup_tables: HashSet<Pubkey>,
    /// Keys named only as "entry N of a lookup table". We can't know these
    /// keys until we have read the tables, so this is only a count.
    pub lookup_references: usize,
}

impl BlockKeys {
    pub fn collect(entries: &[Entry]) -> Self {
        let mut keys = Self::default();
        for transaction in entries.iter().flat_map(|entry| &entry.transactions) {
            let message = &transaction.message;
            keys.transactions += 1;
            keys.static_keys.extend(message.static_account_keys());
            for lookup in message.address_table_lookups().unwrap_or_default() {
                keys.lookup_tables.insert(lookup.account_key);
                keys.lookup_references +=
                    lookup.writable_indexes.len() + lookup.readonly_indexes.len();
            }
        }
        keys
    }
}

#[cfg(test)]
mod tests {
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_message::{
        MessageHeader, VersionedMessage,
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

    /// A transaction that lists `payer` in full and points into one lookup table.
    fn with_lookups(
        payer: Pubkey,
        table: Pubkey,
        writable: usize,
        readonly: usize,
    ) -> VersionedTransaction {
        let message = Message {
            header: MessageHeader {
                num_required_signatures: 1,
                ..MessageHeader::default()
            },
            account_keys: vec![payer],
            address_table_lookups: vec![MessageAddressTableLookup {
                account_key: table,
                writable_indexes: (0..writable as u8).collect(),
                readonly_indexes: (0..readonly as u8).collect(),
            }],
            ..Message::default()
        };
        VersionedTransaction {
            signatures: vec![Default::default()],
            message: VersionedMessage::V0(message),
        }
    }

    #[test]
    fn counts_each_static_key_once() {
        let payer = Keypair::new();
        let (alice, bob) = (Pubkey::new_unique(), Pubkey::new_unique());
        let entries = [
            entry(vec![transfer(&payer, alice), transfer(&payer, bob)]),
            entry(vec![]),
            entry(vec![transfer(&payer, alice)]),
        ];

        let keys = BlockKeys::collect(&entries);

        assert_eq!(keys.transactions, 3);
        // The payer, alice, bob and the system program.
        assert_eq!(keys.static_keys.len(), 4);
        assert!(keys.static_keys.contains(&payer.pubkey()));
        assert!(keys.lookup_tables.is_empty());
        assert_eq!(keys.lookup_references, 0);
    }

    #[test]
    fn counts_lookup_references_apart_from_static_keys() {
        let payer = Pubkey::new_unique();
        let (table_a, table_b) = (Pubkey::new_unique(), Pubkey::new_unique());
        let entries = [entry(vec![
            with_lookups(payer, table_a, 2, 3),
            with_lookups(payer, table_a, 1, 0),
            with_lookups(payer, table_b, 0, 4),
        ])];

        let keys = BlockKeys::collect(&entries);

        assert_eq!(keys.transactions, 3);
        assert_eq!(keys.static_keys, HashSet::from([payer]));
        assert_eq!(keys.lookup_tables, HashSet::from([table_a, table_b]));
        assert_eq!(keys.lookup_references, 10);
    }
}
