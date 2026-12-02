//! The accounts a run needs from the snapshot.

use std::collections::HashSet;

use agave_feature_set::{FEATURE_NAMES, replace_spl_token_with_p_token};
use agave_reserved_account_keys::ReservedAccountKeys;
use agave_votor_messages::migration::GENESIS_CERTIFICATE_ACCOUNT;
use solana_builtins::BUILTINS;
use solana_pubkey::Pubkey;
use solana_runtime::static_ids::STATIC_IDS;
use solana_sdk_ids::incinerator;

use super::Run;
use crate::format::keys::PendingKeys;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct KeyList {
    /// Keys the transactions write out, plus the runtime's.
    pub keys: HashSet<Pubkey>,
    pub transaction_keys: usize,
    /// Keys named through lookup tables.
    pub pending: PendingKeys,
}

impl KeyList {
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
        // The lookup tables themselves are needed too.
        list.keys.extend(list.pending.sources());
        list.transaction_keys = list.keys.len();
        list.keys.extend(runtime_keys());
        list
    }
}

/// Keys the runtime reads whatever the transactions are.
///
/// The first three lists are Agave's. The rest come from reading its code.
fn runtime_keys() -> impl Iterator<Item = Pubkey> {
    let features = FEATURE_NAMES.keys();
    // Sysvars, builtins and others.
    let reserved = ReservedAccountKeys::all_keys_iter();
    // Token programs and the native mint.
    let token = STATIC_IDS.iter();
    features
        .chain(reserved)
        .chain(token)
        .copied()
        .chain(alpenglow_accounts())
        .chain(other_runtime_accounts())
}

/// Fixed addresses the runtime reads, found by searching Agave's code.
fn other_runtime_accounts() -> impl Iterator<Item = Pubkey> {
    // Receives burned fees.
    let incinerator = incinerator::ID;
    // Read when a feature turns a builtin into an ordinary program.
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

/// Accounts Alpenglow keeps at fixed addresses. Without them Agave refuses blocks.
///
/// Agave hides all but the first, so we derive them as it does.
/// This is all of them in 4.4.2. A new one must be added by hand.
fn alpenglow_accounts() -> impl Iterator<Item = Pubkey> {
    const SEEDS: [&[u8]; 3] = [
        // The clock, in nanoseconds.
        b"alpenclock",
        b"reward_epoch_delegated_stakes",
        b"vote_reward_account",
    ];
    // Says the move to Alpenglow is finished.
    let genesis_certificate = *GENESIS_CERTIFICATE_ACCOUNT;
    let derived = SEEDS
        .into_iter()
        .map(|seed| Pubkey::find_program_address(&[seed], &agave_feature_set::alpenglow::id()).0);
    std::iter::once(genesis_certificate).chain(derived)
}

#[cfg(test)]
mod key_list_tests {
    use super::*;
    use crate::{format::keys::BlockKeys, ingest::Block};

    fn block(keys: &[Pubkey]) -> Block {
        Block {
            slot: 1,
            parent_slot: 0,
            shreds: Vec::new(),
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

        // Bob is counted once.
        assert_eq!(list.transaction_keys, 3);
        assert!(
            [alice, bob, carol]
                .iter()
                .all(|key| list.keys.contains(key))
        );

        // One key from each list.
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
        // The clock account.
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
