//! Runs a run's blocks through a bank, the way a validator replays its
//! ledger when it starts up, and keeps track of the accounts they touch.
//!
//! Running them is all Agave's own code: its block store, its scheduler and
//! its startup replay. We only put the blocks in and read the results out.
//!
//! The accounts they touch are for when a block's hash differs. Replay stops at
//! that block, so [`accounts_not_held`] works out up front what every block
//! will touch, and [`WriteRecorder`] hears every account Agave writes. Any of
//! those the mini snapshot did not hold is either created by the blocks, or was
//! missing and broke the hash.

use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
    sync::{Arc, Mutex},
};

use solana_account::{AccountSharedData, ReadableAccount};
use solana_accounts_db::accounts_update_notifier_interface::{
    AccountForGeyser, AccountsUpdateNotifierInterface,
};
use solana_genesis_config::GenesisConfig;
use solana_hash::Hash;
use solana_ledger::{
    blockstore::Blockstore,
    blockstore_processor::{ProcessOptions, process_blockstore_from_root},
    leader_schedule_cache::LeaderScheduleCache,
    shred::Shred,
};
use solana_pubkey::Pubkey;
use solana_runtime::{bank::Bank, bank_forks::BankForks};
use solana_shred_version::compute_shred_version;
use solana_transaction::sanitized::SanitizedTransaction;
use solana_unified_scheduler_pool::DefaultSchedulerPool;

use super::ReplayError;
use crate::ingest::{BlockKeys, read_entries, resolve_pending_with};

/// What replay made of one block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayedBlock {
    pub slot: u64,
    /// The bank hash replay ended with. It should equal the real chain's.
    pub bank_hash: Hash,
    pub transactions: u64,
}

/// Replay `blocks` on top of `bank`. Each block is its data shreds, and the
/// blocks must be in order. `work_dir` is where Agave keeps its block store.
///
/// Returns the blocks Agave replayed, in order. A block Agave could not
/// replay, and every block after it, is left out.
pub fn replay_blocks(
    bank: Bank,
    genesis: &GenesisConfig,
    blocks: Vec<Vec<Shred>>,
    work_dir: &Path,
) -> Result<Vec<ReplayedBlock>, ReplayError> {
    let slots: Vec<u64> = blocks
        .iter()
        .filter_map(|shreds| shreds.first().map(Shred::slot))
        .collect();

    // Put the blocks where Agave's replay looks for them.
    let blockstore_dir = work_dir.join("blockstore");
    let blockstore = Blockstore::open(&blockstore_dir).map_err(|e| replay_error(&e))?;
    for shreds in blocks {
        blockstore
            .insert_shreds(shreds, false)
            .map_err(|e| replay_error(&e))?;
    }

    let shred_version = compute_shred_version(&genesis.hash(), Some(&bank.hard_forks()));
    let leader_schedule = LeaderScheduleCache::new_from_bank(&bank);
    let bank_forks = BankForks::new_rw_arc(bank);
    // The scheduler runs a block's transactions, the same one validators use.
    bank_forks
        .write()
        .unwrap()
        .install_scheduler_pool(DefaultSchedulerPool::new(
            None, None, None, None, None, None,
        ));

    // Check everything a validator checks: the hash chain between entries,
    // and every transaction's signatures.
    let options = ProcessOptions {
        run_verification: true,
        ..ProcessOptions::default()
    };
    process_blockstore_from_root(
        &blockstore,
        &bank_forks,
        shred_version,
        &leader_schedule,
        &options,
        None,
        None,
        None,
    )
    .map_err(|e| replay_error(&e))?;

    let bank_forks = bank_forks.read().unwrap();
    Ok(slots
        .into_iter()
        .map_while(|slot| replayed(&bank_forks.get(slot)?))
        .collect())
}

fn replayed(bank: &Arc<Bank>) -> Option<ReplayedBlock> {
    bank.is_frozen().then(|| ReplayedBlock {
        slot: bank.slot(),
        bank_hash: bank.hash(),
        transactions: bank.transaction_count() - bank.parent().map_or(0, |p| p.transaction_count()),
    })
}

fn replay_error(error: &dyn std::fmt::Display) -> ReplayError {
    ReplayError::Replay(error.to_string())
}

/// What each block touches that the bank does not hold, by slot.
///
/// An account can be missing for two reasons: the block creates it, which is
/// fine, or ingest failed to keep it. Only reading the snapshot tells them
/// apart, which is what `add-accounts` does.
pub fn accounts_not_held(
    bank: &Bank,
    blocks: &[Vec<Shred>],
) -> Result<BTreeMap<u64, HashSet<Pubkey>>, ReplayError> {
    let leaders = LeaderScheduleCache::new_from_bank(bank);
    let table_data = |key: &Pubkey| bank.get_account(key).map(|account| account.data().to_vec());
    let mut not_held = BTreeMap::new();
    for shreds in blocks {
        let Some(slot) = shreds.first().map(Shred::slot) else {
            continue;
        };
        let entries =
            read_entries(shreds).map_err(|e| ReplayError::Replay(format!("slot {slot}: {e}")))?;
        let keys = BlockKeys::collect(&entries);
        let mut touched = keys.keys;
        touched.extend(resolve_pending_with(&keys.pending, table_data).keys);
        touched.extend(
            leaders
                .slot_leader_at(slot, Some(bank))
                .map(|leader| leader.id),
        );
        touched.retain(|key| bank.get_account(key).is_none());
        not_held.insert(slot, touched);
    }
    Ok(not_held)
}

/// Remembers the key of every account written after the snapshot slot.
#[derive(Debug)]
pub struct WriteRecorder {
    snapshot_slot: u64,
    written: Mutex<HashSet<Pubkey>>,
}

impl WriteRecorder {
    pub fn new(snapshot_slot: u64) -> Self {
        Self {
            snapshot_slot,
            written: Mutex::default(),
        }
    }

    /// Every account written so far.
    pub fn written(&self) -> HashSet<Pubkey> {
        self.written.lock().unwrap().clone()
    }
}

impl AccountsUpdateNotifierInterface for WriteRecorder {
    /// Loading the snapshot itself is not reported. Those accounts we already have.
    fn snapshot_notifications_enabled(&self) -> bool {
        false
    }

    fn notify_account_update(
        &self,
        slot: u64,
        _bank_id: u64,
        _account: &AccountSharedData,
        _transaction: &Option<&SanitizedTransaction>,
        pubkey: &Pubkey,
        _write_version: u64,
    ) {
        if slot > self.snapshot_slot {
            self.written.lock().unwrap().insert(*pubkey);
        }
    }

    fn notify_account_restore_from_snapshot(
        &self,
        _slot: u64,
        _write_version: u64,
        _account: &AccountForGeyser<'_>,
    ) {
    }

    fn notify_end_of_restore_from_snapshot(&self) {}
}

#[cfg(test)]
mod tests {
    use std::fs;

    use agave_snapshots::snapshot_archive_info::SnapshotArchiveInfoGetter;
    use solana_account::AccountSharedData;
    use solana_entry::entry::{create_ticks, next_entry};
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
    use solana_pubkey::Pubkey;
    use solana_runtime::{
        genesis_utils::{GenesisConfigInfo, create_genesis_config_with_leader},
        snapshot_bank_utils::bank_to_full_snapshot_archive,
    };

    use super::*;
    use crate::replay::load::{
        load_bank,
        tests::{agave_snapshot_dirs, test_dir, trim_snapshot},
    };

    /// All of replay, without the network. Agave builds a small chain: a
    /// snapshot, then a block with a real transaction. Agave's replay runs
    /// that block twice: on the complete snapshot, and on one we cut accounts
    /// out of. Both must end with the same bank hash.
    #[test]
    fn replay_on_a_trimmed_snapshot_gives_the_same_bank_hash() {
        let dir = test_dir("replay-blocks");
        let GenesisConfigInfo {
            genesis_config,
            mint_keypair,
            ..
        } = create_genesis_config_with_leader(1_000_000_000_000, &Pubkey::new_unique(), 1_000_000);

        // Slot 0, with many accounts the block will never touch.
        let bank0 = Bank::new_for_tests(&genesis_config);
        let owner = Pubkey::new_unique();
        let unneeded: Vec<Pubkey> = (0..100).map(|_| Pubkey::new_unique()).collect();
        for key in &unneeded {
            bank0.store_account(
                key,
                &AccountSharedData::new_with_data(5, vec![0; 100], &owner),
            );
        }
        bank0.fill_bank_with_ticks_for_tests();
        // Agave's banks need to belong to a set of forks before they can run programs.
        let (bank0, _complete_chain_forks) = Bank::wrap_with_bank_forks_for_tests(bank0);
        let leaders = LeaderScheduleCache::new_from_bank(&bank0);

        // Slot 1 is the snapshot slot.
        let block_id = Hash::new_unique();
        let bank1 = Bank::new_from_parent(
            bank0.clone(),
            leaders.slot_leader_at(1, Some(&bank0)).unwrap(),
            1,
        );
        bank1.fill_bank_with_ticks_for_tests();
        bank1.set_block_id(Some(block_id));
        let complete = bank_to_full_snapshot_archive(&agave_snapshot_dirs(&dir), &bank1).unwrap();
        let bank1 = Arc::new(bank1);

        // Slot 2 is the block to replay: one transfer, then the slot's ticks.
        let recipient = Pubkey::new_unique();
        let transfer = solana_system_transaction::transfer(
            &mint_keypair,
            &recipient,
            1_000_000,
            bank1.last_blockhash(),
        );
        let mut entries = vec![next_entry(&bank1.last_blockhash(), 1, vec![transfer])];
        entries.extend(create_ticks(bank1.ticks_per_slot(), 1, entries[0].hash));
        // The same block as the shreds a leader would send.
        let shred_version =
            compute_shred_version(&genesis_config.hash(), Some(&bank1.hard_forks()));
        let shreds: Vec<Shred> = Shredder::new(2, 1, 0, shred_version)
            .unwrap()
            .make_merkle_shreds_from_entries(
                &Keypair::new(),
                &entries,
                true,
                block_id,
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            )
            .into_iter()
            .filter(Shred::is_data)
            .collect();

        // What Agave's replay gets on the complete snapshot.
        let complete_work = dir.join("work-complete");
        let complete_bank =
            load_bank(complete.path(), &genesis_config, &complete_work, None).unwrap();
        let on_complete = replay_blocks(
            complete_bank,
            &genesis_config,
            vec![shreds.clone()],
            &complete_work,
        )
        .unwrap();
        assert_eq!(on_complete.len(), 1);
        assert_eq!((on_complete[0].slot, on_complete[0].transactions), (2, 1));
        // Replay really ran the block: the hash moved on from the snapshot's.
        assert_ne!(on_complete[0].bank_hash, bank1.hash());

        // Our side: trim the snapshot, load it, replay the same block.
        let mini = trim_snapshot(&complete, &unneeded, &dir.join("mini"));
        let mini_work = dir.join("work-mini");
        let writes = Arc::new(WriteRecorder::new(1));
        let mini_bank =
            load_bank(&mini, &genesis_config, &mini_work, Some(writes.clone())).unwrap();
        assert!(
            unneeded
                .iter()
                .all(|key| mini_bank.get_account(key).is_none())
        );
        // Before running, the only account the block touches that we don't
        // hold is the one it creates.
        let not_held = accounts_not_held(&mini_bank, &[shreds.clone()]).unwrap();
        assert_eq!(not_held[&2], std::collections::HashSet::from([recipient]));

        let on_mini = replay_blocks(mini_bank, &genesis_config, vec![shreds], &mini_work).unwrap();

        assert_eq!(on_mini, on_complete);
        // Agave reported the block's writes: the new account, and the leader its fee went to.
        let written = writes.written();
        assert!(written.contains(&recipient));
        assert!(written.contains(&leaders.slot_leader_at(2, Some(&bank1)).unwrap().id));
        fs::remove_dir_all(dir).unwrap();
    }
}
