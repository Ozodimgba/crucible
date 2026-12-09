//! Loads a mini snapshot into an Agave bank and replays a run's blocks on it.
//!
//! All the running is Agave's own code. We only choose the settings.

use std::{
    collections::{BTreeMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, atomic::AtomicBool},
};

use agave_snapshots::{
    error::SnapshotError, hardened_unpack::UnpackError,
    snapshot_archive_info::FullSnapshotArchiveInfo, snapshot_config::SnapshotConfig,
    unpack_genesis_archive,
};
use solana_account::{AccountSharedData, ReadableAccount};
use solana_accounts_db::{
    accounts_db::AccountsDbConfig,
    accounts_update_notifier_interface::{
        AccountForGeyser, AccountsUpdateNotifier, AccountsUpdateNotifierInterface,
    },
};
use solana_genesis_config::GenesisConfig;
use solana_hash::Hash;
use solana_ledger::{
    blockstore::{Blockstore, BlockstoreError},
    blockstore_processor::{
        BlockstoreProcessorError, ProcessOptions, process_blockstore_from_root,
    },
    leader_schedule_cache::LeaderScheduleCache,
    shred::Shred,
};
use solana_pubkey::Pubkey;
use solana_runtime::{
    bank::Bank, bank_forks::BankForks, runtime_config::RuntimeConfig,
    snapshot_bank_utils::bank_from_snapshot_archives,
};
use solana_shred_version::compute_shred_version;
use solana_transaction::sanitized::SanitizedTransaction;
use solana_unified_scheduler_pool::DefaultSchedulerPool;

use crate::format::{
    block::{DeshredFailed, read_entries},
    keys::BlockKeys,
};

const MAX_GENESIS_SIZE: u64 = 10 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum GenesisError {
    #[error("could not unpack the genesis archive: {0}")]
    Unpack(#[from] UnpackError),
    #[error("could not read the unpacked genesis: {0}")]
    Read(#[from] std::io::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    #[error("could not create {dir}: {source}")]
    WorkDir {
        dir: PathBuf,
        source: std::io::Error,
    },
    #[error("Agave could not load the snapshot: {0}")]
    Agave(#[from] SnapshotError),
}

/// Read the chain's genesis from its archive, unpacking it to `unpacked`.
pub fn load_genesis(archive: &Path, unpacked: &Path) -> Result<GenesisConfig, GenesisError> {
    unpack_genesis_archive(archive, unpacked, MAX_GENESIS_SIZE)?;
    Ok(GenesisConfig::load(unpacked)?)
}

/// Load a mini snapshot into a bank. Agave unpacks it in `work_dir`.
///
/// Most accounts are gone, so two of Agave's checks that add up every
/// account are switched off: the accounts hash and the total supply.
/// The bank keeps the original accounts hash, so bank hashes still match.
///
/// `writes` hears every account written after loading.
pub fn load_bank(
    snapshot: &Path,
    genesis: &GenesisConfig,
    work_dir: &Path,
    writes: Option<AccountsUpdateNotifier>,
) -> Result<Bank, LoadError> {
    let accounts_dir = work_dir.join("accounts");
    let bank_snapshots_dir = work_dir.join("bank-snapshots");
    for dir in [&accounts_dir, &bank_snapshots_dir] {
        fs::create_dir_all(dir).map_err(|source| LoadError::WorkDir {
            dir: dir.clone(),
            source,
        })?;
    }
    let snapshot_config = SnapshotConfig {
        bank_snapshots_dir,
        ..SnapshotConfig::new_load_only()
    };
    let accounts_db_config = AccountsDbConfig {
        skip_initial_hash_calc: true,
        ..AccountsDbConfig::default()
    };
    // Agave skips the total supply check when a limit is given.
    let no_slot_limit = Some(usize::MAX);

    let bank = bank_from_snapshot_archives(
        &[accounts_dir],
        &FullSnapshotArchiveInfo::new_from_path(snapshot.to_path_buf())?,
        None,
        &snapshot_config,
        genesis,
        &RuntimeConfig::default(),
        None,
        None,
        no_slot_limit,
        false,
        false,
        accounts_db_config,
        writes,
        Arc::new(AtomicBool::new(false)),
    )?;
    Ok(bank)
}

#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    #[error("could not put the blocks in Agave's block store: {0}")]
    Blockstore(#[from] BlockstoreError),
    #[error("Agave could not replay the blocks: {0}")]
    Process(#[from] BlockstoreProcessorError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayedBlock {
    pub slot: u64,
    /// Should equal the real chain's.
    pub bank_hash: Hash,
    pub transactions: u64,
}

/// Replay `blocks`, oldest first. Each block is its data shreds.
///
/// Returns the blocks Agave replayed. It stops at the first bad one.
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

    let blockstore_dir = work_dir.join("blockstore");
    let blockstore = Blockstore::open(&blockstore_dir)?;
    for shreds in blocks {
        blockstore.insert_shreds(shreds, false)?;
    }

    let shred_version = compute_shred_version(&genesis.hash(), Some(&bank.hard_forks()));
    let leader_schedule = LeaderScheduleCache::new_from_bank(&bank);
    let bank_forks = BankForks::new_rw_arc(bank);
    // The same scheduler validators use.
    bank_forks
        .write()
        .unwrap()
        .install_scheduler_pool(DefaultSchedulerPool::new(
            None, None, None, None, None, None,
        ));

    // Check entry hashes and signatures, as a validator does.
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
    )?;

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

/// What each block touches that the bank does not hold, by slot.
///
/// Either the block creates the account, or ingest failed to keep it.
/// `add-accounts` reads the snapshot to tell which.
pub fn accounts_not_held(
    bank: &Bank,
    blocks: &[Vec<Shred>],
) -> Result<BTreeMap<u64, HashSet<Pubkey>>, DeshredFailed> {
    let leaders = LeaderScheduleCache::new_from_bank(bank);
    let table_data = |key: &Pubkey| bank.get_account(key).map(|account| account.data().to_vec());
    let mut not_held = BTreeMap::new();
    for shreds in blocks {
        let Some(slot) = shreds.first().map(Shred::slot) else {
            continue;
        };
        let entries = read_entries(shreds).map_err(|source| DeshredFailed { slot, source })?;
        let keys = BlockKeys::collect(&entries);
        let mut touched = keys.keys;
        touched.extend(keys.pending.resolve(table_data).keys);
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

    pub fn written(&self) -> HashSet<Pubkey> {
        self.written.lock().unwrap().clone()
    }
}

impl AccountsUpdateNotifierInterface for WriteRecorder {
    /// We already have the snapshot's own accounts.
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

#[cfg(all(test, feature = "ingest"))]
mod load_tests {
    use std::fs::File;

    use agave_snapshots::snapshot_archive_info::SnapshotArchiveInfoGetter;
    use solana_account::AccountSharedData;
    use solana_pubkey::Pubkey;
    use solana_runtime::{
        genesis_utils::{GenesisConfigInfo, create_genesis_config_with_leader},
        snapshot_bank_utils::bank_to_full_snapshot_archive,
    };

    use super::*;
    use crate::{
        format::blocks_dir::{BlocksDir, FILLER, SnapshotArchive},
        ingest::{AccountSet, read_archive},
    };

    /// Cut `unneeded` accounts out of a snapshot, the way ingest does.
    pub(super) fn trim_snapshot(
        complete: &FullSnapshotArchiveInfo,
        unneeded: &[Pubkey],
        mini_dir: &Path,
    ) -> PathBuf {
        let blocks_dir = BlocksDir::create(mini_dir).unwrap();
        let mut kept = AccountSet::default();
        read_archive(
            File::open(complete.path()).unwrap(),
            |slot, account| kept.offer(slot, &account, !unneeded.contains(&account.key)),
            |path, file| blocks_dir.save_snapshot_file(path, file),
        )
        .unwrap();
        blocks_dir.write_accounts(kept.stored()).unwrap();
        let snapshot = SnapshotArchive {
            slot: complete.slot(),
            hash: complete.hash().0,
        };
        blocks_dir.write_snapshot_archive(snapshot).unwrap()
    }

    pub(super) fn agave_snapshot_dirs(dir: &Path) -> SnapshotConfig {
        let config = SnapshotConfig {
            bank_snapshots_dir: dir.join("agave-bank-snapshots"),
            full_snapshot_archives_dir: dir.join("agave-archives"),
            incremental_snapshot_archives_dir: dir.join("agave-archives"),
            ..SnapshotConfig::default()
        };
        fs::create_dir_all(&config.bank_snapshots_dir).unwrap();
        fs::create_dir_all(&config.full_snapshot_archives_dir).unwrap();
        config
    }

    pub(super) fn test_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("crucible-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Agave makes a snapshot, we cut accounts out, and Agave loads the result.
    #[test]
    fn agave_loads_a_snapshot_we_cut_accounts_out_of() {
        let dir = test_dir("replay-load");

        // A staked leader, so there are stake and vote accounts.
        let GenesisConfigInfo {
            mut genesis_config, ..
        } = create_genesis_config_with_leader(1_000_000_000_000, &Pubkey::new_unique(), 1_000_000);
        // One account the run needs, and many it does not.
        let (needed, owner) = (Pubkey::new_unique(), Pubkey::new_unique());
        genesis_config.add_account(
            needed,
            AccountSharedData::new_with_data(777, vec![0; 10], &owner),
        );
        let unneeded: Vec<Pubkey> = (0..100).map(|_| Pubkey::new_unique()).collect();
        for key in &unneeded {
            genesis_config.add_account(
                *key,
                AccountSharedData::new_with_data(5, vec![0; 100], &owner),
            );
        }
        let original = Bank::new_for_tests(&genesis_config);
        original.fill_bank_with_ticks_for_tests();
        original.set_block_id(Some(solana_hash::Hash::default()));

        let complete =
            bank_to_full_snapshot_archive(&agave_snapshot_dirs(&dir), &original).unwrap();

        let mini = trim_snapshot(&complete, &unneeded, &dir.join("mini"));
        assert!(fs::metadata(&mini).unwrap().len() < fs::metadata(complete.path()).unwrap().len());

        let loaded = load_bank(&mini, &genesis_config, &dir.join("work"), None).unwrap();

        assert_eq!(loaded.slot(), original.slot());
        assert_eq!(loaded.hash(), original.hash());
        assert_eq!(loaded.capitalization(), original.capitalization());
        assert_eq!(loaded.get_account(&needed), original.get_account(&needed));
        assert!(unneeded.iter().all(|key| loaded.get_account(key).is_none()));

        // The filler makes up what we cut out, so Agave's total supply check passes too.
        // Only the accounts hash check has to stay off.
        assert_eq!(loaded.get_balance(&FILLER), 100 * 5);
        for name in ["work-supply", "work-supply-bank"] {
            fs::create_dir_all(dir.join(name)).unwrap();
        }
        let with_supply_check = bank_from_snapshot_archives(
            &[dir.join("work-supply")],
            &FullSnapshotArchiveInfo::new_from_path(mini).unwrap(),
            None,
            &SnapshotConfig {
                bank_snapshots_dir: dir.join("work-supply-bank"),
                ..SnapshotConfig::new_load_only()
            },
            &genesis_config,
            &RuntimeConfig::default(),
            None,
            None,
            None,
            false,
            false,
            AccountsDbConfig {
                skip_initial_hash_calc: true,
                ..AccountsDbConfig::default()
            },
            None,
            Arc::new(AtomicBool::new(false)),
        )
        .unwrap();
        assert_eq!(with_supply_check.hash(), original.hash());

        fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(all(test, feature = "ingest"))]
mod block_tests {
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

    use super::load_tests::{agave_snapshot_dirs, test_dir, trim_snapshot};
    use super::*;

    /// Agave replays one block on a complete snapshot and on a trimmed one.
    /// Both must end with the same bank hash.
    #[test]
    fn replay_on_a_trimmed_snapshot_gives_the_same_bank_hash() {
        let dir = test_dir("replay-blocks");
        let GenesisConfigInfo {
            mut genesis_config,
            mint_keypair,
            ..
        } = create_genesis_config_with_leader(1_000_000_000_000, &Pubkey::new_unique(), 1_000_000);

        // Slot 0, with accounts the block never touches.
        let owner = Pubkey::new_unique();
        let unneeded: Vec<Pubkey> = (0..100).map(|_| Pubkey::new_unique()).collect();
        for key in &unneeded {
            genesis_config.add_account(
                *key,
                AccountSharedData::new_with_data(5, vec![0; 100], &owner),
            );
        }
        let bank0 = Bank::new_for_tests(&genesis_config);
        bank0.fill_bank_with_ticks_for_tests();
        // A bank must belong to forks before it can run programs.
        let (bank0, _complete_chain_forks) = Bank::wrap_with_bank_forks_for_tests(bank0);
        let leaders = LeaderScheduleCache::new_from_bank(&bank0);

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

        // Slot 2 is the block: one transfer, then ticks.
        let recipient = Pubkey::new_unique();
        let transfer = solana_system_transaction::transfer(
            &mint_keypair,
            &recipient,
            1_000_000,
            bank1.last_blockhash(),
        );
        let mut entries = vec![next_entry(&bank1.last_blockhash(), 1, vec![transfer])];
        entries.extend(create_ticks(bank1.ticks_per_slot(), 1, entries[0].hash));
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

        // Replay on the complete snapshot.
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
        // The block really ran.
        assert_ne!(on_complete[0].bank_hash, bank1.hash());

        // Replay on the trimmed snapshot.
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
        // The only account not held is the one the block creates.
        let not_held = accounts_not_held(&mini_bank, std::slice::from_ref(&shreds)).unwrap();
        assert_eq!(not_held[&2], std::collections::HashSet::from([recipient]));

        let on_mini = replay_blocks(mini_bank, &genesis_config, vec![shreds], &mini_work).unwrap();

        assert_eq!(on_mini, on_complete);
        // Agave reported the new account and the leader's fee.
        let written = writes.written();
        assert!(written.contains(&recipient));
        assert!(written.contains(&leaders.slot_leader_at(2, Some(&bank1)).unwrap().id));
        fs::remove_dir_all(dir).unwrap();
    }
}
