//! Loads a mini snapshot into an Agave bank.
//!
//! Everything here is Agave's own code. We only choose the settings.

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{Arc, atomic::AtomicBool},
};

use agave_snapshots::{
    snapshot_archive_info::FullSnapshotArchiveInfo, snapshot_config::SnapshotConfig,
    unpack_genesis_archive,
};
use solana_accounts_db::{
    accounts_db::AccountsDbConfig, accounts_update_notifier_interface::AccountsUpdateNotifier,
};
use solana_genesis_config::GenesisConfig;
use solana_runtime::{
    bank::Bank, runtime_config::RuntimeConfig, snapshot_bank_utils::bank_from_snapshot_archives,
};

/// The name ingest saves the chain's genesis archive under.
pub const GENESIS_ARCHIVE: &str = "genesis.tar.bz2";
/// The genesis archive may not unpack to more than this.
const MAX_GENESIS_SIZE: u64 = 10 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    #[error("could not read the genesis archive in {dir}: {reason}")]
    Genesis { dir: PathBuf, reason: String },
    #[error("no snapshot archive in {0}")]
    NoSnapshot(PathBuf),
    #[error("{path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("Agave could not load the snapshot: {0}")]
    Load(#[from] agave_snapshots::error::SnapshotError),
    #[error("Agave could not replay the blocks: {0}")]
    Replay(String),
}

/// Read the chain's genesis from the archive ingest saved in `dir`.
pub fn load_genesis(dir: &Path) -> Result<GenesisConfig, ReplayError> {
    let genesis = |reason: String| ReplayError::Genesis {
        dir: dir.to_path_buf(),
        reason,
    };
    let unpacked = dir.join("genesis");
    unpack_genesis_archive(&dir.join(GENESIS_ARCHIVE), &unpacked, MAX_GENESIS_SIZE)
        .map_err(|e| genesis(e.to_string()))?;
    GenesisConfig::load(&unpacked).map_err(|e| genesis(e.to_string()))
}

/// The mini snapshot archive in a folder ingest wrote.
pub fn find_snapshot(dir: &Path) -> Result<PathBuf, ReplayError> {
    let io = |source| ReplayError::Io {
        path: dir.to_path_buf(),
        source,
    };
    for entry in fs::read_dir(dir).map_err(io)? {
        let path = entry.map_err(io)?.path();
        let name = path.file_name().and_then(|name| name.to_str());
        if name.is_some_and(|name| name.starts_with("snapshot-") && name.ends_with(".tar.zst")) {
            return Ok(path);
        }
    }
    Err(ReplayError::NoSnapshot(dir.to_path_buf()))
}

/// Load a mini snapshot into a bank. `work_dir` is where Agave unpacks it.
///
/// A mini snapshot has most accounts removed, on purpose. Two of Agave's
/// checks on load add up every account, so they are switched off:
/// - the accounts hash check, with `skip_initial_hash_calc`
/// - the total supply check, which Agave skips when a slot limit is given.
///   The limit we give is so large that it limits nothing.
///
/// The bank still carries the original accounts hash from the snapshot, so
/// the bank hashes replay produces can match the real chain's.
///
/// `writes` is told about every account written after the bank is loaded.
pub fn load_bank(
    snapshot: &Path,
    genesis: &GenesisConfig,
    work_dir: &Path,
    writes: Option<AccountsUpdateNotifier>,
) -> Result<Bank, ReplayError> {
    let accounts_dir = work_dir.join("accounts");
    let bank_snapshots_dir = work_dir.join("bank-snapshots");
    for dir in [&accounts_dir, &bank_snapshots_dir] {
        fs::create_dir_all(dir).map_err(|source| ReplayError::Io {
            path: dir.clone(),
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

#[cfg(test)]
pub(crate) mod tests {
    use std::fs::File;

    use agave_snapshots::snapshot_archive_info::SnapshotArchiveInfoGetter;
    use solana_account::AccountSharedData;
    use solana_pubkey::Pubkey;
    use solana_runtime::{
        genesis_utils::{GenesisConfigInfo, create_genesis_config_with_leader},
        snapshot_bank_utils::bank_to_full_snapshot_archive,
    };

    use super::*;
    use crate::ingest::{
        AccountSet, Run, SnapshotArchive, read_archive, save_snapshot_file, write_run,
        write_snapshot_archive,
    };

    /// Cut `unneeded` accounts out of a complete snapshot Agave wrote, the
    /// way ingest does with a peer's snapshot. Returns the mini snapshot.
    pub(crate) fn trim_snapshot(
        complete: &FullSnapshotArchiveInfo,
        unneeded: &[Pubkey],
        mini_dir: &Path,
    ) -> PathBuf {
        let mut kept = AccountSet::default();
        read_archive(
            File::open(complete.path()).unwrap(),
            |slot, account| kept.offer(slot, &account, !unneeded.contains(&account.key)),
            |path, file| save_snapshot_file(mini_dir, path, file),
        )
        .unwrap();
        let run = Run {
            snapshot_slot: complete.slot(),
            blocks: Vec::new(),
        };
        write_run(mini_dir, &run, &kept).unwrap();
        let snapshot = SnapshotArchive {
            slot: complete.slot(),
            hash: complete.hash().0,
        };
        write_snapshot_archive(mini_dir, snapshot).unwrap()
    }

    /// Where Agave should write a complete snapshot during a test.
    pub(crate) fn agave_snapshot_dirs(dir: &Path) -> SnapshotConfig {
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

    /// A fresh empty folder for one test.
    pub(crate) fn test_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("crucible-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// The whole idea, without the network: Agave makes a normal snapshot, we
    /// cut accounts out of it the way ingest does, and Agave loads the result.
    #[test]
    fn agave_loads_a_snapshot_we_cut_accounts_out_of() {
        let dir = test_dir("replay-load");

        // A small chain with a staked leader, so there are stake and vote accounts.
        let GenesisConfigInfo { genesis_config, .. } =
            create_genesis_config_with_leader(1_000_000_000_000, &Pubkey::new_unique(), 1_000_000);
        let original = Bank::new_for_tests(&genesis_config);
        // One account a run would need, and many it would not.
        let (needed, owner) = (Pubkey::new_unique(), Pubkey::new_unique());
        original.store_account(
            &needed,
            &AccountSharedData::new_with_data(777, vec![0; 10], &owner),
        );
        let unneeded: Vec<Pubkey> = (0..100).map(|_| Pubkey::new_unique()).collect();
        for key in &unneeded {
            original.store_account(
                key,
                &AccountSharedData::new_with_data(5, vec![0; 100], &owner),
            );
        }
        original.fill_bank_with_ticks_for_tests();
        original.set_block_id(Some(solana_hash::Hash::default()));

        // Agave writes a normal, complete snapshot of it.
        let complete =
            bank_to_full_snapshot_archive(&agave_snapshot_dirs(&dir), &original).unwrap();

        // We read it the way ingest reads a peer's snapshot, and drop the unneeded accounts.
        let mini = trim_snapshot(&complete, &unneeded, &dir.join("mini"));
        assert!(fs::metadata(&mini).unwrap().len() < fs::metadata(complete.path()).unwrap().len());

        // Agave loads the mini snapshot with our settings.
        let loaded = load_bank(&mini, &genesis_config, &dir.join("work"), None).unwrap();

        assert_eq!(loaded.slot(), original.slot());
        assert_eq!(loaded.hash(), original.hash());
        assert_eq!(loaded.capitalization(), original.capitalization());
        // What the run needs is there, exactly as it was.
        assert_eq!(loaded.get_account(&needed), original.get_account(&needed));
        // What we cut out is gone.
        assert!(unneeded.iter().all(|key| loaded.get_account(key).is_none()));

        // Without our settings Agave refuses it, because the lamports no longer add up.
        let with_defaults = bank_from_snapshot_archives(
            &[dir.join("work-defaults")],
            &FullSnapshotArchiveInfo::new_from_path(mini).unwrap(),
            None,
            &SnapshotConfig {
                bank_snapshots_dir: dir.join("work-defaults-bank"),
                ..SnapshotConfig::new_load_only()
            },
            &genesis_config,
            &RuntimeConfig::default(),
            None,
            None,
            None,
            false,
            false,
            AccountsDbConfig::default(),
            None,
            Arc::new(AtomicBool::new(false)),
        );
        assert!(with_defaults.is_err());

        fs::remove_dir_all(dir).unwrap();
    }
}
