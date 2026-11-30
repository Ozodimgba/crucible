//! Ingest builds what replay needs: a run of blocks, and the accounts those
//! blocks touch.
//!
//! The files, in the order the work happens:
//! - `block`: shreds in, blocks out. `assembler` groups the shreds by slot and
//!   `recover` rebuilds missing ones.
//! - `run`: picks the blocks that follow a snapshot.
//! - `keys`: which accounts those blocks need.
//! - `snapshot`: finds, downloads and reads the snapshot as it streams by.
//! - `accounts`: decides which accounts to keep, and holds them.
//! - `output`: writes the blocks and the kept accounts to disk.
//!
//! Each source of shreds is a cargo feature. `chainsmoker` is the default one.

mod accounts;
mod assembler;
mod block;
#[cfg(feature = "chainsmoker")]
pub mod chainsmoker;
mod keys;
mod output;
mod recover;
mod repair;
mod run;
mod snapshot;

#[cfg(feature = "chainsmoker")]
pub use self::repair::Repair;
pub use self::{
    accounts::{AccountSet, Count, FilterTally, Keep, KeptAccount, keep},
    assembler::{IncompleteBlock, IncompleteSet, RecoveryFailed},
    block::{
        Block, BlockIngest, DeshredError, DeshredFailed, IngestError, Inserted, footer_bank_hash,
        read_entries,
    },
    keys::{BlockKeys, KeyList, PendingKeys, Resolved, resolve_pending, resolve_pending_with},
    output::{
        ListedBlock, append_accounts, held_keys, read_block_shreds, read_run_list,
        save_snapshot_file, snapshot_name, write_run, write_snapshot_archive,
    },
    recover::RecoverError,
    repair::{Reply, Want, read_reply, request as repair_request},
    run::{Run, RunCollector},
    snapshot::{
        ArchiveSummary, Download, DownloadError, SnapshotArchive, SnapshotOffer, StoredAccount,
        download, read_archive,
    },
};
