//! Builds a run of blocks and the accounts they touch. In order of work:
//!
//! - `assembler`: shreds to blocks, with `recover` and `repair` for missing ones.
//! - `run`: the blocks that follow a snapshot.
//! - `keys`: the accounts those blocks need.
//! - `snapshot`: reads a peer's snapshot as it streams by.
//! - `accounts`: which accounts to keep.
//!
//! `chainsmoker` is a source of shreds, behind a feature of the same name.

mod accounts;
mod assembler;
#[cfg(feature = "chainsmoker")]
pub mod chainsmoker;
mod keys;
mod recover;
mod repair;
mod run;
mod snapshot;

#[cfg(feature = "chainsmoker")]
pub use self::repair::Repair;
pub use self::{
    accounts::{AccountFilter, AccountSet, Count, FilterTally, KeptAccount, vote_identity},
    assembler::{
        Block, BlockIngest, IncompleteBlock, IncompleteSet, IngestError, Inserted, RecoveryFailed,
    },
    keys::KeyList,
    recover::RecoverError,
    repair::{Reply, Want, read_reply, request as repair_request},
    run::{Run, RunCollector},
    snapshot::{ArchiveSummary, Download, DownloadError, SnapshotOffer, download, read_archive},
};
