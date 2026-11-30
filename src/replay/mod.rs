//! Replay runs a run's blocks through the Agave runtime, starting from its
//! mini snapshot.
//!
//! The files, in the order the work happens:
//! - `load`: loads the mini snapshot into a bank.
//! - `blocks`: runs the blocks through that bank.
//!
//! Checking the bank hashes against the real chain's is not built yet.

mod blocks;
mod load;

pub use self::{
    blocks::{ReplayedBlock, replay_blocks},
    load::{GENESIS_ARCHIVE, ReplayError, find_snapshot, load_bank, load_genesis},
};
