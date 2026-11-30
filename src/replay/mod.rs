//! Replay runs a run's blocks through the Agave runtime, starting from its
//! mini snapshot.
//!
//! The files, in the order the work happens:
//! - `load`: loads the mini snapshot into a bank.
//! - `needs`: works out every account the blocks will touch, before running them.
//! - `blocks`: runs the blocks through that bank.
//! - `writes`: lists every account Agave writes, to catch any the mini
//!   snapshot was missing.
//!
//! Checking the bank hashes against the real chain's is not built yet.

mod blocks;
mod load;
mod needs;
mod writes;

pub use self::{
    blocks::{ReplayedBlock, replay_blocks},
    load::{GENESIS_ARCHIVE, ReplayError, find_snapshot, load_bank, load_genesis},
    needs::accounts_not_held,
    writes::WriteRecorder,
};
