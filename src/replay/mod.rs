//! Replay runs a run's blocks through the Agave runtime, starting from its
//! mini snapshot, and checks each block's bank hash against the chain's.
//!
//! - `load`: loads the mini snapshot into a bank.
//! - `blocks`: runs the blocks through that bank, and tracks the accounts they touch.

mod blocks;
mod load;

pub use self::{
    blocks::{ReplayedBlock, WriteRecorder, accounts_not_held, replay_blocks},
    load::{GENESIS_ARCHIVE, ReplayError, find_snapshot, load_bank, load_genesis},
};
