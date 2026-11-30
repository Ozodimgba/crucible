//! Replay runs a run's blocks through the Agave runtime, starting from its
//! mini snapshot.
//!
//! The files, in the order the work happens:
//! - `load`: loads the mini snapshot into a bank.
//!
//! Running the blocks and checking their bank hashes are not built yet.

mod load;

pub use self::load::{GENESIS_ARCHIVE, ReplayError, find_snapshot, load_bank, load_genesis};
