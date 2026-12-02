//! What replay and ingest share: how things are laid out.
//!
//! - `account_file`: accounts in a snapshot's files.
//! - `block`: a block in its shreds.
//! - `keys`: the accounts a block's transactions name.
//! - `blocks_dir`: blocks on disk, with their mini snapshot.

pub mod account_file;
pub mod block;
pub mod blocks_dir;
pub mod keys;
