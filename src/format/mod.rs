//! What replay and ingest share: how things are laid out.
//!
//! - `account_file`: accounts in a snapshot's files.
//! - `bank_file`: the bank's own state in a snapshot.
//! - `block`: a block in its shreds.
//! - `keys`: the accounts a block's transactions name.
//! - `blocks_dir`: blocks on disk, with their mini snapshot.
//! - `shredcap`: blocks as Firedancer and Mithril read them.

pub mod account_file;
pub mod bank_file;
pub mod block;
pub mod blocks_dir;
pub mod keys;
pub mod shredcap;
