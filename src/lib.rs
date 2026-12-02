//! A replay harness for Solana's Agave runtime.
//!
//! `replay` replays blocks. `ingest` collects them from the chain, and is
//! optional. Neither depends on the other. Both use `format`.

pub mod format;
#[cfg(feature = "ingest")]
pub mod ingest;
pub mod replay;
