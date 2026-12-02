//! A replay harness for Solana's Agave runtime.
//!
//! `replay` runs blocks from a run folder. `ingest` makes such a folder from
//! the chain, and is optional. Neither depends on the other. Both use `format`.

pub mod format;
#[cfg(feature = "ingest")]
pub mod ingest;
pub mod replay;
