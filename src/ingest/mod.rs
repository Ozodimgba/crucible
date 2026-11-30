//! Turns shreds into blocks.
//!
//! [`Ingest`] takes shreds from anywhere through [`Ingest::insert_shred`] and
//! gives back a [`Block`] each time one is complete.
//! Each source of shreds is a cargo feature. `chainsmoker` is the default one.

mod assembler;
#[cfg(feature = "chainsmoker")]
pub mod chainsmoker;
mod deshred;
mod keys;
mod recover;

use std::sync::Arc;

use solana_entry::entry::Entry;
use solana_ledger::shred::Shred;

use self::assembler::Assembler;
pub use self::{
    assembler::{IncompleteBlock, RecoveryFailed},
    deshred::DeshredError,
    keys::BlockKeys,
    recover::RecoverError,
};

/// What can go wrong when ingest takes a shred.
#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error(transparent)]
    Recovery(#[from] RecoveryFailed),
    #[error(transparent)]
    Deshred(#[from] DeshredFailed),
}

/// A block had all its data shreds but could not be read into entries.
#[derive(Debug, thiserror::Error)]
#[error("slot {slot}: {source}")]
pub struct DeshredFailed {
    pub slot: u64,
    pub source: DeshredError,
}

/// One complete block: all its data shreds arrived or were rebuilt, and it was read.
#[derive(Debug)]
pub struct Block {
    pub slot: u64,
    pub entries: Vec<Entry>,
    pub keys: BlockKeys,
    /// Data shreds that had to be rebuilt from code shreds.
    pub recovered_shreds: usize,
}

/// What one call to [`Ingest::insert_shred`] produced. Usually both are empty.
#[derive(Debug, Default)]
#[must_use]
pub struct Inserted {
    /// The block this shred finished, if it finished one.
    pub block: Option<Block>,
    /// Blocks dropped because the chain moved past their slot before they were complete.
    pub incomplete: Vec<IncompleteBlock>,
}

/// Give it shreds, from any source. It gives back finished blocks.
#[derive(Default)]
pub struct Ingest {
    assembler: Assembler,
    /// Dropped blocks not reported yet. They wait here if a call ends in an error.
    incomplete: Vec<IncompleteBlock>,
}

impl Ingest {
    /// Take one shred. On `Err` the shred was still kept.
    ///
    /// Blocks that are too old are dropped here too, so there is nothing else to call.
    pub fn insert_shred(&mut self, shred: Arc<Shred>) -> Result<Inserted, IngestError> {
        let inserted = self.assembler.insert(shred);
        while let Some(incomplete) = self.assembler.pop_expired() {
            self.incomplete.push(incomplete);
        }
        let block = match inserted? {
            Some(slot) => self.take_block(slot)?,
            None => None,
        };
        Ok(Inserted {
            block,
            incomplete: std::mem::take(&mut self.incomplete),
        })
    }

    /// Read the slot's shreds into a block if all its data shreds are there.
    fn take_block(&mut self, slot: u64) -> Result<Option<Block>, DeshredFailed> {
        let Some(shreds) = self.assembler.take_if_full(slot) else {
            return Ok(None);
        };
        let entries = deshred::read_entries(shreds.data_shreds())
            .map_err(|source| DeshredFailed { slot, source })?;
        Ok(Some(Block {
            slot,
            keys: BlockKeys::collect(&entries),
            entries,
            recovered_shreds: shreds.recovered(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use solana_entry::entry::create_ticks;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};

    use super::*;

    /// All shreds of a small slot.
    fn shreds_of_slot(slot: u64) -> Vec<Arc<Shred>> {
        Shredder::new(slot, slot - 1, 0, 42)
            .unwrap()
            .make_merkle_shreds_from_entries(
                &Keypair::new(),
                &create_ticks(64, 1, Hash::new_unique()),
                true,
                Hash::new_unique(),
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            )
            .into_iter()
            .map(Arc::new)
            .collect()
    }

    #[test]
    fn one_call_gives_the_block_and_the_dropped_blocks() {
        let mut ingest = Ingest::default();

        // The block of slot 1000 gets a single shred and is never complete.
        let unfinished = shreds_of_slot(1_000).swap_remove(0);
        let inserted = ingest.insert_shred(unfinished).unwrap();
        assert!(inserted.block.is_none() && inserted.incomplete.is_empty());

        // Slot 2000 arrives in full. Its first shred moves the chain far past
        // slot 1000, so that call reports its block as dropped.
        let mut blocks = Vec::new();
        let mut dropped = Vec::new();
        for shred in shreds_of_slot(2_000) {
            let inserted = ingest.insert_shred(shred).unwrap();
            blocks.extend(inserted.block);
            dropped.extend(inserted.incomplete);
        }

        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].slot, 2_000);
        assert_eq!(blocks[0].entries.len(), 64);
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].slot, 1_000);
    }
}
