//! Turns shreds into blocks.
//!
//! [`BlockIngest`] takes shreds from anywhere through
//! [`BlockIngest::insert_shred`] and gives back a [`Block`] each time one is complete.

use std::{collections::HashMap, sync::Arc, time::Instant};

use solana_entry::{
    block_component::{BlockComponent, VersionedBlockFooter, VersionedBlockMarker},
    entry::Entry,
};
use solana_hash::Hash;
use solana_ledger::shred::{self, Shred, Shredder};
use solana_sdk_ids::vote;
use solana_vote::vote_parser::parse_vote_transaction;

use super::{
    assembler::{Assembler, IncompleteBlock, RecoveryFailed},
    keys::BlockKeys,
    repair::Want,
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
    /// The slot of the block this one builds on. Not always `slot - 1`,
    /// because a slot can pass without a block.
    pub parent_slot: u64,
    /// The block's data shreds, in order, as the leader made them. Agave's
    /// replay reads a block from its shreds, so these are what gets saved.
    pub shreds: Vec<Arc<Shred>>,
    pub keys: BlockKeys,
    /// The votes in this block. Each vote names a slot and the bank hash its
    /// validator got for it. This counts the votes for each pair, and it is
    /// how we learn the real chain's bank hashes without asking anyone.
    pub votes: HashMap<(u64, Hash), u32>,
    /// Data shreds that had to be rebuilt from code shreds.
    pub recovered_shreds: usize,
}

/// What one call to [`BlockIngest::insert_shred`] produced. Usually both are empty.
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
pub struct BlockIngest {
    assembler: Assembler,
    /// Dropped blocks not reported yet. They wait here if a call ends in an error.
    incomplete: Vec<IncompleteBlock>,
}

impl BlockIngest {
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

    /// What to ask peers for right now, to complete blocks with missing shreds.
    /// Call this often. Give the shreds that come back to [`BlockIngest::insert_shred`].
    pub fn wanted(&mut self, now: Instant) -> Vec<Want> {
        self.assembler.wanted(now)
    }

    /// Read the slot's shreds into a block if all its data shreds are there.
    fn take_block(&mut self, slot: u64) -> Result<Option<Block>, DeshredFailed> {
        let Some(shreds) = self.assembler.take_if_full(slot) else {
            return Ok(None);
        };
        let failed = |source| DeshredFailed { slot, source };
        let parent_slot = parent_slot(shreds.data_shreds()).map_err(failed)?;
        let entries = read_entries(shreds.data_shreds()).map_err(failed)?;
        Ok(Some(Block {
            slot,
            parent_slot,
            keys: BlockKeys::collect(&entries),
            votes: collect_votes(&entries),
            recovered_shreds: shreds.recovered(),
            shreds: shreds.into_data_shreds(),
        }))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DeshredError {
    #[error("could not join the shreds of a batch: {0}")]
    Join(#[from] shred::Error),
    #[error("could not decode a batch: {0}")]
    Decode(#[from] wincode::ReadError),
    #[error("could not read the parent slot: {0}")]
    Parent(shred::Error),
    #[error("the block has no data shreds")]
    Empty,
}

/// Count the votes in a block's transactions, by the slot and bank hash they name.
fn collect_votes(entries: &[Entry]) -> HashMap<(u64, Hash), u32> {
    let mut votes = HashMap::new();
    for transaction in entries.iter().flat_map(|entry| &entry.transactions) {
        // Most transactions are not votes. Check the program before copying one.
        let message = &transaction.message;
        let program = message.instructions().first().and_then(|instruction| {
            message
                .static_account_keys()
                .get(usize::from(instruction.program_id_index))
        });
        if program != Some(&vote::ID) {
            continue;
        }
        let voted = transaction
            .clone()
            .into_legacy_transaction()
            .and_then(|transaction| parse_vote_transaction(&transaction))
            .and_then(|(_, vote, _, _)| vote.last_voted_slot_hash());
        if let Some(voted) = voted {
            *votes.entry(voted).or_default() += 1;
        }
    }
    votes
}

/// The slot of the block this one builds on. Every data shred of a block says it.
fn parent_slot<'a>(data_shreds: impl IntoIterator<Item = &'a Shred>) -> Result<u64, DeshredError> {
    let first = data_shreds.into_iter().next().ok_or(DeshredError::Empty)?;
    first.parent().map_err(DeshredError::Parent)
}

/// Read a block's entries. Pass every data shred of its slot, in index order.
pub fn read_entries<'a>(
    data_shreds: impl IntoIterator<Item = &'a Shred>,
) -> Result<Vec<Entry>, DeshredError> {
    let mut entries = Vec::new();
    for component in read_components(data_shreds)? {
        if let BlockComponent::EntryBatch(batch) = component {
            entries.extend(batch);
        }
    }
    Ok(entries)
}

/// The bank hash the block's leader put in its footer: what the chain got for
/// this block. `None` if the block has no footer, as before Alpenglow.
pub fn footer_bank_hash<'a>(
    data_shreds: impl IntoIterator<Item = &'a Shred>,
) -> Result<Option<Hash>, DeshredError> {
    let footer = read_components(data_shreds)?
        .into_iter()
        .find_map(|component| match component {
            BlockComponent::BlockMarker(VersionedBlockMarker::V1(marker)) => {
                marker.as_block_footer().cloned()
            }
            BlockComponent::EntryBatch(_) => None,
        });
    Ok(footer.map(|VersionedBlockFooter::V1(footer)| footer.bank_hash))
}

/// Read the parts a block is made of, in order: batches of entries, and
/// markers that carry the block's own information.
fn read_components<'a>(
    data_shreds: impl IntoIterator<Item = &'a Shred>,
) -> Result<Vec<BlockComponent>, DeshredError> {
    let mut components = Vec::new();
    let mut batch: Vec<&[u8]> = Vec::new();
    for shred in data_shreds {
        batch.push(shred.payload().as_ref());
        // This flag marks the last shred of a batch.
        if shred.data_complete() {
            components.push(read_batch(&batch)?);
            batch.clear();
        }
    }
    // Shreds left over here have no end flag. Joining them reports that.
    if !batch.is_empty() {
        read_batch(&batch)?;
    }
    Ok(components)
}

/// Join one batch's shreds into bytes and decode them.
fn read_batch(batch: &[&[u8]]) -> Result<BlockComponent, DeshredError> {
    let bytes = Shredder::deshred(batch.iter().copied())?;
    Ok(wincode::deserialize(&bytes)?)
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
        let mut ingest = BlockIngest::default();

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
        assert_eq!(blocks[0].parent_slot, 1_999);
        assert!(!blocks[0].shreds.is_empty());
        assert!(blocks[0].shreds.iter().all(|shred| shred.is_data()));
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].slot, 1_000);
    }
}

#[cfg(test)]
mod read_tests {
    use solana_entry::entry::{create_ticks, next_entry};
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache};
    use solana_signer::Signer;

    use super::*;

    const SLOT: u64 = 1_000;

    /// Entries with one transfer each, then some ticks.
    fn make_entries(num_transfers: usize) -> Vec<Entry> {
        let payer = Keypair::new();
        let mut hash = Hash::new_unique();
        let mut entries = Vec::new();
        for _ in 0..num_transfers {
            let to = Keypair::new().pubkey();
            let transfer = solana_system_transaction::transfer(&payer, &to, 1, hash);
            let entry = next_entry(&hash, 1, vec![transfer]);
            hash = entry.hash;
            entries.push(entry);
        }
        entries.extend(create_ticks(8, 1, hash));
        entries
    }

    /// Shred two batches of entries into one slot. Returns its data shreds in order.
    fn shred_two_batches(first: &[Entry], second: &[Entry]) -> Vec<Shred> {
        let shredder = Shredder::new(SLOT, SLOT - 1, 0, 42).unwrap();
        let keypair = Keypair::new();
        let mut data_shreds: Vec<Shred> = Vec::new();
        for (batch, is_last_in_slot) in [(first, false), (second, true)] {
            let next_index = data_shreds.len() as u32;
            let shreds = shredder.make_merkle_shreds_from_entries(
                &keypair,
                batch,
                is_last_in_slot,
                Hash::new_unique(),
                next_index,
                next_index,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
            data_shreds.extend(shreds.into_iter().filter(|shred| shred.is_data()));
        }
        data_shreds
    }

    #[test]
    fn reads_the_bank_hash_from_the_footer() {
        let shredder = Shredder::new(SLOT, SLOT - 1, 0, 42).unwrap();
        let keypair = Keypair::new();
        let make = |component: &BlockComponent, is_last, next_index| {
            shredder
                .make_merkle_shreds_from_component(
                    &keypair,
                    component,
                    is_last,
                    Hash::new_unique(),
                    next_index,
                    next_index,
                    &ReedSolomonCache::default(),
                    &mut ProcessShredsStats::default(),
                )
                .into_iter()
                .filter(|shred| shred.is_data())
                .collect::<Vec<_>>()
        };
        // A block on Alpenglow: its entries, then a footer with the bank hash.
        let made = make_entries(50);
        let entries = BlockComponent::EntryBatch(made.clone());
        let mut shreds = make(&entries, false, 0);
        assert_eq!(footer_bank_hash(&shreds).unwrap(), None);

        let bank_hash = Hash::new_unique();
        let footer = BlockComponent::BlockMarker(VersionedBlockMarker::from_block_footer(
            solana_entry::block_component::BlockFooterV1 {
                bank_hash,
                block_producer_time_nanos: 1,
                block_user_agent: Vec::new(),
                block_final_cert: None,
                skip_reward_cert: None,
                notar_reward_cert: None,
            },
        ));
        shreds.extend(make(&footer, true, shreds.len() as u32));

        assert_eq!(footer_bank_hash(&shreds).unwrap(), Some(bank_hash));
        // The footer carries no transactions.
        assert!(read_entries(&shreds).unwrap() == made);
    }

    #[test]
    fn counts_the_votes_in_a_block() {
        let (node, vote_account) = (Keypair::new(), Keypair::new());
        let (bank_hash, other_hash) = (Hash::new_unique(), Hash::new_unique());
        let vote = |slot, hash| {
            solana_vote::vote_transaction::new_vote_transaction(
                vec![slot],
                hash,
                Hash::new_unique(),
                &node,
                &vote_account,
                &vote_account,
                None,
            )
        };
        let transfer = solana_system_transaction::transfer(
            &node,
            &Keypair::new().pubkey(),
            1,
            Hash::new_unique(),
        );
        let hash = Hash::new_unique();
        let entries = [
            next_entry(&hash, 1, vec![vote(100, bank_hash), transfer]),
            next_entry(&hash, 1, vec![vote(100, bank_hash), vote(100, other_hash)]),
            next_entry(&hash, 1, vec![vote(101, other_hash)]),
        ];

        let votes = collect_votes(&entries);

        assert_eq!(
            votes,
            HashMap::from([
                ((100, bank_hash), 2),
                ((100, other_hash), 1),
                ((101, other_hash), 1),
            ])
        );
    }

    #[test]
    fn reads_back_the_entries_of_every_batch() {
        let first = make_entries(300);
        let second = make_entries(200);
        let data_shreds = shred_two_batches(&first, &second);

        let entries = read_entries(&data_shreds).unwrap();
        assert_eq!(parent_slot(&data_shreds).unwrap(), SLOT - 1);

        let expected: Vec<Entry> = first.into_iter().chain(second).collect();
        assert!(entries == expected);
        let transactions: usize = entries.iter().map(|entry| entry.transactions.len()).sum();
        assert_eq!(transactions, 500);
    }

    #[test]
    fn fails_when_the_last_batch_has_no_end() {
        let data_shreds = shred_two_batches(&make_entries(300), &make_entries(200));
        let without_last = &data_shreds[..data_shreds.len() - 1];
        assert!(matches!(
            read_entries(without_last),
            Err(DeshredError::Join(_))
        ));
    }

    #[test]
    fn fails_when_a_shred_is_missing_in_the_middle() {
        let mut data_shreds = shred_two_batches(&make_entries(300), &make_entries(200));
        data_shreds.remove(3);
        assert!(read_entries(&data_shreds).is_err());
    }
}
