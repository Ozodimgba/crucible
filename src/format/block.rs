//! Reads a block from its data shreds.

use solana_entry::{
    block_component::{BlockComponent, VersionedBlockFooter, VersionedBlockMarker},
    entry::Entry,
};
use solana_hash::Hash;
use solana_ledger::shred::{self, Shred, Shredder};

pub const DATA_SHRED_SIZE: usize = 1203;

/// A complete block that could not be read.
#[derive(Debug, thiserror::Error)]
#[error("slot {slot}: {source}")]
pub struct DeshredFailed {
    pub slot: u64,
    pub source: DeshredError,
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

/// The slot of the block this one builds on.
pub fn parent_slot<'a>(
    data_shreds: impl IntoIterator<Item = &'a Shred>,
) -> Result<u64, DeshredError> {
    let first = data_shreds.into_iter().next().ok_or(DeshredError::Empty)?;
    first.parent().map_err(DeshredError::Parent)
}

/// Read a block's entries. Pass all its data shreds, in order.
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

/// The bank hash in the block's footer. Blocks before Alpenglow have none.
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

/// A block is batches of entries, and markers with its own information.
fn read_components<'a>(
    data_shreds: impl IntoIterator<Item = &'a Shred>,
) -> Result<Vec<BlockComponent>, DeshredError> {
    let mut components = Vec::new();
    let mut batch: Vec<&[u8]> = Vec::new();
    for shred in data_shreds {
        batch.push(shred.payload().as_ref());
        if shred.data_complete() {
            components.push(read_batch(&batch)?);
            batch.clear();
        }
    }
    // Leftover shreds have no end flag. Joining them reports that.
    if !batch.is_empty() {
        read_batch(&batch)?;
    }
    Ok(components)
}

fn read_batch(batch: &[&[u8]]) -> Result<BlockComponent, DeshredError> {
    let bytes = Shredder::deshred(batch.iter().copied())?;
    Ok(wincode::deserialize(&bytes)?)
}

#[cfg(test)]
mod tests {
    use solana_entry::entry::{create_ticks, next_entry};
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache};
    use solana_signer::Signer;

    use super::*;

    const SLOT: u64 = 1_000;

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
        assert!(read_entries(&shreds).unwrap() == made);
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
