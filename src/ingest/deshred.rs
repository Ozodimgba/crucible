//! Reads a block's data shreds into entries.

use solana_entry::{block_component::BlockComponent, entry::Entry};
use solana_ledger::shred::{self, Shred, Shredder};

#[derive(Debug, thiserror::Error)]
pub enum DeshredError {
    #[error("could not join the shreds of a batch: {0}")]
    Join(#[from] shred::Error),
    #[error("could not decode a batch: {0}")]
    Decode(#[from] wincode::ReadError),
}

/// Read a block's entries. Pass every data shred of its slot, in index order.
pub fn read_entries<'a>(
    data_shreds: impl IntoIterator<Item = &'a Shred>,
) -> Result<Vec<Entry>, DeshredError> {
    let mut entries = Vec::new();
    let mut batch: Vec<&[u8]> = Vec::new();
    for shred in data_shreds {
        batch.push(shred.payload().as_ref());
        // This flag marks the last shred of a batch.
        if shred.data_complete() {
            entries.extend(read_batch(&batch)?);
            batch.clear();
        }
    }
    // Shreds left over here have no end flag. Joining them reports that.
    if !batch.is_empty() {
        read_batch(&batch)?;
    }
    Ok(entries)
}

/// Join one batch's shreds into bytes and decode them.
fn read_batch(batch: &[&[u8]]) -> Result<Vec<Entry>, DeshredError> {
    let bytes = Shredder::deshred(batch.iter().copied())?;
    Ok(match wincode::deserialize(&bytes)? {
        BlockComponent::EntryBatch(entries) => entries,
        // A marker carries block metadata, not transactions.
        BlockComponent::BlockMarker(_) => Vec::new(),
    })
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
    fn reads_back_the_entries_of_every_batch() {
        let first = make_entries(300);
        let second = make_entries(200);
        let data_shreds = shred_two_batches(&first, &second);

        let entries = read_entries(&data_shreds).unwrap();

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
