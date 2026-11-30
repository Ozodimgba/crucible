//! Groups incoming shreds by slot.

use std::{collections::BTreeMap, sync::Arc};

use solana_ledger::shred::Shred;

use super::recover::{RecoverError, Recoverer, num_data_shreds};

/// Everything received so far for one slot.
#[derive(Default)]
pub struct SlotShreds {
    /// Data shreds, keyed by their index in the slot.
    data: BTreeMap<u32, Arc<Shred>>,
    /// Code shreds, by set, then by their own index.
    code: BTreeMap<u32, BTreeMap<u32, Arc<Shred>>>,
    /// Data shreds rebuilt from code shreds.
    recovered: usize,
}

impl SlotShreds {
    /// Store the shred. Returns the set it belongs to.
    fn insert(&mut self, shred: Arc<Shred>) -> u32 {
        let fec_set_index = shred.fec_set_index();
        if shred.is_data() {
            self.data.entry(shred.index()).or_insert(shred);
        } else {
            self.code
                .entry(fec_set_index)
                .or_default()
                .entry(shred.index())
                .or_insert(shred);
        }
        fec_set_index
    }

    /// Rebuild a set's missing data shreds if we hold enough of the set.
    /// Returns how many were rebuilt.
    fn try_recover(
        &mut self,
        fec_set_index: u32,
        recoverer: &mut Recoverer,
    ) -> Result<usize, RecoverError> {
        let Some(code) = self.code.get(&fec_set_index) else {
            return Ok(0);
        };
        let Some(num_data) = code.values().find_map(|shred| num_data_shreds(shred)) else {
            return Ok(0);
        };
        let data_range = fec_set_index..fec_set_index.saturating_add(num_data as u32);
        let have_data = self.data.range(data_range.clone()).count();
        if have_data == num_data {
            // Nothing is missing, so the code shreds can go.
            self.code.remove(&fec_set_index);
            return Ok(0);
        }
        if have_data + code.len() < num_data {
            return Ok(0);
        }

        let data = self.data.range(data_range).map(|(_, shred)| shred.as_ref());
        let code = code.values().map(Arc::as_ref);
        // `None` means some shreds didn't belong to the set. Wait for more.
        let Some(shreds) = recoverer.recover(data, code)? else {
            return Ok(0);
        };
        let rebuilt = shreds.len();
        self.recovered += rebuilt;
        for shred in shreds {
            self.data
                .entry(shred.index())
                .or_insert_with(|| Arc::new(shred));
        }
        self.code.remove(&fec_set_index);
        Ok(rebuilt)
    }

    /// True when we hold every data shred of the slot's block.
    ///
    /// The highest one we hold must be flagged "last in slot", with no gaps below it.
    pub fn is_full(&self) -> bool {
        self.data.last_key_value().is_some_and(|(&index, shred)| {
            shred.last_in_slot() && self.data.len() as u64 == u64::from(index) + 1
        })
    }

    /// The data shreds we hold, in index order.
    pub fn data_shreds(&self) -> impl Iterator<Item = &Shred> {
        self.data.values().map(Arc::as_ref)
    }

    pub fn recovered(&self) -> usize {
        self.recovered
    }

    /// Data shreds still missing. `None` if the last shred never arrived.
    fn missing_data_shreds(&self) -> Option<usize> {
        let (&index, shred) = self.data.last_key_value()?;
        shred
            .last_in_slot()
            .then(|| index as usize + 1 - self.data.len())
    }
}

/// A block the chain moved past before all its data shreds arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IncompleteBlock {
    pub slot: u64,
    /// Data shreds we had.
    pub data_shreds: usize,
    /// Data shreds still missing. `None` if the last shred never arrived,
    /// so we don't know how long the block is.
    pub missing: Option<usize>,
}

enum SlotState {
    Collecting(SlotShreds),
    /// Already handed out. We keep this so late shreds don't start a new bucket.
    Done,
}

/// A set had enough shreds but could not be rebuilt.
#[derive(Debug, thiserror::Error)]
#[error("slot {slot} FEC set {fec_set_index}: recovery failed: {source}")]
pub struct RecoveryFailed {
    pub slot: u64,
    pub fec_set_index: u32,
    pub source: RecoverError,
}

/// A slot this far behind the newest one is dropped. That is about 13 seconds.
/// Each slot we hold is roughly 2 MB of shreds.
const MAX_SLOT_AGE: u64 = 32;

/// One bucket of shreds per slot. Only recent slots are kept.
#[derive(Default)]
pub struct Assembler {
    slots: BTreeMap<u64, SlotState>,
    newest_slot: u64,
    recoverer: Recoverer,
}

impl Assembler {
    fn oldest_kept_slot(&self) -> u64 {
        self.newest_slot.saturating_sub(MAX_SLOT_AGE)
    }

    /// Put a shred in its slot's bucket, then rebuild its set if that is now possible.
    ///
    /// Returns the slot, or `None` if the shred was ignored because its slot is
    /// too old or already done. On `Err` the shred was still stored.
    pub fn insert(&mut self, shred: Arc<Shred>) -> Result<Option<u64>, RecoveryFailed> {
        let slot = shred.slot();
        self.newest_slot = self.newest_slot.max(slot);
        if slot < self.oldest_kept_slot() {
            return Ok(None);
        }
        let state = self
            .slots
            .entry(slot)
            .or_insert_with(|| SlotState::Collecting(SlotShreds::default()));
        let SlotState::Collecting(shreds) = state else {
            return Ok(None);
        };
        let fec_set_index = shreds.insert(shred);
        shreds
            .try_recover(fec_set_index, &mut self.recoverer)
            .map_err(|source| RecoveryFailed {
                slot,
                fec_set_index,
                source,
            })?;
        Ok(Some(slot))
    }

    /// If the slot is full, hand over its shreds and mark it done.
    pub fn take_if_full(&mut self, slot: u64) -> Option<SlotShreds> {
        let state = self.slots.get_mut(&slot)?;
        if !matches!(state, SlotState::Collecting(shreds) if shreds.is_full()) {
            return None;
        }
        match std::mem::replace(state, SlotState::Done) {
            SlotState::Collecting(shreds) => Some(shreds),
            SlotState::Done => None,
        }
    }

    /// Drop slots that are too old. Call until it returns `None`.
    /// Each call returns one dropped slot whose block was never complete.
    pub fn pop_expired(&mut self) -> Option<IncompleteBlock> {
        let oldest_kept = self.oldest_kept_slot();
        loop {
            let entry = self.slots.first_entry()?;
            if *entry.key() >= oldest_kept {
                return None;
            }
            let (slot, state) = entry.remove_entry();
            if let SlotState::Collecting(shreds) = state {
                return Some(IncompleteBlock {
                    slot,
                    data_shreds: shreds.data.len(),
                    missing: shreds.missing_data_shreds(),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use solana_entry::entry::create_ticks;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};

    use super::*;

    const SLOT: u64 = 1_000;

    /// Real shreds for one slot, made the way a leader makes them.
    fn make_shreds() -> Vec<Shred> {
        let entries = create_ticks(3_000, 1, Hash::new_unique());
        let shreds = Shredder::new(SLOT, SLOT - 1, 0, 42)
            .unwrap()
            .make_merkle_shreds_from_entries(
                &Keypair::new(),
                &entries,
                true,
                Hash::new_unique(),
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
        let num_data = shreds.iter().filter(|shred| shred.is_data()).count();
        assert!(
            num_data >= 96,
            "want at least 3 FEC sets, got {num_data} data shreds"
        );
        shreds
    }

    fn collecting(assembler: &Assembler) -> &SlotShreds {
        match assembler.slots.get(&SLOT) {
            Some(SlotState::Collecting(shreds)) => shreds,
            _ => panic!("slot {SLOT} is not collecting"),
        }
    }

    /// One data shred of another slot. Used to move the newest slot forward.
    fn shred_of_slot(slot: u64) -> Arc<Shred> {
        let shreds = Shredder::new(slot, slot - 1, 0, 42)
            .unwrap()
            .make_merkle_shreds_from_entries(
                &Keypair::new(),
                &create_ticks(1, 1, Hash::new_unique()),
                true,
                Hash::new_unique(),
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            );
        Arc::new(shreds.into_iter().find(|shred| shred.is_data()).unwrap())
    }

    fn data_payloads<'a>(shreds: impl IntoIterator<Item = &'a Shred>) -> Vec<Vec<u8>> {
        let mut data: Vec<&Shred> = shreds.into_iter().filter(|shred| shred.is_data()).collect();
        data.sort_by_key(|shred| shred.index());
        data.iter()
            .map(|shred| AsRef::<[u8]>::as_ref(shred.payload()).to_vec())
            .collect()
    }

    #[test]
    fn full_without_recovery_when_nothing_is_missing() {
        let shreds = make_shreds();
        let mut assembler = Assembler::default();
        // Data shreds go first, so nothing ever needs rebuilding.
        let (data, code): (Vec<_>, Vec<_>) = shreds.iter().partition(|shred| shred.is_data());
        for shred in data.into_iter().rev().chain(code) {
            assembler.insert(Arc::new(shred.clone())).unwrap();
        }
        let slot = collecting(&assembler);
        assert!(slot.is_full());
        assert_eq!(slot.recovered(), 0);
        assert!(slot.code.is_empty());
    }

    #[test]
    fn rebuilds_missing_data_shreds_byte_for_byte() {
        let shreds = make_shreds();
        let expected = data_payloads(&shreds);

        // Drop half of every set: odd data shreds and even code shreds.
        let mut assembler = Assembler::default();
        for shred in shreds.iter().rev() {
            let lost = (shred.index() % 2 == 1) == shred.is_data();
            if !lost {
                assembler.insert(Arc::new(shred.clone())).unwrap();
            }
        }

        let slot = collecting(&assembler);
        assert!(slot.is_full());
        assert_eq!(slot.recovered(), expected.len() / 2);
        let rebuilt = data_payloads(slot.data.values().map(Arc::as_ref));
        assert!(
            rebuilt == expected,
            "rebuilt shreds differ from the leader's"
        );
    }

    #[test]
    fn stays_incomplete_when_too_much_is_missing() {
        let shreds = make_shreds();
        let mut assembler = Assembler::default();
        // Drop 33 shreds of the first set. That is one too many to rebuild.
        for shred in &shreds {
            let lost = shred.fec_set_index() == 0
                && ((shred.is_data() && shred.index() < 32)
                    || (shred.is_code() && shred.index() == 0));
            if !lost {
                assembler.insert(Arc::new(shred.clone())).unwrap();
            }
        }
        let slot = collecting(&assembler);
        assert!(!slot.is_full());
        assert_eq!(slot.recovered(), 0);
    }

    #[test]
    fn refuses_a_set_poisoned_by_a_corrupt_shred() {
        let shreds = make_shreds();
        let mut assembler = Assembler::default();
        for shred in shreds.iter().rev() {
            let lost = (shred.index() % 2 == 1) == shred.is_data();
            if lost {
                continue;
            }
            let mut payload = AsRef::<[u8]>::as_ref(shred.payload()).to_vec();
            // Flip one byte in one code shred of the first set.
            if shred.is_code() && shred.fec_set_index() == 0 && shred.index() == 1 {
                payload[200] ^= 0xff;
            }
            assembler
                .insert(Arc::new(Shred::new_from_serialized_shred(payload).unwrap()))
                .unwrap();
        }
        // The corrupt shred is skipped, which leaves 31 of 64. Not enough.
        let slot = collecting(&assembler);
        assert!(!slot.is_full());
        assert!(slot.data.range(0..32).count() == 16);
    }

    #[test]
    fn full_slot_is_taken_once_and_late_shreds_are_ignored() {
        let shreds = make_shreds();
        let mut assembler = Assembler::default();
        assert!(assembler.take_if_full(SLOT).is_none());
        for shred in &shreds {
            assembler.insert(Arc::new(shred.clone())).unwrap();
        }
        assert!(assembler.take_if_full(SLOT).is_some());
        assert!(assembler.take_if_full(SLOT).is_none());
        // A late duplicate must not start a new bucket.
        assert_eq!(assembler.insert(Arc::new(shreds[0].clone())).unwrap(), None);
        // Done slots expire without being reported.
        assembler
            .insert(shred_of_slot(SLOT + MAX_SLOT_AGE + 1))
            .unwrap();
        assert_eq!(assembler.pop_expired(), None);
        assert_eq!(assembler.slots.len(), 1);
    }

    #[test]
    fn incomplete_block_is_reported_once_the_chain_moves_past_it() {
        let shreds = make_shreds();
        let num_data = shreds.iter().filter(|shred| shred.is_data()).count();
        let mut assembler = Assembler::default();
        // No code shreds, and data shred 5 never arrives.
        for shred in shreds
            .iter()
            .filter(|shred| shred.is_data() && shred.index() != 5)
        {
            assembler.insert(Arc::new(shred.clone())).unwrap();
        }

        // Not old enough yet.
        assembler
            .insert(shred_of_slot(SLOT + MAX_SLOT_AGE))
            .unwrap();
        assert_eq!(assembler.pop_expired(), None);

        // One slot later it is dropped and reported.
        assembler
            .insert(shred_of_slot(SLOT + MAX_SLOT_AGE + 1))
            .unwrap();
        assert_eq!(
            assembler.pop_expired(),
            Some(IncompleteBlock {
                slot: SLOT,
                data_shreds: num_data - 1,
                missing: Some(1),
            })
        );
        assert_eq!(assembler.pop_expired(), None);
        // Shreds for the dropped slot are now ignored.
        assert_eq!(assembler.insert(Arc::new(shreds[5].clone())).unwrap(), None);
        assert!(!assembler.slots.contains_key(&SLOT));
    }
}
