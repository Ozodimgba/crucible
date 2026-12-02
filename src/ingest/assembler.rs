//! Turns shreds into blocks. Start with [`BlockIngest::insert_shred`].

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use solana_ledger::shred::{DATA_SHREDS_PER_FEC_BLOCK, Shred};

use super::{
    recover::{RecoverError, Recoverer, num_data_shreds},
    repair::Want,
};
use crate::format::{
    block::{DeshredFailed, parent_slot, read_entries},
    keys::BlockKeys,
};

#[derive(Default)]
struct SlotShreds {
    /// By index in the slot.
    data: BTreeMap<u32, Arc<Shred>>,
    /// By set, then by index.
    code: BTreeMap<u32, BTreeMap<u32, Arc<Shred>>>,
    /// How many data shreds were rebuilt.
    recovered: usize,
    /// When we last asked peers for this slot.
    asked: Option<Instant>,
}

impl SlotShreds {
    /// Returns the shred's set.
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

    /// Rebuild a set if we hold enough of it. Returns how many were rebuilt.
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
            // Nothing is missing, so drop the code shreds.
            self.code.remove(&fec_set_index);
            return Ok(0);
        }
        if have_data + code.len() < num_data {
            return Ok(0);
        }

        let data = self.data.range(data_range).map(|(_, shred)| shred.as_ref());
        let code = code.values().map(Arc::as_ref);
        // Some shreds didn't belong. Wait for more.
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

    /// The highest data shred must be flagged last, with no gaps below.
    fn is_full(&self) -> bool {
        self.data.last_key_value().is_some_and(|(&index, shred)| {
            shred.last_in_slot() && self.data.len() as u64 == u64::from(index) + 1
        })
    }

    /// In index order.
    fn data_shreds(&self) -> impl Iterator<Item = &Shred> {
        self.data.values().map(Arc::as_ref)
    }

    /// In index order.
    fn into_data_shreds(self) -> Vec<Arc<Shred>> {
        self.data.into_values().collect()
    }

    fn recovered(&self) -> usize {
        self.recovered
    }

    /// Sets with missing data shreds.
    fn incomplete_sets(&self) -> Vec<IncompleteSet> {
        let set_size = DATA_SHREDS_PER_FEC_BLOCK as u32;
        let highest_data = self.data.keys().next_back().copied();
        let highest_set = self.code.keys().next_back().copied();
        let Some(highest) = highest_data.max(highest_set) else {
            return Vec::new();
        };
        (0..=highest)
            .step_by(set_size as usize)
            .map(|first_data_index| IncompleteSet {
                first_data_index,
                data_shreds: self
                    .data
                    .range(first_data_index..first_data_index.saturating_add(set_size))
                    .count(),
                code_shreds: self.code.get(&first_data_index).map_or(0, BTreeMap::len),
            })
            .filter(|set| set.data_shreds < set_size as usize)
            .collect()
    }

    /// What to ask peers for.
    fn wanted(&self, slot: u64, wants: &mut Vec<Want>) {
        let set_size = DATA_SHREDS_PER_FEC_BLOCK;
        // The last shred tells us how long the block is.
        let highest = self.data.last_key_value();
        if !highest.is_some_and(|(_, shred)| shred.last_in_slot()) {
            let index = highest.map_or(0, |(index, _)| index + 1);
            wants.push(Want::Highest { slot, index });
        }
        for set in self.incomplete_sets() {
            // With 32 shreds the rest can be rebuilt, so ask for just enough.
            let held = set.data_shreds + set.code_shreds;
            let first = set.first_data_index;
            let missing = (first..first.saturating_add(set_size as u32))
                .filter(|index| !self.data.contains_key(index))
                .take(set_size.saturating_sub(held));
            wants.extend(missing.map(|index| Want::Shred { slot, index }));
        }
    }

    /// `None` if the last shred never arrived.
    fn missing_data_shreds(&self) -> Option<usize> {
        let (&index, shred) = self.data.last_key_value()?;
        shred
            .last_in_slot()
            .then(|| index as usize + 1 - self.data.len())
    }
}

/// A set with missing data shreds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IncompleteSet {
    pub first_data_index: u32,
    pub data_shreds: usize,
    pub code_shreds: usize,
}

/// A block the chain moved past before it was complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncompleteBlock {
    pub slot: u64,
    pub data_shreds: usize,
    /// `None` if we never learned the block's length.
    pub missing: Option<usize>,
    /// The sets that fell short.
    pub sets: Vec<IncompleteSet>,
}

enum SlotState {
    Collecting(SlotShreds),
    /// Kept so late shreds don't start over.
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

/// Older slots are dropped. 32 slots is about 13 seconds, at 2 MB a slot.
const MAX_SLOT_AGE: u64 = 32;

/// Newer slots' shreds may still be on their way.
const REPAIR_AFTER_SLOTS: u64 = 2;
/// How long to wait before asking again.
const REPAIR_RETRY: Duration = Duration::from_millis(500);
/// So we don't flood peers.
const MAX_WANTS_PER_ROUND: usize = 256;

#[derive(Default)]
struct Assembler {
    slots: BTreeMap<u64, SlotState>,
    newest_slot: u64,
    recoverer: Recoverer,
}

impl Assembler {
    fn oldest_kept_slot(&self) -> u64 {
        self.newest_slot.saturating_sub(MAX_SLOT_AGE)
    }

    /// Store a shred and rebuild its set if possible.
    ///
    /// `None` if its slot is too old or done. On `Err` the shred was still stored.
    fn insert(&mut self, shred: Arc<Shred>) -> Result<Option<u64>, RecoveryFailed> {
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

    /// Hand over a full slot and mark it done.
    fn take_if_full(&mut self, slot: u64) -> Option<SlotShreds> {
        let state = self.slots.get_mut(&slot)?;
        if !matches!(state, SlotState::Collecting(shreds) if shreds.is_full()) {
            return None;
        }
        match std::mem::replace(state, SlotState::Done) {
            SlotState::Collecting(shreds) => Some(shreds),
            SlotState::Done => None,
        }
    }

    /// What to ask peers for, oldest slot first.
    fn wanted(&mut self, now: Instant) -> Vec<Want> {
        let newest_to_repair = self.newest_slot.saturating_sub(REPAIR_AFTER_SLOTS);
        let mut wants = Vec::new();
        for (&slot, state) in self.slots.range_mut(..=newest_to_repair) {
            if wants.len() >= MAX_WANTS_PER_ROUND {
                break;
            }
            let SlotState::Collecting(shreds) = state else {
                continue;
            };
            if shreds
                .asked
                .is_some_and(|asked| now.duration_since(asked) < REPAIR_RETRY)
            {
                continue;
            }
            let before = wants.len();
            shreds.wanted(slot, &mut wants);
            if wants.len() > before {
                shreds.asked = Some(now);
            }
        }
        wants
    }

    /// Drop one slot that is too old. Call until it returns `None`.
    fn pop_expired(&mut self) -> Option<IncompleteBlock> {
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
                    sets: shreds.incomplete_sets(),
                });
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error(transparent)]
    Recovery(#[from] RecoveryFailed),
    #[error(transparent)]
    Deshred(#[from] DeshredFailed),
}

#[derive(Debug)]
pub struct Block {
    pub slot: u64,
    /// Not always `slot - 1`: a slot can pass without a block.
    pub parent_slot: u64,
    /// Data shreds in order. Agave's replay reads these.
    pub shreds: Vec<Arc<Shred>>,
    pub keys: BlockKeys,
    pub recovered_shreds: usize,
}

/// Usually both are empty.
#[derive(Debug, Default)]
#[must_use]
pub struct Inserted {
    /// The block this shred finished.
    pub block: Option<Block>,
    /// Blocks dropped before they were complete.
    pub incomplete: Vec<IncompleteBlock>,
}

/// Shreds in, from any source. Blocks out.
#[derive(Default)]
pub struct BlockIngest {
    assembler: Assembler,
    /// Dropped blocks waiting to be reported, if a call failed.
    incomplete: Vec<IncompleteBlock>,
}

impl BlockIngest {
    /// Take one shred. On `Err` it was still kept.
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

    /// What to ask peers for. Insert the shreds that come back.
    pub fn wanted(&mut self, now: Instant) -> Vec<Want> {
        self.assembler.wanted(now)
    }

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
            recovered_shreds: shreds.recovered(),
            shreds: shreds.into_data_shreds(),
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

    const SLOT: u64 = 1_000;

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

    /// A data shred of another slot, to move the newest slot forward.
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
        // Data shreds first, so nothing needs rebuilding.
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

        // Drop odd data shreds and even code shreds.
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
        // Drop 33 of the first set, one too many.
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
            // Flip one byte of one code shred.
            if shred.is_code() && shred.fec_set_index() == 0 && shred.index() == 1 {
                payload[200] ^= 0xff;
            }
            assembler
                .insert(Arc::new(Shred::new_from_serialized_shred(payload).unwrap()))
                .unwrap();
        }
        // Skipping the corrupt shred leaves 31. Not enough.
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
        // A late duplicate must not start over.
        assert_eq!(assembler.insert(Arc::new(shreds[0].clone())).unwrap(), None);
        assembler
            .insert(shred_of_slot(SLOT + MAX_SLOT_AGE + 1))
            .unwrap();
        assert_eq!(assembler.pop_expired(), None);
        assert_eq!(assembler.slots.len(), 1);
    }

    #[test]
    fn asks_for_a_missing_shred_once_the_slot_is_old_enough() {
        let shreds = make_shreds();
        let mut assembler = Assembler::default();
        // Data shred 5 never arrives, with no code shreds.
        for shred in shreds
            .iter()
            .filter(|shred| shred.is_data() && shred.index() != 5)
        {
            assembler.insert(Arc::new(shred.clone())).unwrap();
        }
        let now = Instant::now();

        // Too fresh to ask.
        assert_eq!(assembler.wanted(now), vec![]);

        assembler
            .insert(shred_of_slot(SLOT + REPAIR_AFTER_SLOTS))
            .unwrap();
        let missing = Want::Shred {
            slot: SLOT,
            index: 5,
        };
        assert_eq!(assembler.wanted(now), vec![missing]);
        // Too soon to ask again.
        assert_eq!(assembler.wanted(now), vec![]);
        assert_eq!(assembler.wanted(now + REPAIR_RETRY), vec![missing]);

        assembler.insert(Arc::new(shreds[5].clone())).unwrap();
        assert!(assembler.take_if_full(SLOT).is_some());
        assert_eq!(assembler.wanted(now + REPAIR_RETRY * 2), vec![]);
    }

    #[test]
    fn asks_only_for_what_recovery_cannot_rebuild() {
        let shreds = make_shreds();
        let mut assembler = Assembler::default();
        // 10 data and 10 code arrive, so 12 more are needed.
        for shred in &shreds {
            let in_first_set = shred.fec_set_index() == 0;
            let lost = in_first_set
                && ((shred.is_data() && shred.index() >= 10)
                    || (shred.is_code() && shred.index() >= 10));
            if !lost {
                assembler.insert(Arc::new(shred.clone())).unwrap();
            }
        }
        assembler
            .insert(shred_of_slot(SLOT + REPAIR_AFTER_SLOTS))
            .unwrap();

        let expected: Vec<Want> = (10..22)
            .map(|index| Want::Shred { slot: SLOT, index })
            .collect();
        assert_eq!(assembler.wanted(Instant::now()), expected);
    }

    #[test]
    fn asks_for_the_last_shred_when_the_end_is_unknown() {
        let shreds = make_shreds();
        let mut assembler = Assembler::default();
        // Only the first set arrives.
        for shred in shreds.iter().filter(|shred| shred.fec_set_index() == 0) {
            assembler.insert(Arc::new(shred.clone())).unwrap();
        }
        assembler
            .insert(shred_of_slot(SLOT + REPAIR_AFTER_SLOTS))
            .unwrap();

        let end = Want::Highest {
            slot: SLOT,
            index: 32,
        };
        assert_eq!(assembler.wanted(Instant::now()), vec![end]);
    }

    #[test]
    fn incomplete_block_is_reported_once_the_chain_moves_past_it() {
        let shreds = make_shreds();
        let num_data = shreds.iter().filter(|shred| shred.is_data()).count();
        let mut assembler = Assembler::default();
        // Data shred 5 never arrives, with no code shreds.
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

        // Now it is dropped.
        assembler
            .insert(shred_of_slot(SLOT + MAX_SLOT_AGE + 1))
            .unwrap();
        assert_eq!(
            assembler.pop_expired(),
            Some(IncompleteBlock {
                slot: SLOT,
                data_shreds: num_data - 1,
                missing: Some(1),
                sets: vec![IncompleteSet {
                    first_data_index: 0,
                    data_shreds: 31,
                    code_shreds: 0,
                }],
            })
        );
        assert_eq!(assembler.pop_expired(), None);
        // Shreds for a dropped slot are ignored.
        assert_eq!(assembler.insert(Arc::new(shreds[5].clone())).unwrap(), None);
        assert!(!assembler.slots.contains_key(&SLOT));
    }
}

#[cfg(test)]
mod block_tests {
    use solana_entry::entry::create_ticks;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};

    use super::*;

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

        // Slot 1000 never completes.
        let unfinished = shreds_of_slot(1_000).swap_remove(0);
        let inserted = ingest.insert_shred(unfinished).unwrap();
        assert!(inserted.block.is_none() && inserted.incomplete.is_empty());

        // Slot 2000 moves the chain past it.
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
