//! Groups incoming shreds by slot.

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

/// Everything received so far for one slot.
#[derive(Default)]
pub struct SlotShreds {
    /// Data shreds, keyed by their index in the slot.
    data: BTreeMap<u32, Arc<Shred>>,
    /// Code shreds, by set, then by their own index.
    code: BTreeMap<u32, BTreeMap<u32, Arc<Shred>>>,
    /// Data shreds rebuilt from code shreds.
    recovered: usize,
    /// When we last asked peers for this slot's missing shreds.
    asked: Option<Instant>,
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

    /// Give up the data shreds, in index order.
    pub fn into_data_shreds(self) -> Vec<Arc<Shred>> {
        self.data.into_values().collect()
    }

    pub fn recovered(&self) -> usize {
        self.recovered
    }

    /// The sets with missing data shreds, up to the highest shred we hold.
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

    /// What to ask peers for so this slot's block can be completed.
    fn wanted(&self, slot: u64, wants: &mut Vec<Want>) {
        let set_size = DATA_SHREDS_PER_FEC_BLOCK;
        // If we have not seen the last shred, ask for it. It tells us how long the block is.
        let highest = self.data.last_key_value();
        if !highest.is_some_and(|(_, shred)| shred.last_in_slot()) {
            let index = highest.map_or(0, |(index, _)| index + 1);
            wants.push(Want::Highest { slot, index });
        }
        for set in self.incomplete_sets() {
            // With 32 shreds of a set, the rest can be rebuilt. Ask only for what is short of that.
            let held = set.data_shreds + set.code_shreds;
            let first = set.first_data_index;
            let missing = (first..first.saturating_add(set_size as u32))
                .filter(|index| !self.data.contains_key(index))
                .take(set_size.saturating_sub(held));
            wants.extend(missing.map(|index| Want::Shred { slot, index }));
        }
    }

    /// Data shreds still missing. `None` if the last shred never arrived.
    fn missing_data_shreds(&self) -> Option<usize> {
        let (&index, shred) = self.data.last_key_value()?;
        shred
            .last_in_slot()
            .then(|| index as usize + 1 - self.data.len())
    }
}

/// A set that is missing data shreds, and how much of it we held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IncompleteSet {
    /// Index of the set's first data shred.
    pub first_data_index: u32,
    pub data_shreds: usize,
    pub code_shreds: usize,
}

/// A block the chain moved past before all its data shreds arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncompleteBlock {
    pub slot: u64,
    /// Data shreds we had.
    pub data_shreds: usize,
    /// Data shreds still missing. `None` if the last shred never arrived,
    /// so we don't know how long the block is.
    pub missing: Option<usize>,
    /// The sets with missing data shreds, up to the highest shred we saw.
    pub sets: Vec<IncompleteSet>,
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

/// Peers are asked for a slot's missing shreds once it is this many slots
/// old. Before that, the shreds may simply still be on their way.
const REPAIR_AFTER_SLOTS: u64 = 2;
/// How long to wait for answers before asking for the same slot again.
const REPAIR_RETRY: Duration = Duration::from_millis(500);
/// The most shreds to ask for in one go, so we don't flood peers.
const MAX_WANTS_PER_ROUND: usize = 256;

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

    /// What to ask peers for right now, oldest slot first. Call this often.
    /// A slot is not asked about again until some time has passed.
    pub fn wanted(&mut self, now: Instant) -> Vec<Want> {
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
                    sets: shreds.incomplete_sets(),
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
    fn asks_for_a_missing_shred_once_the_slot_is_old_enough() {
        let shreds = make_shreds();
        let mut assembler = Assembler::default();
        // No code shreds, and data shred 5 never arrives.
        for shred in shreds
            .iter()
            .filter(|shred| shred.is_data() && shred.index() != 5)
        {
            assembler.insert(Arc::new(shred.clone())).unwrap();
        }
        let now = Instant::now();

        // The slot is still fresh. The shred may be on its way.
        assert_eq!(assembler.wanted(now), vec![]);

        assembler
            .insert(shred_of_slot(SLOT + REPAIR_AFTER_SLOTS))
            .unwrap();
        let missing = Want::Shred {
            slot: SLOT,
            index: 5,
        };
        assert_eq!(assembler.wanted(now), vec![missing]);
        // Asking again right away would only repeat the request.
        assert_eq!(assembler.wanted(now), vec![]);
        assert_eq!(assembler.wanted(now + REPAIR_RETRY), vec![missing]);

        // Once the shred arrives there is nothing left to ask for.
        assembler.insert(Arc::new(shreds[5].clone())).unwrap();
        assert!(assembler.take_if_full(SLOT).is_some());
        assert_eq!(assembler.wanted(now + REPAIR_RETRY * 2), vec![]);
    }

    #[test]
    fn asks_only_for_what_recovery_cannot_rebuild() {
        let shreds = make_shreds();
        let mut assembler = Assembler::default();
        // The first set keeps 10 data and 10 code shreds. It needs 12 more to be rebuilt.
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
        // Only the first set arrives, so we don't know how long the block is.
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
                sets: vec![IncompleteSet {
                    first_data_index: 0,
                    data_shreds: 31,
                    code_shreds: 0,
                }],
            })
        );
        assert_eq!(assembler.pop_expired(), None);
        // Shreds for the dropped slot are now ignored.
        assert_eq!(assembler.insert(Arc::new(shreds[5].clone())).unwrap(), None);
        assert!(!assembler.slots.contains_key(&SLOT));
    }
}
