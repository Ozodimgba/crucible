//! Collects the run of blocks that follows a snapshot.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use solana_hash::Hash;

use super::Block;

/// How long after a slot we still expect a peer to announce a snapshot of it,
/// in slots. Blocks are kept at least this long, waiting for that announcement.
const MAX_SNAPSHOT_LAG: u64 = 300;

/// A snapshot slot and the blocks that follow it, each built on the one before.
#[derive(Debug)]
pub struct Run {
    pub snapshot_slot: u64,
    /// Oldest first. The first block builds on the snapshot slot.
    pub blocks: Vec<Block>,
}

impl Run {
    /// The real chain's bank hash for the block at `slot`: the one most votes
    /// in the run's blocks name.
    ///
    /// `None` if no block in the run carries a vote for that slot. That is
    /// normal for the last block or two, because votes for a block arrive in
    /// the blocks after it.
    pub fn bank_hash(&self, slot: u64) -> Option<Hash> {
        let mut counts: HashMap<Hash, u32> = HashMap::new();
        for block in &self.blocks {
            for (&(voted_slot, hash), &count) in &block.votes {
                if voted_slot == slot {
                    *counts.entry(hash).or_default() += count;
                }
            }
        }
        counts
            .into_iter()
            .max_by_key(|&(_, count)| count)
            .map(|(hash, _)| hash)
    }
}

/// Keeps recent blocks and the snapshot slots peers announce, until some
/// snapshot slot has enough blocks linked after it.
///
/// A peer announces a snapshot only after the chain has moved past its slot.
/// So blocks are kept before we know which snapshot they will go with.
///
/// Blocks link through their parent slot. A slot that passed without a block
/// does not break a run, but a block we never completed does.
pub struct RunCollector {
    length: usize,
    blocks: BTreeMap<u64, Block>,
    snapshot_slots: BTreeSet<u64>,
    /// The slot after the last run we handed out. Nothing older is of use.
    after_last_run: u64,
}

impl RunCollector {
    /// Collect runs of `length` blocks. A length of 0 is treated as 1.
    pub fn new(length: usize) -> Self {
        Self {
            length: length.max(1),
            blocks: BTreeMap::new(),
            snapshot_slots: BTreeSet::new(),
            after_last_run: 0,
        }
    }

    /// Add a complete block. Blocks can come in any order.
    pub fn push(&mut self, block: Block) {
        self.blocks.entry(block.slot).or_insert(block);
        self.drop_old();
    }

    /// Tell the collector a peer offers a snapshot of this slot.
    /// Returns false if we already knew, or the slot is too old to use.
    pub fn add_snapshot_slot(&mut self, slot: u64) -> bool {
        self.wants_snapshot_slot(slot) && self.snapshot_slots.insert(slot)
    }

    /// Would a snapshot of this slot be news to us, and recent enough to use?
    pub fn wants_snapshot_slot(&self, slot: u64) -> bool {
        // Until we hold a block we can't tell which snapshots are too old.
        !self.blocks.is_empty()
            && slot >= self.oldest_snapshot_slot()
            && !self.snapshot_slots.contains(&slot)
    }

    /// The slot of the newest block we hold.
    pub fn newest_slot(&self) -> Option<u64> {
        self.blocks.keys().next_back().copied()
    }

    /// Take a run if some snapshot slot now has enough blocks linked after it.
    pub fn take_run(&mut self) -> Option<Run> {
        let (snapshot_slot, slots) = self
            .snapshot_slots
            .iter()
            .map(|&snapshot_slot| (snapshot_slot, self.chain_after(snapshot_slot)))
            .find(|(_, slots)| slots.len() == self.length)?;
        let blocks: Vec<Block> = slots
            .iter()
            .filter_map(|slot| self.blocks.remove(slot))
            .collect();

        // Nothing at or before the end of this run can be in a later one.
        self.after_last_run = blocks.last()?.slot + 1;
        self.drop_old();
        Some(Run {
            snapshot_slot,
            blocks,
        })
    }

    /// Slots of the blocks linked after `slot`, oldest first, at most `length` of them.
    fn chain_after(&self, slot: u64) -> Vec<u64> {
        let mut chain = Vec::new();
        let mut tip = slot;
        while chain.len() < self.length
            && let Some(child) = self.child_of(tip)
        {
            chain.push(child);
            tip = child;
        }
        chain
    }

    /// The block built on `slot`. On a fork there are two, and we take the earlier one.
    fn child_of(&self, slot: u64) -> Option<u64> {
        self.blocks
            .range(slot + 1..)
            .find(|(_, block)| block.parent_slot == slot)
            .map(|(&child, _)| child)
    }

    fn oldest_kept_slot(&self) -> u64 {
        let keep = MAX_SNAPSHOT_LAG + self.length as u64 * 2;
        let by_age = self.newest_slot().unwrap_or(0).saturating_sub(keep);
        by_age.max(self.after_last_run)
    }

    /// A snapshot slot is of use while the block right after it can still be kept.
    fn oldest_snapshot_slot(&self) -> u64 {
        self.oldest_kept_slot().saturating_sub(1)
    }

    /// Drop blocks and snapshot slots too old to end up in a run, so memory stays bounded.
    fn drop_old(&mut self) {
        let oldest = self.oldest_kept_slot();
        self.blocks = self.blocks.split_off(&oldest);
        self.snapshot_slots = self.snapshot_slots.split_off(&self.oldest_snapshot_slot());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::BlockKeys;

    fn block(slot: u64, parent_slot: u64) -> Block {
        Block {
            slot,
            parent_slot,
            shreds: Vec::new(),
            votes: HashMap::new(),
            keys: BlockKeys::default(),
            recovered_shreds: 0,
        }
    }

    /// The snapshot slot and block slots of a run.
    fn slots(run: Option<Run>) -> Option<(u64, Vec<u64>)> {
        run.map(|run| {
            let blocks = run.blocks.iter().map(|block| block.slot).collect();
            (run.snapshot_slot, blocks)
        })
    }

    #[test]
    fn snapshot_slots_are_refused_until_we_hold_a_block() {
        let mut collector = RunCollector::new(3);
        assert!(!collector.add_snapshot_slot(20));
        collector.push(block(21, 20));
        assert!(collector.add_snapshot_slot(20));
    }

    #[test]
    fn the_bank_hash_of_a_block_is_the_one_most_votes_name() {
        let (real, minority) = (Hash::new_unique(), Hash::new_unique());
        let mut second = block(2, 1);
        second.votes = HashMap::from([((1, real), 40), ((1, minority), 3)]);
        let mut third = block(3, 2);
        third.votes = HashMap::from([((1, real), 25), ((2, real), 50)]);
        let run = Run {
            snapshot_slot: 0,
            blocks: vec![block(1, 0), second, third],
        };

        assert_eq!(run.bank_hash(1), Some(real));
        assert_eq!(run.bank_hash(2), Some(real));
        // Nothing in the run votes on the last block yet.
        assert_eq!(run.bank_hash(3), None);
    }

    #[test]
    fn no_run_without_a_snapshot_slot() {
        let mut collector = RunCollector::new(3);
        for slot in 1..=10 {
            collector.push(block(slot, slot - 1));
        }
        assert_eq!(slots(collector.take_run()), None);
    }

    #[test]
    fn a_snapshot_announced_late_uses_blocks_we_already_hold() {
        let mut collector = RunCollector::new(3);
        for slot in 1..=50 {
            collector.push(block(slot, slot - 1));
        }
        // The chain is at slot 50 when a peer announces a snapshot of slot 20.
        assert!(collector.add_snapshot_slot(20));
        assert_eq!(slots(collector.take_run()), Some((20, vec![21, 22, 23])));
    }

    #[test]
    fn a_snapshot_announced_early_waits_for_its_blocks() {
        let mut collector = RunCollector::new(3);
        collector.push(block(20, 19));
        collector.add_snapshot_slot(20);
        collector.push(block(21, 20));
        collector.push(block(22, 21));
        assert_eq!(slots(collector.take_run()), None);
        collector.push(block(23, 22));
        assert_eq!(slots(collector.take_run()), Some((20, vec![21, 22, 23])));
    }

    #[test]
    fn a_slot_without_a_block_does_not_break_the_run() {
        let mut collector = RunCollector::new(3);
        collector.push(block(10, 9));
        collector.add_snapshot_slot(10);
        // Slots 11 and 13 had no block.
        collector.push(block(12, 10));
        collector.push(block(14, 12));
        collector.push(block(15, 14));
        assert_eq!(slots(collector.take_run()), Some((10, vec![12, 14, 15])));
    }

    #[test]
    fn blocks_can_arrive_in_any_order() {
        let mut collector = RunCollector::new(3);
        collector.push(block(3, 2));
        collector.add_snapshot_slot(0);
        collector.push(block(1, 0));
        collector.push(block(2, 1));
        assert_eq!(slots(collector.take_run()), Some((0, vec![1, 2, 3])));
    }

    #[test]
    fn a_missing_block_breaks_the_run_and_a_later_snapshot_takes_over() {
        let mut collector = RunCollector::new(3);
        collector.push(block(1, 0));
        collector.add_snapshot_slot(0);
        collector.push(block(2, 1));
        // Block 3 never arrives.
        collector.push(block(4, 3));
        collector.push(block(5, 4));
        collector.push(block(6, 5));
        collector.push(block(7, 6));
        assert_eq!(slots(collector.take_run()), None);

        collector.add_snapshot_slot(4);
        assert_eq!(slots(collector.take_run()), Some((4, vec![5, 6, 7])));
    }

    #[test]
    fn a_block_is_never_in_two_runs() {
        let mut collector = RunCollector::new(2);
        for slot in 1..=4 {
            collector.push(block(slot, slot - 1));
        }
        collector.add_snapshot_slot(0);
        collector.add_snapshot_slot(1);
        assert_eq!(slots(collector.take_run()), Some((0, vec![1, 2])));
        // Snapshot slot 1 is inside the run we just took, so it is gone too.
        assert_eq!(slots(collector.take_run()), None);
        // Gossip keeps listing old snapshots. They must not come back as new.
        assert!(!collector.add_snapshot_slot(0));
        assert!(!collector.add_snapshot_slot(1));
        assert!(collector.add_snapshot_slot(2));
    }

    #[test]
    fn old_blocks_and_snapshot_slots_are_dropped() {
        let mut collector = RunCollector::new(3);
        collector.push(block(1, 0));
        collector.add_snapshot_slot(0);
        collector.push(block(2, 1));
        // The chain jumps far ahead.
        collector.push(block(10_000, 9_999));
        assert_eq!(collector.blocks.len(), 1);
        assert!(collector.snapshot_slots.is_empty());
        // A snapshot of a slot that old is refused.
        assert!(!collector.add_snapshot_slot(5));
    }
}
