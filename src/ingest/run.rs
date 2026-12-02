use std::collections::{BTreeMap, BTreeSet};

use super::Block;

/// How many slots late a peer may announce a snapshot.
const MAX_SNAPSHOT_LAG: u64 = 300;

#[derive(Debug)]
pub struct Run {
    pub snapshot_slot: u64,
    /// Oldest first.
    pub blocks: Vec<Block>,
}

/// Keeps recent blocks until a snapshot slot has enough linked after it.
///
/// Snapshots are announced late, so blocks are kept before we know which is theirs.
/// A slot with no block doesn't break a run. A block we missed does.
pub struct RunCollector {
    length: usize,
    blocks: BTreeMap<u64, Block>,
    snapshot_slots: BTreeSet<u64>,
    /// Older slots are of no use.
    after_last_run: u64,
}

impl RunCollector {
    /// A length of 0 counts as 1.
    pub fn new(length: usize) -> Self {
        Self {
            length: length.max(1),
            blocks: BTreeMap::new(),
            snapshot_slots: BTreeSet::new(),
            after_last_run: 0,
        }
    }

    /// Blocks can come in any order.
    pub fn push(&mut self, block: Block) {
        self.blocks.entry(block.slot).or_insert(block);
        self.drop_old();
    }

    /// A peer offers this snapshot. False if known or too old.
    pub fn add_snapshot_slot(&mut self, slot: u64) -> bool {
        self.wants_snapshot_slot(slot) && self.snapshot_slots.insert(slot)
    }

    /// Is this snapshot new and recent enough?
    fn wants_snapshot_slot(&self, slot: u64) -> bool {
        // Without a block we can't tell what is too old.
        !self.blocks.is_empty()
            && slot >= self.oldest_snapshot_slot()
            && !self.snapshot_slots.contains(&slot)
    }

    pub fn newest_slot(&self) -> Option<u64> {
        self.blocks.keys().next_back().copied()
    }

    /// Take a run if one is ready.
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

        // A later run can't use anything older.
        self.after_last_run = blocks.last()?.slot + 1;
        self.drop_old();
        Some(Run {
            snapshot_slot,
            blocks,
        })
    }

    /// At most `length` slots, oldest first.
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

    /// On a fork, the earlier block.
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

    fn oldest_snapshot_slot(&self) -> u64 {
        self.oldest_kept_slot().saturating_sub(1)
    }

    /// Keeps memory bounded.
    fn drop_old(&mut self) {
        let oldest = self.oldest_kept_slot();
        self.blocks = self.blocks.split_off(&oldest);
        self.snapshot_slots = self.snapshot_slots.split_off(&self.oldest_snapshot_slot());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::keys::BlockKeys;

    fn block(slot: u64, parent_slot: u64) -> Block {
        Block {
            slot,
            parent_slot,
            shreds: Vec::new(),
            keys: BlockKeys::default(),
            recovered_shreds: 0,
        }
    }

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
        // Slot 20's snapshot is announced at slot 50.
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
        // Snapshot slot 1 is inside the run just taken.
        assert_eq!(slots(collector.take_run()), None);
        // Gossip repeats old snapshots. They must not come back.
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
        collector.push(block(10_000, 9_999));
        assert_eq!(collector.blocks.len(), 1);
        assert!(collector.snapshot_slots.is_empty());
        assert!(!collector.add_snapshot_slot(5));
    }
}
