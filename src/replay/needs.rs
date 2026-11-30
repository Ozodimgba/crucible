//! Works out every account the blocks will touch, before running them.
//!
//! Replay stops at the first block whose bank hash differs, so it can't show
//! what the later blocks need. This works it out for all of them at once,
//! from the blocks themselves and the loaded bank:
//! - every key a transaction names, including through lookup tables, which
//!   are read from the bank as it was at the snapshot.
//! - each block's leader, who is paid its fees.
//!
//! Accounts the runtime reads by a fixed address are not here. Ingest always
//! keeps those.

use std::collections::{BTreeMap, HashSet};

use solana_account::ReadableAccount;
use solana_ledger::{leader_schedule_cache::LeaderScheduleCache, shred::Shred};
use solana_pubkey::Pubkey;
use solana_runtime::bank::Bank;

use super::ReplayError;
use crate::ingest::{BlockKeys, read_entries, resolve_pending_with};

/// What each block touches that the bank does not hold, by slot.
///
/// An account can be missing for two reasons: the block creates it, which is
/// fine, or ingest failed to keep it. Only reading the snapshot tells them
/// apart, which is what `add-accounts` does.
pub fn accounts_not_held(
    bank: &Bank,
    blocks: &[Vec<Shred>],
) -> Result<BTreeMap<u64, HashSet<Pubkey>>, ReplayError> {
    let leaders = LeaderScheduleCache::new_from_bank(bank);
    let table_data = |key: &Pubkey| bank.get_account(key).map(|account| account.data().to_vec());
    let mut not_held = BTreeMap::new();
    for shreds in blocks {
        let Some(slot) = shreds.first().map(Shred::slot) else {
            continue;
        };
        let entries =
            read_entries(shreds).map_err(|e| ReplayError::Replay(format!("slot {slot}: {e}")))?;
        let keys = BlockKeys::collect(&entries);
        let mut touched = keys.keys;
        touched.extend(resolve_pending_with(&keys.pending, table_data).keys);
        touched.extend(
            leaders
                .slot_leader_at(slot, Some(bank))
                .map(|leader| leader.id),
        );
        touched.retain(|key| bank.get_account(key).is_none());
        not_held.insert(slot, touched);
    }
    Ok(not_held)
}
