//! Listens to every account Agave writes during replay.
//!
//! An account the blocks write must be in the mini snapshot, or the bank hash
//! cannot match. Some of those accounts are named by no transaction, so ingest
//! can miss them. Agave tells us about every write, so we don't have to guess:
//! anything written that the mini snapshot did not hold is a candidate.

use std::{collections::HashSet, sync::Mutex};

use solana_account::AccountSharedData;
use solana_accounts_db::accounts_update_notifier_interface::{
    AccountForGeyser, AccountsUpdateNotifierInterface,
};
use solana_pubkey::Pubkey;
use solana_transaction::sanitized::SanitizedTransaction;

/// Remembers the key of every account written after the snapshot slot.
#[derive(Debug)]
pub struct WriteRecorder {
    snapshot_slot: u64,
    written: Mutex<HashSet<Pubkey>>,
}

impl WriteRecorder {
    pub fn new(snapshot_slot: u64) -> Self {
        Self {
            snapshot_slot,
            written: Mutex::default(),
        }
    }

    /// Every account written so far.
    pub fn written(&self) -> HashSet<Pubkey> {
        self.written.lock().unwrap().clone()
    }
}

impl AccountsUpdateNotifierInterface for WriteRecorder {
    /// Loading the snapshot itself is not reported. Those accounts we already have.
    fn snapshot_notifications_enabled(&self) -> bool {
        false
    }

    fn notify_account_update(
        &self,
        slot: u64,
        _bank_id: u64,
        _account: &AccountSharedData,
        _transaction: &Option<&SanitizedTransaction>,
        pubkey: &Pubkey,
        _write_version: u64,
    ) {
        if slot > self.snapshot_slot {
            self.written.lock().unwrap().insert(*pubkey);
        }
    }

    fn notify_account_restore_from_snapshot(
        &self,
        _slot: u64,
        _write_version: u64,
        _account: &AccountForGeyser<'_>,
    ) {
    }

    fn notify_end_of_restore_from_snapshot(&self) {}
}
