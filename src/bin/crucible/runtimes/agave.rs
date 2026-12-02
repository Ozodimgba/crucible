//! Replays blocks in Agave, inside this program.

use std::{collections::HashSet, sync::Arc, time::Instant};

use crucible::{
    format::{
        block::{DeshredError, footer_bank_hash},
        blocks_dir::BlocksDir,
    },
    replay::{WriteRecorder, accounts_not_held, load_bank, load_genesis, replay_blocks},
};
use solana_pubkey::Pubkey;

use crate::MainError;

/// Replay blocks. Agave stops at the first bad one.
pub fn replay(blocks_dir: &BlocksDir) -> Result<(), MainError> {
    let genesis = load_genesis(
        &blocks_dir.genesis_archive(),
        &blocks_dir.unpacked_genesis(),
    )?;
    let snapshot = blocks_dir.snapshot_path()?;
    let slots = blocks_dir.block_slots()?;
    if slots.is_empty() {
        return Err("there are no blocks to replay".into());
    }
    let work_dir = blocks_dir.clear_work_dir()?;

    println!("loading {}", snapshot.display());
    let started = Instant::now();
    let writes = Arc::new(WriteRecorder::new(blocks_dir.snapshot()?.slot));
    let bank = load_bank(&snapshot, &genesis, &work_dir, Some(writes.clone()))?;
    println!(
        "loaded in {:?}: bank at slot {}, bank hash {}",
        started.elapsed(),
        bank.slot(),
        bank.hash()
    );

    let shreds: Vec<_> = slots
        .iter()
        .map(|&slot| blocks_dir.read_block_shreds(slot))
        .collect::<Result<_, _>>()?;

    // Replay stops at the first bad block, so check every block up front.
    let not_held = accounts_not_held(&bank, &shreds)?;

    // The chain's own bank hashes.
    let chain_hashes = shreds
        .iter()
        .map(footer_bank_hash)
        .collect::<Result<Vec<_>, DeshredError>>()?;

    let started = Instant::now();
    let replayed = replay_blocks(bank, &genesis, shreds, &work_dir)?;
    let mut matched = 0;
    for (block, chain_hash) in replayed.iter().zip(&chain_hashes) {
        let verdict = match *chain_hash {
            Some(real) if real == block.bank_hash => {
                matched += 1;
                "matches the chain".to_string()
            }
            Some(real) => format!("DIFFERS, the chain has {real}"),
            None => "the chain's hash is unknown".to_string(),
        };
        println!(
            "slot {}: {} transactions, bank hash {}, {verdict}",
            block.slot, block.transactions, block.bank_hash
        );
    }
    for slot in &slots[replayed.len()..] {
        println!("slot {slot}: not replayed");
    }
    println!(
        "replayed {} of {} blocks in {:?}. {matched} match the chain.",
        replayed.len(),
        slots.len(),
        started.elapsed()
    );

    if matched == slots.len() {
        return Ok(());
    }

    // These are either created by the blocks or missing. add-accounts tells which.
    for (slot, keys) in &not_held {
        println!(
            "slot {slot}: touches {} accounts the mini snapshot does not hold",
            keys.len()
        );
    }
    let mut held = HashSet::new();
    blocks_dir.read_accounts(|account| {
        held.insert(account.key);
    })?;
    let mut to_check: HashSet<Pubkey> = not_held.into_values().flatten().collect();
    to_check.extend(
        writes
            .written()
            .into_iter()
            .filter(|key| !held.contains(key)),
    );
    let list = blocks_dir.write_not_held(&to_check)?;
    println!(
        "{} accounts touched by the blocks are not in the mini snapshot. Listed in {}, \
         and add-accounts checks each against the snapshot.",
        to_check.len(),
        list.display()
    );
    Ok(())
}
