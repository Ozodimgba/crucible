//! The command line, and the replay command.

use std::{collections::HashSet, path::PathBuf, sync::Arc, time::Instant};

use clap::{Parser, Subcommand};
use crucible::{
    format::{
        block::{DeshredError, footer_bank_hash},
        folder::{RunFolder, RunList},
    },
    replay::{WriteRecorder, accounts_not_held, load_bank, load_genesis, replay_blocks},
};
use solana_pubkey::Pubkey;

#[cfg(feature = "ingest")]
mod archives;
#[cfg(feature = "chainsmoker")]
mod live;

#[cfg(feature = "ingest")]
const MEGABYTE: u64 = 1_000_000;
type MainError = Box<dyn std::error::Error>;

/// A replay harness for Solana's Agave runtime.
#[derive(Debug, Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Make a run folder from the chain.
    #[cfg(feature = "chainsmoker")]
    Ingest(live::Args),
    /// Replay a folder's blocks through Agave. Needs no network.
    Replay {
        /// The run folder.
        folder: PathBuf,
    },
    /// Add accounts a folder is missing.
    #[cfg(feature = "ingest")]
    AddAccounts {
        /// The run folder.
        folder: PathBuf,
        /// The snapshot's archives: addresses or files.
        #[arg(required = true)]
        archives: Vec<archives::Location>,
        #[command(flatten)]
        limit: archives::Limit,
    },
    /// Report what would be kept from snapshot archives.
    #[cfg(feature = "ingest")]
    ReadSnapshot {
        /// The archives: addresses or files.
        #[arg(required = true)]
        archives: Vec<archives::Location>,
        #[command(flatten)]
        limit: archives::Limit,
    },
}

fn main() -> Result<(), MainError> {
    agave_logger::setup_with_default(
        "crucible=info,chainsmoker=info,solana_gossip=warn,solana_metrics=error",
    );
    match Cli::parse().command {
        #[cfg(feature = "chainsmoker")]
        Command::Ingest(args) => live::run(args),
        Command::Replay { folder } => replay(&RunFolder::new(folder)),
        #[cfg(feature = "ingest")]
        Command::AddAccounts {
            folder,
            archives,
            limit,
        } => archives::add_accounts(&RunFolder::new(folder), &limit.sources(archives)),
        #[cfg(feature = "ingest")]
        Command::ReadSnapshot { archives, limit } => {
            archives::read_snapshot(&limit.sources(archives))
        }
    }
}

fn replay(folder: &RunFolder) -> Result<(), MainError> {
    let genesis = load_genesis(&folder.genesis_archive(), &folder.unpacked_genesis())?;
    let snapshot = folder.path().join(folder.snapshot()?.file_name());
    let work_dir = folder.clear_work_dir()?;

    println!("loading {}", snapshot.display());
    let started = Instant::now();
    let RunList {
        snapshot_slot,
        blocks,
    } = folder.read_run_list()?;
    let writes = Arc::new(WriteRecorder::new(snapshot_slot));
    let bank = load_bank(&snapshot, &genesis, &work_dir, Some(writes.clone()))?;
    println!(
        "loaded in {:?}: bank at slot {}, bank hash {}",
        started.elapsed(),
        bank.slot(),
        bank.hash()
    );

    let shreds: Vec<_> = blocks
        .iter()
        .map(|block| folder.read_block_shreds(block.slot))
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
    for listed in &blocks[replayed.len()..] {
        println!("slot {}: not replayed", listed.slot);
    }
    println!(
        "replayed {} of {} blocks in {:?}. {matched} match the chain.",
        replayed.len(),
        blocks.len(),
        started.elapsed()
    );

    if matched == blocks.len() {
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
    folder.read_accounts(|account| {
        held.insert(account.key);
    })?;
    let mut to_check: HashSet<Pubkey> = not_held.into_values().flatten().collect();
    to_check.extend(
        writes
            .written()
            .into_iter()
            .filter(|key| !held.contains(key)),
    );
    let list = folder.write_not_held(&to_check)?;
    println!(
        "{} accounts touched by the blocks are not in the mini snapshot. Listed in {}, \
         and add-accounts checks each against the snapshot.",
        to_check.len(),
        list.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    fn parse(line: &str) -> Result<Command, clap::Error> {
        Cli::try_parse_from(line.split_whitespace()).map(|cli| cli.command)
    }

    #[test]
    fn the_command_line_is_well_formed() {
        <Cli as clap::CommandFactory>::command().debug_assert();
    }

    #[test]
    fn replay_takes_one_folder_and_nothing_else() {
        assert!(matches!(
            parse("crucible replay dir"),
            Ok(Command::Replay { folder }) if folder == Path::new("dir")
        ));
        assert!(parse("crucible replay").is_err());
        assert!(parse("crucible replay dir --max-mb 5").is_err());
        assert!(parse("crucible").is_err());
    }

    #[cfg(feature = "ingest")]
    #[test]
    fn archives_are_addresses_or_files() {
        let Ok(Command::AddAccounts {
            folder,
            archives,
            limit,
        }) = parse("crucible add-accounts dir http://peer/a.tar.zst b.tar.zst --max-mb 5")
        else {
            panic!("should parse");
        };
        assert_eq!(folder, Path::new("dir"));
        assert!(matches!(
            archives[..],
            [archives::Location::Url(_), archives::Location::File(_)]
        ));
        assert_eq!(limit.bytes(), Some(5 * MEGABYTE));
        assert!(parse("crucible add-accounts dir").is_err());
        assert!(parse("crucible read-snapshot").is_err());
    }

    #[cfg(feature = "chainsmoker")]
    #[test]
    fn ingest_works_with_and_without_its_optional_arguments() {
        assert!(parse("crucible ingest 10.0.0.1").is_ok());
        assert!(parse("crucible ingest 10.0.0.1 mainnet 8 --max-mb 500 --out dir").is_ok());
        assert!(parse("crucible ingest 10.0.0.1 testnet").is_ok());
        assert!(parse("crucible ingest 10.0.0.1 devnet").is_err());
        assert!(parse("crucible ingest not-an-address").is_err());
    }
}
