//! The command line.

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use crucible::format::blocks_dir::BlocksDir;

use runtimes::Runtime;

#[cfg(feature = "ingest")]
mod archives;
#[cfg(feature = "chainsmoker")]
mod live;
mod runtimes;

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
    /// Collect blocks from the chain, and the mini snapshot they start from.
    #[cfg(feature = "chainsmoker")]
    Ingest(live::Args),
    /// Replay blocks. Agave needs no network.
    Replay {
        /// Where the blocks are.
        blocks: PathBuf,
        /// Who replays them.
        #[arg(long, value_enum, default_value = "agave")]
        runtime: Runtime,
    },
    /// Export blocks for Firedancer and Mithril to replay.
    ExportShredcap {
        /// Where the blocks are.
        blocks: PathBuf,
    },
    /// Add accounts the mini snapshot is missing.
    #[cfg(feature = "ingest")]
    AddAccounts {
        /// Where the blocks are.
        blocks: PathBuf,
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
        Command::Replay { blocks, runtime } => runtime.replay(&BlocksDir::new(blocks)),
        Command::ExportShredcap { blocks } => runtimes::export_shredcap(&BlocksDir::new(blocks)),
        #[cfg(feature = "ingest")]
        Command::AddAccounts {
            blocks,
            archives,
            limit,
        } => archives::add_accounts(&BlocksDir::new(blocks), &limit.sources(archives)),
        #[cfg(feature = "ingest")]
        Command::ReadSnapshot { archives, limit } => {
            archives::read_snapshot(&limit.sources(archives))
        }
    }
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
    fn replay_takes_one_path_and_a_runtime() {
        assert!(matches!(
            parse("crucible replay dir"),
            Ok(Command::Replay { blocks, runtime: Runtime::Agave }) if blocks == Path::new("dir")
        ));
        assert!(matches!(
            parse("crucible replay dir --runtime firedancer"),
            Ok(Command::Replay {
                runtime: Runtime::Firedancer,
                ..
            })
        ));
        assert!(matches!(
            parse("crucible replay dir --runtime mithril"),
            Ok(Command::Replay {
                runtime: Runtime::Mithril,
                ..
            })
        ));
        assert!(parse("crucible replay dir --runtime other").is_err());
        assert!(parse("crucible replay").is_err());
        assert!(parse("crucible replay dir --max-mb 5").is_err());
        assert!(parse("crucible").is_err());
    }

    #[test]
    fn export_shredcap_takes_one_path() {
        assert!(matches!(
            parse("crucible export-shredcap dir"),
            Ok(Command::ExportShredcap { blocks }) if blocks == Path::new("dir")
        ));
        assert!(parse("crucible export-shredcap").is_err());
    }

    #[cfg(feature = "ingest")]
    #[test]
    fn archives_are_addresses_or_files() {
        let Ok(Command::AddAccounts {
            blocks,
            archives,
            limit,
        }) = parse("crucible add-accounts dir http://peer/a.tar.zst b.tar.zst --max-mb 5")
        else {
            panic!("should parse");
        };
        assert_eq!(blocks, Path::new("dir"));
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
