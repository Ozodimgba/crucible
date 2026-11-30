//! The command line. Each command is one function here, except live ingest,
//! which is in `live.rs` and only built with the `chainsmoker` feature.

use std::{
    collections::HashSet,
    io::Read,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use crucible::{
    ingest::{
        AccountSet, Count, DeshredError, Download, FilterTally, KeyList, StoredAccount,
        append_accounts, download, footer_bank_hash, held_keys, keep, read_archive,
        read_block_shreds, read_run_list, save_snapshot_file, snapshot_name,
        write_snapshot_archive,
    },
    replay::{
        WriteRecorder, accounts_not_held, find_snapshot, load_bank, load_genesis, replay_blocks,
    },
};
use solana_pubkey::Pubkey;

#[cfg(feature = "chainsmoker")]
mod live;

const USAGE: &str = "usage:
  crucible ingest <bind-ip> [mainnet|testnet] [run-length]
      Make a run from the chain: collect blocks that follow a snapshot,
      then read that snapshot and keep the accounts the blocks need.
      Only there when built with the chainsmoker feature, which is on by
      default. Skip it if you bring your own snapshot and blocks.
  crucible replay <folder>
      Load the mini snapshot in a folder and replay its blocks through
      Agave. Needs no network.
  crucible add-accounts <folder> <archive> [archive...]
      Add accounts a folder is missing, reading only the given snapshot
      archives (addresses or files).
  crucible read-snapshot <url> [url...]
      Stream snapshot archives and report what would be kept from them.
  Put --max-mb <megabytes> anywhere to stop each download early.
  Put --out <folder> anywhere to choose where live ingest writes.";

/// How often a download prints how far it is.
const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);
const MEGABYTE: u64 = 1_000_000;
/// Where replay lists accounts the blocks touch that the mini snapshot does not hold.
const NOT_HELD: &str = "not-held.txt";

type MainError = Box<dyn std::error::Error>;

fn main() -> Result<(), MainError> {
    agave_logger::setup_with_default(
        "crucible=info,chainsmoker=info,solana_gossip=warn,solana_metrics=error",
    );
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    // Every download stops at this many bytes.
    let limit = match take_flag(&mut args, "--max-mb")? {
        Some(megabytes) => megabytes.parse::<u64>()? * MEGABYTE,
        None => u64::MAX,
    };
    #[cfg(feature = "chainsmoker")]
    let out = take_flag(&mut args, "--out")?.unwrap_or_else(|| live::DEFAULT_OUT_DIR.to_string());
    match Command::parse(args)? {
        #[cfg(feature = "chainsmoker")]
        Command::Live(live) => live::run(live, limit, Path::new(&out)),
        Command::ReadSnapshot(urls) => read_snapshot(&urls, limit),
        Command::Replay(dir) => replay(Path::new(&dir)),
        Command::AddAccounts(dir, sources) => add_accounts(Path::new(&dir), &sources, limit),
    }
}

enum Command {
    #[cfg(feature = "chainsmoker")]
    Live(live::Args),
    /// The archives to read.
    ReadSnapshot(Vec<String>),
    /// The run's folder.
    Replay(String),
    /// The run's folder, and the snapshot's archives: addresses or files.
    AddAccounts(String, Vec<String>),
}

impl Command {
    /// Read the command from the arguments left after the flags were taken out.
    fn parse(args: Vec<String>) -> Result<Self, MainError> {
        let mut args = args.into_iter();
        let first = args.next().ok_or(USAGE)?;
        if first == "add-accounts" {
            let dir = args.next().ok_or(USAGE)?;
            let sources: Vec<String> = args.collect();
            if sources.is_empty() {
                return Err(USAGE.into());
            }
            return Ok(Self::AddAccounts(dir, sources));
        }
        if first == "replay" {
            let dir = args.next().ok_or(USAGE)?;
            return Ok(Self::Replay(dir));
        }
        if first == "read-snapshot" {
            let urls: Vec<String> = args.collect();
            if urls.is_empty() {
                return Err(USAGE.into());
            }
            return Ok(Self::ReadSnapshot(urls));
        }

        #[cfg(feature = "chainsmoker")]
        if first == "ingest" {
            let bind_ip = args.next().ok_or(USAGE)?;
            return Ok(Self::Live(live::Args::parse(&bind_ip, args)?));
        }
        Err(USAGE.into())
    }
}

/// Take `flag` and the value after it out of the arguments, if it is there.
fn take_flag(args: &mut Vec<String>, flag: &str) -> Result<Option<String>, MainError> {
    let Some(at) = args.iter().position(|arg| arg == flag) else {
        return Ok(None);
    };
    if at + 1 >= args.len() {
        return Err(USAGE.into());
    }
    let value = args.remove(at + 1);
    args.remove(at);
    Ok(Some(value))
}

/// Add the accounts the runtime always needs, and the validators its vote
/// accounts vote for, that a folder does not hold yet. Then pack its mini
/// snapshot again. The blocks are left as they are.
fn add_accounts(dir: &Path, sources: &[String], limit: u64) -> Result<(), MainError> {
    let (held, validators) = held_keys(dir)?;
    let mut wanted = KeyList::runtime_only().keys;
    wanted.extend(validators);
    // Accounts a replay found the blocks touch that the mini snapshot does not hold.
    if let Ok(listed) = std::fs::read_to_string(dir.join(NOT_HELD)) {
        for line in listed.lines().filter(|line| !line.is_empty()) {
            wanted.insert(line.parse()?);
        }
    }
    wanted.retain(|key| !held.contains(key));
    println!("{} accounts to look for", wanted.len());

    let mut found = AccountSet::default();
    for source in sources {
        read_one_archive(
            source,
            open_archive(source)?,
            limit,
            None,
            |slot, account| {
                if wanted.contains(&account.key) {
                    found.offer(slot, &account, true);
                }
            },
        )?;
    }
    for (key, _) in found.accounts() {
        println!("  found {key}");
    }
    // Most runtime keys are feature flags that were never switched on, so most
    // of them are not on chain at all. That is expected.
    println!("found {} of {}", found.len(), wanted.len());
    if found.is_empty() {
        return Ok(());
    }

    append_accounts(dir, &found)?;
    let snapshot = find_snapshot(dir)?;
    let name =
        snapshot_name(&snapshot).ok_or("the mini snapshot's file name is not as expected")?;
    let snapshot = write_snapshot_archive(dir, name)?;
    println!("mini snapshot: {}", snapshot.display());
    Ok(())
}

/// Load a run's mini snapshot into an Agave bank and replay its blocks.
/// `dir` is a folder ingest wrote. Nothing here uses the network.
fn replay(dir: &Path) -> Result<(), MainError> {
    let genesis = load_genesis(dir)?;
    let snapshot = find_snapshot(dir)?;
    // Agave's working files from an earlier replay would get in the way. Only
    // replay writes here, so it is safe to clear.
    let work_dir = dir.join("work");
    if work_dir.exists() {
        std::fs::remove_dir_all(&work_dir)?;
    }

    println!("loading {}", snapshot.display());
    let started = Instant::now();
    let (snapshot_slot, blocks) = read_run_list(dir)?;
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
        .map(|block| read_block_shreds(dir, block.slot))
        .collect::<Result<_, _>>()?;

    // Before running anything, note every account any block will touch that the
    // mini snapshot does not hold. Replay stops at the first bad block, so this
    // is the only way to see what all of them need in one go. It is only shown
    // if a block fails: on a good run these are just accounts the blocks create.
    let not_held = accounts_not_held(&bank, &shreds)?;

    // The chain's own bank hash for each block. The leader puts it in the
    // block's footer.
    let chain_hashes = shreds
        .iter()
        .map(|shreds| footer_bank_hash(shreds))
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
    // Agave stops at a block whose hash differs, so the rest are not replayed.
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

    // A block failed. Add what Agave reported writing to the list from before,
    // to catch anything that missed. Every one of these either is created by the
    // blocks, or is missing and broke a bank hash. add-accounts reads the
    // snapshot to tell which.
    for (slot, keys) in &not_held {
        println!(
            "slot {slot}: touches {} accounts the mini snapshot does not hold",
            keys.len()
        );
    }
    let (held, _) = held_keys(dir)?;
    let mut to_check: HashSet<Pubkey> = not_held.into_values().flatten().collect();
    to_check.extend(
        writes
            .written()
            .into_iter()
            .filter(|key| !held.contains(key)),
    );
    let mut lines: Vec<String> = to_check.iter().map(ToString::to_string).collect();
    lines.sort();
    std::fs::write(dir.join(NOT_HELD), lines.join("\n"))?;
    println!(
        "{} accounts touched by the blocks are not in the mini snapshot. Listed in {}, \
         and add-accounts checks each against the snapshot.",
        lines.len(),
        dir.join(NOT_HELD).display()
    );
    Ok(())
}

/// Open an archive that is either on a peer or in a file of ours.
fn open_archive(source: &str) -> Result<Download, MainError> {
    if source.starts_with("http") {
        return Ok(download(source)?);
    }
    let file = std::fs::File::open(source)?;
    Ok(Download {
        size: Some(file.metadata()?.len()),
        bytes: Box::new(file),
    })
}

/// Stream snapshot archives given by address, with only the runtime's keys as the key list.
fn read_snapshot(urls: &[String], limit: u64) -> Result<(), MainError> {
    let key_list = KeyList::runtime_only();
    let mut tally = FilterTally::default();
    let mut kept = AccountSet::default();
    for url in urls {
        read_one_archive(url, download(url)?, limit, None, |slot, account| {
            let reason = keep(&account, &key_list.keys);
            tally.add(&account, reason);
            kept.offer(slot, &account, reason.is_some());
        })?;
    }
    print_kept(&tally, &kept);
    Ok(())
}

/// Stream one archive and hand every account in it to `visit`, with the slot
/// it was written in. Stops early at `limit` bytes.
///
/// With `save_files_to`, the archive's files that are not accounts are saved there.
fn read_one_archive(
    url: &str,
    archive: Download,
    limit: u64,
    save_files_to: Option<&Path>,
    mut visit: impl FnMut(u64, StoredAccount),
) -> Result<(), MainError> {
    println!("reading {url}");
    let started = Instant::now();
    let mut accounts: u64 = 0;
    let mut reader = ProgressReader::new(archive.bytes.take(limit), archive.size);
    let result = read_archive(
        &mut reader,
        |slot, account| {
            accounts += 1;
            visit(slot, account);
        },
        |path, file| match save_files_to {
            Some(dir) => save_snapshot_file(dir, path, file),
            None => Ok(()),
        },
    );
    match result {
        Ok(_) => println!("  done in {:?}: {accounts} accounts", started.elapsed()),
        // Cutting the download short ends the archive in the middle. That is expected.
        Err(_) if reader.read >= limit => println!(
            "  stopped at the limit after {:?}: {accounts} accounts",
            started.elapsed()
        ),
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

/// Passes a download through, and prints how far it is every few seconds.
struct ProgressReader<R> {
    inner: R,
    total: Option<u64>,
    read: u64,
    started: Instant,
    last_print: Instant,
}

impl<R> ProgressReader<R> {
    fn new(inner: R, total: Option<u64>) -> Self {
        Self {
            inner,
            total,
            read: 0,
            started: Instant::now(),
            last_print: Instant::now(),
        }
    }
}

impl<R: Read> Read for ProgressReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let count = self.inner.read(buffer)?;
        self.read += count as u64;
        if self.last_print.elapsed() >= PROGRESS_INTERVAL {
            self.last_print = Instant::now();
            let megabytes = self.read / MEGABYTE;
            let speed = megabytes as f64 / self.started.elapsed().as_secs_f64();
            match self.total {
                Some(total) => {
                    println!("  {megabytes} of {} MB, {speed:.0} MB/s", total / MEGABYTE)
                }
                None => println!("  {megabytes} MB, {speed:.0} MB/s"),
            }
        }
        Ok(count)
    }
}

fn print_kept(tally: &FilterTally, kept: &AccountSet) {
    println!("kept, counting every copy:");
    print_count("on the key list", tally.listed);
    print_count("programs", tally.programs);
    print_count("program code", tally.program_code);
    print_count("needed to work out other keys", tally.key_sources);
    print_count("stake and vote accounts", tally.stake_and_vote);
    println!("dropped:");
    print_count("everything else", tally.dropped);
    println!(
        "held, newest copy of each: {} accounts, {} MB of data. {} closed accounts remembered.",
        kept.len(),
        kept.data_bytes() / MEGABYTE,
        kept.closed()
    );
}

fn print_count(label: &str, count: Count) {
    println!(
        "  {label}: {} accounts, {} MB of data",
        count.accounts,
        count.data_bytes / MEGABYTE
    );
}
