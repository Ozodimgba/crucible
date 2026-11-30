use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    io::Read,
    net::{IpAddr, SocketAddr, TcpStream, UdpSocket},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use chainsmoker::{
    Keypair, Network, Shred,
    gossip::{GossipNode, fetch_shred_version, resolve_entrypoints},
    output::PluginRunner,
    shred::spawn_shred_receiver,
};
use crucible::ingest::{
    AccountSet, BlockIngest, Count, DeshredError, Download, FilterTally, KeyList, PendingKeys, Run,
    RunCollector, SnapshotArchive, SnapshotOffer, StoredAccount, Want, append_accounts,
    chainsmoker::{IngestEvent, IngestPlugin, repair_peers, snapshot_offers},
    download, footer_bank_hash, held_keys, keep, read_archive, read_block_shreds, read_run_list,
    resolve_pending, save_snapshot_file, snapshot_name, write_run, write_snapshot_archive,
};

use crucible::replay::{
    GENESIS_ARCHIVE, WriteRecorder, accounts_not_held, find_snapshot, load_bank, load_genesis,
    replay_blocks,
};

use crate::repair_io::Repair;

mod repair_io;

use solana_pubkey::Pubkey;

const USAGE: &str = "usage:
  crucible <bind-ip> [mainnet|testnet] [run-length]
      Collect a run of blocks that follows a snapshot, then read that
      snapshot and keep the accounts the run needs.
  crucible replay <folder>
      Load the mini snapshot in a folder the first command wrote, and
      replay its blocks through Agave. Needs no network.
  crucible add-accounts <folder> <archive> [archive...]
      Add the runtime accounts and validator accounts a folder is missing,
      reading only the given snapshot archives (addresses or files). For
      when what ingest keeps grew after the folder was made.
  crucible read-snapshot <url> [url...]
      Stream snapshot archives and report what would be kept from them.
  Put --max-mb <megabytes> anywhere to stop each download early.
  Put --out <folder> anywhere to choose where results are written.";

const GOSSIP_PORT: u16 = 8000;
const TVU_PORT: u16 = 8001;
const MIN_PEERS: usize = 100;
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(120);
/// How many shreds can wait for ingest before new ones are dropped.
const SHRED_CHANNEL_CAPACITY: usize = 16_384;
/// How many linked blocks make a run, unless the command line says otherwise.
const DEFAULT_RUN_LENGTH: usize = 8;
/// How often to ask gossip which snapshots peers offer.
const SNAPSHOT_POLL_INTERVAL: Duration = Duration::from_secs(5);
/// How often a download prints how far it is.
const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);
/// How long a peer gets to accept a connection when we check whether it answers.
const PEER_CHECK_TIMEOUT: Duration = Duration::from_secs(1);
/// How often to ask gossip again which peers answer repair requests.
const REPAIR_PEERS_REFRESH: Duration = Duration::from_secs(5);
const MEGABYTE: u64 = 1_000_000;
/// Where replay lists accounts the blocks touch that the mini snapshot does not hold.
const NOT_HELD: &str = "not-held.txt";
/// To time a peer, read this much of its download, or for this long, whichever comes first.
const SPEED_SAMPLE_BYTES: usize = 16 * 1024 * 1024;
const SPEED_SAMPLE_TIME: Duration = Duration::from_secs(4);
/// Where results are written, unless the command line says otherwise.
const DEFAULT_OUT_DIR: &str = "crucible-out";

type MainError = Box<dyn std::error::Error + Send + Sync>;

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
    let out = take_flag(&mut args, "--out")?.unwrap_or_else(|| DEFAULT_OUT_DIR.to_string());
    match Command::parse(args)? {
        Command::Live {
            bind_ip,
            network,
            run_length,
        } => run_live(bind_ip, network, run_length, limit, Path::new(&out)),
        Command::ReadSnapshot { urls } => read_snapshot(&urls, limit),
        Command::Replay { dir } => replay(Path::new(&dir)),
        Command::AddAccounts { dir, sources } => add_accounts(Path::new(&dir), &sources, limit),
    }
}

enum Command {
    Live {
        bind_ip: IpAddr,
        network: Network,
        run_length: usize,
    },
    ReadSnapshot {
        urls: Vec<String>,
    },
    Replay {
        /// A folder ingest wrote.
        dir: String,
    },
    AddAccounts {
        /// A folder ingest wrote.
        dir: String,
        /// The snapshot's archives: addresses on a peer, or files of ours.
        sources: Vec<String>,
    },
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
            return Ok(Self::AddAccounts { dir, sources });
        }
        if first == "replay" {
            let dir = args.next().ok_or(USAGE)?;
            return Ok(Self::Replay { dir });
        }
        if first == "read-snapshot" {
            let urls: Vec<String> = args.collect();
            if urls.is_empty() {
                return Err(USAGE.into());
            }
            return Ok(Self::ReadSnapshot { urls });
        }

        let bind_ip = first.parse().map_err(|_| USAGE)?;
        let network = match args.next().as_deref() {
            None | Some("mainnet") => Network::Mainnet,
            Some("testnet") => Network::Testnet,
            Some(other) => return Err(format!("unknown network: {other}").into()),
        };
        let run_length = match args.next() {
            Some(length) => length.parse()?,
            None => DEFAULT_RUN_LENGTH,
        };
        Ok(Self::Live {
            bind_ip,
            network,
            run_length,
        })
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

/// All of ingest, in order:
/// 1. Join the chain and turn its shreds into blocks.
/// 2. Wait for a run of blocks that follows a snapshot, then leave the chain.
/// 3. Read that snapshot and keep the accounts the run needs.
/// 4. Write the blocks and the kept accounts to a folder under `out`.
fn run_live(
    bind_ip: IpAddr,
    network: Network,
    run_length: usize,
    limit: u64,
    out: &Path,
) -> Result<(), MainError> {
    // Peers learn from gossip to send shreds to our TVU port.
    let gossip_socket = UdpSocket::bind((bind_ip, GOSSIP_PORT))?;
    let tvu_socket = UdpSocket::bind((bind_ip, TVU_PORT))?;
    let entrypoints = resolve_entrypoints(network)?;
    let shred_version = fetch_shred_version(&entrypoints, bind_ip)?;
    let keypair = Arc::new(Keypair::new());
    let gossip_node = GossipNode::new(
        Arc::clone(&keypair),
        gossip_socket,
        tvu_socket.local_addr()?,
        &entrypoints,
        shred_version,
    )?;
    gossip_node.wait_for_peers(MIN_PEERS, DISCOVERY_TIMEOUT)?;

    let (plugin, events) = IngestPlugin::new(BlockIngest::default());
    let (shred_tx, shred_rx) = tokio::sync::mpsc::channel(SHRED_CHANNEL_CAPACITY);
    let stop = Arc::new(AtomicBool::new(false));

    // Repair: ask peers for shreds that never arrived. What they send back
    // goes into the same channel as the shreds from the chain.
    let repair = Repair::new(UdpSocket::bind((bind_ip, 0))?, keypair)?;
    let repair_reader = {
        let (repair, shreds, stop) = (Arc::clone(&repair), shred_tx.clone(), Arc::clone(&stop));
        std::thread::spawn(move || repair.read_replies(shreds, &stop))
    };

    let _receiver_thread = spawn_shred_receiver(tvu_socket, shred_tx)?;
    let feeder = {
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || -> Result<(), MainError> {
            tokio::runtime::Runtime::new()?.block_on(feed_plugin(shred_rx, plugin, &stop))
        })
    };

    let cluster_info = &gossip_node.cluster_info;
    // Listing the peers copies thousands of entries, so the list is reused for a while.
    let peers = RefCell::new((Instant::now(), Vec::new()));
    let found = wait_for_run(
        &events,
        run_length,
        || snapshot_offers(cluster_info),
        |wants| {
            let Some(oldest) = wants.iter().map(Want::slot).min() else {
                return;
            };
            let mut peers = peers.borrow_mut();
            if peers.1.is_empty() || peers.0.elapsed() >= REPAIR_PEERS_REFRESH {
                *peers = (Instant::now(), repair_peers(cluster_info, oldest));
            }
            repair.ask(wants, &peers.1);
        },
        || repair.summary(),
    );

    // We have what we need from the chain, so stop taking shreds.
    // Dropping the events lets the ingest thread finish without waiting on us.
    stop.store(true, Ordering::Relaxed);
    drop(events);
    feeder.join().map_err(|_| "feeder thread panicked")??;
    repair_reader.join().map_err(|_| "repair thread panicked")?;
    gossip_node
        .shutdown()
        .map_err(|_| "gossip service thread panicked")?;

    match found {
        Some((run, snapshot)) => ingest_snapshot(&run, snapshot, limit, out),
        None => Ok(()),
    }
}

/// Pass every shred to the ingest plugin until told to stop.
async fn feed_plugin(
    mut shreds: tokio::sync::mpsc::Receiver<Arc<Shred>>,
    plugin: IngestPlugin,
    stop: &AtomicBool,
) -> Result<(), MainError> {
    let mut plugin_runner = PluginRunner::default();
    plugin_runner.add_plugin(Box::new(plugin));
    plugin_runner.start_all().await?;
    while let Some(shred) = shreds.recv().await {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        plugin_runner.handle_shred(shred);
    }
    plugin_runner.stop_all().await?;
    Ok(())
}

/// Print what ingest reports until some snapshot has a full run of blocks
/// after it and a peer we can download it from.
/// Returns that run and the snapshot's download, already started.
///
/// `snapshot_offers` returns the snapshots peers offer right now.
/// `ask_for` is given the shreds ingest wants peers to send.
/// `repair_summary` gives one line on how that is going.
fn wait_for_run(
    events: &mpsc::Receiver<IngestEvent>,
    run_length: usize,
    snapshot_offers: impl Fn() -> Vec<SnapshotOffer>,
    ask_for: impl Fn(&[Want]),
    repair_summary: impl Fn() -> String,
) -> Option<(Run, OpenSnapshot)> {
    let mut runs = RunCollector::new(run_length);
    let mut peers = PeerCheck::default();
    let mut last_poll: Option<Instant> = None;
    for event in events {
        print_event(&event);
        match event {
            IngestEvent::Block(block) => runs.push(block),
            IngestEvent::Wanted(wants) => ask_for(&wants),
            IngestEvent::Incomplete(_) | IngestEvent::Failed(_) => {}
        }

        if last_poll.is_none_or(|at| at.elapsed() >= SNAPSHOT_POLL_INTERVAL) {
            last_poll = Some(Instant::now());
            println!("{}", repair_summary());
            for offer in snapshot_offers() {
                let slot = offer.slot();
                // A snapshot nobody will let us download is no use, so only
                // snapshots with a peer that answers are counted.
                if runs.wants_snapshot_slot(slot)
                    && peers.answers(offer.rpc)
                    && runs.add_snapshot_slot(slot)
                {
                    let behind = runs.newest_slot().unwrap_or(slot).saturating_sub(slot);
                    println!(
                        "snapshot of slot {slot} offered by {}, {behind} slots behind",
                        offer.rpc
                    );
                }
            }
        }

        if let Some(run) = runs.take_run() {
            print_run(&run);
            let mut offers = snapshot_offers();
            // Only peers that answer are worth asking for the download.
            offers.retain(|offer| offer.slot() == run.snapshot_slot && peers.answers(offer.rpc));
            match open_snapshot(&offers) {
                Some(snapshot) => return Some((run, snapshot)),
                // Keep collecting. The next snapshot may have a peer that answers.
                None => println!(
                    "  none of its {} peers answered, waiting for another run",
                    offers.len()
                ),
            }
        }
    }
    None
}

/// Read the snapshot a run follows, keep the accounts the run needs, and
/// write everything to a folder named after the snapshot slot, under `out`.
fn ingest_snapshot(
    run: &Run,
    snapshot: OpenSnapshot,
    limit: u64,
    out: &Path,
) -> Result<(), MainError> {
    let dir = out.join(run.snapshot_slot.to_string());
    let key_list = KeyList::for_run(run);
    println!(
        "key list: {} keys ({} from transactions, {} added for the runtime){}",
        key_list.keys.len(),
        key_list.transaction_keys,
        key_list.keys.len() - key_list.transaction_keys,
        pending_note(&key_list.pending),
    );
    let OpenSnapshot {
        newest,
        urls,
        genesis_url,
        first,
    } = snapshot;

    // Pass one: keep what the filter wants.
    std::fs::create_dir_all(&dir)?;
    let mut tally = FilterTally::default();
    let mut kept = AccountSet::default();
    let mut first = Some(first);
    // Where pass two reads each archive from. Normally the same addresses.
    let mut pass_two_sources = urls.clone();
    for (position, url) in urls.iter().enumerate() {
        // The first archive is already open. The others are opened as we get to them.
        // It is also the one taken at the snapshot slot, so its own files
        // (the bank's state and hash) are the ones to save.
        let (mut archive, save_files_to) = match first.take() {
            Some(archive) => (archive, Some(dir.as_path())),
            None => (download(url)?, None),
        };
        // A peer deletes an incremental archive within minutes, long before
        // pass two gets to it. It is small, so keep a copy as it streams by.
        if position == 0 && urls.len() > 1 {
            let copy = dir.join("incremental.tar.zst");
            archive.bytes = Box::new(CopyTo {
                inner: archive.bytes,
                file: std::fs::File::create(&copy)?,
            });
            pass_two_sources[0] = copy.display().to_string();
        }
        read_one_archive(url, archive, limit, save_files_to, |slot, account| {
            let reason = keep(&account, &key_list.keys);
            tally.add(&account, reason);
            kept.offer(slot, &account, reason.is_some());
        })?;
    }
    print_kept(&tally, &kept);
    println!(
        "key list: {} of {} keys are in the snapshot",
        key_list
            .keys
            .iter()
            .filter(|key| kept.get(key).is_some())
            .count(),
        key_list.keys.len()
    );

    // If pass two fails, what pass one kept is still worth writing out.
    if let Err(e) = fetch_learned_accounts(&key_list.pending, &pass_two_sources, limit, &mut kept) {
        println!("pass two failed, continuing without it: {e}");
    }

    write_run(&dir, run, &kept)?;
    println!(
        "wrote {} blocks and {} accounts to {}",
        run.blocks.len(),
        kept.len(),
        dir.display()
    );
    let archive = write_snapshot_archive(&dir, newest)?;
    println!("mini snapshot: {}", archive.display());

    // Replay needs the chain's genesis to load a bank. It is small, and saving
    // it here means replay never needs the network.
    match save_genesis(&genesis_url, &dir) {
        Ok(()) => println!("saved genesis from {genesis_url}"),
        Err(e) => println!("could not save genesis from {genesis_url}: {e}"),
    }
    Ok(())
}

/// Remembers which peers accept a connection, so each is only tried once.
/// Most peers that offer a snapshot keep the port closed.
#[derive(Default)]
struct PeerCheck {
    known: HashMap<SocketAddr, bool>,
}

impl PeerCheck {
    fn answers(&mut self, peer: SocketAddr) -> bool {
        *self
            .known
            .entry(peer)
            .or_insert_with(|| TcpStream::connect_timeout(&peer, PEER_CHECK_TIMEOUT).is_ok())
    }
}

fn save_genesis(url: &str, dir: &Path) -> Result<(), MainError> {
    let mut archive = download(url)?;
    let mut file = std::fs::File::create(dir.join(GENESIS_ARCHIVE))?;
    std::io::copy(&mut archive.bytes, &mut file)?;
    Ok(())
}

/// Add the accounts the runtime always needs, and the validators its vote
/// accounts vote for, that a folder does not hold yet. Then pack its mini
/// snapshot again. The blocks are left as they are.
fn add_accounts(dir: &Path, sources: &[String], limit: u64) -> Result<(), MainError> {
    let (held, validators) = held_keys(dir)?;
    let mut wanted = KeyList::runtime_only().keys;
    wanted.extend(validators);
    // Accounts a replay found the blocks touch that the mini snapshot does not
    // hold. An older replay wrote its list under another name.
    for name in [NOT_HELD, "written-not-held.txt"] {
        if let Ok(listed) = std::fs::read_to_string(dir.join(name)) {
            for line in listed.lines().filter(|line| !line.is_empty()) {
                wanted.insert(line.parse()?);
            }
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

    // The chain's own bank hash for each block. On Alpenglow the leader puts it
    // in the block's footer. Before Alpenglow it came from votes in later blocks.
    let chain_hashes = shreds
        .iter()
        .zip(&blocks)
        .map(|(shreds, listed)| Ok(footer_bank_hash(shreds)?.or(listed.bank_hash)))
        .collect::<Result<Vec<_>, DeshredError>>()
        // The shred error can't cross threads, so its text is carried instead.
        .map_err(|e| e.to_string())?;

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

/// A snapshot on a peer that answered.
struct OpenSnapshot {
    /// The archive taken at the snapshot slot.
    newest: SnapshotArchive,
    /// The addresses of the snapshot's archives, newest first.
    urls: Vec<String>,
    /// Where the same peer serves the chain's genesis archive.
    genesis_url: String,
    /// The download of the first archive, already started.
    first: Download,
}

/// Start downloading from the fastest peer that answers.
///
/// Most peers that offer a snapshot keep the port closed, and the open ones
/// differ a lot in speed. So each open one is timed on a short piece of the
/// download, and the fastest is kept. The piece already read is not wasted:
/// it is put back in front of the rest of that peer's download.
/// The newest archive comes first, because peers delete those soonest.
fn open_snapshot(offers: &[SnapshotOffer]) -> Option<OpenSnapshot> {
    let mut fastest: Option<(f64, OpenSnapshot)> = None;
    for offer in offers {
        let urls: Vec<String> = offer
            .incremental_url()
            .into_iter()
            .chain([offer.full_url()])
            .collect();
        let mut first = match download(&urls[0]) {
            Ok(first) => first,
            Err(e) => {
                println!("  {e}");
                continue;
            }
        };
        let (sample, speed) = match time_download(&mut first.bytes) {
            Ok(timed) => timed,
            Err(e) => {
                println!("  {}: {e}", offer.rpc);
                continue;
            }
        };
        println!(
            "  {} answers at {:.0} MB/s",
            offer.rpc,
            speed / MEGABYTE as f64
        );
        let rest = std::mem::replace(&mut first.bytes, Box::new(std::io::empty()));
        first.bytes = Box::new(std::io::Cursor::new(sample).chain(rest));
        if fastest.as_ref().is_none_or(|(best, _)| speed > *best) {
            let snapshot = OpenSnapshot {
                newest: offer.newest(),
                genesis_url: offer.genesis_url(),
                urls,
                first,
            };
            fastest = Some((speed, snapshot));
        }
    }
    let (speed, snapshot) = fastest?;
    println!(
        "  using the fastest, at {:.0} MB/s",
        speed / MEGABYTE as f64
    );
    Some(snapshot)
}

/// Read the start of a download to see how fast it comes in.
/// Returns what was read, and the speed in bytes a second.
fn time_download(bytes: &mut dyn Read) -> std::io::Result<(Vec<u8>, f64)> {
    let started = Instant::now();
    let mut sample = Vec::with_capacity(SPEED_SAMPLE_BYTES);
    let mut buffer = vec![0u8; 64 * 1024];
    while sample.len() < SPEED_SAMPLE_BYTES && started.elapsed() < SPEED_SAMPLE_TIME {
        let count = bytes.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        sample.extend_from_slice(&buffer[..count]);
    }
    let seconds = started.elapsed().as_secs_f64().max(0.001);
    let speed = sample.len() as f64 / seconds;
    Ok((sample, speed))
}

/// Pass two: fetch accounts we only learned we need from what pass one kept.
///
/// By the time pass one has read the account that names them, their own
/// account may have streamed past. So the archives are read once more, this
/// time for those accounts only. There are two kinds:
/// - the validators the kept vote accounts vote for. The runtime pays each
///   block's fees to its leader, and no transaction names the leader.
/// - keys transactions name indirectly, through lookup tables. If no
///   transaction version does that any more, delete that one line below.
fn fetch_learned_accounts(
    pending: &PendingKeys,
    sources: &[String],
    limit: u64,
    kept: &mut AccountSet,
) -> Result<(), MainError> {
    let mut wanted = kept.vote_identities();
    let validators = wanted.len();
    // Keys named through lookup tables.
    let resolved = resolve_pending(pending, kept);
    wanted.extend(resolved.keys);
    wanted.retain(|key| kept.get(key).is_none());
    println!(
        "pass two: {validators} validators, plus lookup table keys ({} could not be worked \
         out). {} accounts still to fetch.",
        resolved.unresolved,
        wanted.len()
    );
    if wanted.is_empty() {
        return Ok(());
    }

    for source in sources {
        read_one_archive(
            source,
            open_archive(source)?,
            limit,
            None,
            |slot, account| {
                // Only the wanted accounts are offered. Everything else was
                // settled in pass one and must be left as it is.
                if wanted.contains(&account.key) {
                    kept.offer(slot, &account, true);
                }
            },
        )?;
    }
    println!(
        "pass two fetched {} of {} accounts",
        wanted.iter().filter(|key| kept.get(key).is_some()).count(),
        wanted.len()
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

/// Passes a download through, and writes a copy of it to a file.
struct CopyTo {
    inner: Box<dyn Read + Send>,
    file: std::fs::File,
}

impl Read for CopyTo {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let count = self.inner.read(buffer)?;
        std::io::Write::write_all(&mut self.file, &buffer[..count])?;
        Ok(count)
    }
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

fn print_event(event: &IngestEvent) {
    match event {
        IngestEvent::Block(block) => println!(
            "slot {} (parent {}): {} transactions, {} account keys{} ({} shreds rebuilt)",
            block.slot,
            block.parent_slot,
            block.keys.transactions,
            block.keys.keys.len(),
            pending_note(&block.keys.pending),
            block.recovered_shreds,
        ),
        IngestEvent::Incomplete(block) => {
            let missing = match block.missing {
                Some(missing) => format!("{missing} missing"),
                None => "last shred never seen".to_string(),
            };
            // One item per set that fell short: first index, then what we held of it.
            let sets: Vec<String> = block
                .sets
                .iter()
                .map(|set| {
                    format!(
                        "{}({}d+{}c)",
                        set.first_data_index, set.data_shreds, set.code_shreds
                    )
                })
                .collect();
            println!(
                "slot {}: block incomplete, {} data shreds, {missing}, short sets: {}",
                block.slot,
                block.data_shreds,
                sets.join(" ")
            );
        }
        IngestEvent::Failed(error) => eprintln!("ingest error: {error}"),
        IngestEvent::Wanted(_) => {}
    }
}

fn print_run(run: &Run) {
    let (Some(first), Some(last)) = (run.blocks.first(), run.blocks.last()) else {
        return;
    };
    println!(
        "run of {} blocks after snapshot slot {}: slot {} to {}",
        run.blocks.len(),
        run.snapshot_slot,
        first.slot,
        last.slot
    );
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

/// The keys still to be worked out, as words to end a line with. Empty if there are none.
fn pending_note(pending: &PendingKeys) -> String {
    if pending.is_empty() {
        String::new()
    } else {
        format!(", plus {pending}")
    }
}
