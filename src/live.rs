//! Live ingest: join the chain, collect a run of blocks that follows a
//! snapshot, then read that snapshot and write the run's folder.

use std::{
    cell::RefCell,
    collections::HashMap,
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
use crucible::{
    ingest::{
        AccountSet, BlockIngest, Download, FilterTally, KeyList, PendingKeys, Repair, Run,
        RunCollector, SnapshotArchive, SnapshotOffer, Want,
        chainsmoker::{IngestEvent, IngestPlugin, repair_peers, snapshot_offers},
        download, keep, resolve_pending, write_run, write_snapshot_archive,
    },
    replay::GENESIS_ARCHIVE,
};

use crate::{MEGABYTE, MainError, USAGE, open_archive, print_kept, read_one_archive};

/// An error that can be handed from one thread to another.
type ThreadError = Box<dyn std::error::Error + Send + Sync>;

/// Where results are written, unless the command line says otherwise.
pub const DEFAULT_OUT_DIR: &str = "crucible-out";
/// Gossip listens here.
const GOSSIP_PORT: u16 = 8000;
/// Shreds arrive here.
const TVU_PORT: u16 = 8001;
const MIN_PEERS: usize = 100;
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(120);
/// How many shreds can wait for ingest before new ones are dropped.
const SHRED_CHANNEL_CAPACITY: usize = 16_384;
/// How many linked blocks make a run, unless the command line says otherwise.
const DEFAULT_RUN_LENGTH: usize = 8;
/// How often to ask gossip which snapshots peers offer.
const SNAPSHOT_POLL_INTERVAL: Duration = Duration::from_secs(5);
/// How long a peer gets to accept a connection when we check whether it answers.
const PEER_CHECK_TIMEOUT: Duration = Duration::from_secs(1);
/// How often to ask gossip again which peers answer repair requests.
const REPAIR_PEERS_REFRESH: Duration = Duration::from_secs(5);
/// To time a peer, read this much of its download, or for this long, whichever comes first.
const SPEED_SAMPLE_BYTES: usize = 16 * 1024 * 1024;
const SPEED_SAMPLE_TIME: Duration = Duration::from_secs(4);

/// What the live command was asked for.
pub struct Args {
    bind_ip: IpAddr,
    network: Network,
    run_length: usize,
}

impl Args {
    /// `first` is the bind address. The rest are optional.
    pub fn parse(first: &str, mut rest: impl Iterator<Item = String>) -> Result<Self, MainError> {
        let bind_ip = first.parse().map_err(|_| USAGE)?;
        let network = match rest.next().as_deref() {
            None | Some("mainnet") => Network::Mainnet,
            Some("testnet") => Network::Testnet,
            Some(other) => return Err(format!("unknown network: {other}").into()),
        };
        let run_length = match rest.next() {
            Some(length) => length.parse()?,
            None => DEFAULT_RUN_LENGTH,
        };
        Ok(Self {
            bind_ip,
            network,
            run_length,
        })
    }
}

/// All of ingest, in order:
/// 1. Join the chain and turn its shreds into blocks.
/// 2. Wait for a run of blocks that follows a snapshot, then leave the chain.
/// 3. Read that snapshot and keep the accounts the run needs.
/// 4. Write the blocks and the kept accounts to a folder under `out`.
pub fn run(args: Args, limit: u64, out: &Path) -> Result<(), MainError> {
    let Args {
        bind_ip,
        network,
        run_length,
    } = args;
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
        std::thread::spawn(move || -> Result<(), ThreadError> {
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
    feeder
        .join()
        .map_err(|_| "feeder thread panicked")?
        .map_err(|e| e as MainError)?;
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
) -> Result<(), ThreadError> {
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
            let offers = snapshot_offers();
            peers.check(offers.iter().map(|offer| offer.rpc));
            for offer in offers {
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
            peers.check(offers.iter().map(|offer| offer.rpc));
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
    /// Try every peer not tried before, all at once. Blocks pile up while this
    /// waits, so it waits for one timeout in total, not one per peer.
    fn check(&mut self, peers: impl IntoIterator<Item = SocketAddr>) {
        let new: Vec<SocketAddr> = peers
            .into_iter()
            .filter(|peer| !self.known.contains_key(peer))
            .collect();
        let answers: Vec<bool> = std::thread::scope(|scope| {
            let tries: Vec<_> = new
                .iter()
                .map(|peer| {
                    scope.spawn(|| TcpStream::connect_timeout(peer, PEER_CHECK_TIMEOUT).is_ok())
                })
                .collect();
            tries
                .into_iter()
                .map(|try_| try_.join().unwrap_or(false))
                .collect()
        });
        self.known.extend(new.into_iter().zip(answers));
    }

    /// Whether the peer answered. Peers not checked yet count as no.
    fn answers(&self, peer: SocketAddr) -> bool {
        self.known.get(&peer).copied().unwrap_or(false)
    }
}

fn save_genesis(url: &str, dir: &Path) -> Result<(), MainError> {
    let mut archive = download(url)?;
    let mut file = std::fs::File::create(dir.join(GENESIS_ARCHIVE))?;
    std::io::copy(&mut archive.bytes, &mut file)?;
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

/// The keys still to be worked out, as words to end a line with. Empty if there are none.
fn pending_note(pending: &PendingKeys) -> String {
    if pending.is_empty() {
        String::new()
    } else {
        format!(", plus {pending}")
    }
}
