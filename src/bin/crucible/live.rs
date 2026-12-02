//! Live ingest: collects blocks from the chain.

use std::{
    collections::HashMap,
    io::Read,
    net::{IpAddr, SocketAddr, TcpStream, UdpSocket},
    path::{Path, PathBuf},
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
    format::{
        blocks_dir::{BlocksDir, ListedBlock, SnapshotArchive},
        keys::PendingKeys,
    },
    ingest::{
        AccountFilter, AccountSet, BlockIngest, Download, KeyList, Repair, Run, RunCollector,
        SnapshotOffer, Want,
        chainsmoker::{IngestEvent, IngestPlugin, RepairPeer, repair_peers, snapshot_offers},
        download,
    },
};
use solana_gossip::cluster_info::ClusterInfo;

use crate::{
    MEGABYTE, MainError,
    archives::{Limit, Location, Source, print_kept},
};

type ThreadError = Box<dyn std::error::Error + Send + Sync>;

const GOSSIP_PORT: u16 = 8000;
const TVU_PORT: u16 = 8001;
const MIN_PEERS: usize = 100;
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(120);
const SHRED_CHANNEL_CAPACITY: usize = 16_384;
const SNAPSHOT_POLL_INTERVAL: Duration = Duration::from_secs(5);
const PEER_CHECK_TIMEOUT: Duration = Duration::from_secs(1);
const REPAIR_PEERS_REFRESH: Duration = Duration::from_secs(5);
/// Time a peer on this many bytes, or this long, whichever comes first.
const SPEED_SAMPLE_BYTES: usize = 16 * 1024 * 1024;
const SPEED_SAMPLE_TIME: Duration = Duration::from_secs(4);

#[derive(Debug, clap::Args)]
pub struct Args {
    /// This machine's address.
    bind_ip: IpAddr,
    /// mainnet or testnet.
    #[arg(default_value = "mainnet", value_parser = parse_network)]
    network: Network,
    /// How many linked blocks make a run.
    #[arg(default_value_t = 8)]
    run_length: usize,
    /// Where to write the blocks.
    #[arg(long, default_value = "crucible-out")]
    out: PathBuf,
    #[command(flatten)]
    limit: Limit,
}

fn parse_network(name: &str) -> Result<Network, String> {
    match name {
        "mainnet" => Ok(Network::Mainnet),
        "testnet" => Ok(Network::Testnet),
        _ => Err("it must be mainnet or testnet".to_string()),
    }
}

/// Collect a run from the chain, then keep the accounts it needs.
pub fn run(args: Args) -> Result<(), MainError> {
    let Args {
        bind_ip,
        network,
        run_length,
        out,
        limit,
    } = args;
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

    // Repaired shreds join the same channel as the rest.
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

    let peers = Peers::new(&gossip_node.cluster_info, &repair);
    let found = wait_for_run(&events, run_length, peers);

    // Stop taking shreds. Dropping the events frees the ingest thread.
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
        Some((run, snapshot)) => ingest_snapshot(&run, snapshot, &limit, &out),
        None => Ok(()),
    }
}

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

/// Wait for a run whose snapshot some peer lets us download.
/// Returns the run and that download, already started.
fn wait_for_run(
    events: &mpsc::Receiver<IngestEvent>,
    run_length: usize,
    mut peers: Peers,
) -> Option<(Run, OpenSnapshot)> {
    let mut runs = RunCollector::new(run_length);
    let mut last_poll: Option<Instant> = None;
    for event in events {
        print_event(&event);
        match event {
            IngestEvent::Block(block) => runs.push(block),
            IngestEvent::Wanted(wants) => peers.ask_for(&wants),
            IngestEvent::Incomplete(_) | IngestEvent::Failed(_) => {}
        }

        if last_poll.is_none_or(|at| at.elapsed() >= SNAPSHOT_POLL_INTERVAL) {
            last_poll = Some(Instant::now());
            println!("{}", peers.repair.summary());
            for offer in peers.open_offers() {
                let slot = offer.slot();
                if runs.add_snapshot_slot(slot) {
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
            let mut offers = peers.open_offers();
            offers.retain(|offer| offer.slot() == run.snapshot_slot);
            match open_snapshot(&offers) {
                Some(snapshot) => return Some((run, snapshot)),
                // The next snapshot may have a peer that answers.
                None => println!(
                    "  none of its {} peers answered, waiting for another run",
                    offers.len()
                ),
            }
        }
    }
    None
}

/// Keep the accounts the blocks need, and write it all out.
fn ingest_snapshot(
    run: &Run,
    snapshot: OpenSnapshot,
    limit: &Limit,
    out: &Path,
) -> Result<(), MainError> {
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
        newest_url,
        mut download,
        full_url,
        genesis_url,
    } = snapshot;

    let blocks_dir = BlocksDir::create(out.join(run.snapshot_slot.to_string()))?;
    let mut filter = AccountFilter::new(&key_list);
    let newest_source = limit.source(Location::Url(newest_url));
    let mut pass_two_sources = Vec::new();
    if full_url.is_some() {
        // Peers delete incremental archives within minutes. Keep a copy for pass two.
        let copy = blocks_dir.incremental_copy();
        download.bytes = Box::new(CopyTo {
            inner: download.bytes,
            file: std::fs::File::create(&copy)?,
        });
        pass_two_sources.push(limit.source(Location::File(copy)));
    } else {
        pass_two_sources.push(newest_source.clone());
    }
    // This archive is at the snapshot slot, so its bank files are the ones to save.
    newest_source
        .opened(download)
        .read(Some(&blocks_dir), |slot, account| {
            filter.offer(slot, &account)
        })?;
    if let Some(url) = full_url {
        let full = limit.source(Location::Url(url));
        full.open()?
            .read(None, |slot, account| filter.offer(slot, &account))?;
        pass_two_sources.push(full);
    }
    print_kept(&filter);
    let mut kept = filter.kept;
    println!(
        "key list: {} of {} keys are in the snapshot",
        key_list
            .keys
            .iter()
            .filter(|key| kept.get(key).is_some())
            .count(),
        key_list.keys.len()
    );

    // What pass one kept is still worth writing.
    if let Err(e) = fetch_learned_accounts(&key_list.pending, &pass_two_sources, &mut kept) {
        println!("pass two failed, continuing without it: {e}");
    }

    let blocks = run.blocks.iter().map(|block| {
        let listed = ListedBlock {
            slot: block.slot,
            parent_slot: block.parent_slot,
        };
        (listed, block.shreds.as_slice())
    });
    blocks_dir.write_blocks(run.snapshot_slot, blocks)?;
    blocks_dir.write_accounts(kept.stored())?;
    println!(
        "wrote {} blocks and {} accounts to {}",
        run.blocks.len(),
        kept.len(),
        blocks_dir.path().display()
    );
    let archive = blocks_dir.write_snapshot_archive(newest)?;
    println!("mini snapshot: {}", archive.display());

    // With genesis saved, replay never needs the network.
    match save_genesis(&genesis_url, &blocks_dir.genesis_archive()) {
        Ok(()) => println!("saved genesis from {genesis_url}"),
        Err(e) => println!("could not save genesis from {genesis_url}: {e}"),
    }
    Ok(())
}

/// The peers we learn of from gossip: what they offer, and asking them for shreds.
struct Peers<'a> {
    cluster_info: &'a ClusterInfo,
    repair: &'a Repair,
    check: PeerCheck,
    /// Listing these is slow, so the list is reused for a while.
    repair_peers: Vec<RepairPeer>,
    listed: Instant,
}

impl<'a> Peers<'a> {
    fn new(cluster_info: &'a ClusterInfo, repair: &'a Repair) -> Self {
        Self {
            cluster_info,
            repair,
            check: PeerCheck::default(),
            repair_peers: Vec::new(),
            listed: Instant::now(),
        }
    }

    /// The snapshots some peer lets us download.
    fn open_offers(&mut self) -> Vec<SnapshotOffer> {
        let mut offers = snapshot_offers(self.cluster_info);
        self.check.check(offers.iter().map(|offer| offer.rpc));
        offers.retain(|offer| self.check.answers(offer.rpc));
        offers
    }

    fn ask_for(&mut self, wants: &[Want]) {
        let Some(oldest) = wants.iter().map(Want::slot).min() else {
            return;
        };
        if self.repair_peers.is_empty() || self.listed.elapsed() >= REPAIR_PEERS_REFRESH {
            self.repair_peers = repair_peers(self.cluster_info, oldest);
            self.listed = Instant::now();
        }
        self.repair.ask(wants, &self.repair_peers);
    }
}

/// Which peers accept a connection. Most don't.
#[derive(Default)]
struct PeerCheck {
    known: HashMap<SocketAddr, bool>,
}

impl PeerCheck {
    /// Try all new peers at once. Blocks pile up while we wait.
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

    /// Peers not checked yet count as no.
    fn answers(&self, peer: SocketAddr) -> bool {
        self.known.get(&peer).copied().unwrap_or(false)
    }
}

fn save_genesis(url: &str, path: &Path) -> Result<(), MainError> {
    let mut archive = download(url)?;
    let mut file = std::fs::File::create(path)?;
    std::io::copy(&mut archive.bytes, &mut file)?;
    Ok(())
}

struct OpenSnapshot {
    newest: SnapshotArchive,
    newest_url: String,
    /// Already started.
    download: Download,
    /// Set if the newest archive is incremental.
    full_url: Option<String>,
    genesis_url: String,
}

/// Start downloading from the fastest peer that answers.
///
/// Each peer is timed on the start of the download. Those bytes are kept.
/// The newest archive comes first, because peers delete it soonest.
fn open_snapshot(offers: &[SnapshotOffer]) -> Option<OpenSnapshot> {
    let mut fastest: Option<(f64, OpenSnapshot)> = None;
    for offer in offers {
        let (newest_url, full_url) = match offer.incremental_url() {
            Some(incremental) => (incremental, Some(offer.full_url())),
            None => (offer.full_url(), None),
        };
        let mut first = match download(&newest_url) {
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
                newest_url,
                download: first,
                full_url,
                genesis_url: offer.genesis_url(),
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

/// Returns the bytes read, and the speed in bytes a second.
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

/// Pass two: fetch accounts pass one only told us about.
///
/// They may have streamed past before we knew their keys:
/// - validators, who are paid each block's fees
/// - keys named through lookup tables
fn fetch_learned_accounts(
    pending: &PendingKeys,
    sources: &[Source],
    kept: &mut AccountSet,
) -> Result<(), MainError> {
    let mut wanted = kept.vote_identities();
    let validators = wanted.len();
    // Delete this if lookup tables go away.
    let resolved = pending.resolve(|key| kept.get(key).map(|account| account.data.clone()));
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
        source.open()?.read(None, |slot, account| {
            // Pass one settled everything else. Leave it.
            if wanted.contains(&account.key) {
                kept.offer(slot, &account, true);
            }
        })?;
    }
    println!(
        "pass two fetched {} of {} accounts",
        wanted.iter().filter(|key| kept.get(key).is_some()).count(),
        wanted.len()
    );
    Ok(())
}

/// Copies a download to a file as it passes through.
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
            // Per set: first index, data shreds, code shreds.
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

/// Empty if nothing is pending.
fn pending_note(pending: &PendingKeys) -> String {
    if pending.is_empty() {
        String::new()
    } else {
        format!(", plus {pending}")
    }
}
