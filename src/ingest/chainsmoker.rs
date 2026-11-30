//! Gets shreds from ChainSmoker. Needs the `chainsmoker` feature.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError, sync_channel},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use ::chainsmoker::{
    Shred,
    output::{OutputPlugin, PluginError},
};
use log::warn;
use solana_gossip::{cluster_info::ClusterInfo, contact_info::Protocol};
use solana_pubkey::Pubkey;

use super::{
    Block, BlockIngest, IncompleteBlock, IngestError, SnapshotArchive, SnapshotOffer, Want,
};

/// How many shreds can wait for the ingest thread before new ones are dropped.
const SHRED_QUEUE_CAPACITY: usize = 16_384;
/// How often the ingest thread works out which shreds to ask peers for.
const REPAIR_INTERVAL: Duration = Duration::from_millis(100);
/// How many events can wait to be read before the ingest thread pauses.
const EVENT_QUEUE_CAPACITY: usize = 64;

/// What the plugin reports back.
#[derive(Debug)]
pub enum IngestEvent {
    /// A block is complete.
    Block(Block),
    /// The chain moved past a slot before its block was complete.
    Incomplete(IncompleteBlock),
    /// A set could not be rebuilt, or a complete block could not be read.
    Failed(IngestError),
    /// Shreds to ask peers for. Send what comes back to ChainSmoker's shred
    /// channel, like any other shred.
    Wanted(Vec<Want>),
}

/// A ChainSmoker plugin that passes every shred to a [`BlockIngest`].
///
/// ChainSmoker wants `handle_shred` to return quickly, so the plugin only
/// queues the shred. The ingest work runs on its own thread.
pub struct IngestPlugin {
    /// Held until `start` moves them to the ingest thread.
    not_started: Option<(BlockIngest, SyncSender<IngestEvent>)>,
    queue: Option<SyncSender<Arc<Shred>>>,
    thread: Option<JoinHandle<()>>,
    /// Shreds dropped because the ingest thread was behind.
    dropped: u64,
}

impl IngestPlugin {
    /// Returns the plugin and the receiver its events arrive on.
    /// The receiver ends when the plugin is stopped.
    pub fn new(ingest: BlockIngest) -> (Self, Receiver<IngestEvent>) {
        let (events, receiver) = sync_channel(EVENT_QUEUE_CAPACITY);
        let plugin = Self {
            not_started: Some((ingest, events)),
            queue: None,
            thread: None,
            dropped: 0,
        };
        (plugin, receiver)
    }
}

#[async_trait::async_trait]
impl OutputPlugin for IngestPlugin {
    async fn start(&mut self) -> Result<(), PluginError> {
        let (ingest, events) = self
            .not_started
            .take()
            .ok_or("ingest plugin started twice")?;
        let (queue, shreds) = sync_channel(SHRED_QUEUE_CAPACITY);
        let thread = thread::Builder::new()
            .name("crucibleIngest".into())
            .spawn(move || run_ingest(ingest, shreds, events))?;
        self.queue = Some(queue);
        self.thread = Some(thread);
        Ok(())
    }

    fn handle_shred(&mut self, shred: Arc<Shred>) -> Result<(), PluginError> {
        let queue = self.queue.as_ref().ok_or("ingest plugin is not started")?;
        match queue.try_send(shred) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => {
                self.dropped += 1;
                // Warn on the first drop, then once every 1000.
                if self.dropped % 1000 == 1 {
                    warn!("ingest is behind: {} shreds dropped so far", self.dropped);
                }
                Ok(())
            }
            Err(TrySendError::Disconnected(_)) => Err("ingest thread has stopped".into()),
        }
    }

    async fn stop(&mut self) -> Result<(), PluginError> {
        // Closing the queue lets the thread finish what is queued and exit.
        self.queue = None;
        if let Some(thread) = self.thread.take() {
            thread.join().map_err(|_| "ingest thread panicked")?;
        }
        Ok(())
    }

    fn name(&self) -> &str {
        "CrucibleIngest"
    }
}

/// The ingest thread. Runs until the shred queue is closed or nobody reads the events.
fn run_ingest(
    mut ingest: BlockIngest,
    shreds: Receiver<Arc<Shred>>,
    events: SyncSender<IngestEvent>,
) {
    let mut last_repair = Instant::now();
    loop {
        // Wake up now and then even with no shreds, so repair keeps going.
        let shred = match shreds.recv_timeout(REPAIR_INTERVAL) {
            Ok(shred) => Some(shred),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => return,
        };
        let mut out = Vec::new();
        if let Some(shred) = shred {
            match ingest.insert_shred(shred) {
                Ok(inserted) => {
                    out.extend(inserted.block.map(IngestEvent::Block));
                    out.extend(inserted.incomplete.into_iter().map(IngestEvent::Incomplete));
                }
                Err(e) => out.push(IngestEvent::Failed(e)),
            }
        }
        if last_repair.elapsed() >= REPAIR_INTERVAL {
            last_repair = Instant::now();
            let wants = ingest.wanted(last_repair);
            if !wants.is_empty() {
                out.push(IngestEvent::Wanted(wants));
            }
        }
        for event in out {
            if events.send(event).is_err() {
                return;
            }
        }
    }
}

/// A peer that answers repair requests.
#[derive(Debug, Clone, Copy)]
pub struct RepairPeer {
    pub id: Pubkey,
    pub address: SocketAddr,
}

/// The peers in gossip that may hold the shreds of `slot`.
pub fn repair_peers(cluster_info: &ClusterInfo, slot: u64) -> Vec<RepairPeer> {
    cluster_info
        .repair_peers(slot)
        .iter()
        .filter_map(|peer| {
            Some(RepairPeer {
                id: *peer.pubkey(),
                address: peer.serve_repair(Protocol::UDP)?,
            })
        })
        .collect()
}

/// Every snapshot the peers in gossip offer right now.
///
/// A peer with a full snapshot and two incremental ones gives three offers:
/// the full one alone, and the full one with each incremental.
pub fn snapshot_offers(cluster_info: &ClusterInfo) -> Vec<SnapshotOffer> {
    let mut offers = Vec::new();
    for peer in cluster_info.rpc_peers() {
        let Some(rpc) = peer.rpc() else {
            continue;
        };
        let Some(hashes) = cluster_info.get_snapshot_hashes_for_node(peer.pubkey()) else {
            continue;
        };
        let archive = |(slot, hash)| SnapshotArchive { slot, hash };
        let full = archive(hashes.full);
        offers.push(SnapshotOffer {
            rpc,
            full,
            incremental: None,
        });
        offers.extend(
            hashes
                .incremental
                .into_iter()
                .map(|incremental| SnapshotOffer {
                    rpc,
                    full,
                    incremental: Some(archive(incremental)),
                }),
        );
    }
    offers
}
