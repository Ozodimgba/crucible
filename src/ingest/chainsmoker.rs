//! Gets shreds from ChainSmoker.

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

use super::{Block, BlockIngest, IncompleteBlock, IngestError, SnapshotOffer, Want};
use crate::format::blocks_dir::SnapshotArchive;

/// When full, new shreds are dropped.
const SHRED_QUEUE_CAPACITY: usize = 16_384;
const REPAIR_INTERVAL: Duration = Duration::from_millis(100);
/// When full, the ingest thread pauses.
const EVENT_QUEUE_CAPACITY: usize = 64;

#[derive(Debug)]
pub enum IngestEvent {
    Block(Block),
    /// The chain moved past a block before it was complete.
    Incomplete(IncompleteBlock),
    /// A set could not be rebuilt, or a block could not be read.
    Failed(IngestError),
    /// Shreds to ask peers for.
    Wanted(Vec<Want>),
}

/// Queues shreds for a [`BlockIngest`] on its own thread.
///
/// ChainSmoker needs `handle_shred` to return fast.
pub struct IngestPlugin {
    state: State,
    /// Dropped because the ingest thread was behind.
    dropped: u64,
}

enum State {
    NotStarted(BlockIngest, SyncSender<IngestEvent>),
    Running {
        queue: SyncSender<Arc<Shred>>,
        thread: JoinHandle<()>,
    },
    Stopped,
}

impl IngestPlugin {
    /// The plugin, and its events. They end when the plugin stops.
    pub fn new(ingest: BlockIngest) -> (Self, Receiver<IngestEvent>) {
        let (events, receiver) = sync_channel(EVENT_QUEUE_CAPACITY);
        let plugin = Self {
            state: State::NotStarted(ingest, events),
            dropped: 0,
        };
        (plugin, receiver)
    }
}

#[async_trait::async_trait]
impl OutputPlugin for IngestPlugin {
    async fn start(&mut self) -> Result<(), PluginError> {
        let (ingest, events) = match std::mem::replace(&mut self.state, State::Stopped) {
            State::NotStarted(ingest, events) => (ingest, events),
            started => {
                self.state = started;
                return Err("ingest plugin started twice".into());
            }
        };
        let (queue, shreds) = sync_channel(SHRED_QUEUE_CAPACITY);
        let thread = thread::Builder::new()
            .name("crucibleIngest".into())
            .spawn(move || run_ingest(ingest, shreds, events))?;
        self.state = State::Running { queue, thread };
        Ok(())
    }

    fn handle_shred(&mut self, shred: Arc<Shred>) -> Result<(), PluginError> {
        let State::Running { queue, .. } = &self.state else {
            return Err("ingest plugin is not running".into());
        };
        match queue.try_send(shred) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => {
                self.dropped += 1;
                if self.dropped % 1000 == 1 {
                    warn!("ingest is behind: {} shreds dropped so far", self.dropped);
                }
                Ok(())
            }
            Err(TrySendError::Disconnected(_)) => Err("ingest thread has stopped".into()),
        }
    }

    async fn stop(&mut self) -> Result<(), PluginError> {
        if let State::Running { queue, thread } = std::mem::replace(&mut self.state, State::Stopped)
        {
            // Closing the queue lets the thread finish and exit.
            drop(queue);
            thread.join().map_err(|_| "ingest thread panicked")?;
        }
        Ok(())
    }

    fn name(&self) -> &str {
        "CrucibleIngest"
    }
}

/// Runs until the queue closes or nobody reads the events.
fn run_ingest(
    mut ingest: BlockIngest,
    shreds: Receiver<Arc<Shred>>,
    events: SyncSender<IngestEvent>,
) {
    let mut last_repair = Instant::now();
    loop {
        // Wake up without shreds too, so repair keeps going.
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

#[derive(Debug, Clone, Copy)]
pub struct RepairPeer {
    pub id: Pubkey,
    pub address: SocketAddr,
}

/// Peers that may hold the shreds of `slot`.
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

/// Every snapshot peers offer.
///
/// Each full snapshot is an offer, and so is each incremental on top of it.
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
