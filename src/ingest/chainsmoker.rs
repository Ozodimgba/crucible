//! Gets shreds from ChainSmoker. Needs the `chainsmoker` feature.

use std::{
    sync::{
        Arc,
        mpsc::{Receiver, SyncSender, TrySendError, sync_channel},
    },
    thread::{self, JoinHandle},
};

use ::chainsmoker::{
    Shred,
    output::{OutputPlugin, PluginError},
};
use log::warn;

use super::{Block, IncompleteBlock, Ingest, IngestError};

/// How many shreds can wait for the ingest thread before new ones are dropped.
const SHRED_QUEUE_CAPACITY: usize = 16_384;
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
}

/// A ChainSmoker plugin that passes every shred to an [`Ingest`].
///
/// ChainSmoker wants `handle_shred` to return quickly, so the plugin only
/// queues the shred. The ingest work runs on its own thread.
pub struct IngestPlugin {
    /// Held until `start` moves them to the ingest thread.
    not_started: Option<(Ingest, SyncSender<IngestEvent>)>,
    queue: Option<SyncSender<Arc<Shred>>>,
    thread: Option<JoinHandle<()>>,
    /// Shreds dropped because the ingest thread was behind.
    dropped: u64,
}

impl IngestPlugin {
    /// Returns the plugin and the receiver its events arrive on.
    /// The receiver ends when the plugin is stopped.
    pub fn new(ingest: Ingest) -> (Self, Receiver<IngestEvent>) {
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
        let (ingest, events) = self.not_started.take().ok_or("ingest plugin started twice")?;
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
fn run_ingest(mut ingest: Ingest, shreds: Receiver<Arc<Shred>>, events: SyncSender<IngestEvent>) {
    for shred in shreds {
        let (block, incomplete) = match ingest.insert_shred(shred) {
            Ok(inserted) => (inserted.block.map(IngestEvent::Block), inserted.incomplete),
            Err(e) => (Some(IngestEvent::Failed(e)), Vec::new()),
        };
        let incomplete = incomplete.into_iter().map(IngestEvent::Incomplete);
        for event in block.into_iter().chain(incomplete) {
            if events.send(event).is_err() {
                return;
            }
        }
    }
}
