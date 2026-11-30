//! Sends repair requests to peers and reads what they send back.
//!
//! Remove this file and its few uses in `main` to run without repair.

use std::{
    collections::HashSet,
    net::{SocketAddr, UdpSocket},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use chainsmoker::{Keypair, Shred};
use crucible::ingest::{Reply, Want, chainsmoker::RepairPeer, read_reply, repair_request};
use tokio::sync::mpsc::Sender;

/// How long the reader waits for a packet before it checks whether to stop.
const READ_TIMEOUT: Duration = Duration::from_millis(500);
/// Once this many peers answer us, we ask only them.
const ENOUGH_PEERS: usize = 8;
/// How many requests each round go to peers we have not heard from yet.
/// A peer answers its first request with a ping, so this is how we find more.
const NEW_PEERS_PER_ROUND: usize = 4;

/// The repair socket, and what we have learned about peers through it.
pub struct Repair {
    socket: UdpSocket,
    keypair: Arc<Keypair>,
    /// Peers that have sent us anything. Only these have accepted our pong.
    answering: Mutex<HashSet<SocketAddr>>,
    asked: AtomicU64,
    received: AtomicU64,
    /// Used to pick a different peer each time.
    counter: AtomicU64,
}

impl Repair {
    pub fn new(socket: UdpSocket, keypair: Arc<Keypair>) -> std::io::Result<Arc<Self>> {
        socket.set_read_timeout(Some(READ_TIMEOUT))?;
        Ok(Arc::new(Self {
            socket,
            keypair,
            answering: Mutex::default(),
            asked: AtomicU64::new(0),
            received: AtomicU64::new(0),
            counter: AtomicU64::new(0),
        }))
    }

    /// Ask for every shred in `wants`. `peers` are the peers gossip knows of.
    pub fn ask(&self, wants: &[Want], peers: &[RepairPeer]) {
        let answering: Vec<&RepairPeer> = {
            let known = self.answering.lock().unwrap();
            peers
                .iter()
                .filter(|peer| known.contains(&peer.address))
                .collect()
        };
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as u64);

        for (position, want) in wants.iter().enumerate() {
            let count = self.counter.fetch_add(1, Ordering::Relaxed) as usize;
            // Until enough peers answer, every request goes to a peer picked from all of them.
            // After that, a few per round still do, so the set keeps growing.
            let explore = answering.len() < ENOUGH_PEERS || position < NEW_PEERS_PER_ROUND;
            let peer = if explore || answering.is_empty() {
                // A big odd step visits the list in a scattered order.
                peers.get(count.wrapping_mul(7919) % peers.len().max(1))
            } else {
                answering.get(count % answering.len()).copied()
            };
            let Some(peer) = peer else {
                return;
            };
            let packet = repair_request(&self.keypair, &peer.id, *want, count as u32, now_ms);
            if self.socket.send_to(&packet, peer.address).is_ok() {
                self.asked.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Read replies until `stop` is set. Pings are answered, and shreds go
    /// into `shreds`, the same channel the shreds from the chain use.
    pub fn read_replies(&self, shreds: Sender<Arc<Shred>>, stop: &AtomicBool) {
        let mut buffer = [0u8; 1500];
        while !stop.load(Ordering::Relaxed) {
            // An error here is nearly always the read timeout.
            let Ok((length, from)) = self.socket.recv_from(&mut buffer) else {
                continue;
            };
            match read_reply(&buffer[..length], &self.keypair) {
                Some(Reply::Pong(pong)) => {
                    let _ = self.socket.send_to(&pong, from);
                    self.answering.lock().unwrap().insert(from);
                }
                Some(Reply::Shred(shred)) => {
                    self.received.fetch_add(1, Ordering::Relaxed);
                    self.answering.lock().unwrap().insert(from);
                    let _ = shreds.try_send(Arc::new(shred));
                }
                None => {}
            }
        }
    }

    /// One line on how repair is going.
    pub fn summary(&self) -> String {
        format!(
            "repair: asked for {} shreds, received {}, {} peers answering",
            self.asked.load(Ordering::Relaxed),
            self.received.load(Ordering::Relaxed),
            self.answering.lock().unwrap().len()
        )
    }
}
