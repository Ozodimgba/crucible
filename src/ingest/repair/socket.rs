use std::{
    collections::HashSet,
    net::{SocketAddr, UdpSocket},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use solana_keypair::Keypair;
use solana_ledger::shred::Shred;
use tokio::sync::mpsc::Sender;

use super::{Reply, Want, read_reply, request as repair_request};
use crate::ingest::chainsmoker::RepairPeer;

/// How often the reader checks whether to stop.
const READ_TIMEOUT: Duration = Duration::from_millis(500);
/// Once this many peers answer, we ask only them.
const ENOUGH_PEERS: usize = 8;
/// Requests per round to new peers, which is how we find more.
const NEW_PEERS_PER_ROUND: usize = 4;

pub struct Repair {
    socket: UdpSocket,
    keypair: Arc<Keypair>,
    /// Peers that have answered.
    answering: Mutex<HashSet<SocketAddr>>,
    asked: AtomicU64,
    received: AtomicU64,
    /// So each request picks a different peer.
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
            // Ask everyone until enough answer. Then keep trying a few new ones.
            let explore = answering.len() < ENOUGH_PEERS || position < NEW_PEERS_PER_ROUND;
            let peer = if explore || answering.is_empty() {
                // A big odd step scatters the order.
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

    /// Answer pings and pass shreds on, until `stop` is set.
    pub fn read_replies(&self, shreds: Sender<Arc<Shred>>, stop: &AtomicBool) {
        let mut buffer = [0u8; 1500];
        while !stop.load(Ordering::Relaxed) {
            // Nearly always the read timeout.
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

    pub fn summary(&self) -> String {
        format!(
            "repair: asked for {} shreds, received {}, {} peers answering",
            self.asked.load(Ordering::Relaxed),
            self.received.load(Ordering::Relaxed),
            self.answering.lock().unwrap().len()
        )
    }
}
