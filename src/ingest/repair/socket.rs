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
/// Extra requests per round to new peers, which is how we find more.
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
            for peer in choose_peers(&answering, peers, position, count) {
                let packet = repair_request(&self.keypair, &peer.id, *want, count as u32, now_ms);
                if self.socket.send_to(&packet, peer.address).is_ok() {
                    self.asked.fetch_add(1, Ordering::Relaxed);
                }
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

/// Who to send one request to. The first requests of a round are the most
/// urgent, so a new peer gets a copy and never the only one.
fn choose_peers<'a>(
    answering: &[&'a RepairPeer],
    peers: &'a [RepairPeer],
    position: usize,
    count: usize,
) -> impl Iterator<Item = &'a RepairPeer> {
    // A big odd step scatters the order.
    let any = peers.get(count.wrapping_mul(7919) % peers.len().max(1));
    let (known, new) = if answering.len() < ENOUGH_PEERS {
        (None, any)
    } else {
        let known = answering.get(count % answering.len()).copied();
        (known, any.filter(|_| position < NEW_PEERS_PER_ROUND))
    };
    known.into_iter().chain(new)
}

#[cfg(test)]
mod tests {
    use solana_pubkey::Pubkey;

    use super::*;

    fn make_peers(count: u16) -> Vec<RepairPeer> {
        (0..count)
            .map(|port| RepairPeer {
                id: Pubkey::new_unique(),
                address: SocketAddr::from(([127, 0, 0, 1], 1_000 + port)),
            })
            .collect()
    }

    fn chosen(
        peers: &[RepairPeer],
        answering: usize,
        position: usize,
        count: usize,
    ) -> Vec<SocketAddr> {
        let answering: Vec<_> = peers.iter().take(answering).collect();
        choose_peers(&answering, peers, position, count)
            .map(|peer| peer.address)
            .collect()
    }

    #[test]
    fn every_request_goes_to_a_peer_that_has_answered() {
        let peers = make_peers(1_000);
        for position in 0..20 {
            for count in 0..500 {
                let chosen = chosen(&peers, ENOUGH_PEERS, position, count);
                assert!(chosen[0].port() < 1_000 + ENOUGH_PEERS as u16);
                // Only the first few also go to a new peer.
                let copies = if position < NEW_PEERS_PER_ROUND { 2 } else { 1 };
                assert_eq!(chosen.len(), copies);
            }
        }
    }

    #[test]
    fn anyone_is_asked_until_enough_have_answered() {
        let peers = make_peers(1_000);
        for answering in [0, ENOUGH_PEERS - 1] {
            let asked: HashSet<_> = (0..1_000)
                .flat_map(|count| chosen(&peers, answering, 10, count))
                .collect();
            assert_eq!(asked.len(), 1_000);
        }
    }

    #[test]
    fn with_no_peers_nobody_is_asked() {
        assert_eq!(choose_peers(&[], &[], 0, 0).count(), 0);
    }
}
