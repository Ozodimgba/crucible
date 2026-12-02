//! Asks peers for missing shreds, the way Agave nodes do.
//!
//! A request is a small signed packet. A peer first answers with a ping,
//! and serves us once we answer it. `socket` does the sending.

use solana_gossip::ping_pong::{Ping, Pong};
use solana_keypair::Keypair;
use solana_ledger::shred::Shred;
use solana_pubkey::Pubkey;
use solana_signer::Signer;

#[cfg(feature = "chainsmoker")]
mod socket;
#[cfg(feature = "chainsmoker")]
pub use socket::Repair;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Want {
    Shred {
        slot: u64,
        index: u32,
    },
    /// The last data shred at or after `index`, for when we don't know the end.
    Highest {
        slot: u64,
        index: u32,
    },
}

impl Want {
    pub fn slot(&self) -> u64 {
        match *self {
            Self::Shred { slot, .. } | Self::Highest { slot, .. } => slot,
        }
    }
}

// A request, all numbers little endian:
//
//   [ kind 4 | signature 64 | our key 32 | peer's key 32 | time 8 | nonce 4 | slot 8 | index 8 ]
//
// The signature covers everything but itself.
const KIND_SIZE: usize = 4;
const SIGNATURE_SIZE: usize = 64;
const REQUEST_SIZE: usize = 160;
/// Agave's number for each kind of packet.
const KIND_PONG: u32 = 7;
const KIND_SHRED: u32 = 8;
const KIND_HIGHEST: u32 = 9;
/// A ping starts with this and is exactly this long.
const KIND_PING: u32 = 0;
const PING_SIZE: usize = 132;
/// A shred reply ends with the nonce.
const NONCE_SIZE: usize = 4;

/// Build a request. Peers refuse one whose time is far from theirs.
pub fn request(keypair: &Keypair, peer: &Pubkey, want: Want, nonce: u32, now_ms: u64) -> Vec<u8> {
    let (kind, slot, index) = match want {
        Want::Shred { slot, index } => (KIND_SHRED, slot, index),
        Want::Highest { slot, index } => (KIND_HIGHEST, slot, index),
    };
    let mut packet = Vec::with_capacity(REQUEST_SIZE);
    packet.extend_from_slice(&kind.to_le_bytes());
    packet.extend_from_slice(&[0u8; SIGNATURE_SIZE]);
    packet.extend_from_slice(keypair.pubkey().as_ref());
    packet.extend_from_slice(peer.as_ref());
    packet.extend_from_slice(&now_ms.to_le_bytes());
    packet.extend_from_slice(&nonce.to_le_bytes());
    packet.extend_from_slice(&slot.to_le_bytes());
    packet.extend_from_slice(&u64::from(index).to_le_bytes());

    let signed = [&packet[..KIND_SIZE], &packet[KIND_SIZE + SIGNATURE_SIZE..]].concat();
    let signature = keypair.sign_message(&signed);
    packet[KIND_SIZE..KIND_SIZE + SIGNATURE_SIZE].copy_from_slice(signature.as_ref());
    packet
}

#[derive(Debug)]
pub enum Reply {
    /// Send these bytes back to prove we are there.
    Pong(Vec<u8>),
    Shred(Shred),
}

/// `None` if it is neither a ping nor a shred.
pub fn read_reply(packet: &[u8], keypair: &Keypair) -> Option<Reply> {
    if packet.len() == PING_SIZE && packet[..KIND_SIZE] == KIND_PING.to_le_bytes() {
        let ping: Ping<32> = wincode::deserialize(&packet[KIND_SIZE..]).ok()?;
        let mut pong = KIND_PONG.to_le_bytes().to_vec();
        pong.extend(wincode::serialize(&Pong::new(&ping, keypair)).ok()?);
        return Some(Reply::Pong(pong));
    }
    let shred = packet.get(..packet.len().checked_sub(NONCE_SIZE)?)?;
    Shred::new_from_serialized_shred(shred.to_vec())
        .ok()
        .map(Reply::Shred)
}

#[cfg(test)]
mod tests {
    use solana_entry::entry::create_ticks;
    use solana_hash::Hash;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
    use solana_signature::Signature;

    use super::*;

    #[test]
    fn a_request_has_agaves_layout_and_a_good_signature() {
        let keypair = Keypair::new();
        let peer = Pubkey::new_unique();
        let want = Want::Shred {
            slot: 1_000,
            index: 77,
        };

        let packet = request(&keypair, &peer, want, 42, 1_700_000_000_000);

        assert_eq!(packet.len(), REQUEST_SIZE);
        assert_eq!(packet[..4], 8u32.to_le_bytes());
        assert_eq!(packet[68..100], *keypair.pubkey().as_ref());
        assert_eq!(packet[100..132], *peer.as_ref());
        assert_eq!(packet[132..140], 1_700_000_000_000u64.to_le_bytes());
        assert_eq!(packet[140..144], 42u32.to_le_bytes());
        assert_eq!(packet[144..152], 1_000u64.to_le_bytes());
        assert_eq!(packet[152..160], 77u64.to_le_bytes());

        // The signature covers everything but itself.
        let signature = Signature::try_from(&packet[4..68]).unwrap();
        let signed = [&packet[..4], &packet[68..]].concat();
        assert!(signature.verify(keypair.pubkey().as_ref(), &signed));
    }

    #[test]
    fn asking_for_the_last_shred_is_its_own_kind() {
        let want = Want::Highest { slot: 5, index: 0 };
        let packet = request(&Keypair::new(), &Pubkey::new_unique(), want, 1, 1);
        assert_eq!(packet[..4], 9u32.to_le_bytes());
    }

    #[test]
    fn a_ping_is_answered_with_a_pong_the_peer_accepts() {
        let (peer, us) = (Keypair::new(), Keypair::new());
        let ping = Ping::<32>::new([7; 32], &peer);
        let mut packet = 0u32.to_le_bytes().to_vec();
        packet.extend(wincode::serialize(&ping).unwrap());
        assert_eq!(packet.len(), PING_SIZE);

        let Some(Reply::Pong(pong)) = read_reply(&packet, &us) else {
            panic!("a ping should be answered with a pong");
        };

        assert_eq!(pong[..4], 7u32.to_le_bytes());
        let read_back: Pong = wincode::deserialize(&pong[4..]).unwrap();
        assert_eq!(read_back, Pong::new(&ping, &us));
        assert_eq!(read_back.from(), &us.pubkey());
    }

    #[test]
    fn a_shred_reply_is_the_shred_then_four_more_bytes() {
        let shred = Shredder::new(1_000, 999, 0, 42)
            .unwrap()
            .make_merkle_shreds_from_entries(
                &Keypair::new(),
                &create_ticks(1, 1, Hash::new_unique()),
                true,
                Hash::new_unique(),
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            )
            .remove(0);
        let mut packet = AsRef::<[u8]>::as_ref(shred.payload()).to_vec();
        packet.extend(42u32.to_le_bytes());

        let Some(Reply::Shred(read_back)) = read_reply(&packet, &Keypair::new()) else {
            panic!("a shred should come back");
        };
        assert_eq!(read_back.slot(), 1_000);
        assert_eq!(read_back.index(), shred.index());
    }

    #[test]
    fn anything_else_is_ignored() {
        assert!(read_reply(&[1, 2, 3], &Keypair::new()).is_none());
        assert!(read_reply(&[9; 200], &Keypair::new()).is_none());
    }
}
