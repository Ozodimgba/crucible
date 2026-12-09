//! Writes blocks as a shredcap, which Firedancer and Mithril replay.
//!
//! A shredcap is a pcapng file, as tcpdump makes. One interface carries shreds
//! in UDP packets, the other carries each block's bank hash and root.

use std::io::{self, Write};

use solana_entry::entry::create_ticks;
use solana_hash::Hash;
use solana_keypair::Keypair;
use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shred, Shredder};

// Every part of a pcapng file, all numbers little endian:
//
//   [ type 4 | length 4 | body | length 4 ]
const SECTION: u32 = 0x0a0d_0d0a;
const INTERFACE: u32 = 1;
const PACKET: u32 = 6;
const BYTE_ORDER: u32 = 0x1a2b_3c4d;

/// The interfaces, numbered in the order they are written.
const SHREDS: u32 = 0;
const RECORDS: u32 = 1;
const LINK_IPV4: u16 = 228;
const LINK_USER0: u16 = 147;
const OPTION_NAME: u16 = 2;
const OPTION_TIME_UNIT: u16 = 9;
const NANOSECONDS: u8 = 9;

const BANK_HASH: u32 = 1;
const ROOT: u32 = 2;

const IP_HEADER_SIZE: usize = 20;
const UDP_HEADER_SIZE: usize = 8;
const UDP: u8 = 17;

pub struct ShredcapWriter<W: Write> {
    out: W,
}

impl<W: Write> ShredcapWriter<W> {
    /// `snapshot_slot` is where replay starts.
    pub fn new(out: W, snapshot_slot: u64, shred_version: u16) -> io::Result<Self> {
        let mut writer = Self { out };
        let mut section = BYTE_ORDER.to_le_bytes().to_vec();
        section.extend(1u16.to_le_bytes());
        section.extend(0u16.to_le_bytes());
        // The section's length is not known.
        section.extend(u64::MAX.to_le_bytes());
        writer.part(SECTION, &section)?;
        writer.interface(LINK_IPV4, b"lo")?;
        writer.interface(LINK_USER0, b"shredcap0")?;
        // Firedancer refuses a file that starts after the snapshot, and skips
        // shreds that don't. So start with a made-up one.
        writer.shred(&placeholder(snapshot_slot, shred_version)?)?;
        Ok(writer)
    }

    /// Write one block: its data shreds in order, and the chain's bank hash.
    /// Blocks go oldest first.
    pub fn write_block(&mut self, slot: u64, shreds: &[Shred], bank_hash: Hash) -> io::Result<()> {
        for shred in shreds {
            self.shred(shred)?;
        }
        let mut record = BANK_HASH.to_le_bytes().to_vec();
        record.extend(slot.to_le_bytes());
        record.extend(bank_hash.to_bytes());
        record.extend((shreds.len() as u64).to_le_bytes());
        self.packet(RECORDS, &record)?;
        let mut record = ROOT.to_le_bytes().to_vec();
        record.extend(slot.to_le_bytes());
        self.packet(RECORDS, &record)
    }

    pub fn finish(mut self) -> io::Result<W> {
        self.out.flush()?;
        Ok(self.out)
    }

    /// Write one shred as a UDP packet from this machine to itself.
    fn shred(&mut self, shred: &Shred) -> io::Result<()> {
        let payload: &[u8] = shred.payload().as_ref();
        let udp_length = UDP_HEADER_SIZE + payload.len();
        let mut packet = vec![0; IP_HEADER_SIZE + UDP_HEADER_SIZE];
        packet[0] = 0x45;
        packet[2..4].copy_from_slice(&((IP_HEADER_SIZE + udp_length) as u16).to_be_bytes());
        packet[6] = 0x40;
        packet[8] = 64;
        packet[9] = UDP;
        packet[12..16].copy_from_slice(&[127, 0, 0, 1]);
        packet[16..20].copy_from_slice(&[127, 0, 0, 1]);
        let checksum = ip_checksum(&packet[..IP_HEADER_SIZE]);
        packet[10..12].copy_from_slice(&checksum.to_be_bytes());
        packet[20..22].copy_from_slice(&42_424u16.to_be_bytes());
        packet[22..24].copy_from_slice(&8_003u16.to_be_bytes());
        packet[24..26].copy_from_slice(&(udp_length as u16).to_be_bytes());
        packet.extend(payload);
        self.packet(SHREDS, &packet)
    }

    fn interface(&mut self, link: u16, name: &[u8]) -> io::Result<()> {
        let mut body = link.to_le_bytes().to_vec();
        // Unused, then no limit on packet size.
        body.extend([0; 2 + 4]);
        option(&mut body, OPTION_TIME_UNIT, &[NANOSECONDS]);
        option(&mut body, OPTION_NAME, name);
        body.extend([0; 4]);
        self.part(INTERFACE, &body)
    }

    fn packet(&mut self, interface: u32, data: &[u8]) -> io::Result<()> {
        let length = (data.len() as u32).to_le_bytes();
        let mut body = interface.to_le_bytes().to_vec();
        // The time is not known.
        body.extend([0; 8]);
        body.extend(length);
        body.extend(length);
        body.extend(data);
        pad(&mut body);
        // No more options.
        body.extend([0; 4]);
        self.part(PACKET, &body)
    }

    fn part(&mut self, kind: u32, body: &[u8]) -> io::Result<()> {
        let length = (4 + 4 + body.len() as u32 + 4).to_le_bytes();
        self.out.write_all(&kind.to_le_bytes())?;
        self.out.write_all(&length)?;
        self.out.write_all(body)?;
        self.out.write_all(&length)
    }
}

fn option(body: &mut Vec<u8>, kind: u16, value: &[u8]) {
    body.extend(kind.to_le_bytes());
    body.extend((value.len() as u16).to_le_bytes());
    body.extend(value);
    pad(body);
}

/// Everything in pcapng starts on a multiple of 4.
fn pad(body: &mut Vec<u8>) {
    body.resize(body.len().next_multiple_of(4), 0);
}

fn ip_checksum(header: &[u8]) -> u16 {
    let sum: u32 = header
        .as_chunks()
        .0
        .iter()
        .map(|pair| u32::from(u16::from_be_bytes(*pair)))
        .sum();
    let folded = (sum & 0xffff) + (sum >> 16);
    !(folded as u16 + (folded >> 16) as u16)
}

/// A valid data shred of `slot`, signed by nobody in particular.
fn placeholder(slot: u64, shred_version: u16) -> io::Result<Shred> {
    let shredder = Shredder::new(slot, slot.saturating_sub(1), 0, shred_version)
        .map_err(|e| io::Error::other(e.to_string()))?;
    shredder
        .make_merkle_shreds_from_entries(
            &Keypair::new(),
            &create_ticks(1, 0, Hash::default()),
            false,
            Hash::default(),
            0,
            0,
            &ReedSolomonCache::default(),
            &mut ProcessShredsStats::default(),
        )
        .into_iter()
        .find(Shred::is_data)
        .ok_or_else(|| io::Error::other("could not make a placeholder shred"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Read the file back block by block: type and body.
    fn blocks(mut file: &[u8]) -> Vec<(u32, Vec<u8>)> {
        let number = |bytes: &[u8]| u32::from_le_bytes(bytes[..4].try_into().unwrap());
        let mut blocks = Vec::new();
        while !file.is_empty() {
            let length = number(&file[4..]) as usize;
            assert_eq!(length % 4, 0);
            assert_eq!(number(&file[length - 4..]) as usize, length);
            blocks.push((number(file), file[8..length - 4].to_vec()));
            file = &file[length..];
        }
        blocks
    }

    /// A packet's interface and data.
    fn packet(body: &[u8]) -> (u32, &[u8]) {
        let number = |at: usize| u32::from_le_bytes(body[at..at + 4].try_into().unwrap());
        assert_eq!(number(12), number(16));
        (number(0), &body[20..20 + number(12) as usize])
    }

    #[test]
    fn writes_the_blocks_hashes_and_roots() {
        let shreds = [placeholder(101, 42).unwrap(), placeholder(101, 42).unwrap()];
        let bank_hash = Hash::new_unique();
        let mut writer = ShredcapWriter::new(Vec::new(), 100, 42).unwrap();
        writer.write_block(101, &shreds, bank_hash).unwrap();
        let file = blocks(&writer.finish().unwrap());

        let kinds: Vec<u32> = file.iter().map(|(kind, _)| *kind).collect();
        assert_eq!(kinds[..3], [SECTION, INTERFACE, INTERFACE]);
        assert!(kinds[3..].iter().all(|&kind| kind == PACKET));
        let packets: Vec<_> = file[3..].iter().map(|(_, body)| packet(body)).collect();
        let interfaces: Vec<u32> = packets.iter().map(|(interface, _)| *interface).collect();
        assert_eq!(interfaces, [SHREDS, SHREDS, SHREDS, RECORDS, RECORDS]);

        // The first shred is the placeholder, then the block's own.
        let payload = |data: &[u8]| data[IP_HEADER_SIZE + UDP_HEADER_SIZE..].to_vec();
        let first = Shred::new_from_serialized_shred(payload(packets[0].1)).unwrap();
        assert_eq!((first.slot(), first.version()), (100, 42));
        for (shred, (_, data)) in shreds.iter().zip(&packets[1..]) {
            assert_eq!(payload(data), shred.payload().as_ref());
        }

        let mut record = BANK_HASH.to_le_bytes().to_vec();
        record.extend(101u64.to_le_bytes());
        record.extend(bank_hash.to_bytes());
        record.extend(2u64.to_le_bytes());
        assert_eq!(packets[3].1, record);
        let mut record = ROOT.to_le_bytes().to_vec();
        record.extend(101u64.to_le_bytes());
        assert_eq!(packets[4].1, record);
    }

    #[test]
    fn a_header_with_its_checksum_sums_to_zero() {
        let mut header = [
            0x45, 0, 4, 0xcf, 0, 0, 0x40, 0, 64, UDP, 0, 0, 127, 0, 0, 1, 127, 0, 0, 1,
        ];
        let checksum = ip_checksum(&header);
        header[10..12].copy_from_slice(&checksum.to_be_bytes());
        assert_eq!(ip_checksum(&header), 0);
    }
}
