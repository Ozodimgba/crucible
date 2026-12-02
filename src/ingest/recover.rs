//! Rebuilds missing data shreds. Any 32 of a set's 64 shreds are enough.
//!
//! solana-ledger needs a bank for this, and ingest has none.

use std::collections::{HashMap, hash_map::Entry};

use reed_solomon_erasure::galois_8::ReedSolomon;
use solana_hash::Hash;
use solana_ledger::shred::{self, Shred, merkle_tree::MerkleTree};
use solana_sha256_hasher::hashv;

use crate::format::block::DATA_SHRED_SIZE;

#[derive(Debug, thiserror::Error)]
pub enum RecoverError {
    #[error("code shred header is not usable")]
    BadCodeHeader,
    #[error("the set's proofs are not as long as its code shreds say")]
    ProofLengthMismatch,
    #[error("rebuilt set does not match the leader's merkle root")]
    MerkleRootMismatch,
    #[error("rebuilt shred is not the data shred expected at index {0}")]
    UnexpectedShred(u32),
    #[error(transparent)]
    ReedSolomon(#[from] reed_solomon_erasure::Error),
    #[error(transparent)]
    Shred(#[from] shred::Error),
}

/// Holds the Reed-Solomon tables so they are built once.
#[derive(Default)]
pub struct Recoverer {
    reed_solomon: HashMap<(usize, usize), ReedSolomon>,
}

impl Recoverer {
    /// Rebuild a set's missing data shreds. `None` if too few have arrived.
    pub fn recover<'a>(
        &mut self,
        data: impl IntoIterator<Item = &'a Shred>,
        code: impl IntoIterator<Item = &'a Shred>,
    ) -> Result<Option<Vec<Shred>>, RecoverError> {
        let mut code = code.into_iter().peekable();
        let Some(&any_code_shred) = code.peek() else {
            return Ok(None);
        };
        let set = FecSet::describe(any_code_shred)?;

        let mut pieces = set.lay_out(data, code);
        let missing: Vec<usize> = (0..set.header.num_data)
            .filter(|&i| pieces[i].is_none())
            .collect();
        if missing.is_empty() {
            return Ok(Some(Vec::new()));
        }
        if pieces.iter().flatten().count() < set.header.num_data {
            return Ok(None);
        }

        self.reed_solomon(&set)?.reconstruct(&mut pieces)?;
        let pieces: Vec<Vec<u8>> = pieces.into_iter().flatten().collect();

        let tree = set.merkle_tree(&pieces)?;
        if tree.root() != &set.merkle_root {
            return Err(RecoverError::MerkleRootMismatch);
        }

        let shreds: Result<Vec<Shred>, RecoverError> = missing
            .into_iter()
            .map(|position| set.data_shred(position, &pieces[position], &tree))
            .collect();
        shreds.map(Some)
    }

    fn reed_solomon(&mut self, set: &FecSet) -> Result<&ReedSolomon, RecoverError> {
        let key = (set.header.num_data, set.header.num_code);
        match self.reed_solomon.entry(key) {
            Entry::Occupied(entry) => Ok(entry.into_mut()),
            Entry::Vacant(entry) => Ok(entry.insert(ReedSolomon::new(key.0, key.1)?)),
        }
    }
}

pub fn num_data_shreds(code: &Shred) -> Option<usize> {
    CodeHeader::parse(code).map(|header| header.num_data)
}

// How a shred is laid out:
//
//   data shred, 1203 bytes
//   [ signature 64 | headers 24 | data        | chained root 32 | proof ]
//                  [        the piece         ]
//
//   code shred, 1228 bytes
//   [ signature 64 | headers 25 | parity      | chained root 32 | proof ]
//                               [  the piece  ]
//
// Reed-Solomon works on the pieces, which are the same length in both.
// A re-signed shred ends with one more 64-byte signature.

const SIGNATURE_SIZE: usize = 64;
const MERKLE_ROOT_SIZE: usize = 32;
const PROOF_ENTRY_SIZE: usize = 20;

const CODE_SHRED_SIZE: usize = 1228;
const CODE_HEADERS_END: usize = 89;

// Field offsets in a code shred.
const VARIANT_OFFSET: usize = 64;
const INDEX_OFFSET: usize = 73;
const NUM_DATA_OFFSET: usize = 83;
const NUM_CODE_OFFSET: usize = 85;
const POSITION_OFFSET: usize = 87;

/// Reed-Solomon's limit.
const MAX_PIECES: usize = 256;
const MERKLE_LEAF_PREFIX: &[u8] = b"\x00SOLANA_MERKLE_SHREDS_LEAF";

/// What one code shred says about its set. Others must agree.
struct FecSet<'a> {
    /// That code shred's bytes.
    reference: &'a [u8],
    /// Its headers.
    header: CodeHeader,
    slot: u64,
    first_data_index: u32,
    merkle_root: Hash,
}

impl<'a> FecSet<'a> {
    fn describe(code: &'a Shred) -> Result<Self, RecoverError> {
        Ok(Self {
            reference: code.payload().as_ref(),
            header: CodeHeader::parse(code).ok_or(RecoverError::BadCodeHeader)?,
            slot: code.slot(),
            first_data_index: code.fec_set_index(),
            merkle_root: code.merkle_root()?,
        })
    }

    fn num_pieces(&self) -> usize {
        self.header.num_data + self.header.num_code
    }

    /// The same in every shred of the set.
    fn signature(&self) -> &[u8] {
        &self.reference[..SIGNATURE_SIZE]
    }

    /// The previous set's merkle root, the same in every shred of the set.
    fn chained_root(&self) -> &[u8] {
        let start = CODE_HEADERS_END + self.header.piece_len;
        &self.reference[start..start + MERKLE_ROOT_SIZE]
    }

    /// Place each piece, data first, then code. Skip shreds of other sets.
    fn lay_out<'s>(
        &self,
        data: impl IntoIterator<Item = &'s Shred>,
        code: impl IntoIterator<Item = &'s Shred>,
    ) -> Vec<Option<Vec<u8>>> {
        let mut pieces = vec![None; self.num_pieces()];
        for shred in data {
            if let Some(position) = self.data_position(shred) {
                let payload: &[u8] = shred.payload().as_ref();
                pieces[position] =
                    Some(payload[SIGNATURE_SIZE..][..self.header.piece_len].to_vec());
            }
        }
        for shred in code {
            if let Some(position) = self.code_position(shred) {
                let payload: &[u8] = shred.payload().as_ref();
                pieces[position] =
                    Some(payload[CODE_HEADERS_END..][..self.header.piece_len].to_vec());
            }
        }
        pieces
    }

    fn data_position(&self, shred: &Shred) -> Option<usize> {
        let position = shred.index().checked_sub(self.first_data_index)? as usize;
        // A shred from another version of the block would ruin the rebuild.
        let belongs = position < self.header.num_data
            && shred.payload().len() == DATA_SHRED_SIZE
            && shred.merkle_root().ok() == Some(self.merkle_root);
        belongs.then_some(position)
    }

    fn code_position(&self, shred: &Shred) -> Option<usize> {
        let header = CodeHeader::parse(shred)?;
        let belongs = header.num_data == self.header.num_data
            && header.num_code == self.header.num_code
            && header.first_code_index == self.header.first_code_index
            && shred.merkle_root().ok() == Some(self.merkle_root);
        belongs.then_some(self.header.num_data + header.position)
    }

    /// One leaf per shred.
    fn merkle_tree(&self, pieces: &[Vec<u8>]) -> Result<MerkleTree, RecoverError> {
        let leaves = pieces.iter().enumerate().map(|(position, piece)| {
            Ok(match position.checked_sub(self.header.num_data) {
                // A data shred's headers are in its piece.
                None => hashv(&[MERKLE_LEAF_PREFIX, piece, self.chained_root()]),
                // A code shred's headers come first.
                Some(code_position) => hashv(&[
                    MERKLE_LEAF_PREFIX,
                    &self.code_headers(code_position),
                    piece,
                    self.chained_root(),
                ]),
            })
        });
        Ok(MerkleTree::try_new_with_len(leaves, self.num_pieces())?)
    }

    /// Code headers, without the signature. Only index and position differ.
    fn code_headers(&self, code_position: usize) -> [u8; CODE_HEADERS_END - SIGNATURE_SIZE] {
        let mut headers = [0u8; CODE_HEADERS_END - SIGNATURE_SIZE];
        headers.copy_from_slice(&self.reference[SIGNATURE_SIZE..CODE_HEADERS_END]);
        let index = self.header.first_code_index + code_position as u32;
        headers[INDEX_OFFSET - SIGNATURE_SIZE..][..4].copy_from_slice(&index.to_le_bytes());
        headers[POSITION_OFFSET - SIGNATURE_SIZE..][..2]
            .copy_from_slice(&(code_position as u16).to_le_bytes());
        headers
    }

    /// Turn a rebuilt piece into a data shred.
    fn data_shred(
        &self,
        position: usize,
        piece: &[u8],
        tree: &MerkleTree,
    ) -> Result<Shred, RecoverError> {
        let mut payload = Vec::with_capacity(DATA_SHRED_SIZE);
        payload.extend_from_slice(self.signature());
        payload.extend_from_slice(piece);
        payload.extend_from_slice(self.chained_root());
        let mut proof_entries = 0;
        for entry in tree.make_merkle_proof(position, self.num_pieces()) {
            payload.extend_from_slice(entry?);
            proof_entries += 1;
        }
        if proof_entries != self.header.proof_size {
            return Err(RecoverError::ProofLengthMismatch);
        }
        if self.header.resigned {
            payload.extend_from_slice(&self.reference[CODE_SHRED_SIZE - SIGNATURE_SIZE..]);
        }

        let index = self.first_data_index + position as u32;
        let shred = Shred::new_from_serialized_shred(payload)?;
        let as_expected = shred.is_data()
            && shred.slot() == self.slot
            && shred.index() == index
            && shred.merkle_root()? == self.merkle_root;
        if !as_expected {
            return Err(RecoverError::UnexpectedShred(index));
        }
        Ok(shred)
    }
}

/// The code headers recovery needs.
struct CodeHeader {
    num_data: usize,
    num_code: usize,
    /// Its place among the set's code shreds.
    position: usize,
    first_code_index: u32,
    piece_len: usize,
    proof_size: usize,
    resigned: bool,
}

impl CodeHeader {
    fn parse(code: &Shred) -> Option<Self> {
        let payload: &[u8] = code.payload().as_ref();
        if !code.is_code() || payload.len() != CODE_SHRED_SIZE {
            return None;
        }
        // High half: the kind of shred. Low half: the proof size.
        let variant = payload[VARIANT_OFFSET];
        let resigned = match variant & 0xf0 {
            0x60 => false,
            0x70 => true,
            _ => return None,
        };
        let proof_size = usize::from(variant & 0x0f);
        let after_piece = MERKLE_ROOT_SIZE
            + proof_size * PROOF_ENTRY_SIZE
            + if resigned { SIGNATURE_SIZE } else { 0 };
        let piece_len = (CODE_SHRED_SIZE - CODE_HEADERS_END).checked_sub(after_piece)?;

        let num_data = read_u16(payload, NUM_DATA_OFFSET);
        let num_code = read_u16(payload, NUM_CODE_OFFSET);
        let position = read_u16(payload, POSITION_OFFSET);
        let sane = num_data > 0
            && num_code > 0
            && num_data + num_code <= MAX_PIECES
            && position < num_code;
        if !sane {
            return None;
        }
        Some(Self {
            num_data,
            num_code,
            position,
            first_code_index: code.index().checked_sub(position as u32)?,
            piece_len,
            proof_size,
            resigned,
        })
    }
}

fn read_u16(bytes: &[u8], offset: usize) -> usize {
    usize::from(u16::from_le_bytes([bytes[offset], bytes[offset + 1]]))
}
