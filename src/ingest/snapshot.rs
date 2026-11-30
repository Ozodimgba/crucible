//! A peer's snapshot: where to get it, downloading it, and reading it as it
//! streams by, without storing it.
//!
//! An archive is a tar file compressed with zstd. Almost all of it is account
//! files, and each account file is a row of accounts.

use std::{
    io::{self, Read, Write},
    net::SocketAddr,
    time::Duration,
};

use solana_hash::Hash;
use solana_pubkey::Pubkey;

/// One snapshot archive a peer has: the slot it is of, and the hash in its file name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotArchive {
    pub slot: u64,
    pub hash: Hash,
}

/// A peer's offer of the chain's state at one slot.
///
/// The state is a full snapshot, plus an incremental one on top when the slot
/// is newer than the full snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotOffer {
    /// The peer's RPC address. It serves the archives over HTTP.
    pub rpc: SocketAddr,
    pub full: SnapshotArchive,
    pub incremental: Option<SnapshotArchive>,
}

impl SnapshotOffer {
    /// The slot this offer gives the state of.
    pub fn slot(&self) -> u64 {
        self.newest().slot
    }

    /// The archive taken at that slot: the incremental one if there is one.
    pub fn newest(&self) -> SnapshotArchive {
        self.incremental.unwrap_or(self.full)
    }

    /// Where the peer serves the chain's genesis archive. Replay needs it to load a bank.
    pub fn genesis_url(&self) -> String {
        format!("http://{}/genesis.tar.bz2", self.rpc)
    }

    // The file names below assume zstd. That is Agave's default, and gossip
    // does not say which compression a peer uses.

    pub fn full_url(&self) -> String {
        let SnapshotArchive { slot, hash } = self.full;
        format!("http://{}/snapshot-{slot}-{hash}.tar.zst", self.rpc)
    }

    pub fn incremental_url(&self) -> Option<String> {
        let SnapshotArchive { slot, hash } = self.incremental?;
        let base = self.full.slot;
        Some(format!(
            "http://{}/incremental-snapshot-{base}-{slot}-{hash}.tar.zst",
            self.rpc
        ))
    }
}

/// A peer gets this long to accept the connection. Most peers that list a
/// snapshot in gossip keep the port closed, so we must not wait long on each.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum DownloadError {
    #[error("could not reach {url}: {source}")]
    Unreachable { url: String, source: reqwest::Error },
    #[error("{url} answered {status}")]
    Refused {
        url: String,
        status: reqwest::StatusCode,
    },
}

/// A file being downloaded. Read it to get the bytes as they arrive.
pub struct Download {
    pub bytes: Box<dyn Read + Send>,
    /// The file's size, if the peer said.
    pub size: Option<u64>,
}

/// Start downloading `url`. Follows redirects, since some peers point to another server.
pub fn download(url: &str) -> Result<Download, DownloadError> {
    // The error would repeat the address, so it is taken out of it.
    let unreachable = |source: reqwest::Error| DownloadError::Unreachable {
        url: url.to_string(),
        source: source.without_url(),
    };
    let client = reqwest::blocking::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        // The whole file takes hours, so there is no limit on the total time.
        .timeout(None)
        .build()
        .map_err(unreachable)?;
    let response = client.get(url).send().map_err(unreachable)?;
    if !response.status().is_success() {
        return Err(DownloadError::Refused {
            url: url.to_string(),
            status: response.status(),
        });
    }
    Ok(Download {
        size: response.content_length(),
        bytes: Box::new(response),
    })
}

/// What a snapshot archive holds, counted while it streamed by.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ArchiveSummary {
    /// Files of accounts. Almost all of the archive is these.
    pub account_files: u64,
    pub account_bytes: u64,
    pub accounts: u64,
    /// Every other file, with its size. There are only a handful.
    pub other_files: Vec<(String, u64)>,
}

/// Read a snapshot archive from start to end, handing every account to `visit`.
///
/// `compressed` is the archive's bytes as a peer serves them: a tar file
/// compressed with zstd. Nothing is written to disk, and only one account is
/// held in memory at a time.
///
/// `visit` gets the slot the account was written in, and the account.
///
/// `other_file` gets every file that is not an account file, with its path
/// in the archive. It can read the file's bytes, or leave them.
pub fn read_archive(
    compressed: impl Read,
    mut visit: impl FnMut(u64, StoredAccount),
    mut other_file: impl FnMut(&str, &mut dyn Read) -> io::Result<()>,
) -> io::Result<ArchiveSummary> {
    let tar = zstd::stream::read::Decoder::new(compressed)?;
    let mut archive = tar::Archive::new(tar);
    let mut reader = AccountFileReader::default();
    let mut summary = ArchiveSummary::default();
    for file in archive.entries()? {
        let mut file = file?;
        if !file.header().entry_type().is_file() {
            continue;
        }
        let path = file.path()?.to_string_lossy().into_owned();
        let size = file.size();
        let Some(slot) = account_file_slot(&path) else {
            // Whatever is left unread is skipped when we move to the next file.
            other_file(&path, &mut file)?;
            summary.other_files.push((path, size));
            continue;
        };
        let accounts = reader
            .read(file, size, |account| visit(slot, account))
            .map_err(|e| io::Error::new(e.kind(), format!("{path}: {e}")))?;
        summary.account_files += 1;
        summary.account_bytes += size;
        summary.accounts += accounts;
    }
    Ok(summary)
}

/// Account files are named `accounts/<slot>.<id>`. Returns the slot.
fn account_file_slot(path: &str) -> Option<u64> {
    let name = path.strip_prefix("accounts/")?;
    let (slot, _id) = name.split_once('.')?;
    slot.parse().ok()
}

// How one account is laid out in the file. All numbers are little endian.
//
//   [ write version 8 | data length 8 | key 32 ]
//   [ lamports 8 | rent epoch 8 | owner 32 | executable 1 | unused 7 ]
//   [ old hash 32 ]
//   [ data ... ] then zeros up to the next multiple of 8
//
// The write version and the old hash are no longer used by Agave, but they
// still take up their space.
const HEADER_SIZE: usize = 136;
const DATA_LENGTH_OFFSET: usize = 8;
const KEY_OFFSET: usize = 16;
const LAMPORTS_OFFSET: usize = 48;
const RENT_EPOCH_OFFSET: usize = 56;
const OWNER_OFFSET: usize = 64;
const EXECUTABLE_OFFSET: usize = 96;
/// Accounts are padded so each one starts on a multiple of this.
const ALIGNMENT: u64 = 8;
/// The most data the chain lets one account hold.
const MAX_DATA_LENGTH: u64 = 10 * 1024 * 1024;

/// One account as a snapshot stores it. `data` is only valid during the visit.
#[derive(Debug, PartialEq, Eq)]
pub struct StoredAccount<'a> {
    pub key: Pubkey,
    pub lamports: u64,
    pub rent_epoch: u64,
    pub owner: Pubkey,
    pub executable: bool,
    pub data: &'a [u8],
}

/// Reads account files one after another, reusing one buffer for account data.
#[derive(Default)]
pub struct AccountFileReader {
    data: Vec<u8>,
}

impl AccountFileReader {
    /// Read every account in one file and hand each to `visit`.
    ///
    /// `size` is the file's length. Returns how many accounts were read.
    pub fn read(
        &mut self,
        mut file: impl Read,
        size: u64,
        mut visit: impl FnMut(StoredAccount),
    ) -> io::Result<u64> {
        let mut left = size;
        let mut accounts = 0;
        // A tail too short to hold an account is padding.
        while left >= HEADER_SIZE as u64 {
            let mut header = [0u8; HEADER_SIZE];
            file.read_exact(&mut header)?;
            left -= HEADER_SIZE as u64;

            let data_length = read_u64(&header, DATA_LENGTH_OFFSET);
            if data_length > MAX_DATA_LENGTH || data_length > left {
                return Err(bad_file(format!(
                    "account {accounts} says it has {data_length} bytes of data, with {left} \
                     bytes left in the file"
                )));
            }
            self.data.resize(data_length as usize, 0);
            file.read_exact(&mut self.data)?;
            left -= data_length;

            let padding = data_length.next_multiple_of(ALIGNMENT) - data_length;
            let padding = padding.min(left);
            io::copy(&mut file.by_ref().take(padding), &mut io::sink())?;
            left -= padding;

            visit(StoredAccount {
                key: read_key(&header, KEY_OFFSET),
                lamports: read_u64(&header, LAMPORTS_OFFSET),
                rent_epoch: read_u64(&header, RENT_EPOCH_OFFSET),
                owner: read_key(&header, OWNER_OFFSET),
                executable: header[EXECUTABLE_OFFSET] != 0,
                data: &self.data,
            });
            accounts += 1;
        }
        Ok(accounts)
    }
}

/// Write one account the way an account file stores it. This is the reverse
/// of what [`AccountFileReader`] reads.
pub fn write_account(mut out: impl Write, account: &StoredAccount) -> io::Result<()> {
    let mut header = [0u8; HEADER_SIZE];
    let data_length = account.data.len() as u64;
    header[DATA_LENGTH_OFFSET..][..8].copy_from_slice(&data_length.to_le_bytes());
    header[KEY_OFFSET..][..32].copy_from_slice(account.key.as_ref());
    header[LAMPORTS_OFFSET..][..8].copy_from_slice(&account.lamports.to_le_bytes());
    header[RENT_EPOCH_OFFSET..][..8].copy_from_slice(&account.rent_epoch.to_le_bytes());
    header[OWNER_OFFSET..][..32].copy_from_slice(account.owner.as_ref());
    header[EXECUTABLE_OFFSET] = account.executable as u8;
    out.write_all(&header)?;
    out.write_all(account.data)?;
    let padding = (data_length.next_multiple_of(ALIGNMENT) - data_length) as usize;
    out.write_all(&[0u8; ALIGNMENT as usize][..padding])
}

fn read_u64(header: &[u8; HEADER_SIZE], offset: usize) -> u64 {
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&header[offset..offset + 8]);
    u64::from_le_bytes(bytes)
}

fn read_key(header: &[u8; HEADER_SIZE], offset: usize) -> Pubkey {
    let mut bytes = [0u8; 32];
    bytes.copy_from_slice(&header[offset..offset + 32]);
    Pubkey::new_from_array(bytes)
}

fn bad_file(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offer(incremental: Option<u64>) -> SnapshotOffer {
        SnapshotOffer {
            rpc: "10.0.0.1:8899".parse().unwrap(),
            full: SnapshotArchive {
                slot: 1_000,
                hash: Hash::new_from_array([1; 32]),
            },
            incremental: incremental.map(|slot| SnapshotArchive {
                slot,
                hash: Hash::new_from_array([2; 32]),
            }),
        }
    }

    #[test]
    fn a_full_snapshot_alone_gives_the_state_at_its_own_slot() {
        let offer = offer(None);
        assert_eq!(offer.slot(), 1_000);
        assert_eq!(
            offer.full_url(),
            "http://10.0.0.1:8899/snapshot-1000-4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi.tar.zst"
        );
        assert_eq!(offer.incremental_url(), None);
    }

    #[test]
    fn an_incremental_snapshot_gives_the_state_at_its_slot() {
        let offer = offer(Some(1_050));
        assert_eq!(offer.slot(), 1_050);
        assert_eq!(
            offer.incremental_url().unwrap(),
            "http://10.0.0.1:8899/incremental-snapshot-1000-1050-8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR.tar.zst"
        );
    }
}

#[cfg(test)]
mod archive_tests {
    use solana_pubkey::Pubkey;

    use super::account_file_tests::account_bytes;
    use super::*;

    /// A small archive in the same shape as a real snapshot.
    fn make_archive(files: &[(&str, Vec<u8>)]) -> Vec<u8> {
        let mut tar = tar::Builder::new(Vec::new());
        tar.append_dir("accounts", ".").unwrap();
        for (path, bytes) in files {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            tar.append_data(&mut header, path, &bytes[..]).unwrap();
        }
        zstd::encode_all(&tar.into_inner().unwrap()[..], 0).unwrap()
    }

    #[test]
    fn visits_every_account_with_its_slot_and_lists_the_other_files() {
        let (alice, bob, carol) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        let owner = Pubkey::new_unique();
        let mut slot_100 = account_bytes(alice, 1, owner, false, &[1; 10]);
        slot_100.extend(account_bytes(bob, 2, owner, false, &[2; 3]));
        let slot_101 = account_bytes(carol, 3, owner, false, &[]);
        let archive = make_archive(&[
            ("version", b"1.2.0".to_vec()),
            ("accounts/100.1", slot_100.clone()),
            ("accounts/101.2", slot_101.clone()),
            ("snapshots/101/101", vec![0; 300]),
        ]);

        let mut seen = Vec::new();
        let mut others = Vec::new();
        let summary = read_archive(
            &archive[..],
            |slot, account| seen.push((slot, account.key, account.lamports)),
            |path, file| {
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)?;
                others.push((path.to_string(), bytes));
                Ok(())
            },
        )
        .unwrap();
        // The other files come with their contents.
        assert_eq!(others[0], ("version".to_string(), b"1.2.0".to_vec()));
        assert_eq!(others[1].1.len(), 300);

        assert_eq!(seen, vec![(100, alice, 1), (100, bob, 2), (101, carol, 3)]);
        assert_eq!(summary.account_files, 2);
        assert_eq!(summary.accounts, 3);
        assert_eq!(
            summary.account_bytes,
            (slot_100.len() + slot_101.len()) as u64
        );
        assert_eq!(
            summary.other_files,
            vec![
                ("version".to_string(), 5),
                ("snapshots/101/101".to_string(), 300)
            ]
        );
    }

    #[test]
    fn fails_on_an_archive_that_was_cut_short() {
        let file = account_bytes(
            Pubkey::new_unique(),
            1,
            Pubkey::new_unique(),
            false,
            &[5; 100_000],
        );
        let archive = make_archive(&[("accounts/100.1", file)]);
        // Random-looking data would compress badly, so cut close to the end.
        let cut = &archive[..archive.len() - 8];
        assert!(read_archive(cut, |_, _| {}, |_, _| Ok(())).is_err());
    }

    #[test]
    fn fails_on_bytes_that_are_not_an_archive() {
        let not_an_archive = &b"<html>not found</html>"[..];
        assert!(read_archive(not_an_archive, |_, _| {}, |_, _| Ok(())).is_err());
    }
}

#[cfg(test)]
mod account_file_tests {
    use super::*;

    /// The bytes of one account, laid out as a snapshot stores it.
    pub(super) fn account_bytes(
        key: Pubkey,
        lamports: u64,
        owner: Pubkey,
        executable: bool,
        data: &[u8],
    ) -> Vec<u8> {
        let account = StoredAccount {
            key,
            lamports,
            rent_epoch: u64::MAX,
            owner,
            executable,
            data,
        };
        let mut bytes = Vec::new();
        write_account(&mut bytes, &account).unwrap();
        bytes
    }

    #[test]
    fn a_written_account_has_the_layout_agave_uses() {
        let (key, owner) = (Pubkey::new_unique(), Pubkey::new_unique());
        let bytes = account_bytes(key, 7, owner, true, &[1, 2, 3]);
        // 136 bytes of header, 3 of data, 5 of padding.
        assert_eq!(bytes.len(), 144);
        assert_eq!(bytes[8..16], 3u64.to_le_bytes());
        assert_eq!(bytes[16..48], *key.as_ref());
        assert_eq!(bytes[48..56], 7u64.to_le_bytes());
        assert_eq!(bytes[64..96], *owner.as_ref());
        assert_eq!(bytes[96], 1);
        assert_eq!(bytes[136..139], [1, 2, 3]);
        assert_eq!(bytes[139..], [0; 5]);
    }

    fn read_all(file: &[u8]) -> io::Result<Vec<(Pubkey, u64, Pubkey, bool, Vec<u8>)>> {
        let mut seen = Vec::new();
        let count = AccountFileReader::default().read(file, file.len() as u64, |account| {
            seen.push((
                account.key,
                account.lamports,
                account.owner,
                account.executable,
                account.data.to_vec(),
            ));
        })?;
        assert_eq!(count as usize, seen.len());
        Ok(seen)
    }

    #[test]
    fn reads_every_account_in_a_file() {
        let (alice, bob, carol) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        let owner = Pubkey::new_unique();
        // Data lengths that need 3, 0 and 7 bytes of padding.
        let mut file = account_bytes(alice, 10, owner, false, &[1, 2, 3, 4, 5]);
        file.extend(account_bytes(bob, 20, owner, true, &[9; 16]));
        file.extend(account_bytes(carol, 0, owner, false, &[7]));

        assert_eq!(
            read_all(&file).unwrap(),
            vec![
                (alice, 10, owner, false, vec![1, 2, 3, 4, 5]),
                (bob, 20, owner, true, vec![9; 16]),
                (carol, 0, owner, false, vec![7]),
            ]
        );
    }

    #[test]
    fn an_empty_file_has_no_accounts() {
        assert_eq!(read_all(&[]).unwrap(), vec![]);
    }

    #[test]
    fn fails_when_an_account_says_it_is_longer_than_the_file() {
        let mut file = account_bytes(
            Pubkey::new_unique(),
            1,
            Pubkey::new_unique(),
            false,
            &[0; 64],
        );
        file.truncate(file.len() - 32);
        assert!(read_all(&file).is_err());
    }
}
