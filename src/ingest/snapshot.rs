//! A peer's snapshot: finding it, and reading it as it streams by.

use std::{
    io::{self, Read},
    net::SocketAddr,
    time::Duration,
};

use crate::format::{
    account_file::{AccountFileReader, StoredAccount},
    blocks_dir::SnapshotArchive,
};

/// A peer's snapshot: a full archive, and maybe an incremental on top.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotOffer {
    /// Serves the archives over HTTP.
    pub rpc: SocketAddr,
    pub full: SnapshotArchive,
    pub incremental: Option<SnapshotArchive>,
}

impl SnapshotOffer {
    pub fn slot(&self) -> u64 {
        self.newest().slot
    }

    /// The incremental if there is one.
    pub fn newest(&self) -> SnapshotArchive {
        self.incremental.unwrap_or(self.full)
    }

    pub fn genesis_url(&self) -> String {
        format!("http://{}/genesis.tar.bz2", self.rpc)
    }

    // Gossip doesn't say the compression. Zstd is Agave's default.

    pub fn full_url(&self) -> String {
        format!("http://{}/{}", self.rpc, self.full.file_name())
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

/// Most peers keep the port closed, so don't wait long.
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

pub struct Download {
    pub bytes: Box<dyn Read + Send>,
    /// If the peer said.
    pub size: Option<u64>,
}

/// Follows redirects, since some peers use another server.
pub fn download(url: &str) -> Result<Download, DownloadError> {
    // Our error already has the address.
    let unreachable = |source: reqwest::Error| DownloadError::Unreachable {
        url: url.to_string(),
        source: source.without_url(),
    };
    let client = reqwest::blocking::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        // A download takes hours, so no time limit.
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

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ArchiveSummary {
    pub account_files: u64,
    pub account_bytes: u64,
    pub accounts: u64,
    pub other_files: Vec<(String, u64)>,
}

/// Hand every account in an archive to `visit`, with the slot it was written in.
///
/// Nothing is stored, and one account is in memory at a time.
/// `other_file` gets the path and contents of every other file.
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
            // Unread bytes are skipped.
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

/// The slot in `accounts/<slot>.<id>`.
fn account_file_slot(path: &str) -> Option<u64> {
    let name = path.strip_prefix("accounts/")?;
    let (slot, _id) = name.split_once('.')?;
    slot.parse().ok()
}

#[cfg(test)]
mod tests {
    use solana_hash::Hash;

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

    use super::*;
    use crate::format::account_file::tests::account_bytes;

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
        // Cut close to the end, because the data compresses badly.
        let cut = &archive[..archive.len() - 8];
        assert!(read_archive(cut, |_, _| {}, |_, _| Ok(())).is_err());
    }

    #[test]
    fn fails_on_bytes_that_are_not_an_archive() {
        let not_an_archive = &b"<html>not found</html>"[..];
        assert!(read_archive(not_an_archive, |_, _| {}, |_, _| Ok(())).is_err());
    }
}
