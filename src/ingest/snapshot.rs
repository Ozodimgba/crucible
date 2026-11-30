//! Where to get a snapshot from, and how to start downloading it.

use std::{io::Read, net::SocketAddr, time::Duration};

use solana_hash::Hash;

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
