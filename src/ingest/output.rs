//! Writes what ingest made to a folder on disk.
//!
//! The folder holds:
//! - `run.txt`: the snapshot slot, then for each block its slot, its parent's
//!   slot, and the real chain's bank hash where the run's votes tell us.
//! - `blocks/<slot>.shreds`: one block's data shreds, in order, one after
//!   another. Every data shred is the same size, so no separators are needed.
//! - `accounts`: the kept accounts, laid out the way a snapshot's account files are.
//! - `snapshot/`: the snapshot's own files that are not accounts, byte for
//!   byte. The bank's state and its accounts hash are in there, untouched.
//! - `snapshot-<slot>-<hash>.tar.zst`: the two above packed as a snapshot
//!   archive in Agave's own layout, so Agave's loader can read it.

use std::{
    fs::{self, File},
    io::{self, BufWriter, Read, Write},
    path::{Component, Path, PathBuf},
};

use solana_hash::Hash;
use solana_ledger::shred::Shred;

use std::collections::HashSet;

use solana_pubkey::Pubkey;

use super::{
    AccountSet, Run, SnapshotArchive,
    accounts::vote_identity,
    archive::{AccountFileReader, write_account},
};

/// What `run.txt` says for a bank hash the run's votes did not tell us.
const UNKNOWN: &str = "unknown";
/// The size of every data shred.
const DATA_SHRED_SIZE: usize = 1203;
/// The largest account file Agave accepts.
const MAX_ACCOUNT_FILE_SIZE: u64 = 16 * 1024 * 1024 * 1024;

/// Write a run's blocks and its kept accounts into `dir`.
pub fn write_run(dir: &Path, run: &Run, accounts: &AccountSet) -> io::Result<()> {
    let blocks_dir = dir.join("blocks");
    fs::create_dir_all(&blocks_dir)?;

    let mut list = format!("snapshot_slot {}\n", run.snapshot_slot);
    for block in &run.blocks {
        let mut file = BufWriter::new(File::create(block_path(dir, block.slot))?);
        for shred in &block.shreds {
            file.write_all(shred.payload().as_ref())?;
        }
        file.flush()?;
        let bank_hash = run
            .bank_hash(block.slot)
            .map_or(UNKNOWN.to_string(), |hash| hash.to_string());
        list.push_str(&format!(
            "block {} parent {} bank_hash {bank_hash}\n",
            block.slot, block.parent_slot
        ));
    }
    fs::write(dir.join("run.txt"), list)?;

    let mut file = BufWriter::new(File::create(dir.join("accounts"))?);
    for (key, account) in accounts.accounts() {
        write_account(&mut file, &account.as_stored(*key))?;
    }
    file.flush()
}

/// The keys of the accounts a folder already holds, and the validators its
/// vote accounts vote for.
pub fn held_keys(dir: &Path) -> io::Result<(HashSet<Pubkey>, HashSet<Pubkey>)> {
    let file = File::open(dir.join("accounts"))?;
    let size = file.metadata()?.len();
    let mut keys = HashSet::new();
    let mut validators = HashSet::new();
    AccountFileReader::default().read(io::BufReader::new(file), size, |account| {
        keys.insert(account.key);
        validators.extend(vote_identity(&account.owner, account.data));
    })?;
    Ok((keys, validators))
}

/// Add accounts to the end of a folder's accounts. They must not be in it already.
pub fn append_accounts(dir: &Path, accounts: &AccountSet) -> io::Result<()> {
    let file = fs::OpenOptions::new()
        .append(true)
        .open(dir.join("accounts"))?;
    let mut file = BufWriter::new(file);
    for (key, account) in accounts.accounts() {
        write_account(&mut file, &account.as_stored(*key))?;
    }
    file.flush()
}

/// The snapshot slot and hash in a mini snapshot's file name.
pub fn snapshot_name(path: &Path) -> Option<SnapshotArchive> {
    let name = path.file_name()?.to_str()?;
    let rest = name.strip_prefix("snapshot-")?.strip_suffix(".tar.zst")?;
    let (slot, hash) = rest.split_once('-')?;
    Some(SnapshotArchive {
        slot: slot.parse().ok()?,
        hash: hash.parse().ok()?,
    })
}

fn block_path(dir: &Path, slot: u64) -> PathBuf {
    dir.join("blocks").join(format!("{slot}.shreds"))
}

/// One block as `run.txt` lists it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListedBlock {
    pub slot: u64,
    pub parent_slot: u64,
    /// The real chain's bank hash for this block, if the run's votes told us.
    pub bank_hash: Option<Hash>,
}

/// What `run.txt` in a folder says: the snapshot slot, then the blocks in order.
pub fn read_run_list(dir: &Path) -> io::Result<(u64, Vec<ListedBlock>)> {
    let bad = || io::Error::new(io::ErrorKind::InvalidData, "run.txt is not as expected");
    let text = fs::read_to_string(dir.join("run.txt"))?;
    let mut snapshot_slot = None;
    let mut blocks = Vec::new();
    for line in text.lines() {
        let words: Vec<&str> = line.split_whitespace().collect();
        match words[..] {
            ["snapshot_slot", slot] => snapshot_slot = Some(slot.parse().map_err(|_| bad())?),
            ["block", slot, "parent", parent, "bank_hash", hash] => blocks.push(ListedBlock {
                slot: slot.parse().map_err(|_| bad())?,
                parent_slot: parent.parse().map_err(|_| bad())?,
                bank_hash: match hash {
                    UNKNOWN => None,
                    hash => Some(hash.parse().map_err(|_| bad())?),
                },
            }),
            _ => return Err(bad()),
        }
    }
    Ok((snapshot_slot.ok_or_else(bad)?, blocks))
}

/// Read back one block's data shreds from a folder [`write_run`] wrote.
pub fn read_block_shreds(dir: &Path, slot: u64) -> io::Result<Vec<Shred>> {
    let bytes = fs::read(block_path(dir, slot))?;
    if bytes.len() % DATA_SHRED_SIZE != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("block {slot}'s file is not a whole number of shreds"),
        ));
    }
    bytes
        .chunks(DATA_SHRED_SIZE)
        .map(|shred| {
            // The shred error can't be carried in an io error, so its text is.
            Shred::new_from_serialized_shred(shred.to_vec())
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
        })
        .collect()
}

/// Pack `dir/snapshot` and `dir/accounts` into one snapshot archive, laid out
/// and named the way Agave's own archives are. Returns where it was written.
///
/// `snapshot` is the archive the saved files came from. Its hash goes in the
/// file name, because Agave checks the name against the bank inside.
pub fn write_snapshot_archive(dir: &Path, snapshot: SnapshotArchive) -> io::Result<PathBuf> {
    let SnapshotArchive { slot, hash } = snapshot;
    let accounts = dir.join("accounts");
    if fs::metadata(&accounts)?.len() > MAX_ACCOUNT_FILE_SIZE {
        return Err(io::Error::other(
            "the kept accounts are too big for one account file",
        ));
    }
    let path = dir.join(format!("snapshot-{slot}-{hash}.tar.zst"));
    let mut tar = tar::Builder::new(zstd::Encoder::new(File::create(&path)?, 0)?);

    // Same order Agave writes them in: version, the bank's files, then accounts.
    let saved = dir.join("snapshot");
    tar.append_path_with_name(saved.join("version"), "version")?;
    tar.append_dir_all("snapshots", saved.join("snapshots"))?;
    tar.append_dir("accounts", dir)?;
    // Agave wants one account file per slot. Ours all go in the snapshot's slot.
    tar.append_path_with_name(&accounts, format!("accounts/{slot}.0"))?;

    tar.into_inner()?.finish()?.flush()?;
    Ok(path)
}

/// Save one of the snapshot's own files under `dir/snapshot`, keeping its path.
pub fn save_snapshot_file(dir: &Path, path: &str, mut contents: impl Read) -> io::Result<()> {
    // The path comes from a peer. It must stay inside our folder.
    let path = Path::new(path);
    if !path
        .components()
        .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("snapshot file has an unsafe path: {}", path.display()),
        ));
    }
    let target = dir.join("snapshot").join(path);
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    io::copy(&mut contents, &mut File::create(target)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use solana_entry::entry::create_ticks;
    use solana_hash::Hash;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};
    use solana_pubkey::Pubkey;

    use super::*;
    use crate::ingest::{Block, BlockKeys, StoredAccount, archive::AccountFileReader};

    /// A fresh empty folder for one test.
    fn test_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("crucible-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    /// The data shreds of a small block, made the way a leader makes them.
    fn data_shreds_of_slot(slot: u64) -> Vec<Arc<Shred>> {
        Shredder::new(slot, slot - 1, 0, 42)
            .unwrap()
            .make_merkle_shreds_from_entries(
                &Keypair::new(),
                &create_ticks(64, 1, Hash::new_unique()),
                true,
                Hash::new_unique(),
                0,
                0,
                &ReedSolomonCache::default(),
                &mut ProcessShredsStats::default(),
            )
            .into_iter()
            .filter(|shred| shred.is_data())
            .map(Arc::new)
            .collect()
    }

    #[test]
    fn what_is_written_can_be_read_back() {
        let dir = test_dir("write-run");
        let shreds = data_shreds_of_slot(102);
        let block = |slot, parent_slot, votes| Block {
            slot,
            parent_slot,
            shreds: shreds.clone(),
            keys: BlockKeys::default(),
            votes,
            recovered_shreds: 0,
        };
        // The second block carries the votes that tell us the first one's bank hash.
        let bank_hash = Hash::new_unique();
        let run = Run {
            snapshot_slot: 100,
            blocks: vec![
                block(102, 100, HashMap::new()),
                block(103, 102, HashMap::from([((102, bank_hash), 7)])),
            ],
        };
        let (key, owner) = (Pubkey::new_unique(), Pubkey::new_unique());
        let mut accounts = AccountSet::default();
        let account = StoredAccount {
            key,
            lamports: 9,
            rent_epoch: u64::MAX,
            owner,
            executable: false,
            data: &[1, 2, 3, 4, 5],
        };
        accounts.offer(100, &account, true);

        write_run(&dir, &run, &accounts).unwrap();

        let listed = |slot, parent_slot, bank_hash| ListedBlock {
            slot,
            parent_slot,
            bank_hash,
        };
        assert_eq!(
            read_run_list(&dir).unwrap(),
            (
                100,
                vec![listed(102, 100, Some(bank_hash)), listed(103, 102, None)]
            )
        );
        let read_back = read_block_shreds(&dir, 102).unwrap();
        assert_eq!(read_back.len(), shreds.len());
        assert!(read_back.iter().zip(&shreds).all(|(a, b)| a == b.as_ref()));

        let bytes = fs::read(dir.join("accounts")).unwrap();
        let mut seen = Vec::new();
        AccountFileReader::default()
            .read(&bytes[..], bytes.len() as u64, |account| {
                seen.push((
                    account.key,
                    account.lamports,
                    account.owner,
                    account.data.to_vec(),
                ));
            })
            .unwrap();
        assert_eq!(seen, vec![(key, 9, owner, vec![1, 2, 3, 4, 5])]);

        // Add one more account, and read the keys back.
        let added = Pubkey::new_unique();
        let mut more = AccountSet::default();
        let account = StoredAccount {
            key: added,
            lamports: 1,
            rent_epoch: u64::MAX,
            owner,
            executable: false,
            data: &[7; 13],
        };
        more.offer(100, &account, true);
        append_accounts(&dir, &more).unwrap();
        assert_eq!(held_keys(&dir).unwrap().0, HashSet::from([key, added]));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn the_archive_has_agaves_layout_and_reads_back() {
        let dir = test_dir("write-archive");
        // What a run leaves behind: the snapshot's own files, and the kept accounts.
        save_snapshot_file(&dir, "version", &b"1.2.0"[..]).unwrap();
        save_snapshot_file(&dir, "snapshots/100/100", &b"bank state"[..]).unwrap();
        save_snapshot_file(&dir, "snapshots/status_cache", &b"cache"[..]).unwrap();
        let (key, owner) = (Pubkey::new_unique(), Pubkey::new_unique());
        let mut accounts = AccountSet::default();
        let account = StoredAccount {
            key,
            lamports: 9,
            rent_epoch: u64::MAX,
            owner,
            executable: false,
            data: &[1, 2, 3],
        };
        accounts.offer(90, &account, true);
        let run = Run {
            snapshot_slot: 100,
            blocks: Vec::new(),
        };
        write_run(&dir, &run, &accounts).unwrap();
        let hash = Hash::new_from_array([1; 32]);

        let path = write_snapshot_archive(&dir, SnapshotArchive { slot: 100, hash }).unwrap();

        assert_eq!(
            path.file_name().unwrap().to_str().unwrap(),
            "snapshot-100-4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi.tar.zst"
        );
        let mut seen = Vec::new();
        let mut others = Vec::new();
        crate::ingest::read_archive(
            File::open(&path).unwrap(),
            |slot, account| seen.push((slot, account.key, account.lamports)),
            |path, file| {
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)?;
                others.push((path.to_string(), bytes));
                Ok(())
            },
        )
        .unwrap();
        // The account is filed under the snapshot's slot.
        assert_eq!(seen, vec![(100, key, 9)]);
        others.sort();
        assert_eq!(
            others,
            vec![
                ("snapshots/100/100".to_string(), b"bank state".to_vec()),
                ("snapshots/status_cache".to_string(), b"cache".to_vec()),
                ("version".to_string(), b"1.2.0".to_vec()),
            ]
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn snapshot_files_keep_their_path_and_bytes() {
        let dir = test_dir("save-file");
        save_snapshot_file(&dir, "snapshots/100/100", &b"bank state"[..]).unwrap();
        assert_eq!(
            fs::read(dir.join("snapshot/snapshots/100/100")).unwrap(),
            b"bank state"
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_path_that_leaves_the_folder_is_refused() {
        let dir = test_dir("unsafe-path");
        assert!(save_snapshot_file(&dir, "../outside", &b"x"[..]).is_err());
        assert!(save_snapshot_file(&dir, "/etc/outside", &b"x"[..]).is_err());
    }
}
