//! Writes what ingest made to a folder on disk.
//!
//! The folder holds:
//! - `run.txt`: the snapshot slot, then each block's slot and its parent's slot.
//! - `blocks/<slot>.entries`: one block's entries, encoded the way shreds carry them.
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

use super::{AccountSet, Run, SnapshotArchive, archive::write_account};

/// The largest account file Agave accepts.
const MAX_ACCOUNT_FILE_SIZE: u64 = 16 * 1024 * 1024 * 1024;

/// Write a run's blocks and its kept accounts into `dir`.
pub fn write_run(dir: &Path, run: &Run, accounts: &AccountSet) -> io::Result<()> {
    let blocks_dir = dir.join("blocks");
    fs::create_dir_all(&blocks_dir)?;

    let mut list = format!("snapshot_slot {}\n", run.snapshot_slot);
    for block in &run.blocks {
        let entries = wincode::serialize(&block.entries).map_err(io::Error::other)?;
        fs::write(blocks_dir.join(format!("{}.entries", block.slot)), entries)?;
        list.push_str(&format!(
            "block {} parent {}\n",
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
    use solana_entry::entry::{Entry, create_ticks};
    use solana_hash::Hash;
    use solana_pubkey::Pubkey;

    use super::*;
    use crate::ingest::{Block, BlockKeys, StoredAccount, archive::AccountFileReader};

    /// A fresh empty folder for one test.
    fn test_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("crucible-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn what_is_written_can_be_read_back() {
        let dir = test_dir("write-run");
        let entries = create_ticks(5, 1, Hash::new_unique());
        let run = Run {
            snapshot_slot: 100,
            blocks: vec![Block {
                slot: 102,
                parent_slot: 100,
                entries: entries.clone(),
                keys: BlockKeys::default(),
                recovered_shreds: 0,
            }],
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

        assert_eq!(
            fs::read_to_string(dir.join("run.txt")).unwrap(),
            "snapshot_slot 100\nblock 102 parent 100\n"
        );
        let bytes = fs::read(dir.join("blocks/102.entries")).unwrap();
        let read_back: Vec<Entry> = wincode::deserialize(&bytes).unwrap();
        assert_eq!(read_back, entries);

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
