//! Writes what ingest made to a folder on disk.
//!
//! The folder holds:
//! - `run.txt`: the snapshot slot, then each block's slot and its parent's slot.
//! - `blocks/<slot>.entries`: one block's entries, encoded the way shreds carry them.
//! - `accounts`: the kept accounts, laid out the way a snapshot's account files are.
//! - `snapshot/`: the snapshot's own files that are not accounts, byte for
//!   byte. The bank's state and its accounts hash are in there, untouched.

use std::{
    fs::{self, File},
    io::{self, BufWriter, Read, Write},
    path::{Component, Path},
};

use super::{AccountSet, Run, archive::write_account};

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
