//! Blocks on disk, with the mini snapshot they start from.
//!
//! - `blocks/<slot>.shreds`: a block's data shreds, end to end. All are one size.
//! - `accounts`: the kept accounts, laid out as in a snapshot.
//! - `snapshot/`: the snapshot's other files, untouched.
//! - `snapshot-<slot>-<hash>.tar.zst`: the two above, packed for Agave's loader.
//! - `genesis.tar.bz2`: the chain's genesis.
//! - `not-held.txt`: after a failed replay, accounts the mini snapshot lacks.
//! - `incremental.tar.zst`: ingest's copy of the incremental archive, for pass two.
//! - `shreds.pcapng.zst`: the blocks, exported for other runtimes.
//! - `genesis/`, `work/` and `mithril/`: what replay unpacks.

use std::{
    collections::HashSet,
    fs::{self, File},
    io::{self, BufReader, BufWriter, Read, Write},
    path::{Component, Path, PathBuf},
    sync::Arc,
};

use solana_hash::Hash;
use solana_ledger::shred::Shred;
use solana_pubkey::Pubkey;
use solana_sdk_ids::system_program;

use crate::format::{
    account_file::{AccountFileReader, StoredAccount, write_account},
    bank_file::total_lamports,
    block::DATA_SHRED_SIZE,
};

const BLOCKS: &str = "blocks";
const BLOCK_SUFFIX: &str = ".shreds";
const ACCOUNTS: &str = "accounts";
const SNAPSHOT_FILES: &str = "snapshot";
const GENESIS_ARCHIVE: &str = "genesis.tar.bz2";
const NOT_HELD: &str = "not-held.txt";
const INCREMENTAL_COPY: &str = "incremental.tar.zst";
const UNPACKED_GENESIS: &str = "genesis";
const SHREDCAP: &str = "shreds.pcapng.zst";
const WORK_DIR: &str = "work";
const MITHRIL_DIR: &str = "mithril";

/// The largest account file Agave accepts.
const MAX_ACCOUNT_FILE_SIZE: u64 = 16 * 1024 * 1024 * 1024;

/// Holds the lamports of every account a mini snapshot leaves out, so its total
/// is still right. Runtimes check the total when they load a snapshot.
pub const FILLER: Pubkey = Pubkey::new_from_array(*b"crucible filler account.........");

/// A snapshot's slot, and the hash in its file name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotArchive {
    pub slot: u64,
    pub hash: Hash,
}

impl SnapshotArchive {
    pub fn file_name(&self) -> String {
        format!("snapshot-{}-{}.tar.zst", self.slot, self.hash)
    }

    fn from_file_name(name: &str) -> Option<Self> {
        let rest = name.strip_prefix("snapshot-")?.strip_suffix(".tar.zst")?;
        let (slot, hash) = rest.split_once('-')?;
        Some(Self {
            slot: slot.parse().ok()?,
            hash: hash.parse().ok()?,
        })
    }
}

#[derive(Debug, Clone)]
pub struct BlocksDir {
    dir: PathBuf,
}

impl BlocksDir {
    /// A directory that is already there.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// Make the directory if it is not there yet.
    pub fn create(dir: impl Into<PathBuf>) -> io::Result<Self> {
        let blocks_dir = Self::new(dir);
        fs::create_dir_all(&blocks_dir.dir)?;
        Ok(blocks_dir)
    }

    pub fn path(&self) -> &Path {
        &self.dir
    }

    /// The snapshot archive.
    pub fn snapshot(&self) -> io::Result<SnapshotArchive> {
        for entry in fs::read_dir(&self.dir)? {
            let name = entry?.file_name();
            if let Some(archive) = name.to_str().and_then(SnapshotArchive::from_file_name) {
                return Ok(archive);
            }
        }
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("no snapshot archive in {}", self.dir.display()),
        ))
    }

    pub fn snapshot_path(&self) -> io::Result<PathBuf> {
        Ok(self.dir.join(self.snapshot()?.file_name()))
    }

    pub fn genesis_archive(&self) -> PathBuf {
        self.dir.join(GENESIS_ARCHIVE)
    }

    /// Where replay unpacks the genesis archive.
    pub fn unpacked_genesis(&self) -> PathBuf {
        self.dir.join(UNPACKED_GENESIS)
    }

    /// Where the blocks are exported for other runtimes.
    pub fn shredcap(&self) -> PathBuf {
        self.dir.join(SHREDCAP)
    }

    /// Where ingest keeps its copy of the incremental archive.
    pub fn incremental_copy(&self) -> PathBuf {
        self.dir.join(INCREMENTAL_COPY)
    }

    /// Where Agave works during a replay, emptied of the last replay's files.
    pub fn clear_work_dir(&self) -> io::Result<PathBuf> {
        self.clear(WORK_DIR)
    }

    /// The same for Mithril.
    pub fn clear_mithril_dir(&self) -> io::Result<PathBuf> {
        self.clear(MITHRIL_DIR)
    }

    fn clear(&self, name: &str) -> io::Result<PathBuf> {
        let dir = self.dir.join(name);
        if dir.exists() {
            fs::remove_dir_all(&dir)?;
        }
        Ok(dir)
    }

    pub fn write_accounts<'a>(
        &self,
        accounts: impl IntoIterator<Item = StoredAccount<'a>>,
    ) -> io::Result<()> {
        write_all(File::create(self.dir.join(ACCOUNTS))?, accounts)
    }

    /// Add accounts that are not there yet.
    pub fn append_accounts<'a>(
        &self,
        accounts: impl IntoIterator<Item = StoredAccount<'a>>,
    ) -> io::Result<()> {
        let file = File::options().append(true).open(self.dir.join(ACCOUNTS))?;
        write_all(file, accounts)
    }

    pub fn read_accounts(&self, visit: impl FnMut(StoredAccount)) -> io::Result<()> {
        let file = File::open(self.dir.join(ACCOUNTS))?;
        let size = file.metadata()?.len();
        AccountFileReader::default().read(BufReader::new(file), size, visit)?;
        Ok(())
    }

    fn block_path(&self, slot: u64) -> PathBuf {
        self.dir.join(BLOCKS).join(format!("{slot}{BLOCK_SUFFIX}"))
    }

    /// Write each block's data shreds, in order.
    pub fn write_blocks<'a>(
        &self,
        blocks: impl IntoIterator<Item = (u64, &'a [Arc<Shred>])>,
    ) -> io::Result<()> {
        fs::create_dir_all(self.dir.join(BLOCKS))?;
        for (slot, shreds) in blocks {
            let mut file = BufWriter::new(File::create(self.block_path(slot))?);
            for shred in shreds {
                file.write_all(shred.payload().as_ref())?;
            }
            file.flush()?;
        }
        Ok(())
    }

    /// The slots of the blocks, oldest first.
    pub fn block_slots(&self) -> io::Result<Vec<u64>> {
        let mut slots = Vec::new();
        for entry in fs::read_dir(self.dir.join(BLOCKS))? {
            let name = entry?.file_name();
            let slot: Option<u64> = name
                .to_str()
                .and_then(|name| name.strip_suffix(BLOCK_SUFFIX))
                .and_then(|slot| slot.parse().ok());
            slots.extend(slot);
        }
        slots.sort_unstable();
        Ok(slots)
    }

    pub fn read_block_shreds(&self, slot: u64) -> io::Result<Vec<Shred>> {
        let bytes = fs::read(self.block_path(slot))?;
        if bytes.len() % DATA_SHRED_SIZE != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("block {slot}'s file is not a whole number of shreds"),
            ));
        }
        bytes
            .chunks(DATA_SHRED_SIZE)
            .map(|shred| {
                // An io error can't carry a shred error, so it carries its text.
                Shred::new_from_serialized_shred(shred.to_vec())
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
            })
            .collect()
    }

    /// Pack the accounts and the snapshot's files into an archive Agave can load.
    ///
    /// `snapshot` names it. Agave checks that hash against the bank inside.
    pub fn write_snapshot_archive(&self, snapshot: SnapshotArchive) -> io::Result<PathBuf> {
        let filler = self.filler(snapshot.slot)?;
        let accounts = File::open(self.dir.join(ACCOUNTS))?;
        let size = accounts.metadata()?.len() + filler.len() as u64;
        if size > MAX_ACCOUNT_FILE_SIZE {
            return Err(io::Error::other(
                "the kept accounts are too big for one account file",
            ));
        }
        let path = self.dir.join(snapshot.file_name());
        let mut tar = tar::Builder::new(zstd::Encoder::new(File::create(&path)?, 0)?);

        // The order Agave writes them in.
        let saved = self.dir.join(SNAPSHOT_FILES);
        tar.append_path_with_name(saved.join("version"), "version")?;
        tar.append_dir_all("snapshots", saved.join("snapshots"))?;
        tar.append_dir("accounts", &self.dir)?;
        // Agave wants one account file per slot. Ours is the snapshot's slot.
        let mut header = tar::Header::new_gnu();
        header.set_mode(0o644);
        header.set_size(size);
        tar.append_data(
            &mut header,
            format!("accounts/{}.0", snapshot.slot),
            accounts.chain(&filler[..]),
        )?;

        tar.into_inner()?.finish()?.flush()?;
        Ok(path)
    }

    /// The filler account, as a snapshot stores it. Empty if none is needed.
    fn filler(&self, slot: u64) -> io::Result<Vec<u8>> {
        let mut filler = Vec::new();
        let lamports = self.missing_lamports(slot)?;
        if lamports > 0 {
            let account = StoredAccount {
                key: FILLER,
                lamports,
                rent_epoch: u64::MAX,
                owner: system_program::ID,
                executable: false,
                data: &[],
            };
            write_account(&mut filler, &account)?;
        }
        Ok(filler)
    }

    /// How much less the kept accounts hold than the bank says exists.
    fn missing_lamports(&self, slot: u64) -> io::Result<u64> {
        let bank_file = self
            .dir
            .join(SNAPSHOT_FILES)
            .join(format!("snapshots/{slot}/{slot}"));
        let total = total_lamports(BufReader::new(File::open(bank_file)?))?;
        let mut kept: u128 = 0;
        self.read_accounts(|account| kept += u128::from(account.lamports))?;
        u128::from(total)
            .checked_sub(kept)
            .and_then(|missing| missing.try_into().ok())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("the kept accounts hold {kept} lamports, but only {total} exist"),
                )
            })
    }

    /// Save one of the snapshot's own files.
    pub fn save_snapshot_file(&self, path: &str, mut contents: impl Read) -> io::Result<()> {
        // A peer chose this path. Keep it inside our directory.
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
        let target = self.dir.join(SNAPSHOT_FILES).join(path);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        io::copy(&mut contents, &mut File::create(target)?)?;
        Ok(())
    }

    /// List the accounts a failed replay did not hold. Returns the list's path.
    pub fn write_not_held(&self, keys: &HashSet<Pubkey>) -> io::Result<PathBuf> {
        let mut lines: Vec<String> = keys.iter().map(ToString::to_string).collect();
        lines.sort();
        let path = self.dir.join(NOT_HELD);
        fs::write(&path, lines.join("\n"))?;
        Ok(path)
    }

    /// The accounts a failed replay listed, if any.
    pub fn read_not_held(&self) -> io::Result<Vec<Pubkey>> {
        let text = match fs::read_to_string(self.dir.join(NOT_HELD)) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            read => read?,
        };
        text.lines()
            .filter(|line| !line.is_empty())
            .map(|line| {
                line.parse().map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{NOT_HELD}: {line}: {e}"),
                    )
                })
            })
            .collect()
    }
}

fn write_all<'a>(
    file: File,
    accounts: impl IntoIterator<Item = StoredAccount<'a>>,
) -> io::Result<()> {
    let mut file = BufWriter::new(file);
    for account in accounts {
        write_account(&mut file, &account)?;
    }
    file.flush()
}

#[cfg(test)]
mod tests {
    use solana_entry::entry::create_ticks;
    use solana_keypair::Keypair;
    use solana_ledger::shred::{ProcessShredsStats, ReedSolomonCache, Shredder};

    use super::*;
    use crate::format::bank_file::tests::bank_file;

    fn test_dir(name: &str) -> BlocksDir {
        let dir = std::env::temp_dir().join(format!("crucible-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        BlocksDir::create(dir).unwrap()
    }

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
        let blocks_dir = test_dir("write-run");
        let shreds = data_shreds_of_slot(102);
        let (key, owner) = (Pubkey::new_unique(), Pubkey::new_unique());
        let account = StoredAccount {
            key,
            lamports: 9,
            rent_epoch: u64::MAX,
            owner,
            executable: false,
            data: &[1, 2, 3, 4, 5],
        };

        blocks_dir
            .write_blocks([(103, &shreds[..]), (102, &shreds[..])])
            .unwrap();
        // Other files are not blocks.
        fs::write(blocks_dir.dir.join(BLOCKS).join("notes"), "").unwrap();
        blocks_dir.write_accounts([account]).unwrap();

        assert_eq!(blocks_dir.block_slots().unwrap(), [102, 103]);
        let read_back = blocks_dir.read_block_shreds(102).unwrap();
        assert_eq!(read_back.len(), shreds.len());
        assert!(read_back.iter().zip(&shreds).all(|(a, b)| a == b.as_ref()));

        let bytes = fs::read(blocks_dir.dir.join(ACCOUNTS)).unwrap();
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

        let added = Pubkey::new_unique();
        let account = StoredAccount {
            key: added,
            lamports: 1,
            rent_epoch: u64::MAX,
            owner,
            executable: false,
            data: &[7; 13],
        };
        blocks_dir.append_accounts([account]).unwrap();
        let mut held = Vec::new();
        blocks_dir
            .read_accounts(|account| held.push(account.key))
            .unwrap();
        assert_eq!(held, vec![key, added]);
        fs::remove_dir_all(blocks_dir.dir).unwrap();
    }

    #[cfg(feature = "ingest")]
    #[test]
    fn the_archive_has_agaves_layout_and_reads_back() {
        let blocks_dir = test_dir("write-archive");
        let bank_file = bank_file(1_000);
        blocks_dir
            .save_snapshot_file("version", &b"1.2.0"[..])
            .unwrap();
        blocks_dir
            .save_snapshot_file("snapshots/100/100", &bank_file[..])
            .unwrap();
        blocks_dir
            .save_snapshot_file("snapshots/status_cache", &b"cache"[..])
            .unwrap();
        let (key, owner) = (Pubkey::new_unique(), Pubkey::new_unique());
        let account = StoredAccount {
            key,
            lamports: 9,
            rent_epoch: u64::MAX,
            owner,
            executable: false,
            data: &[1, 2, 3],
        };
        blocks_dir.write_accounts([account]).unwrap();
        let hash = Hash::new_from_array([1; 32]);

        let path = blocks_dir
            .write_snapshot_archive(SnapshotArchive { slot: 100, hash })
            .unwrap();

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
        // The filler makes up the total.
        assert_eq!(seen, vec![(100, key, 9), (100, FILLER, 991)]);
        others.sort();
        assert_eq!(
            others,
            vec![
                ("snapshots/100/100".to_string(), bank_file),
                ("snapshots/status_cache".to_string(), b"cache".to_vec()),
                ("version".to_string(), b"1.2.0".to_vec()),
            ]
        );
        fs::remove_dir_all(blocks_dir.dir).unwrap();
    }

    #[test]
    fn more_lamports_than_exist_is_an_error() {
        let blocks_dir = test_dir("too-many-lamports");
        blocks_dir
            .save_snapshot_file("snapshots/100/100", &bank_file(8)[..])
            .unwrap();
        let account = StoredAccount {
            key: Pubkey::new_unique(),
            lamports: 9,
            rent_epoch: u64::MAX,
            owner: Pubkey::new_unique(),
            executable: false,
            data: &[],
        };
        blocks_dir.write_accounts([account]).unwrap();
        assert!(blocks_dir.missing_lamports(100).is_err());
        fs::remove_dir_all(blocks_dir.dir).unwrap();
    }

    #[test]
    fn not_held_accounts_can_be_read_back() {
        let blocks_dir = test_dir("not-held");
        assert!(blocks_dir.read_not_held().unwrap().is_empty());
        let keys = HashSet::from([Pubkey::new_unique(), Pubkey::new_unique()]);
        blocks_dir.write_not_held(&keys).unwrap();
        assert_eq!(
            HashSet::from_iter(blocks_dir.read_not_held().unwrap()),
            keys
        );
        fs::remove_dir_all(blocks_dir.dir).unwrap();
    }

    #[test]
    fn snapshot_files_keep_their_path_and_bytes() {
        let blocks_dir = test_dir("save-file");
        blocks_dir
            .save_snapshot_file("snapshots/100/100", &b"bank state"[..])
            .unwrap();
        assert_eq!(
            fs::read(blocks_dir.dir.join("snapshot/snapshots/100/100")).unwrap(),
            b"bank state"
        );
        fs::remove_dir_all(blocks_dir.dir).unwrap();
    }

    #[test]
    fn a_path_that_leaves_the_directory_is_refused() {
        let blocks_dir = test_dir("unsafe-path");
        assert!(
            blocks_dir
                .save_snapshot_file("../outside", &b"x"[..])
                .is_err()
        );
        assert!(
            blocks_dir
                .save_snapshot_file("/etc/outside", &b"x"[..])
                .is_err()
        );
        fs::remove_dir_all(blocks_dir.dir).unwrap();
    }
}
