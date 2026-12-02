//! Commands that read snapshot archives. Needs the `ingest` feature.

use std::{
    collections::HashSet,
    fmt,
    fs::File,
    io::Read,
    path::PathBuf,
    time::{Duration, Instant},
};

use crucible::{
    format::{account_file::StoredAccount, blocks_dir::BlocksDir},
    ingest::{
        AccountFilter, AccountSet, Count, Download, KeyList, download, read_archive, vote_identity,
    },
};

use crate::{MEGABYTE, MainError};

const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

/// Where an archive is.
#[derive(Debug, Clone)]
pub enum Location {
    Url(String),
    File(PathBuf),
}

impl From<String> for Location {
    fn from(text: String) -> Self {
        if text.starts_with("http://") || text.starts_with("https://") {
            Self::Url(text)
        } else {
            Self::File(text.into())
        }
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Url(url) => url.fmt(f),
            Self::File(path) => path.display().fmt(f),
        }
    }
}

#[derive(Debug, clap::Args)]
pub struct Limit {
    /// Stop each download after this many megabytes.
    #[arg(long, value_name = "MEGABYTES")]
    max_mb: Option<u64>,
}

impl Limit {
    /// `None` means no limit.
    pub fn bytes(&self) -> Option<u64> {
        self.max_mb
            .map(|megabytes| megabytes.saturating_mul(MEGABYTE))
    }

    pub fn source(&self, location: Location) -> Source {
        Source {
            location,
            limit: self.bytes(),
        }
    }

    pub fn sources(&self, locations: Vec<Location>) -> Vec<Source> {
        locations
            .into_iter()
            .map(|location| self.source(location))
            .collect()
    }
}

/// An archive we can read, and how many bytes of it to read.
#[derive(Debug, Clone)]
pub struct Source {
    location: Location,
    limit: Option<u64>,
}

impl Source {
    pub fn open(&self) -> Result<Archive<'_>, MainError> {
        let download = match &self.location {
            Location::Url(url) => download(url)?,
            Location::File(path) => {
                let file = File::open(path)?;
                Download {
                    size: Some(file.metadata()?.len()),
                    bytes: Box::new(file),
                }
            }
        };
        Ok(self.opened(download))
    }

    /// For a download that has already started.
    pub fn opened(&self, download: Download) -> Archive<'_> {
        Archive {
            source: self,
            download,
        }
    }
}

pub struct Archive<'a> {
    source: &'a Source,
    download: Download,
}

impl Archive<'_> {
    /// Hand every account to `visit`, up to the source's limit.
    /// Other files go to `save_files_to`, if given.
    pub fn read(
        self,
        save_files_to: Option<&BlocksDir>,
        mut visit: impl FnMut(u64, StoredAccount),
    ) -> Result<(), MainError> {
        let Source { location, limit } = self.source;
        println!("reading {location}");
        let started = Instant::now();
        let mut accounts: u64 = 0;
        let bytes: Box<dyn Read> = match *limit {
            Some(limit) => Box::new(self.download.bytes.take(limit)),
            None => self.download.bytes,
        };
        let mut reader = ProgressReader::new(bytes, self.download.size);
        let result = read_archive(
            &mut reader,
            |slot, account| {
                accounts += 1;
                visit(slot, account);
            },
            |path, file| match save_files_to {
                Some(blocks_dir) => blocks_dir.save_snapshot_file(path, file),
                None => Ok(()),
            },
        );
        match result {
            Ok(_) => println!("  done in {:?}: {accounts} accounts", started.elapsed()),
            // The limit cuts the archive short. That is expected.
            Err(_) if limit.is_some_and(|limit| reader.read >= limit) => println!(
                "  stopped at the limit after {:?}: {accounts} accounts",
                started.elapsed()
            ),
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }
}

/// Add the accounts the mini snapshot is missing, then pack it again.
pub fn add_accounts(blocks_dir: &BlocksDir, sources: &[Source]) -> Result<(), MainError> {
    let mut held = HashSet::new();
    let mut wanted = KeyList::runtime_only().keys;
    blocks_dir.read_accounts(|account| {
        held.insert(account.key);
        wanted.extend(vote_identity(&account.owner, account.data));
    })?;
    wanted.extend(blocks_dir.read_not_held()?);
    wanted.retain(|key| !held.contains(key));
    println!("{} accounts to look for", wanted.len());

    let mut found = AccountSet::default();
    for source in sources {
        source.open()?.read(None, |slot, account| {
            if wanted.contains(&account.key) {
                found.offer(slot, &account, true);
            }
        })?;
    }
    for (key, _) in found.accounts() {
        println!("  found {key}");
    }
    // Most are feature flags never switched on, so they are not on chain.
    println!("found {} of {}", found.len(), wanted.len());
    if found.is_empty() {
        return Ok(());
    }

    blocks_dir.append_accounts(found.stored())?;
    let snapshot = blocks_dir.write_snapshot_archive(blocks_dir.snapshot()?)?;
    println!("mini snapshot: {}", snapshot.display());
    Ok(())
}

/// Report what would be kept from some archives.
pub fn read_snapshot(sources: &[Source]) -> Result<(), MainError> {
    let key_list = KeyList::runtime_only();
    let mut filter = AccountFilter::new(&key_list);
    for source in sources {
        source
            .open()?
            .read(None, |slot, account| filter.offer(slot, &account))?;
    }
    print_kept(&filter);
    Ok(())
}

/// Prints how far a download is.
struct ProgressReader<R> {
    inner: R,
    total: Option<u64>,
    read: u64,
    started: Instant,
    last_print: Instant,
}

impl<R> ProgressReader<R> {
    fn new(inner: R, total: Option<u64>) -> Self {
        Self {
            inner,
            total,
            read: 0,
            started: Instant::now(),
            last_print: Instant::now(),
        }
    }
}

impl<R: Read> Read for ProgressReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let count = self.inner.read(buffer)?;
        self.read += count as u64;
        if self.last_print.elapsed() >= PROGRESS_INTERVAL {
            self.last_print = Instant::now();
            let megabytes = self.read / MEGABYTE;
            let speed = megabytes as f64 / self.started.elapsed().as_secs_f64();
            match self.total {
                Some(total) => {
                    println!("  {megabytes} of {} MB, {speed:.0} MB/s", total / MEGABYTE)
                }
                None => println!("  {megabytes} MB, {speed:.0} MB/s"),
            }
        }
        Ok(count)
    }
}

pub fn print_kept(filter: &AccountFilter) {
    let AccountFilter { tally, kept, .. } = filter;
    println!("kept, counting every copy:");
    print_count("on the key list", tally.listed);
    print_count("programs", tally.programs);
    print_count("program code", tally.program_code);
    print_count("needed to work out other keys", tally.key_sources);
    print_count("stake and vote accounts", tally.stake_and_vote);
    println!("dropped:");
    print_count("everything else", tally.dropped);
    println!(
        "held, newest copy of each: {} accounts, {} MB of data. {} closed accounts remembered.",
        kept.len(),
        kept.data_bytes() / MEGABYTE,
        kept.closed()
    );
}

fn print_count(label: &str, count: Count) {
    println!(
        "  {label}: {} accounts, {} MB of data",
        count.accounts,
        count.data_bytes / MEGABYTE
    );
}
