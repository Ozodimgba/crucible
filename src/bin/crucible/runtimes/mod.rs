//! The runtimes that can replay blocks. Agave runs inside this program, the
//! others as their own.

use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    process::Command,
};

use clap::ValueEnum;
use crucible::format::{block::footer_bank_hash, blocks_dir::BlocksDir, shredcap::ShredcapWriter};

use crate::MainError;

mod agave;
mod firedancer;
mod mithril;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Runtime {
    Agave,
    /// Downloaded and compiled the first time. Must be started by root.
    Firedancer,
    /// Downloaded and compiled the first time.
    Mithril,
}

impl Runtime {
    /// Replay blocks and say which match the chain.
    pub fn replay(self, blocks_dir: &BlocksDir) -> Result<(), MainError> {
        match self {
            Self::Agave => agave::replay(blocks_dir),
            Self::Firedancer => firedancer::replay(blocks_dir),
            Self::Mithril => mithril::replay(blocks_dir),
        }
    }
}

/// Write blocks in the form Firedancer and Mithril read.
pub fn export_shredcap(blocks_dir: &BlocksDir) -> Result<(), MainError> {
    let slots = blocks_dir.block_slots()?;
    let first = *slots.first().ok_or("there are no blocks to export")?;
    let shred_version = blocks_dir
        .read_block_shreds(first)?
        .first()
        .ok_or("the first block has no shreds")?
        .version();

    let path = blocks_dir.shredcap();
    let file = zstd::Encoder::new(File::create(&path)?, 0)?;
    let mut shredcap = ShredcapWriter::new(file, blocks_dir.snapshot()?.slot, shred_version)?;
    for &slot in &slots {
        let shreds = blocks_dir.read_block_shreds(slot)?;
        let bank_hash = footer_bank_hash(&shreds)?
            .ok_or_else(|| format!("slot {slot} has no bank hash in its footer"))?;
        shredcap.write_block(slot, &shreds, bank_hash)?;
    }
    shredcap.finish()?.finish()?.flush()?;
    println!("wrote {} blocks to {}", slots.len(), path.display());
    Ok(())
}

/// A runtime's code, at one fixed commit.
struct Code {
    name: &'static str,
    repository: &'static str,
    commit: &'static str,
}

impl Code {
    /// Download the code and build `program`, the first time. Returns the program.
    fn build(&self, program: &str, build: &mut Command) -> Result<PathBuf, MainError> {
        let Self {
            name,
            repository,
            commit,
        } = *self;
        let home = std::env::var_os("HOME").ok_or("HOME is not set")?;
        let dir = Path::new(&home)
            .join(".cache/crucible")
            .join(format!("{name}-{}", &commit[..12]));
        let program = dir.join(program);
        if program.exists() {
            return Ok(program);
        }
        println!("building {name} in {}", dir.display());
        fs::create_dir_all(&dir)?;
        let git = |args: &[&str]| run(Command::new("git").args(args).current_dir(&dir));
        git(&["init", "--quiet"])?;
        git(&["fetch", "--quiet", "--depth", "1", repository, commit])?;
        git(&["checkout", "--quiet", "FETCH_HEAD"])?;
        run(build.current_dir(&dir))?;
        Ok(program)
    }
}

/// Run a command. It is an error if it fails.
fn run(command: &mut Command) -> Result<(), MainError> {
    let name = command.get_program().to_string_lossy().into_owned();
    let status = command
        .status()
        .map_err(|e| format!("could not run {name}: {e}"))?;
    if !status.success() {
        return Err(format!("{name} failed: {status}").into());
    }
    Ok(())
}
