//! Replays blocks in Firedancer, with Firedancer's own offline replay tool.

use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Write},
    os::unix::fs::{PermissionsExt, chown},
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

use crucible::{format::blocks_dir::BlocksDir, replay::load_genesis};

use super::{Code, export_shredcap};
use crate::MainError;

/// The version we build. Its settings and log lines are the ones used below.
const CODE: Code = Code {
    name: "firedancer",
    repository: "https://github.com/firedancer-io/firedancer",
    commit: "affd4515c5b0ad7ba14b56e8d3272fb9f859c17b",
};
/// Firedancer is started by root, but refuses to run as root.
const USER: &str = "nobody";
const USER_ID: u32 = 65_534;
/// Outside the blocks' directory, because `USER` must be able to read it.
const WORK_DIR: &str = "/var/tmp/crucible-firedancer";
const MATCH: &str = "Bank hash matches!";

/// Replay blocks. Firedancer stops at the first bad one.
pub fn replay(blocks_dir: &BlocksDir) -> Result<(), MainError> {
    let jobs = std::thread::available_parallelism()?;
    let program = CODE.build(
        "build/crucible/bin/firedancer-dev",
        // It refuses GCC 15.2, which Ubuntu 26.04 has.
        Command::new("make").arg(format!("-j{jobs}")).args([
            "BUILDDIR=crucible",
            "CC=clang",
            "firedancer-dev",
        ]),
    )?;
    export_shredcap(blocks_dir)?;
    load_genesis(
        &blocks_dir.genesis_archive(),
        &blocks_dir.unpacked_genesis(),
    )?;
    let config = prepare(blocks_dir)?;

    let mut child = Command::new(program)
        .args(["backtest", "--no-watch", "--config"])
        .arg(config)
        // Leave the rest of the machine's settings alone.
        .env("FD_BACKTEST_SHARED_HOST", "1")
        .stderr(Stdio::piped())
        .spawn()?;
    let log = child.stderr.take().ok_or("firedancer has no output")?;
    let mut matched = 0;
    for line in BufReader::new(log).lines() {
        let line = line?;
        println!("{line}");
        matched += usize::from(line.contains(MATCH));
    }
    let status = child.wait()?;
    let blocks = blocks_dir.block_slots()?.len();
    println!("{matched} of {} blocks match the chain.", blocks);
    if !status.success() || matched < blocks {
        return Err(format!("firedancer failed: {status}").into());
    }
    Ok(())
}

/// Put what Firedancer reads where its user can read it. Returns the settings file.
fn prepare(blocks_dir: &BlocksDir) -> Result<PathBuf, MainError> {
    let work = Path::new(WORK_DIR);
    // Only this command writes here.
    if work.exists() {
        fs::remove_dir_all(work)?;
    }
    let snapshots = work.join("snapshots");
    fs::create_dir_all(&snapshots)?;
    let name = blocks_dir.snapshot()?.file_name();
    place(&blocks_dir.snapshot_path()?, &snapshots.join(name))?;
    place(&blocks_dir.shredcap(), &work.join("shreds.pcapng.zst"))?;
    place(
        &blocks_dir.unpacked_genesis().join("genesis.bin"),
        &work.join("genesis.bin"),
    )?;
    for dir in [work, &snapshots] {
        chown(dir, Some(USER_ID), Some(USER_ID))?;
    }
    fs::set_permissions(&snapshots, fs::Permissions::from_mode(0o700))?;
    let path = work.join("config.toml");
    File::create(&path)?.write_all(config(work).as_bytes())?;
    Ok(path)
}

/// Link a file if it is on the same disk, or copy it.
fn place(from: &Path, to: &Path) -> Result<(), MainError> {
    if fs::hard_link(from, to).is_err() {
        fs::copy(from, to)?;
    }
    Ok(())
}

/// The same settings as Firedancer's own script for this, `run_ledger_backtest.sh`.
fn config(work: &Path) -> String {
    let work = work.display();
    format!(
        r#"name = "crucible"
user = "{USER}"
telemetry = false
[log]
    path = "{work}/log"
    colorize = "false"
    level_stderr = "NOTICE"
[paths]
    base = "{work}/base"
    snapshots = "{work}/snapshots"
    accounts = "{work}/accounts.db"
    genesis = "{work}/genesis.bin"
[gossip]
    # Never contacted. Without one Firedancer does not load the snapshot.
    entrypoints = [ "0.0.0.0:1" ]
[snapshots]
    max_full_snapshots_to_keep = 5
    max_incremental_snapshots_to_keep = 5
    [snapshots.sources]
        servers = []
        [snapshots.sources.gossip]
            allow_any = false
            allow_list = []
[layout]
    execrp_tile_count = 4
[accounts]
    max_accounts = 10_000_000
    cache_size_gib = 3
[runtime]
    max_live_slots = 32
[tiles]
    [tiles.gui]
        enabled = false
    [tiles.rpc]
        enabled = false
[development]
    fixed_fec_sets = false
    [development.genesis]
        validate_genesis_hash = false
    [development.ledger_input]
        path = "{work}/shreds.pcapng.zst"
        end_slot = 0
    [development.backtest]
        root_distance = 2
"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_settings_name_every_file() {
        let config = config(Path::new("/work"));
        for path in [
            "snapshots",
            "accounts.db",
            "genesis.bin",
            "shreds.pcapng.zst",
        ] {
            assert!(config.contains(&format!("\"/work/{path}\"")), "{path}");
        }
    }
}
