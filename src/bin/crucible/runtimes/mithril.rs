//! Replays blocks in Mithril, with Mithril's own offline replay tool.

use std::process::Command;

use crucible::format::blocks_dir::BlocksDir;

use super::{Code, export_shredcap, run};
use crate::MainError;

/// The version we build. Its flags are the ones used below.
const CODE: Code = Code {
    name: "mithril",
    repository: "https://github.com/Overclock-Validator/mithril",
    commit: "fe3babe98101700dd34fe31233e1e95fe05257e9",
};

/// Replay blocks. Mithril fails at the first bad one.
pub fn replay(blocks_dir: &BlocksDir) -> Result<(), MainError> {
    let program = CODE.build(
        "mithril",
        // Any recent Go fetches the version Mithril asks for.
        Command::new("make").arg("build").env("GOTOOLCHAIN", "auto"),
    )?;
    export_shredcap(blocks_dir)?;
    run(Command::new(program)
        .args(["backtest", "--warmup", "0", "--capture"])
        .arg(blocks_dir.shredcap())
        .arg("--snapshot")
        .arg(blocks_dir.snapshot_path()?)
        .arg("--workdir")
        .arg(blocks_dir.clear_mithril_dir()?))?;
    let blocks = blocks_dir.block_slots()?.len();
    println!("all {} blocks match the chain.", blocks);
    Ok(())
}
