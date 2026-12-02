# Crucible

Crucible replays real Solana blocks through Agave, without running a validator. It checks
that every block ends with the same bank hash the chain got.

Use it to profile or debug the runtime on real blocks, offline, as often as you like.
Crucible can collect the blocks and the snapshot for you, or you can bring your own.

## Build

You need Linux, Rust, and the system packages Agave needs.

```
cargo build --release
```

## Collect blocks

Open UDP ports 8000 and 8001, and raise the socket buffers so no shreds are dropped:

```
sysctl -w net.core.rmem_max=33554432 net.core.rmem_default=33554432
```

Then collect 8 blocks:

```
./target/release/crucible ingest <your-public-ip> mainnet 8
```

They go in `crucible-out/<slot>`, where the slot is the snapshot's.

This downloads over 250 GB, as fast as the peer allows. Some hosts take that for an attack
and cut you off, so ask yours first. You need 32 GB of memory and 50 GB of free disk.

## Replay blocks

```
./target/release/crucible replay crucible-out/<slot>
```

This needs no network. It says which blocks match the chain, and Agave stops at the first
one that doesn't.

If a block doesn't match, an account may be missing. Add it from the snapshot, then replay
again:

```
./target/release/crucible add-accounts crucible-out/<slot> <snapshot-url-or-file>...
```

## Bring your own snapshot and blocks

Replay only reads files, so they can come from anywhere. Put these in one directory and
replay it:

| File | What it is |
|---|---|
| `snapshot-<slot>-<hash>.tar.zst` | a full Agave snapshot, or a trimmed one |
| `genesis.tar.bz2` | the chain's genesis |
| `blocks/<slot>.shreds` | one block's data shreds, in order, one after another |
| `run.txt` | the snapshot's slot, then each block and its parent, oldest first |

`run.txt` looks like this:

```
snapshot_slot 100
block 101 parent 100
block 102 parent 101
```

The first block must build on the snapshot's slot. Nothing converts an Agave ledger into
these files yet.

If you won't collect blocks, build with `--no-default-features`.

## How it works

1. Crucible joins gossip and puts blocks together from shreds.
2. It reads the snapshot just before them and keeps only the accounts they need, about 4%.
   This is the mini snapshot.
3. Agave loads the mini snapshot and replays the blocks, as a validator does at startup.
4. Each bank hash is compared with the one in the block's footer.

## Limits

- It works with Agave 4.4.2 only.
- It can only check Alpenglow blocks, because older ones have no bank hash in them.
- If one block is lost while collecting, it starts again after that block.

## License

[Apache-2.0](LICENSE)
