use std::{
    net::{IpAddr, UdpSocket},
    sync::Arc,
    time::Duration,
};

use chainsmoker::{
    Keypair, Network, Shred,
    gossip::{GossipNode, fetch_shred_version, resolve_entrypoints},
    output::PluginRunner,
    shred::spawn_shred_receiver,
};
use crucible::ingest::{
    Ingest,
    chainsmoker::{IngestEvent, IngestPlugin},
};
use tokio::sync::mpsc::Receiver;

const GOSSIP_PORT: u16 = 8000;
const TVU_PORT: u16 = 8001;
const MIN_PEERS: usize = 100;
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(120);
/// How many shreds can wait for ingest before new ones are dropped.
const SHRED_CHANNEL_CAPACITY: usize = 16_384;

type MainError = Box<dyn std::error::Error + Send + Sync>;

fn main() -> Result<(), MainError> {
    agave_logger::setup_with_default(
        "crucible=info,chainsmoker=info,solana_gossip=warn,solana_metrics=error",
    );

    let mut args = std::env::args().skip(1);
    let bind_ip: IpAddr = args
        .next()
        .ok_or("usage: crucible <bind-ip> [mainnet|testnet]")?
        .parse()?;
    let network = match args.next().as_deref() {
        None | Some("mainnet") => Network::Mainnet,
        Some("testnet") => Network::Testnet,
        Some(other) => return Err(format!("unknown network: {other}").into()),
    };

    // Peers learn from gossip to send shreds to our TVU port.
    let gossip_socket = UdpSocket::bind((bind_ip, GOSSIP_PORT))?;
    let tvu_socket = UdpSocket::bind((bind_ip, TVU_PORT))?;
    let entrypoints = resolve_entrypoints(network)?;
    let shred_version = fetch_shred_version(&entrypoints, bind_ip)?;
    let gossip_node = GossipNode::new(
        Arc::new(Keypair::new()),
        gossip_socket,
        tvu_socket.local_addr()?,
        &entrypoints,
        shred_version,
    )?;
    gossip_node.wait_for_peers(MIN_PEERS, DISCOVERY_TIMEOUT)?;

    let (shred_tx, shred_rx) = tokio::sync::mpsc::channel(SHRED_CHANNEL_CAPACITY);
    let _receiver_thread = spawn_shred_receiver(tvu_socket, shred_tx)?;

    tokio::runtime::Runtime::new()?.block_on(run_plugins(shred_rx))?;

    gossip_node
        .shutdown()
        .map_err(|_| "gossip service thread panicked")?;
    Ok(())
}

/// Pass every shred to the ingest plugin, and print what it reports.
async fn run_plugins(mut shred_rx: Receiver<Arc<Shred>>) -> Result<(), MainError> {
    let (plugin, events) = IngestPlugin::new(Ingest::default());
    let printer = std::thread::spawn(move || events.into_iter().for_each(print_event));

    let mut plugin_runner = PluginRunner::default();
    plugin_runner.add_plugin(Box::new(plugin));
    plugin_runner.start_all().await?;

    while let Some(shred) = shred_rx.recv().await {
        plugin_runner.handle_shred(shred);
    }

    plugin_runner.stop_all().await?;
    // Stopping the plugin ends its events, which ends the printer.
    drop(plugin_runner);
    printer.join().map_err(|_| "printer thread panicked")?;
    Ok(())
}

fn print_event(event: IngestEvent) {
    match event {
        IngestEvent::Block(block) => println!(
            "slot {}: {} transactions, {} account keys, {} more through {} lookup tables \
             ({} shreds rebuilt)",
            block.slot,
            block.keys.transactions,
            block.keys.static_keys.len(),
            block.keys.lookup_references,
            block.keys.lookup_tables.len(),
            block.recovered_shreds,
        ),
        IngestEvent::Incomplete(block) => match block.missing {
            Some(missing) => println!(
                "slot {}: block incomplete, {} data shreds, {missing} missing",
                block.slot, block.data_shreds
            ),
            None => println!(
                "slot {}: block incomplete, {} data shreds, last shred never seen",
                block.slot, block.data_shreds
            ),
        },
        IngestEvent::Failed(error) => eprintln!("ingest error: {error}"),
    }
}
