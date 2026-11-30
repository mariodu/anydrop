use anyhow::Result;
use anydrop_core::{AnyDropEngine, EngineEvent};
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let engine = AnyDropEngine::start_default().await?;
    let status = engine.local_status();
    info!(
        "AnyDrop daemon running: {} ({:?}) on UDP port {} | Download dir: {}",
        status.device_name, status.os, status.listen_port, status.download_dir
    );
    info!("LAN IPs: {:?} | Cert SHA-256: {}...", status.lan_ips, &status.cert_fingerprint[..16]);

    let mut events = engine.subscribe();
    tokio::spawn(async move {
        while let Ok(ev) = events.recv().await {
            match ev {
                EngineEvent::PeersChanged { peers } => {
                    info!("Nearby peers ({}):", peers.len());
                    for p in peers {
                        info!(
                            "  - {} [{:?}] trusted={} connected={} addrs={:?}",
                            p.device_name, p.os, p.is_trusted, p.is_connected, p.addresses
                        );
                    }
                }
                EngineEvent::ClipboardActivity {
                    direction,
                    peer_name,
                    summary,
                    ..
                } => {
                    info!("[Clipboard:{}] {} -> {}", direction, peer_name, summary);
                }
                EngineEvent::TransferUpdated { record } => {
                    info!(
                        "[Transfer:{:?}] {} ({}/{})",
                        record.status, record.primary_name, record.bytes_done, record.total_bytes
                    );
                }
                other => {
                    info!("Event: {:?}", other);
                }
            }
        }
    });

    tokio::signal::ctrl_c().await?;
    info!("Shutting down AnyDrop daemon...");
    engine.shutdown();
    Ok(())
}
