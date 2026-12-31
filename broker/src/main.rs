use anyhow::Result;
use std::net::SocketAddr;
use tracing::info;

pub mod cluster;
pub mod config;
pub mod metrics;
pub mod network;
pub mod partition;
pub mod replication;
pub mod storage;

use network::NetworkManager;
use streamforge_broker::Config;

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt::init();

    eprintln!("[STARTUP] Starting StreamForge Broker");
    info!("Starting StreamForge Broker");

    // Load configuration from environment variables
    eprintln!("[STARTUP] Loading configuration from environment variables");
    let config = Config::from_env()?;
    eprintln!("[STARTUP] BROKER_ID={}", config.broker_id);
    eprintln!("[STARTUP] LISTEN_ADDR={}", config.listen_addr);
    eprintln!("[STARTUP] PORT={}", config.port);

    let addr_str = format!("{}:{}", config.listen_addr, config.port);
    eprintln!("[STARTUP] Parsing address: {}", addr_str);

    let addr: SocketAddr = match addr_str.parse() {
        Ok(a) => {
            eprintln!("[STARTUP] Address parsed successfully: {}", a);
            a
        }
        Err(e) => {
            eprintln!("[STARTUP] Failed to parse socket address: {}", e);
            return Err(anyhow::anyhow!("Failed to parse socket address: {}", e));
        }
    };

    eprintln!(
        "[STARTUP] Creating NetworkManager for broker {}",
        config.broker_id
    );
    info!("Initializing broker {} on {}", config.broker_id, addr);

    // Initialize broker components
    let mut network_mgr = NetworkManager::new(config.broker_id);
    eprintln!("[STARTUP] NetworkManager created");

    // Start network server
    eprintln!("[STARTUP] Starting broker server on {}...", addr);
    if let Err(e) = network_mgr.server.start(addr, &config.data_dir).await {
        eprintln!("[STARTUP] Failed to start broker server: {}", e);
        return Err(anyhow::anyhow!("Failed to start broker server: {}", e));
    }

    eprintln!("[STARTUP] Broker server started successfully");
    info!("Broker {} is running on {}", config.broker_id, addr);

    eprintln!("[STARTUP] Entering main event loop...");
    // Keep the broker running - accept and handle connections
    if let Err(e) = network_mgr.server.run().await {
        eprintln!("[STARTUP] Broker server error: {}", e);
        return Err(anyhow::anyhow!("Broker server error: {}", e));
    }

    eprintln!("[STARTUP] Broker shutting down normally");
    Ok(())
}
