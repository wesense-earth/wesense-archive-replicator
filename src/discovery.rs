//! OrbitDB-based peer discovery — register this node and discover peers.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{Context, Result};
use iroh::address_lookup::MemoryLookup;
use iroh::{Endpoint, EndpointAddr, PublicKey, RelayConfig, RelayUrl};
use tokio::sync::RwLock;
use tracing::{debug, error, info, warn};

use crate::config::Config;
use crate::gossip::GossipHandle;
use crate::store::BlobStore;

/// Register this archive replicator node in OrbitDB.
async fn register_node(
    config: &Config,
    node_id: &str,
    client: &reqwest::Client,
) -> Result<()> {
    let id = format!("archive-replicator-{}", &node_id[..16.min(node_id.len())]);
    let url = format!("{}/nodes/{}", config.orbitdb_url, id);

    let mut body = serde_json::json!({
        "iroh_node_id": node_id,
        "iroh_quic_port": config.quic_port,
        "archive_replicator_port": config.port,
        "type": "archive-replicator",
    });

    // Proxied stations don't register their WAN address — they're not directly
    // reachable. Only register iroh_address when not proxied.
    if config.wesense_proxy.is_none() {
        if let Some(ref addr) = config.announce_address {
            body["iroh_address"] = serde_json::json!(addr);
        }
    }

    if !config.relay_urls.is_empty() {
        body["iroh_relay_urls"] = serde_json::json!(config.relay_urls);
    }

    let resp = client
        .put(&url)
        .json(&body)
        .timeout(std::time::Duration::from_secs(10))
        .send()
        .await
        .context("Failed to register node in OrbitDB")?;

    if resp.status().is_success() {
        info!(id = %id, "Registered in OrbitDB");
    } else {
        warn!(
            status = %resp.status(),
            "OrbitDB node registration returned non-success"
        );
    }

    Ok(())
}

/// Discover other archive replicator peers from OrbitDB.
/// Returns a list of DiscoveredPeer with node IDs and HTTP URLs.
/// Also registers discovered peer addresses in the endpoint's address lookup
/// and joins them via gossip.
async fn discover_peers(
    config: &Config,
    own_node_id: &str,
    client: &reqwest::Client,
    endpoint: &Endpoint,
    memory_lookup: &MemoryLookup,
    gossip: &GossipHandle,
) -> Result<Vec<DiscoveredPeer>> {
    let url = format!("{}/nodes", config.orbitdb_url);

    let resp = client
        .get(&url)
        .timeout(std::time::Duration::from_secs(10))
        .send()
        .await
        .context("Failed to fetch nodes from OrbitDB")?;

    if !resp.status().is_success() {
        anyhow::bail!("OrbitDB nodes returned status {}", resp.status());
    }

    let body: serde_json::Value = resp.json().await?;
    let nodes = body["nodes"]
        .as_array()
        .map(|a| a.to_vec())
        .unwrap_or_default();

    let mut peers = Vec::new();
    let mut peer_ids_to_join = Vec::new();

    let mut resolved = resolve_addresses(&nodes).await;

    for (index, node) in nodes.iter().enumerate() {
        let node_id = match node["iroh_node_id"].as_str() {
            Some(id) if !id.is_empty() && id != own_node_id => id,
            _ => continue,
        };

        let pk: PublicKey = match node_id.parse() {
            Ok(pk) => pk,
            Err(_) => continue,
        };

        // Build an EndpointAddr with whatever addressing info we have
        let mut endpoint_addr = EndpointAddr::new(pk);
        let mut has_address = false;

        match resolved.remove(&index) {
            Some(Ok(addrs)) => {
                for sock_addr in addrs {
                    endpoint_addr = endpoint_addr.with_ip_addr(sock_addr);
                    has_address = true;
                    debug!(
                        peer = %&node_id[..16.min(node_id.len())],
                        address = %sock_addr,
                        "Discovered peer with direct address"
                    );
                }
            }
            Some(Err(e)) => warn!(
                peer = %&node_id[..16.min(node_id.len())],
                address = node["iroh_address"].as_str().unwrap_or_default(),
                error = %e,
                "Could not resolve peer iroh_address"
            ),
            None => {}
        }

        peers.push(DiscoveredPeer {
            node_id: node_id.to_string(),
        });

        // Add relay URLs from the peer
        if let Some(relays) = node["iroh_relay_urls"].as_array() {
            for relay in relays {
                if let Some(url_str) = relay.as_str() {
                    if let Ok(url) = url_str.parse::<RelayUrl>() {
                        endpoint_addr = endpoint_addr.with_relay_url(url.clone());
                        endpoint
                            .insert_relay(url.clone(), Arc::new(RelayConfig::from(url)))
                            .await;
                        has_address = true;
                    }
                }
            }
        }

        // Register the peer's address info in the endpoint's address lookup
        if has_address {
            memory_lookup.add_endpoint_info(endpoint_addr);
            peer_ids_to_join.push(pk);
        }
    }

    // Tell gossip to connect to all discovered peers with addresses
    if !peer_ids_to_join.is_empty() {
        let count = peer_ids_to_join.len();
        if let Err(e) = gossip.join_peers(peer_ids_to_join).await {
            warn!(error = %e, "Failed to join discovered peers via gossip");
        } else {
            info!(peer_count = count, "Joined discovered peers via gossip");
        }
    }

    Ok(peers)
}

// Registry entries are writable by any peer, so discovery is bounded however many
// names it holds: per name, per pass, and in lookups running at once.
const LOOKUP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);
const PASS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const CONCURRENT_LOOKUPS: usize = 32;
const ADDRESSES_PER_PEER: usize = 4;

/// Resolve every node's `iroh_address` (IP or DNS name) in parallel, keyed by its
/// position in `nodes`. Names not resolved within the pass are logged and left out.
async fn resolve_addresses(
    nodes: &[serde_json::Value],
) -> HashMap<usize, std::io::Result<Vec<SocketAddr>>> {
    let limit = Arc::new(tokio::sync::Semaphore::new(CONCURRENT_LOOKUPS));
    let mut lookups = tokio::task::JoinSet::new();
    for (index, node) in nodes.iter().enumerate() {
        let Some(address) = node["iroh_address"].as_str().filter(|a| !a.is_empty()) else {
            continue;
        };
        let address = address.to_string();
        let port = node["iroh_quic_port"].as_u64().unwrap_or(4401) as u16;
        let limit = limit.clone();
        lookups.spawn(async move {
            let _permit = limit.acquire_owned().await;
            let result = tokio::time::timeout(
                LOOKUP_TIMEOUT,
                tokio::net::lookup_host((address.as_str(), port)),
            )
            .await
            .unwrap_or_else(|_| Err(std::io::Error::other("DNS lookup timed out")))
            .map(|addrs| addrs.take(ADDRESSES_PER_PEER).collect());
            (index, result)
        });
    }

    let mut resolved = HashMap::new();
    let total = lookups.len();
    let collect = async {
        while let Some(joined) = lookups.join_next().await {
            if let Ok((index, result)) = joined {
                resolved.insert(index, result);
            }
        }
    };
    if tokio::time::timeout(PASS_TIMEOUT, collect).await.is_err() {
        warn!(
            resolved = resolved.len(),
            total, "Peer address lookups hit the pass time limit; the rest are skipped"
        );
    }
    resolved
}

/// Register this node's guardian scope in OrbitDB.
async fn register_guardian_scope(
    config: &Config,
    node_id: &str,
    blob_count: usize,
    client: &reqwest::Client,
) -> Result<()> {
    let short_id = &node_id[..16.min(node_id.len())];
    let id = format!("archive-replicator-{}", short_id);
    let url = format!("{}/stores/{}", config.orbitdb_url, id);

    let scope: Vec<String> = config
        .guardian_scope
        .iter()
        .map(|p| format!("{}/{}", p.country, p.subdivision))
        .collect();

    let body = serde_json::json!({
        "guardian_scope": scope,
        "blob_count": blob_count,
        "iroh_node_id": node_id,
        "type": "archive-replicator",
    });

    let resp = client
        .put(&url)
        .json(&body)
        .timeout(std::time::Duration::from_secs(10))
        .send()
        .await
        .context("Failed to register guardian scope in OrbitDB")?;

    if resp.status().is_success() {
        debug!(id = %id, blob_count, "Registered guardian scope in OrbitDB");
    } else {
        warn!(
            status = %resp.status(),
            "OrbitDB guardian scope registration returned non-success"
        );
    }

    Ok(())
}

/// Info about a discovered peer.
#[derive(Debug, Clone)]
pub struct DiscoveredPeer {
    pub node_id: String,
}

/// TLS name the LAN proxy's archive replicator is reached by. It is in the
/// deployment certificate's SANs (the proxy's LAN IP is not), so the client
/// maps this name to the proxy IP and certificate checks stay fully on.
const PROXY_TLS_NAME: &str = "archive-replicator";

/// Archive replicator HTTP API port on the LAN proxy.
const PROXY_REPLICATOR_PORT: u16 = 4400;

/// HTTP client for OrbitDB and the LAN proxy. With TLS it trusts only the
/// deployment CA, since it talks only to WeSense services.
pub(crate) async fn build_http_client(config: &Config) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder();

    if let Some(ref proxy) = config.wesense_proxy {
        let ip: std::net::IpAddr = proxy
            .parse()
            .with_context(|| format!("WESENSE_PROXY must be an IP address, got {proxy:?}"))?;
        builder = builder.resolve(PROXY_TLS_NAME, SocketAddr::new(ip, PROXY_REPLICATOR_PORT));
    }

    if config.tls_enabled {
        let certfile = config
            .tls_certfile
            .as_deref()
            .context("TLS_ENABLED=true but TLS_CERTFILE is not set")?;
        let ca_path = std::path::Path::new(certfile)
            .parent()
            .unwrap_or(std::path::Path::new("."))
            .join("ca.pem");
        let pem = tokio::fs::read(&ca_path)
            .await
            .with_context(|| format!("Cannot read deployment CA {}", ca_path.display()))?;
        let ca = reqwest::Certificate::from_pem(&pem)
            .with_context(|| format!("{} is not a PEM certificate", ca_path.display()))?;
        builder = builder.tls_certs_only([ca]);
    }

    builder.build().context("reqwest rejected the HTTP client configuration")
}

/// Spawn the discovery loop. Registers this node in OrbitDB and periodically
/// discovers peers. Returns a shared list of discovered peers.
pub fn spawn_discovery_loop(
    config: Arc<Config>,
    endpoint: Endpoint,
    node_id: String,
    store: Arc<BlobStore>,
    memory_lookup: MemoryLookup,
    gossip: Arc<GossipHandle>,
) -> Arc<RwLock<Vec<DiscoveredPeer>>> {
    let discovered_peers: Arc<RwLock<Vec<DiscoveredPeer>>> = Arc::new(RwLock::new(Vec::new()));
    let peers_clone = Arc::clone(&discovered_peers);

    tokio::spawn(async move {
        // No fallback client: one without the deployment CA cannot reach
        // OrbitDB, and discovery would fail on every request without saying why.
        let client = match build_http_client(&config).await {
            Ok(client) => client,
            Err(e) => {
                error!(error = %format!("{e:#}"), "Cannot build the OrbitDB HTTP client; peer discovery cannot run");
                std::process::exit(1);
            }
        };

        if let Some(ref proxy_ip) = config.wesense_proxy {
            info!(
                proxy_ip = %proxy_ip,
                "Proxied station — will connect to proxy peer via LAN for iroh gossip"
            );
        }

        // Initial registration with retries
        for attempt in 1..=5u32 {
            match register_node(&config, &node_id, &client).await {
                Ok(()) => break,
                Err(e) => {
                    if attempt == 5 {
                        error!(error = %e, "Failed to register in OrbitDB after 5 attempts");
                    } else {
                        warn!(
                            error = %e,
                            attempt,
                            "OrbitDB registration failed, retrying..."
                        );
                        tokio::time::sleep(std::time::Duration::from_secs(5 * attempt as u64))
                            .await;
                    }
                }
            }
        }

        // Periodic re-register + discover
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        interval.tick().await; // Skip the initial tick (we just registered)

        loop {
            interval.tick().await;

            // Re-register (heartbeat)
            if let Err(e) = register_node(&config, &node_id, &client).await {
                warn!(error = %e, "OrbitDB re-registration failed");
            }

            // Register guardian scope alongside node heartbeat
            let blob_count = store.blob_count().await;
            if let Err(e) = register_guardian_scope(&config, &node_id, blob_count, &client).await {
                warn!(error = %e, "OrbitDB guardian scope registration failed");
            }

            // Discover peers and wire them into endpoint + gossip.
            match discover_peers(&config, &node_id, &client, &endpoint, &memory_lookup, &gossip)
                .await
            {
                Ok(new_peers) => {
                    let count = new_peers.len();
                    let mut current = peers_clone.write().await;
                    *current = new_peers.clone();
                    debug!(peer_count = count, "Updated discovered peers list");
                }
                Err(e) => {
                    warn!(error = %e, "Peer discovery failed");
                }
            }

            // Proxied station: connect to proxy peer via LAN.
            // First try to get the node ID from OrbitDB discovery. If that fails
            // (OrbitDB replication not working), query the proxy's status endpoint
            // directly — it returns the node_id in JSON.
            if let Some(ref proxy_ip) = config.wesense_proxy {
                if let Ok(ip) = proxy_ip.parse::<std::net::IpAddr>() {
                    let proxy_port = config.wesense_proxy_iroh_port.unwrap_or(config.quic_port);

                    // Try to get proxy's node ID — first from OrbitDB peers, then direct HTTPS
                    let proxy_node_id: Option<PublicKey> = {
                        let peers = peers_clone.read().await;
                        let found = peers.iter()
                            .find_map(|p| p.node_id.parse::<PublicKey>().ok());
                        if found.is_some() {
                            info!(proxy_ip = %proxy_ip, "Got proxy node ID from OrbitDB peers");
                        } else {
                            info!(proxy_ip = %proxy_ip, peer_count = peers.len(), "No proxy node ID from OrbitDB peers, trying status endpoint");
                        }
                        found
                    };

                    let proxy_node_id = match proxy_node_id {
                        Some(pk) => Some(pk),
                        None => {
                            // Query proxy's archive replicator status for its node_id.
                            // PROXY_TLS_NAME resolves to the proxy IP (see
                            // build_http_client), so the certificate is checked in full.
                            let scheme = if config.tls_enabled { "https" } else { "http" };
                            let status_url = format!("{}://{}:{}/status", scheme, PROXY_TLS_NAME, PROXY_REPLICATOR_PORT);
                            match client.get(&status_url).timeout(std::time::Duration::from_secs(5)).send().await {
                                Ok(resp) if resp.status().is_success() => {
                                    match resp.json::<serde_json::Value>().await {
                                        Ok(body) => {
                                            let nid = body["node_id"].as_str()
                                                .and_then(|id| id.parse::<PublicKey>().ok());
                                            if nid.is_some() {
                                                info!(proxy_ip = %proxy_ip, "Got proxy node ID from status endpoint");
                                            }
                                            nid
                                        }
                                        Err(e) => {
                                            warn!(proxy_ip = %proxy_ip, error = %e, "Failed to parse proxy status response");
                                            None
                                        }
                                    }
                                }
                                Ok(resp) => {
                                    warn!(proxy_ip = %proxy_ip, status = %resp.status(), "Proxy status endpoint returned non-success");
                                    None
                                }
                                Err(e) => {
                                    warn!(proxy_ip = %proxy_ip, error = %e, "Failed to query proxy status endpoint");
                                    None
                                }
                            }
                        }
                    };

                    if let Some(pk) = proxy_node_id {
                        let proxy_addr = SocketAddr::new(ip, proxy_port);
                        let endpoint_addr = EndpointAddr::new(pk).with_ip_addr(proxy_addr);
                        memory_lookup.add_endpoint_info(endpoint_addr);
                        if let Err(e) = gossip.join_peers(vec![pk]).await {
                            debug!(error = %e, "Failed to join proxy peer via LAN");
                        } else {
                            info!(
                                proxy_ip = %proxy_ip,
                                peer = %pk.to_string()[..16],
                                "Joined proxy peer via LAN address"
                            );
                        }
                    } else {
                        warn!(proxy_ip = %proxy_ip, "Could not resolve proxy peer node ID — proxy may not be running or TLS mismatch");
                    }
                }
            }
        }
    });

    discovered_peers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn resolves_ips_and_names_by_node_position() {
        let nodes = vec![
            serde_json::json!({"iroh_address": "127.0.0.1", "iroh_quic_port": 4500}),
            serde_json::json!({"ingester_id": "no-address"}),
            serde_json::json!({"iroh_address": "localhost"}),
        ];
        let resolved = resolve_addresses(&nodes).await;
        assert_eq!(resolved.len(), 2);
        assert_eq!(resolved[&0].as_ref().unwrap(), &vec!["127.0.0.1:4500".parse().unwrap()]);
        assert!(resolved[&2].as_ref().unwrap().iter().all(|a| a.ip().is_loopback() && a.port() == 4401));
    }
}
