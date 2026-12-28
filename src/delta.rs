//! Sharing readings between stations that hold different versions of an archive file.
//!
//! Stations covering the same area do not copy each other's `readings.parquet`. Each
//! asks a peer for the readings it lacks and builds the file itself:
//!
//! 1. A peer's file hash differs from the local one, so the pair is remembered here.
//! 2. The local storage broker reads that list and sends the hashes of the rows it holds.
//! 3. This carries them to the peer over QUIC, where the peer's storage broker answers
//!    with the rows that are not among them.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use iroh::endpoint::Connection;
use iroh::protocol::{AcceptError, ProtocolHandler};
use iroh::{Endpoint, PublicKey};
use tokio::sync::RwLock;
use tracing::warn;

pub const ALPN: &[u8] = b"wesense/delta/1";

/// Room for the hashes of a million rows.
const MAX_REQUEST: usize = 32 * 1024 * 1024 + 1024;
/// The same limit as an upload to the HTTP API.
const MAX_RESPONSE: usize = 64 * 1024 * 1024;

/// Archive files of which a peer holds a different version: path → peer → its hash.
#[derive(Default)]
pub struct Differing(RwLock<HashMap<String, HashMap<String, String>>>);

impl Differing {
    /// A peer has `theirs` at a path we hold as `ours`. A different version of a
    /// readings file is not copied over ours: the storage broker fetches the readings
    /// we lack.
    pub async fn note(&self, path: &str, peer: &str, ours: &str, theirs: &str) {
        if is_readings_path(path) {
            self.record(path, peer, (ours != theirs).then_some(theirs)).await;
        }
    }

    /// `theirs` is the peer's hash if it differs from ours, None if it now matches.
    pub async fn record(&self, path: &str, peer: &str, theirs: Option<&str>) {
        let mut map = self.0.write().await;
        if let Some(hash) = theirs {
            map.entry(path.to_string())
                .or_default()
                .insert(peer.to_string(), hash.to_string());
        } else if let Some(peers) = map.get_mut(path) {
            peers.remove(peer);
        }
    }

    /// Every (path, peer, peer's hash).
    pub async fn all(&self) -> Vec<(String, String, String)> {
        let map = self.0.read().await;
        map.iter()
            .flat_map(|(path, peers)| {
                peers
                    .iter()
                    .map(move |(peer, hash)| (path.clone(), peer.clone(), hash.clone()))
            })
            .collect()
    }
}

/// The local storage broker, which reads and writes the Parquet files.
#[derive(Debug, Clone)]
pub struct Broker {
    url: String,
    client: reqwest::Client,
}

impl Broker {
    pub fn new(url: String, client: reqwest::Client) -> Self {
        Self { url, client }
    }

    /// Rows of the local file at `path` whose hashes are not in `held`. Empty when
    /// there are none, or there is no such file here.
    async fn rows_not_held(&self, path: &str, held: Vec<u8>) -> Result<Bytes> {
        let response = self
            .client
            .post(format!("{}/archive/delta/{path}", self.url))
            .body(held)
            .send()
            .await
            .context("Cannot reach the storage broker; check BROKER_URL")?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(Bytes::new());
        }
        Ok(response.error_for_status()?.bytes().await?)
    }
}

/// Ask `peer` for the rows of `path` that are not in `held`.
pub async fn fetch(endpoint: &Endpoint, peer: PublicKey, path: &str, held: &[u8]) -> Result<Vec<u8>> {
    let connection = endpoint.connect(peer, ALPN).await.context("Cannot connect to the peer")?;
    let (mut send, mut recv) = connection.open_bi().await?;
    send.write_all(format!("{path}\n").as_bytes()).await?;
    send.write_all(held).await?;
    send.finish()?;
    let mut answer = recv.read_to_end(MAX_RESPONSE).await?;
    connection.close(0u32.into(), b"done");
    if answer.first() != Some(&0) {
        bail!("The peer could not answer; see its archive replicator log");
    }
    answer.remove(0);
    Ok(answer)
}

/// Answers peers' requests for rows.
#[derive(Debug, Clone)]
pub struct DeltaProtocol {
    pub broker: Arc<Broker>,
}

impl DeltaProtocol {
    async fn answer(&self, request: &[u8]) -> Result<Bytes> {
        let newline = request.iter().position(|b| *b == b'\n').context("No path in request")?;
        let path = std::str::from_utf8(&request[..newline])?;
        if !is_readings_path(path) {
            bail!("Not an archive readings path: {path:?}");
        }
        self.broker.rows_not_held(path, request[newline + 1..].to_vec()).await
    }
}

impl ProtocolHandler for DeltaProtocol {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let (mut send, mut recv) = connection.accept_bi().await?;
        let request = recv.read_to_end(MAX_REQUEST).await.map_err(AcceptError::from_err)?;
        let (status, rows) = match self.answer(&request).await {
            Ok(rows) => (0u8, rows),
            Err(e) => {
                warn!(error = %format!("{e:#}"), "Could not answer a peer's request for readings");
                (1u8, Bytes::new())
            }
        };
        send.write_all(&[status]).await.map_err(AcceptError::from_err)?;
        send.write_all(&rows).await.map_err(AcceptError::from_err)?;
        send.finish()?;
        connection.closed().await;
        Ok(())
    }
}

/// `{country}/{subdivision}/{YYYY}/{MM}/{DD}/readings.parquet`, with nothing that
/// could point elsewhere: the path comes from a peer and goes into a URL.
pub fn is_readings_path(path: &str) -> bool {
    let parts: Vec<&str> = path.split('/').collect();
    let word = |s: &str| !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
    let digits = |s: &str, n: usize| s.len() == n && s.chars().all(|c| c.is_ascii_digit());
    matches!(parts.as_slice(), [c, s, y, m, d, "readings.parquet"]
        if word(c) && word(s) && digits(y, 4) && digits(m, 2) && digits(d, 2))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_readings_files_of_one_region_day_are_accepted() {
        assert!(is_readings_path("nz/wgn/2026/03/01/readings.parquet"));
        for bad in [
            "nz/wgn/2026/03/01/manifest.json",
            "../wgn/2026/03/01/readings.parquet",
            "nz/w?x/2026/03/01/readings.parquet",
            "nz/wgn/2026/3/01/readings.parquet",
            "_sync/index.json",
        ] {
            assert!(!is_readings_path(bad), "{bad}");
        }
    }

    #[tokio::test]
    async fn the_newest_hash_from_each_peer_is_kept() {
        let d = Differing::default();
        d.record("p", "a", Some("1")).await;
        d.record("p", "a", Some("2")).await;
        d.record("p", "b", Some("3")).await;
        let mut all = d.all().await;
        all.sort();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0], ("p".into(), "a".into(), "2".into()));
        d.record("p", "a", None).await;
        assert_eq!(d.all().await.len(), 1);
    }
}
