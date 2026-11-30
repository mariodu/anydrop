use anyhow::{anyhow, bail, Context, Result};
use parking_lot::{Mutex, RwLock};
use quinn::{ClientConfig, Endpoint, RecvStream, SendStream, ServerConfig};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, oneshot};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::clipboard::{
    create_system_clipboard_backend, ClipboardBackend, FetchedClipboardPayload,
    LocalPasteboardSnapshot, RemoteClipFetcher,
};
use crate::compress::{decode_adaptive_chunk, encode_adaptive_chunk, STREAM_CHUNK_SIZE};
use crate::config::{ConfigStore, TrustedPeer};
use crate::crypto::{derive_pairing_pin, peer_cert_fingerprint, DeviceIdentity};
use crate::discovery::{local_lan_ips, DiscoveryEvent, MdnsDiscovery};
use crate::protocol::{
    read_json_frame, read_stream_packet, write_json_frame, write_stream_packet,
    PasteboardFetchTarget, PeerOs, StreamPacket, WireRequest, WireResponse,
};
use crate::transfer::{
    build_transfer_manifest, receive_incoming_items, stream_outgoing_items, TransferProgressUpdate,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerView {
    pub device_id: Uuid,
    pub device_name: String,
    pub os: PeerOs,
    pub addresses: Vec<SocketAddr>,
    pub cert_fingerprint: Option<String>,
    pub sas_pin: Option<String>,
    pub is_trusted: bool,
    pub is_connected: bool,
    pub auto_accept_files: bool,
    pub sync_clipboard: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferStatus {
    WaitingForAccept,
    Transferring,
    Completed,
    Declined,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferRecord {
    pub transfer_id: Uuid,
    pub direction: String, // "outgoing" | "incoming"
    pub peer_id: Uuid,
    pub peer_name: String,
    pub peer_os: PeerOs,
    pub file_count: usize,
    pub primary_name: String,
    pub total_bytes: u64,
    pub bytes_done: u64,
    pub wire_bytes: u64,
    pub speed_bps: u64,
    pub status: TransferStatus,
    pub error: Option<String>,
    pub landed_paths: Vec<String>,
    pub preview_png_b64: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EngineEvent {
    PeersChanged {
        peers: Vec<PeerView>,
    },
    IncomingPairRequest {
        request_id: Uuid,
        peer_id: Uuid,
        peer_name: String,
        peer_os: PeerOs,
        sas_pin: String,
    },
    PairCompleted {
        peer_id: Uuid,
        peer_name: String,
        accepted: bool,
    },
    IncomingTransferAsk {
        transfer_id: Uuid,
        sender_id: Uuid,
        sender_name: String,
        sender_os: PeerOs,
        sas_pin: String,
        is_trusted: bool,
        file_count: usize,
        file_names: Vec<String>,
        total_bytes: u64,
        preview_png_b64: Option<String>,
    },
    TransferUpdated {
        record: TransferRecord,
    },
    ClipboardActivity {
        direction: String, // "local_announced" | "remote_ready" | "lazy_pulled"
        generation_id: u64,
        peer_name: String,
        summary: String,
    },
    StatusNotice {
        level: String,
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalNodeStatus {
    pub device_id: Uuid,
    pub device_name: String,
    pub os: PeerOs,
    pub listen_port: u16,
    pub lan_ips: Vec<String>,
    pub cert_fingerprint: String,
    pub download_dir: String,
    pub discoverable: bool,
    pub auto_accept_trusted: bool,
    pub clipboard_sync_enabled: bool,
}

struct PendingTransferReply {
    accepted: bool,
    dest_dir: Option<PathBuf>,
}

struct PeerRuntimeEntry {
    device_id: Uuid,
    device_name: String,
    os: PeerOs,
    addresses: Vec<SocketAddr>,
    cert_fingerprint: Option<String>,
    conn: Option<quinn::Connection>,
}

pub struct AnyDropEngine {
    inner: Arc<EngineInner>,
    mdns: Option<MdnsDiscovery>,
}

struct EngineInner {
    config: ConfigStore,
    identity: DeviceIdentity,
    endpoint: Endpoint,
    client_cfg: ClientConfig,
    listen_port: u16,
    rt_handle: tokio::runtime::Handle,
    clipboard: Arc<dyn ClipboardBackend>,
    peers: RwLock<HashMap<Uuid, PeerRuntimeEntry>>,
    transfers: RwLock<HashMap<Uuid, TransferRecord>>,
    pending_pair_prompts: Mutex<HashMap<Uuid, oneshot::Sender<bool>>>,
    pending_transfer_prompts: Mutex<HashMap<Uuid, oneshot::Sender<PendingTransferReply>>>,
    local_clip_generations: RwLock<VecDeque<(u64, LocalPasteboardSnapshot)>>,
    remote_fetch_cache: Mutex<HashMap<(Uuid, u64, String), FetchedClipboardPayload>>,
    next_generation_id: AtomicU64,
    shutdown_flag: AtomicBool,
    event_tx: broadcast::Sender<EngineEvent>,
}

pub struct EngineOptions {
    pub config_store: ConfigStore,
    pub enable_mdns: bool,
    pub custom_clipboard: Option<Arc<dyn ClipboardBackend>>,
}

impl AnyDropEngine {
    pub async fn start_default() -> Result<Self> {
        let config_store = ConfigStore::open_default()?;
        Self::start_with_options(EngineOptions {
            config_store,
            enable_mdns: true,
            custom_clipboard: None,
        })
        .await
    }

    pub async fn start_with_options(opts: EngineOptions) -> Result<Self> {
        let snap = opts.config_store.snapshot();
        let identity = DeviceIdentity::load_or_generate(
            opts.config_store.base_dir(),
            snap.device_id,
            &snap.device_name,
        )?;
        let (server_cfg, client_cfg) = identity.build_quinn_configs()?;
        let endpoint = Self::bind_endpoint(snap.listen_port, server_cfg)?;
        let listen_port = endpoint.local_addr()?.port();

        let clipboard = match opts.custom_clipboard {
            Some(cb) => cb,
            None => create_system_clipboard_backend()?,
        };

        let (event_tx, _) = broadcast::channel(256);
        let now_seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let inner = Arc::new(EngineInner {
            config: opts.config_store,
            identity,
            endpoint,
            client_cfg,
            listen_port,
            rt_handle: tokio::runtime::Handle::current(),
            clipboard,
            peers: RwLock::new(HashMap::new()),
            transfers: RwLock::new(HashMap::new()),
            pending_pair_prompts: Mutex::new(HashMap::new()),
            pending_transfer_prompts: Mutex::new(HashMap::new()),
            local_clip_generations: RwLock::new(VecDeque::with_capacity(6)),
            remote_fetch_cache: Mutex::new(HashMap::new()),
            next_generation_id: AtomicU64::new((now_seed % 1_000_000) * 100 + 1),
            shutdown_flag: AtomicBool::new(false),
            event_tx,
        });

        // Pre-populate saved trusted peers as offline entries until discovered/connected
        {
            let mut map = inner.peers.write();
            for tp in snap.trusted_peers.values() {
                map.insert(
                    tp.device_id,
                    PeerRuntimeEntry {
                        device_id: tp.device_id,
                        device_name: tp.device_name.clone(),
                        os: tp.os,
                        addresses: Vec::new(),
                        cert_fingerprint: Some(tp.cert_fingerprint_sha256.clone()),
                        conn: None,
                    },
                );
            }
        }

        // Spawn QUIC incoming connection accept loop
        let inner_accept = inner.clone();
        tokio::spawn(async move {
            inner_accept.accept_loop().await;
        });

        // Spawn local clipboard watcher loop
        let inner_clip = inner.clone();
        tokio::spawn(async move {
            inner_clip.clipboard_watch_loop().await;
        });

        // Optional mDNS LAN zero-config discovery
        let mdns = if opts.enable_mdns {
            let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel();
            let mdns_res = MdnsDiscovery::start(
                snap.device_id,
                &snap.device_name,
                PeerOs::current(),
                &inner.identity.fingerprint_sha256,
                listen_port,
                snap.discoverable,
                disc_tx,
            );
            match mdns_res {
                Ok(daemon) => {
                    let inner_disc = inner.clone();
                    tokio::spawn(async move {
                        while let Some(ev) = disc_rx.recv().await {
                            inner_disc.handle_discovery_event(ev).await;
                        }
                    });
                    Some(daemon)
                }
                Err(err) => {
                    warn!("mDNS startup failed (manual IP connect still available): {}", err);
                    None
                }
            }
        } else {
            None
        };

        info!(
            device_id = %snap.device_id,
            device_name = %snap.device_name,
            listen_port,
            "AnyDropEngine started"
        );

        Ok(Self { inner, mdns })
    }

    fn bind_endpoint(preferred_port: u16, server_cfg: ServerConfig) -> Result<Endpoint> {
        let bind_addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, preferred_port));
        match Endpoint::server(server_cfg.clone(), bind_addr) {
            Ok(ep) => Ok(ep),
            Err(_) if preferred_port != 0 => {
                let fallback = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0));
                Ok(Endpoint::server(server_cfg, fallback)?)
            }
            Err(e) => Err(e.into()),
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<EngineEvent> {
        self.inner.event_tx.subscribe()
    }

    pub fn local_status(&self) -> LocalNodeStatus {
        let cfg = self.inner.config.snapshot();
        let lan_ips = local_lan_ips()
            .into_iter()
            .map(|ip| ip.to_string())
            .collect();
        LocalNodeStatus {
            device_id: cfg.device_id,
            device_name: cfg.device_name,
            os: PeerOs::current(),
            listen_port: self.inner.listen_port,
            lan_ips,
            cert_fingerprint: self.inner.identity.fingerprint_sha256.clone(),
            download_dir: cfg.download_dir.to_string_lossy().to_string(),
            discoverable: cfg.discoverable,
            auto_accept_trusted: cfg.auto_accept_trusted,
            clipboard_sync_enabled: cfg.clipboard_sync_enabled,
        }
    }

    pub fn list_peers(&self) -> Vec<PeerView> {
        self.inner.build_peer_views()
    }

    pub fn list_transfers(&self) -> Vec<TransferRecord> {
        let mut list: Vec<TransferRecord> =
            self.inner.transfers.read().values().cloned().collect();
        list.sort_by(|a, b| b.transfer_id.cmp(&a.transfer_id));
        list
    }

    pub fn update_settings(
        &self,
        device_name: Option<String>,
        download_dir: Option<PathBuf>,
        auto_accept_trusted: Option<bool>,
        clipboard_sync_enabled: Option<bool>,
    ) -> Result<LocalNodeStatus> {
        self.inner.config.update(|cfg| {
            if let Some(name) = device_name {
                let trimmed = name.trim();
                if !trimmed.is_empty() {
                    cfg.device_name = trimmed.to_string();
                }
            }
            if let Some(dir) = download_dir {
                let _ = std::fs::create_dir_all(&dir);
                cfg.download_dir = dir;
            }
            if let Some(aa) = auto_accept_trusted {
                cfg.auto_accept_trusted = aa;
            }
            if let Some(cs) = clipboard_sync_enabled {
                cfg.clipboard_sync_enabled = cs;
            }
        })?;
        Ok(self.local_status())
    }

    /// Connects directly to a peer by `ip:port` (useful on enterprise Wi-Fi with mDNS multicast isolation
    /// or deterministic localhost integration tests).
    pub async fn connect_direct(&self, addr: SocketAddr) -> Result<PeerView> {
        let conn = self.inner.dial_addr(addr).await?;
        let peer_fp = peer_cert_fingerprint(&conn)?;
        let cfg = self.inner.config.snapshot();

        let (mut send, mut recv) = conn.open_bi().await?;
        write_json_frame(
            &mut send,
            &WireRequest::Hello {
                device_id: cfg.device_id,
                device_name: cfg.device_name,
                os: PeerOs::current(),
                listen_port: self.inner.listen_port,
            },
        )
        .await?;
        send.finish()?;

        let resp: WireResponse = read_json_frame(&mut recv).await?;
        let WireResponse::HelloAck {
            device_id,
            device_name,
            os,
            ..
        } = resp
        else {
            bail!("unexpected handshake response from {}", addr);
        };

        self.inner
            .upsert_peer_connection(device_id, device_name, os, vec![addr], peer_fp, conn.clone());
        self.inner.spawn_peer_stream_loop(conn);
        self.inner.emit_peers_changed();

        self.list_peers()
            .into_iter()
            .find(|p| p.device_id == device_id)
            .ok_or_else(|| anyhow!("peer missing after connect_direct"))
    }

    /// Initiates mutual 6-digit SAS PIN pairing with a discovered peer.
    pub async fn initiate_pairing(&self, peer_id: Uuid) -> Result<(String, bool)> {
        let conn = self.inner.ensure_connection(peer_id).await?;
        let peer_fp = peer_cert_fingerprint(&conn)?;
        let sas_pin = derive_pairing_pin(&self.inner.identity.fingerprint_sha256, &peer_fp);
        let cfg = self.inner.config.snapshot();

        let (mut send, mut recv) = conn.open_bi().await?;
        write_json_frame(
            &mut send,
            &WireRequest::PairInitiate {
                device_id: cfg.device_id,
                device_name: cfg.device_name,
                os: PeerOs::current(),
                listen_port: self.inner.listen_port,
            },
        )
        .await?;
        send.finish()?;

        let resp: WireResponse = read_json_frame(&mut recv).await?;
        match resp {
            WireResponse::PairDecision {
                accepted,
                device_id,
                device_name,
                os,
                ..
            } => {
                if accepted {
                    self.inner
                        .save_trusted_peer(device_id, device_name.clone(), os, peer_fp)?;
                    self.inner.emit_peers_changed();
                }
                let _ = self.inner.event_tx.send(EngineEvent::PairCompleted {
                    peer_id: device_id,
                    peer_name: device_name,
                    accepted,
                });
                Ok((sas_pin, accepted))
            }
            _ => bail!("invalid response to PairInitiate"),
        }
    }

    pub fn respond_pair_request(&self, request_id: Uuid, accept: bool) -> Result<()> {
        let tx = self
            .inner
            .pending_pair_prompts
            .lock()
            .remove(&request_id)
            .ok_or_else(|| anyhow!("pairing prompt {} expired or already answered", request_id))?;
        let _ = tx.send(accept);
        Ok(())
    }

    pub async fn unpair_peer(&self, peer_id: Uuid) -> Result<()> {
        self.inner.config.update(|cfg| {
            cfg.trusted_peers.remove(&peer_id);
        })?;
        if let Ok(conn) = self.inner.ensure_connection(peer_id).await {
            if let Ok((mut send, _)) = conn.open_bi().await {
                let local_id = self.inner.config.snapshot().device_id;
                let _ = write_json_frame(&mut send, &WireRequest::UnpairNotify { device_id: local_id }).await;
                let _ = send.finish();
            }
        }
        self.inner.emit_peers_changed();
        Ok(())
    }

    pub fn respond_transfer(
        &self,
        transfer_id: Uuid,
        accepted: bool,
        custom_dest_dir: Option<PathBuf>,
    ) -> Result<()> {
        let tx = self
            .inner
            .pending_transfer_prompts
            .lock()
            .remove(&transfer_id)
            .ok_or_else(|| anyhow!("transfer prompt {} expired or already handled", transfer_id))?;
        let _ = tx.send(PendingTransferReply {
            accepted,
            dest_dir: custom_dest_dir,
        });
        Ok(())
    }

    /// Sends one or more files and/or directories to `peer_id` (supports Drag-and-Drop paths).
    pub async fn send_files(&self, peer_id: Uuid, paths: Vec<PathBuf>) -> Result<Uuid> {
        let (items, metas, total_bytes, preview_png_b64) = build_transfer_manifest(&paths)?;
        let conn = self.inner.ensure_connection(peer_id).await?;
        let cfg = self.inner.config.snapshot();
        let transfer_id = Uuid::new_v4();

        let (peer_name, peer_os) = {
            let guard = self.inner.peers.read();
            guard
                .get(&peer_id)
                .map(|p| (p.device_name.clone(), p.os))
                .unwrap_or_else(|| ("Remote Peer".to_string(), PeerOs::Unknown))
        };

        let primary_name = metas
            .first()
            .map(|m| m.rel_path.clone())
            .unwrap_or_else(|| "files".to_string());

        let record = TransferRecord {
            transfer_id,
            direction: "outgoing".to_string(),
            peer_id,
            peer_name,
            peer_os,
            file_count: metas.iter().filter(|m| !m.is_dir).count().max(1),
            primary_name,
            total_bytes,
            bytes_done: 0,
            wire_bytes: 0,
            speed_bps: 0,
            status: TransferStatus::WaitingForAccept,
            error: None,
            landed_paths: Vec::new(),
            preview_png_b64: preview_png_b64.clone(),
        };
        self.inner.upsert_transfer(record);

        let inner = self.inner.clone();
        tokio::spawn(async move {
            if let Err(err) = inner
                .run_outgoing_transfer(
                    conn,
                    transfer_id,
                    cfg.device_id,
                    cfg.device_name,
                    items,
                    metas,
                    total_bytes,
                    preview_png_b64,
                )
                .await
            {
                warn!(%transfer_id, "outgoing transfer failed: {}", err);
                inner.mark_transfer_failed(transfer_id, err.to_string());
            }
        });

        Ok(transfer_id)
    }

    pub fn shutdown(&self) {
        self.inner.shutdown_flag.store(true, Ordering::SeqCst);
        if let Some(mdns) = &self.mdns {
            mdns.shutdown();
        }
        self.inner.endpoint.close(0u32.into(), b"shutdown");
    }
}

impl Drop for AnyDropEngine {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct EngineClipFetcher {
    inner: Arc<EngineInner>,
}

impl RemoteClipFetcher for EngineClipFetcher {
    fn fetch_blocking(
        &self,
        source_device_id: Uuid,
        generation_id: u64,
        target: PasteboardFetchTarget,
    ) -> Result<FetchedClipboardPayload> {
        let cache_key = match &target {
            PasteboardFetchTarget::PlainText => "text".to_string(),
            PasteboardFetchTarget::Html => "html".to_string(),
            PasteboardFetchTarget::ImagePng => "png".to_string(),
            PasteboardFetchTarget::FileItem { index } => format!("file:{}", index),
        };

        if let Some(cached) = self
            .inner
            .remote_fetch_cache
            .lock()
            .get(&(source_device_id, generation_id, cache_key.clone()))
            .cloned()
        {
            return Ok(cached);
        }

        let timeout_dur = match &target {
            PasteboardFetchTarget::FileItem { .. } => Duration::from_secs(30),
            _ => Duration::from_secs(8),
        };

        let (tx, rx) = std_mpsc::sync_channel(1);
        let inner = self.inner.clone();
        let target_clone = target.clone();
        self.inner.rt_handle.spawn(async move {
            let res = inner
                .pull_remote_clipboard_async(source_device_id, generation_id, target_clone)
                .await;
            let _ = tx.send(res);
        });

        let payload = rx
            .recv_timeout(timeout_dur)
            .map_err(|_| anyhow!("remote pasteboard stream timed out"))??;

        self.inner
            .remote_fetch_cache
            .lock()
            .insert((source_device_id, generation_id, cache_key), payload.clone());

        Ok(payload)
    }
}

impl EngineInner {
    async fn accept_loop(self: Arc<Self>) {
        while !self.shutdown_flag.load(Ordering::SeqCst) {
            let Some(incoming) = self.endpoint.accept().await else {
                break;
            };
            let this = self.clone();
            tokio::spawn(async move {
                match incoming.await {
                    Ok(conn) => {
                        this.spawn_peer_stream_loop(conn);
                    }
                    Err(e) => {
                        debug!("incoming QUIC handshake error: {}", e);
                    }
                }
            });
        }
    }

    fn spawn_peer_stream_loop(self: &Arc<Self>, conn: quinn::Connection) {
        let this = self.clone();
        tokio::spawn(async move {
            let Ok(peer_fp) = peer_cert_fingerprint(&conn) else {
                return;
            };
            loop {
                match conn.accept_bi().await {
                    Ok((send, recv)) => {
                        let inner = this.clone();
                        let conn_clone = conn.clone();
                        let fp_clone = peer_fp.clone();
                        tokio::spawn(async move {
                            if let Err(err) = inner
                                .handle_incoming_stream(conn_clone, fp_clone, send, recv)
                                .await
                            {
                                debug!("stream handler finished with error: {}", err);
                            }
                        });
                    }
                    Err(_) => {
                        // Mark connection closed if still current
                        let mut changed = false;
                        {
                            let mut guard = this.peers.write();
                            for entry in guard.values_mut() {
                                if let Some(existing) = &entry.conn {
                                    if existing.stable_id() == conn.stable_id() {
                                        entry.conn = None;
                                        changed = true;
                                    }
                                }
                            }
                        }
                        if changed {
                            this.emit_peers_changed();
                        }
                        break;
                    }
                }
            }
        });
    }

    async fn handle_discovery_event(self: &Arc<Self>, ev: DiscoveryEvent) {
        match ev {
            DiscoveryEvent::PeerUp(disc) => {
                {
                    let mut guard = self.peers.write();
                    let entry = guard.entry(disc.device_id).or_insert_with(|| PeerRuntimeEntry {
                        device_id: disc.device_id,
                        device_name: disc.device_name.clone(),
                        os: disc.os,
                        addresses: disc.addresses.clone(),
                        cert_fingerprint: None,
                        conn: None,
                    });
                    entry.device_name = disc.device_name.clone();
                    entry.os = disc.os;
                    entry.addresses = disc.addresses.clone();
                }
                self.emit_peers_changed();

                // Warm up persistent QUIC connection automatically (like `SDAirDropConnectionCache`),
                // especially critical for 0ms Universal Clipboard announcements!
                let this = self.clone();
                tokio::spawn(async move {
                    let _ = this.ensure_connection(disc.device_id).await;
                });
            }
            DiscoveryEvent::PeerDown(peer_id) => {
                let keep_trusted = self.config.snapshot().trusted_peers.contains_key(&peer_id);
                {
                    let mut guard = self.peers.write();
                    if keep_trusted {
                        if let Some(e) = guard.get_mut(&peer_id) {
                            e.addresses.clear();
                            e.conn = None;
                        }
                    } else {
                        guard.remove(&peer_id);
                    }
                }
                self.emit_peers_changed();
            }
        }
    }

    async fn dial_addr(&self, addr: SocketAddr) -> Result<quinn::Connection> {
        let connecting = self
            .endpoint
            .connect_with(self.client_cfg.clone(), addr, "anydrop.local")
            .with_context(|| format!("failed initiating QUIC connection to {}", addr))?;
        let conn = tokio::time::timeout(Duration::from_secs(5), connecting)
            .await
            .with_context(|| format!("QUIC connect timeout to {}", addr))??;
        Ok(conn)
    }

    async fn ensure_connection(self: &Arc<Self>, peer_id: Uuid) -> Result<quinn::Connection> {
        let (existing_conn, addrs) = {
            let guard = self.peers.read();
            let entry = guard
                .get(&peer_id)
                .ok_or_else(|| anyhow!("peer {} is not currently reachable", peer_id))?;
            (entry.conn.clone(), entry.addresses.clone())
        };

        if let Some(c) = existing_conn {
            if c.close_reason().is_none() {
                return Ok(c);
            }
        }

        if addrs.is_empty() {
            bail!("no known LAN IP address for peer {}", peer_id);
        }

        let mut last_err = None;
        for addr in &addrs {
            match self.dial_addr(*addr).await {
                Ok(conn) => {
                    let peer_fp = peer_cert_fingerprint(&conn)?;
                    let cfg = self.config.snapshot();
                    let (mut send, mut recv) = conn.open_bi().await?;
                    write_json_frame(
                        &mut send,
                        &WireRequest::Hello {
                            device_id: cfg.device_id,
                            device_name: cfg.device_name,
                            os: PeerOs::current(),
                            listen_port: self.listen_port,
                        },
                    )
                    .await?;
                    send.finish()?;
                    let resp: WireResponse = read_json_frame(&mut recv).await?;
                    if let WireResponse::HelloAck {
                        device_id,
                        device_name,
                        os,
                        ..
                    } = resp
                    {
                        self.upsert_peer_connection(
                            device_id,
                            device_name,
                            os,
                            addrs.clone(),
                            peer_fp,
                            conn.clone(),
                        );
                        self.spawn_peer_stream_loop(conn.clone());
                        self.emit_peers_changed();
                        return Ok(conn);
                    }
                }
                Err(e) => last_err = Some(e),
            }
        }

        Err(last_err.unwrap_or_else(|| anyhow!("failed connecting to peer {}", peer_id)))
    }

    fn upsert_peer_connection(
        &self,
        device_id: Uuid,
        device_name: String,
        os: PeerOs,
        addrs: Vec<SocketAddr>,
        cert_fp: String,
        conn: quinn::Connection,
    ) {
        let mut guard = self.peers.write();
        let entry = guard.entry(device_id).or_insert_with(|| PeerRuntimeEntry {
            device_id,
            device_name: device_name.clone(),
            os,
            addresses: addrs.clone(),
            cert_fingerprint: Some(cert_fp.clone()),
            conn: Some(conn.clone()),
        });
        entry.device_name = device_name;
        entry.os = os;
        if !addrs.is_empty() {
            for a in addrs {
                if !entry.addresses.contains(&a) {
                    entry.addresses.push(a);
                }
            }
        }
        entry.cert_fingerprint = Some(cert_fp);
        entry.conn = Some(conn);
    }

    async fn handle_incoming_stream(
        self: Arc<Self>,
        conn: quinn::Connection,
        peer_fp: String,
        mut send: SendStream,
        mut recv: RecvStream,
    ) -> Result<()> {
        let req: WireRequest = read_json_frame(&mut recv).await?;
        let remote_ip = conn.remote_address().ip();

        match req {
            WireRequest::Hello {
                device_id,
                device_name,
                os,
                listen_port,
            } => {
                let dialback_addr = SocketAddr::new(remote_ip, listen_port);
                self.upsert_peer_connection(
                    device_id,
                    device_name,
                    os,
                    vec![dialback_addr],
                    peer_fp.clone(),
                    conn,
                );
                let is_trusted = self.config.is_trusted_cert(&device_id, &peer_fp);
                let cfg = self.config.snapshot();
                write_json_frame(
                    &mut send,
                    &WireResponse::HelloAck {
                        device_id: cfg.device_id,
                        device_name: cfg.device_name,
                        os: PeerOs::current(),
                        is_trusted,
                    },
                )
                .await?;
                send.finish()?;
                self.emit_peers_changed();
            }

            WireRequest::PairInitiate {
                device_id,
                device_name,
                os,
                listen_port,
            } => {
                let dialback_addr = SocketAddr::new(remote_ip, listen_port);
                self.upsert_peer_connection(
                    device_id,
                    device_name.clone(),
                    os,
                    vec![dialback_addr],
                    peer_fp.clone(),
                    conn,
                );
                self.emit_peers_changed();

                let sas_pin = derive_pairing_pin(&self.identity.fingerprint_sha256, &peer_fp);
                let req_id = Uuid::new_v4();
                let (tx, rx) = oneshot::channel();
                self.pending_pair_prompts.lock().insert(req_id, tx);

                let _ = self.event_tx.send(EngineEvent::IncomingPairRequest {
                    request_id: req_id,
                    peer_id: device_id,
                    peer_name: device_name.clone(),
                    peer_os: os,
                    sas_pin,
                });

                let accepted = tokio::time::timeout(Duration::from_secs(90), rx)
                    .await
                    .ok()
                    .and_then(|r| r.ok())
                    .unwrap_or(false);

                self.pending_pair_prompts.lock().remove(&req_id);

                if accepted {
                    self.save_trusted_peer(device_id, device_name.clone(), os, peer_fp)?;
                    self.emit_peers_changed();
                }

                let cfg = self.config.snapshot();
                write_json_frame(
                    &mut send,
                    &WireResponse::PairDecision {
                        accepted,
                        device_id: cfg.device_id,
                        device_name: cfg.device_name,
                        os: PeerOs::current(),
                        reason: if accepted {
                            None
                        } else {
                            Some("declined or timed out".into())
                        },
                    },
                )
                .await?;
                send.finish()?;

                let _ = self.event_tx.send(EngineEvent::PairCompleted {
                    peer_id: device_id,
                    peer_name: device_name,
                    accepted,
                });
            }

            WireRequest::UnpairNotify { device_id } => {
                if self.config.is_trusted_cert(&device_id, &peer_fp) {
                    let _ = self.config.update(|cfg| {
                        cfg.trusted_peers.remove(&device_id);
                    });
                    self.emit_peers_changed();
                }
                write_json_frame(&mut send, &WireResponse::Ack).await?;
                send.finish()?;
            }

            WireRequest::TransferAsk {
                transfer_id,
                sender_id,
                sender_name,
                sender_os,
                entries,
                total_bytes,
                preview_png_b64,
            } => {
                let cfg = self.config.snapshot();
                let is_trusted = self.config.is_trusted_cert(&sender_id, &peer_fp);
                let sas_pin = derive_pairing_pin(&self.identity.fingerprint_sha256, &peer_fp);

                let file_names: Vec<String> = entries
                    .iter()
                    .filter(|e| !e.is_dir)
                    .take(8)
                    .map(|e| e.rel_path.clone())
                    .collect();
                let file_count = entries.iter().filter(|e| !e.is_dir).count().max(1);
                let primary_name = entries
                    .first()
                    .map(|e| e.rel_path.clone())
                    .unwrap_or_else(|| "items".into());

                let record = TransferRecord {
                    transfer_id,
                    direction: "incoming".into(),
                    peer_id: sender_id,
                    peer_name: sender_name.clone(),
                    peer_os: sender_os,
                    file_count,
                    primary_name,
                    total_bytes,
                    bytes_done: 0,
                    wire_bytes: 0,
                    speed_bps: 0,
                    status: TransferStatus::WaitingForAccept,
                    error: None,
                    landed_paths: Vec::new(),
                    preview_png_b64: preview_png_b64.clone(),
                };
                self.upsert_transfer(record);

                let auto_accept = is_trusted
                    && cfg.auto_accept_trusted
                    && cfg
                        .trusted_peers
                        .get(&sender_id)
                        .map(|p| p.auto_accept_files)
                        .unwrap_or(true);

                let (accepted, dest_dir) = if auto_accept {
                    (true, cfg.download_dir.clone())
                } else {
                    let (tx, rx) = oneshot::channel();
                    self.pending_transfer_prompts.lock().insert(transfer_id, tx);
                    let _ = self.event_tx.send(EngineEvent::IncomingTransferAsk {
                        transfer_id,
                        sender_id,
                        sender_name: sender_name.clone(),
                        sender_os,
                        sas_pin,
                        is_trusted,
                        file_count,
                        file_names,
                        total_bytes,
                        preview_png_b64,
                    });

                    match tokio::time::timeout(Duration::from_secs(90), rx).await {
                        Ok(Ok(reply)) => (
                            reply.accepted,
                            reply.dest_dir.unwrap_or_else(|| cfg.download_dir.clone()),
                        ),
                        _ => (false, cfg.download_dir.clone()),
                    }
                };
                self.pending_transfer_prompts.lock().remove(&transfer_id);

                write_json_frame(
                    &mut send,
                    &WireResponse::TransferDecision {
                        accepted,
                        reason: if accepted {
                            None
                        } else {
                            Some("Receiver declined".into())
                        },
                    },
                )
                .await?;
                send.finish()?;

                if !accepted {
                    self.mark_transfer_declined(transfer_id);
                    return Ok(());
                }

                self.update_transfer_progress(transfer_id, 0, 0, 0, TransferStatus::Transferring);
                let this = self.clone();
                match receive_incoming_items(
                    transfer_id,
                    total_bytes,
                    &dest_dir,
                    &mut recv,
                    move |prog: TransferProgressUpdate| {
                        this.update_transfer_progress(
                            prog.transfer_id,
                            prog.bytes_done,
                            prog.wire_bytes,
                            prog.speed_bps,
                            TransferStatus::Transferring,
                        );
                    },
                )
                .await
                {
                    Ok(landed) => {
                        let paths_str: Vec<String> = landed
                            .into_iter()
                            .map(|p| p.to_string_lossy().to_string())
                            .collect();
                        self.mark_transfer_completed(transfer_id, total_bytes, paths_str);
                    }
                    Err(e) => {
                        self.mark_transfer_failed(transfer_id, e.to_string());
                    }
                }
            }

            WireRequest::PasteboardAnnounce { manifest } => {
                let cfg = self.config.snapshot();
                // Security boundary: ONLY trusted paired devices can inject remote clipboard!
                let trusted_sync = cfg.clipboard_sync_enabled
                    && self
                        .config
                        .is_trusted_cert(&manifest.source_device_id, &peer_fp)
                    && cfg
                        .trusted_peers
                        .get(&manifest.source_device_id)
                        .map(|p| p.sync_clipboard)
                        .unwrap_or(true);

                write_json_frame(&mut send, &WireResponse::Ack).await?;
                send.finish()?;

                if !trusted_sync {
                    debug!("ignoring PasteboardAnnounce from untrusted or disabled peer");
                    return Ok(());
                }

                let summary = manifest.summary_label();
                let peer_name = manifest.source_device_name.clone();
                let gen_id = manifest.generation_id;
                let fetcher: Arc<dyn RemoteClipFetcher> = Arc::new(EngineClipFetcher {
                    inner: self.clone(),
                });

                if let Err(err) = self.clipboard.install_remote_manifest(manifest, fetcher) {
                    warn!("failed installing remote lazy clipboard: {}", err);
                } else {
                    let _ = self.event_tx.send(EngineEvent::ClipboardActivity {
                        direction: "remote_ready".into(),
                        generation_id: gen_id,
                        peer_name,
                        summary,
                    });
                }
            }

            WireRequest::PasteboardFetch {
                requester_id,
                generation_id,
                target,
            } => {
                if !self.config.is_trusted_cert(&requester_id, &peer_fp) {
                    write_json_frame(
                        &mut send,
                        &WireResponse::PasteboardFetchHeader {
                            found: false,
                            total_bytes: 0,
                            error: Some("unauthorized peer".into()),
                        },
                    )
                    .await?;
                    send.finish()?;
                    return Ok(());
                }

                let snap_opt = {
                    let guard = self.local_clip_generations.read();
                    guard
                        .iter()
                        .find(|(g, _)| *g == generation_id)
                        .map(|(_, s)| s.clone())
                };

                let Some(snap) = snap_opt else {
                    write_json_frame(
                        &mut send,
                        &WireResponse::PasteboardFetchHeader {
                            found: false,
                            total_bytes: 0,
                            error: Some("clipboard generation expired".into()),
                        },
                    )
                    .await?;
                    send.finish()?;
                    return Ok(());
                };

                self.serve_pasteboard_fetch(&snap, target, &mut send).await?;
                send.finish()?;
            }
        }

        Ok(())
    }

    async fn serve_pasteboard_fetch(
        &self,
        snap: &LocalPasteboardSnapshot,
        target: PasteboardFetchTarget,
        send: &mut SendStream,
    ) -> Result<()> {
        match target {
            PasteboardFetchTarget::PlainText => {
                if let Some(txt) = &snap.plain_text {
                    self.stream_raw_blob(txt.as_bytes(), send).await?;
                } else {
                    Self::write_not_found(send, "no plain text in snapshot").await?;
                }
            }
            PasteboardFetchTarget::Html => {
                if let Some(html) = &snap.html {
                    self.stream_raw_blob(html.as_bytes(), send).await?;
                } else {
                    Self::write_not_found(send, "no HTML in snapshot").await?;
                }
            }
            PasteboardFetchTarget::ImagePng => {
                if let Some(png) = &snap.image_png {
                    self.stream_raw_blob(png, send).await?;
                } else {
                    Self::write_not_found(send, "no PNG image in snapshot").await?;
                }
            }
            PasteboardFetchTarget::FileItem { index } => {
                let Some(path) = snap.files.get(index) else {
                    Self::write_not_found(send, "invalid clipboard file index").await?;
                    return Ok(());
                };
                let (items, _, total_bytes, _) =
                    build_transfer_manifest(std::slice::from_ref(path))?;
                write_json_frame(
                    send,
                    &WireResponse::PasteboardFetchHeader {
                        found: true,
                        total_bytes,
                        error: None,
                    },
                )
                .await?;
                stream_outgoing_items(Uuid::new_v4(), &items, total_bytes, send, |_| {}).await?;
            }
        }
        Ok(())
    }

    async fn stream_raw_blob(&self, bytes: &[u8], send: &mut SendStream) -> Result<()> {
        write_json_frame(
            send,
            &WireResponse::PasteboardFetchHeader {
                found: true,
                total_bytes: bytes.len() as u64,
                error: None,
            },
        )
        .await?;

        let mut hasher = blake3::Hasher::new();
        hasher.update(bytes);
        for chunk in bytes.chunks(STREAM_CHUNK_SIZE) {
            let (compressed, data) = encode_adaptive_chunk(chunk);
            write_stream_packet(send, &StreamPacket::RawBlobChunk { compressed, data }).await?;
        }
        write_stream_packet(
            send,
            &StreamPacket::Done {
                blake3_hex: Some(hasher.finalize().to_hex().to_string()),
            },
        )
        .await?;
        Ok(())
    }

    async fn write_not_found(send: &mut SendStream, msg: &str) -> Result<()> {
        write_json_frame(
            send,
            &WireResponse::PasteboardFetchHeader {
                found: false,
                total_bytes: 0,
                error: Some(msg.to_string()),
            },
        )
        .await
    }

    async fn pull_remote_clipboard_async(
        self: &Arc<Self>,
        source_device_id: Uuid,
        generation_id: u64,
        target: PasteboardFetchTarget,
    ) -> Result<FetchedClipboardPayload> {
        let conn = self.ensure_connection(source_device_id).await?;
        let requester_id = self.config.snapshot().device_id;
        let (mut send, mut recv) = conn.open_bi().await?;
        write_json_frame(
            &mut send,
            &WireRequest::PasteboardFetch {
                requester_id,
                generation_id,
                target: target.clone(),
            },
        )
        .await?;
        send.finish()?;

        let header: WireResponse = read_json_frame(&mut recv).await?;
        let WireResponse::PasteboardFetchHeader {
            found,
            total_bytes,
            error,
        } = header
        else {
            bail!("unexpected response header for PasteboardFetch");
        };
        if !found {
            bail!(
                "remote clipboard unavailable: {}",
                error.unwrap_or_else(|| "not found".into())
            );
        }

        let peer_name = self
            .peers
            .read()
            .get(&source_device_id)
            .map(|p| p.device_name.clone())
            .unwrap_or_else(|| "Paired Device".into());

        match target {
            PasteboardFetchTarget::FileItem { index } => {
                let stage_folder = self
                    .config
                    .staging_dir()
                    .join(format!("clip-{}-{}", generation_id, index));
                if stage_folder.exists() {
                    let _ = std::fs::remove_dir_all(&stage_folder);
                }
                std::fs::create_dir_all(&stage_folder)?;
                let mut landed = receive_incoming_items(
                    Uuid::new_v4(),
                    total_bytes,
                    &stage_folder,
                    &mut recv,
                    |_| {},
                )
                .await?;
                let first = landed
                    .pop()
                    .ok_or_else(|| anyhow!("no file landed from clipboard stream"))?;
                let _ = self.event_tx.send(EngineEvent::ClipboardActivity {
                    direction: "lazy_pulled".into(),
                    generation_id,
                    peer_name,
                    summary: format!(
                        "已按需拉取文件: {}",
                        first
                            .file_name()
                            .map(|n| n.to_string_lossy().to_string())
                            .unwrap_or_default()
                    ),
                });
                Ok(FetchedClipboardPayload::StagedPath(first))
            }
            other => {
                let mut out = Vec::with_capacity(total_bytes as usize);
                let mut hasher = blake3::Hasher::new();
                loop {
                    match read_stream_packet(&mut recv).await? {
                        StreamPacket::RawBlobChunk { compressed, data } => {
                            let decoded = decode_adaptive_chunk(compressed, &data)?;
                            hasher.update(&decoded);
                            out.extend_from_slice(&decoded);
                        }
                        StreamPacket::Done { blake3_hex } => {
                            if let Some(expected) = blake3_hex {
                                let actual = hasher.finalize().to_hex().to_string();
                                if !actual.eq_ignore_ascii_case(&expected) {
                                    bail!("BLAKE3 mismatch on pulled clipboard data");
                                }
                            }
                            break;
                        }
                        StreamPacket::Abort { reason } => bail!("aborted: {}", reason),
                        _ => bail!("unexpected packet in raw clipboard stream"),
                    }
                }
                let kind_label = match other {
                    PasteboardFetchTarget::PlainText => "纯文本",
                    PasteboardFetchTarget::Html => "富文本 HTML",
                    PasteboardFetchTarget::ImagePng => "截图/图片",
                    PasteboardFetchTarget::FileItem { .. } => "文件",
                };
                let _ = self.event_tx.send(EngineEvent::ClipboardActivity {
                    direction: "lazy_pulled".into(),
                    generation_id,
                    peer_name,
                    summary: format!("已按需拉取{} ({} B)", kind_label, out.len()),
                });
                Ok(FetchedClipboardPayload::Bytes(out))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_outgoing_transfer(
        self: &Arc<Self>,
        conn: quinn::Connection,
        transfer_id: Uuid,
        sender_id: Uuid,
        sender_name: String,
        items: Vec<crate::transfer::LocalTransferItem>,
        metas: Vec<crate::protocol::FileEntryMeta>,
        total_bytes: u64,
        preview_png_b64: Option<String>,
    ) -> Result<()> {
        let (mut send, mut recv) = conn.open_bi().await?;
        write_json_frame(
            &mut send,
            &WireRequest::TransferAsk {
                transfer_id,
                sender_id,
                sender_name,
                sender_os: PeerOs::current(),
                entries: metas,
                total_bytes,
                preview_png_b64,
            },
        )
        .await?;

        let decision: WireResponse =
            tokio::time::timeout(Duration::from_secs(95), read_json_frame(&mut recv))
                .await
                .context("timed out waiting for receiver accept/decline")??;

        let WireResponse::TransferDecision { accepted, reason } = decision else {
            bail!("unexpected response to TransferAsk");
        };

        if !accepted {
            self.mark_transfer_declined(transfer_id);
            let _ = reason;
            return Ok(());
        }

        self.update_transfer_progress(transfer_id, 0, 0, 0, TransferStatus::Transferring);
        let this = self.clone();
        let (bytes_done, wire_bytes) =
            stream_outgoing_items(transfer_id, &items, total_bytes, &mut send, move |prog| {
                this.update_transfer_progress(
                    prog.transfer_id,
                    prog.bytes_done,
                    prog.wire_bytes,
                    prog.speed_bps,
                    TransferStatus::Transferring,
                );
            })
            .await?;
        send.finish()?;
        // Wait until peer closes or acknowledges clean stream consumption
        let _ = send.stopped().await;

        self.update_transfer_progress(
            transfer_id,
            bytes_done,
            wire_bytes,
            0,
            TransferStatus::Completed,
        );
        Ok(())
    }

    async fn clipboard_watch_loop(self: Arc<Self>) {
        let mut interval = tokio::time::interval(Duration::from_millis(250));
        while !self.shutdown_flag.load(Ordering::SeqCst) {
            interval.tick().await;
            let cfg = self.config.snapshot();
            if !cfg.clipboard_sync_enabled {
                continue;
            }
            let Ok(Some(snap)) = self.clipboard.poll_local_change() else {
                continue;
            };

            let gen_id = self.next_generation_id.fetch_add(1, Ordering::SeqCst);
            let manifest = snap.to_manifest(gen_id, cfg.device_id, &cfg.device_name);
            let summary = manifest.summary_label();

            {
                let mut hist = self.local_clip_generations.write();
                if hist.len() >= 5 {
                    hist.pop_front();
                }
                hist.push_back((gen_id, snap));
            }

            let trusted_targets: Vec<Uuid> = cfg
                .trusted_peers
                .values()
                .filter(|p| p.sync_clipboard)
                .map(|p| p.device_id)
                .collect();

            if trusted_targets.is_empty() {
                continue;
            }

            let _ = self.event_tx.send(EngineEvent::ClipboardActivity {
                direction: "local_announced".into(),
                generation_id: gen_id,
                peer_name: cfg.device_name.clone(),
                summary,
            });

            for peer_id in trusted_targets {
                let inner = self.clone();
                let m_clone = manifest.clone();
                tokio::spawn(async move {
                    if let Ok(conn) = inner.ensure_connection(peer_id).await {
                        if let Ok((mut send, mut recv)) = conn.open_bi().await {
                            if write_json_frame(
                                &mut send,
                                &WireRequest::PasteboardAnnounce { manifest: m_clone },
                            )
                            .await
                            .is_ok()
                            {
                                let _ = send.finish();
                                let _ = read_json_frame::<WireResponse>(&mut recv).await;
                            }
                        }
                    }
                });
            }
        }
    }

    fn save_trusted_peer(
        &self,
        device_id: Uuid,
        device_name: String,
        os: PeerOs,
        cert_fp: String,
    ) -> Result<()> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        self.config.update(|cfg| {
            cfg.trusted_peers.insert(
                device_id,
                TrustedPeer {
                    device_id,
                    device_name,
                    os,
                    cert_fingerprint_sha256: cert_fp,
                    paired_at_unix: now,
                    auto_accept_files: true,
                    sync_clipboard: true,
                },
            );
        })
    }

    fn build_peer_views(&self) -> Vec<PeerView> {
        let cfg = self.config.snapshot();
        let guard = self.peers.read();
        let mut views: Vec<PeerView> = guard
            .values()
            .map(|p| {
                let trusted = cfg.trusted_peers.get(&p.device_id);
                let is_trusted = match (trusted, &p.cert_fingerprint) {
                    (Some(tp), Some(fp)) => tp.cert_fingerprint_sha256.eq_ignore_ascii_case(fp),
                    (Some(_), None) => true,
                    _ => false,
                };
                let sas_pin = p
                    .cert_fingerprint
                    .as_ref()
                    .map(|fp| derive_pairing_pin(&self.identity.fingerprint_sha256, fp));
                let is_connected = p
                    .conn
                    .as_ref()
                    .map(|c| c.close_reason().is_none())
                    .unwrap_or(false);

                PeerView {
                    device_id: p.device_id,
                    device_name: p.device_name.clone(),
                    os: p.os,
                    addresses: p.addresses.clone(),
                    cert_fingerprint: p.cert_fingerprint.clone(),
                    sas_pin,
                    is_trusted,
                    is_connected,
                    auto_accept_files: trusted.map(|t| t.auto_accept_files).unwrap_or(false),
                    sync_clipboard: trusted.map(|t| t.sync_clipboard).unwrap_or(false),
                }
            })
            .collect();

        views.sort_by(|a, b| {
            b.is_connected
                .cmp(&a.is_connected)
                .then_with(|| b.is_trusted.cmp(&a.is_trusted))
                .then_with(|| a.device_name.cmp(&b.device_name))
        });
        views
    }

    fn emit_peers_changed(&self) {
        let peers = self.build_peer_views();
        let _ = self.event_tx.send(EngineEvent::PeersChanged { peers });
    }

    fn upsert_transfer(&self, record: TransferRecord) {
        self.transfers
            .write()
            .insert(record.transfer_id, record.clone());
        let _ = self.event_tx.send(EngineEvent::TransferUpdated { record });
    }

    fn update_transfer_progress(
        &self,
        transfer_id: Uuid,
        bytes_done: u64,
        wire_bytes: u64,
        speed_bps: u64,
        status: TransferStatus,
    ) {
        let updated = {
            let mut guard = self.transfers.write();
            guard.get_mut(&transfer_id).map(|rec| {
                rec.bytes_done = bytes_done;
                rec.wire_bytes = wire_bytes;
                if speed_bps > 0 {
                    rec.speed_bps = speed_bps;
                }
                rec.status = status;
                rec.clone()
            })
        };
        if let Some(record) = updated {
            let _ = self.event_tx.send(EngineEvent::TransferUpdated { record });
        }
    }

    fn mark_transfer_completed(
        &self,
        transfer_id: Uuid,
        total_bytes: u64,
        landed_paths: Vec<String>,
    ) {
        let updated = {
            let mut guard = self.transfers.write();
            guard.get_mut(&transfer_id).map(|rec| {
                rec.bytes_done = total_bytes;
                rec.status = TransferStatus::Completed;
                rec.landed_paths = landed_paths;
                rec.clone()
            })
        };
        if let Some(record) = updated {
            let _ = self.event_tx.send(EngineEvent::TransferUpdated { record });
        }
    }

    fn mark_transfer_declined(&self, transfer_id: Uuid) {
        let updated = {
            let mut guard = self.transfers.write();
            guard.get_mut(&transfer_id).map(|rec| {
                rec.status = TransferStatus::Declined;
                rec.clone()
            })
        };
        if let Some(record) = updated {
            let _ = self.event_tx.send(EngineEvent::TransferUpdated { record });
        }
    }

    fn mark_transfer_failed(&self, transfer_id: Uuid, err: String) {
        let updated = {
            let mut guard = self.transfers.write();
            guard.get_mut(&transfer_id).map(|rec| {
                rec.status = TransferStatus::Failed;
                rec.error = Some(err);
                rec.clone()
            })
        };
        if let Some(record) = updated {
            let _ = self.event_tx.send(EngineEvent::TransferUpdated { record });
        }
    }
}
