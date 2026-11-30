use anyhow::{Context, Result};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use uuid::Uuid;

use crate::protocol::PeerOs;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrustedPeer {
    pub device_id: Uuid,
    pub device_name: String,
    pub os: PeerOs,
    pub cert_fingerprint_sha256: String,
    pub paired_at_unix: u64,
    pub auto_accept_files: bool,
    pub sync_clipboard: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub device_id: Uuid,
    pub device_name: String,
    pub download_dir: PathBuf,
    pub listen_port: u16,
    pub discoverable: bool,
    pub auto_accept_trusted: bool,
    pub clipboard_sync_enabled: bool,
    pub trusted_peers: HashMap<Uuid, TrustedPeer>,
}

impl AppConfig {
    pub fn default_with_dirs(base_dir: &Path) -> Self {
        let raw_host = hostname::get()
            .ok()
            .and_then(|h| h.into_string().ok())
            .unwrap_or_else(|| "AnyDrop Device".to_string());
        let device_name = raw_host
            .trim_end_matches(".local")
            .trim_end_matches(".lan")
            .to_string();

        let download_dir = dirs::download_dir().unwrap_or_else(|| base_dir.join("downloads"));

        Self {
            device_id: Uuid::new_v4(),
            device_name,
            download_dir,
            listen_port: 0, // 0 lets OS assign a free UDP port (persisted once chosen if desired, or dynamic via mDNS)
            discoverable: true,
            auto_accept_trusted: true,
            clipboard_sync_enabled: true,
            trusted_peers: HashMap::new(),
        }
    }
}

#[derive(Clone)]
pub struct ConfigStore {
    base_dir: PathBuf,
    config_path: PathBuf,
    inner: Arc<RwLock<AppConfig>>,
}

impl ConfigStore {
    pub fn open_default() -> Result<Self> {
        let base = dirs::config_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("anydrop");
        Self::open_at(base)
    }

    pub fn open_at(base_dir: PathBuf) -> Result<Self> {
        fs::create_dir_all(&base_dir)
            .with_context(|| format!("failed to create config dir {}", base_dir.display()))?;
        let config_path = base_dir.join("config.json");
        let cfg = if config_path.exists() {
            let bytes = fs::read(&config_path)?;
            serde_json::from_slice::<AppConfig>(&bytes)
                .unwrap_or_else(|_| AppConfig::default_with_dirs(&base_dir))
        } else {
            let default_cfg = AppConfig::default_with_dirs(&base_dir);
            let json = serde_json::to_vec_pretty(&default_cfg)?;
            fs::write(&config_path, json)?;
            default_cfg
        };
        fs::create_dir_all(&cfg.download_dir).ok();
        Ok(Self {
            base_dir,
            config_path,
            inner: Arc::new(RwLock::new(cfg)),
        })
    }

    pub fn base_dir(&self) -> &Path {
        &self.base_dir
    }

    pub fn staging_dir(&self) -> PathBuf {
        let dir = self.base_dir.join("staging");
        let _ = fs::create_dir_all(&dir);
        dir
    }

    pub fn snapshot(&self) -> AppConfig {
        self.inner.read().clone()
    }

    pub fn update<F, R>(&self, f: F) -> Result<R>
    where
        F: FnOnce(&mut AppConfig) -> R,
    {
        let (res, serialized) = {
            let mut guard = self.inner.write();
            let r = f(&mut guard);
            let bytes = serde_json::to_vec_pretty(&*guard)?;
            (r, bytes)
        };
        let tmp_path = self.config_path.with_extension("json.tmp");
        fs::write(&tmp_path, serialized)?;
        fs::rename(&tmp_path, &self.config_path)?;
        Ok(res)
    }

    pub fn is_trusted_cert(&self, peer_id: &Uuid, cert_fp: &str) -> bool {
        let guard = self.inner.read();
        guard
            .trusted_peers
            .get(peer_id)
            .map(|p| p.cert_fingerprint_sha256.eq_ignore_ascii_case(cert_fp))
            .unwrap_or(false)
    }

    pub fn trusted_peer_by_fp(&self, cert_fp: &str) -> Option<TrustedPeer> {
        let guard = self.inner.read();
        guard
            .trusted_peers
            .values()
            .find(|p| p.cert_fingerprint_sha256.eq_ignore_ascii_case(cert_fp))
            .cloned()
    }
}
