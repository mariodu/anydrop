use anyhow::{anyhow, Result};
use parking_lot::Mutex;
use std::path::PathBuf;
use std::sync::Arc;

use super::{
    ClipboardBackend, FetchedClipboardPayload, LocalPasteboardSnapshot, RemoteClipFetcher,
};
use crate::protocol::{PasteboardFetchTarget, PasteboardManifest};

struct RegisteredRemoteLazy {
    manifest: PasteboardManifest,
    fetcher: Arc<dyn RemoteClipFetcher>,
}

/// Deterministic in-memory clipboard backend that accurately models OS delayed rendering
/// (`NSPasteboardItemDataProvider` / `WM_RENDERFORMAT`) for automated multi-peer tests
/// without modifying the host machine's live user clipboard.
pub struct MockClipboardBackend {
    pending_local: Mutex<Option<LocalPasteboardSnapshot>>,
    remote_lazy: Mutex<Option<RegisteredRemoteLazy>>,
}

impl Default for MockClipboardBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl MockClipboardBackend {
    pub fn new() -> Self {
        Self {
            pending_local: Mutex::new(None),
            remote_lazy: Mutex::new(None),
        }
    }

    pub fn simulate_user_copy(&self, snapshot: LocalPasteboardSnapshot) {
        *self.pending_local.lock() = Some(snapshot);
        *self.remote_lazy.lock() = None;
    }

    pub fn current_remote_manifest(&self) -> Option<PasteboardManifest> {
        self.remote_lazy.lock().as_ref().map(|r| r.manifest.clone())
    }

    /// Simulates pressing `Cmd+V` / `Ctrl+V` for text, triggering lazy network pull.
    pub fn simulate_user_paste_text(&self) -> Result<String> {
        let (source_id, gen_id, fetcher) = {
            let guard = self.remote_lazy.lock();
            let reg = guard
                .as_ref()
                .ok_or_else(|| anyhow!("no remote lazy clipboard registered"))?;
            (
                reg.manifest.source_device_id,
                reg.manifest.generation_id,
                reg.fetcher.clone(),
            )
        };
        match fetcher.fetch_blocking(source_id, gen_id, PasteboardFetchTarget::PlainText)? {
            FetchedClipboardPayload::Bytes(b) => Ok(String::from_utf8(b)?),
            FetchedClipboardPayload::StagedPath(_) => Err(anyhow!("unexpected file payload")),
        }
    }

    /// Simulates pressing `Cmd+V` / `Ctrl+V` for PNG image, triggering lazy network pull.
    pub fn simulate_user_paste_image(&self) -> Result<Vec<u8>> {
        let (source_id, gen_id, fetcher) = {
            let guard = self.remote_lazy.lock();
            let reg = guard
                .as_ref()
                .ok_or_else(|| anyhow!("no remote lazy clipboard registered"))?;
            (
                reg.manifest.source_device_id,
                reg.manifest.generation_id,
                reg.fetcher.clone(),
            )
        };
        match fetcher.fetch_blocking(source_id, gen_id, PasteboardFetchTarget::ImagePng)? {
            FetchedClipboardPayload::Bytes(b) => Ok(b),
            FetchedClipboardPayload::StagedPath(_) => Err(anyhow!("unexpected file payload")),
        }
    }

    /// Simulates pressing `Cmd+V` / `Ctrl+V` in Finder/Explorer for copied files.
    pub fn simulate_user_paste_files(&self) -> Result<Vec<PathBuf>> {
        let (source_id, gen_id, count, fetcher) = {
            let guard = self.remote_lazy.lock();
            let reg = guard
                .as_ref()
                .ok_or_else(|| anyhow!("no remote lazy clipboard registered"))?;
            (
                reg.manifest.source_device_id,
                reg.manifest.generation_id,
                reg.manifest.files.len(),
                reg.fetcher.clone(),
            )
        };
        let mut paths = Vec::with_capacity(count);
        for index in 0..count {
            match fetcher.fetch_blocking(
                source_id,
                gen_id,
                PasteboardFetchTarget::FileItem { index },
            )? {
                FetchedClipboardPayload::StagedPath(p) => paths.push(p),
                FetchedClipboardPayload::Bytes(_) => Err(anyhow!("expected staged path"))?,
            }
        }
        Ok(paths)
    }
}

impl ClipboardBackend for MockClipboardBackend {
    fn poll_local_change(&self) -> Result<Option<LocalPasteboardSnapshot>> {
        Ok(self.pending_local.lock().take())
    }

    fn install_remote_manifest(
        &self,
        manifest: PasteboardManifest,
        fetcher: Arc<dyn RemoteClipFetcher>,
    ) -> Result<()> {
        *self.remote_lazy.lock() = Some(RegisteredRemoteLazy { manifest, fetcher });
        Ok(())
    }
}
