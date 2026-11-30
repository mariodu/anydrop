use anyhow::{bail, Context, Result};
use quinn::{RecvStream, SendStream};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_CONTROL_FRAME_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_STREAM_PACKET_BYTES: usize = 10 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PeerOs {
    MacOs,
    Windows,
    Linux,
    Unknown,
}

impl PeerOs {
    pub fn current() -> Self {
        if cfg!(target_os = "macos") {
            Self::MacOs
        } else if cfg!(target_os = "windows") {
            Self::Windows
        } else if cfg!(target_os = "linux") {
            Self::Linux
        } else {
            Self::Unknown
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::MacOs => "macos",
            Self::Windows => "windows",
            Self::Linux => "linux",
            Self::Unknown => "unknown",
        }
    }

    pub fn from_tag(s: &str) -> Self {
        match s.to_ascii_lowercase().as_str() {
            "macos" | "darwin" => Self::MacOs,
            "windows" | "win32" => Self::Windows,
            "linux" => Self::Linux,
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileEntryMeta {
    pub index: u32,
    /// Forward-slash normalized relative path, e.g. `"Docs/report.pdf"`.
    pub rel_path: String,
    pub size: u64,
    pub is_dir: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClipboardFileMeta {
    pub index: usize,
    pub name: String,
    pub size: u64,
    pub is_dir: bool,
}

/// Lightweight announcement broadcast on copy (`Cmd+C` / `Ctrl+C`), modeled after
/// macOS `useractivityd`'s `UASharedPasteboardActivityInfo` + `SharingBTLEAdvertisementPayload`.
/// Contains zero heavy payload bytes; payloads are pulled lazily on `Cmd+V` / `Ctrl+V`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PasteboardManifest {
    pub generation_id: u64,
    pub source_device_id: Uuid,
    pub source_device_name: String,
    pub source_os: PeerOs,
    pub timestamp_ms: u64,
    pub has_plain_text: bool,
    pub text_preview: Option<String>,
    pub text_byte_len: u64,
    pub has_html: bool,
    pub has_image_png: bool,
    pub image_dimensions: Option<(u32, u32)>,
    pub image_byte_len: u64,
    pub files: Vec<ClipboardFileMeta>,
}

impl PasteboardManifest {
    pub fn summary_label(&self) -> String {
        if !self.files.is_empty() {
            if self.files.len() == 1 {
                format!("文件: {}", self.files[0].name)
            } else {
                format!("{} 个文件 ({} 等)", self.files.len(), self.files[0].name)
            }
        } else if self.has_image_png {
            if let Some((w, h)) = self.image_dimensions {
                format!("图片 ({}×{})", w, h)
            } else {
                "图片 (PNG)".to_string()
            }
        } else if let Some(prev) = &self.text_preview {
            let clean = prev.replace('\n', " ");
            format!("文本: {}", clean)
        } else if self.has_html {
            "富文本 (HTML)".to_string()
        } else {
            "剪贴板内容".to_string()
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PasteboardFetchTarget {
    PlainText,
    Html,
    ImagePng,
    /// Streams either a single file or a recursive directory tree for `files[index]`.
    FileItem { index: usize },
}

/// Request message sent on a newly opened QUIC bidirectional stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireRequest {
    Hello {
        device_id: Uuid,
        device_name: String,
        os: PeerOs,
        listen_port: u16,
    },
    PairInitiate {
        device_id: Uuid,
        device_name: String,
        os: PeerOs,
        listen_port: u16,
    },
    UnpairNotify {
        device_id: Uuid,
    },
    /// AirDrop `/Ask` equivalent: proposes transferring files/folders with optional preview.
    TransferAsk {
        transfer_id: Uuid,
        sender_id: Uuid,
        sender_name: String,
        sender_os: PeerOs,
        entries: Vec<FileEntryMeta>,
        total_bytes: u64,
        preview_png_b64: Option<String>,
    },
    /// Universal Clipboard lightweight generation announcement (no payload bytes sent).
    PasteboardAnnounce {
        manifest: PasteboardManifest,
    },
    /// Universal Clipboard lazy-pull (`UCStreamCoderV2` equivalent) triggered on Paste!
    PasteboardFetch {
        requester_id: Uuid,
        generation_id: u64,
        target: PasteboardFetchTarget,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireResponse {
    HelloAck {
        device_id: Uuid,
        device_name: String,
        os: PeerOs,
        is_trusted: bool,
    },
    PairDecision {
        accepted: bool,
        device_id: Uuid,
        device_name: String,
        os: PeerOs,
        reason: Option<String>,
    },
    Ack,
    TransferDecision {
        accepted: bool,
        reason: Option<String>,
    },
    PasteboardFetchHeader {
        found: bool,
        total_bytes: u64,
        error: Option<String>,
    },
}

/// Binary framing packets used for high-throughput file/directory streaming (`TransferAsk`
/// after `accepted` and `PasteboardFetch` after `PasteboardFetchHeader`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum StreamPacket {
    DirCreate {
        rel_path: String,
    },
    FileStart {
        index: u32,
        rel_path: String,
        size: u64,
    },
    FileChunk {
        index: u32,
        compressed: bool,
        data: Vec<u8>,
    },
    FileEnd {
        index: u32,
        blake3_hex: String,
    },
    RawBlobChunk {
        compressed: bool,
        data: Vec<u8>,
    },
    Done {
        blake3_hex: Option<String>,
    },
    Abort {
        reason: String,
    },
}

pub async fn write_json_frame<T: Serialize>(send: &mut SendStream, msg: &T) -> Result<()> {
    let payload = serde_json::to_vec(msg)?;
    if payload.len() > MAX_CONTROL_FRAME_BYTES {
        bail!("control frame too large: {} bytes", payload.len());
    }
    let len = (payload.len() as u32).to_be_bytes();
    send.write_all(&len).await?;
    send.write_all(&payload).await?;
    Ok(())
}

pub async fn read_json_frame<T: DeserializeOwned>(recv: &mut RecvStream) -> Result<T> {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf)
        .await
        .context("failed reading control frame length")?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_CONTROL_FRAME_BYTES {
        bail!("incoming control frame exceeds limit: {} bytes", len);
    }
    let mut buf = vec![0u8; len];
    recv.read_exact(&mut buf)
        .await
        .context("failed reading control frame payload")?;
    Ok(serde_json::from_slice(&buf)?)
}

pub async fn write_stream_packet(send: &mut SendStream, pkt: &StreamPacket) -> Result<()> {
    let payload = bincode::serialize(pkt)?;
    if payload.len() > MAX_STREAM_PACKET_BYTES {
        bail!("stream packet too large: {} bytes", payload.len());
    }
    let len = (payload.len() as u32).to_be_bytes();
    send.write_all(&len).await?;
    send.write_all(&payload).await?;
    Ok(())
}

pub async fn read_stream_packet(recv: &mut RecvStream) -> Result<StreamPacket> {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf)
        .await
        .context("failed reading stream packet length")?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_STREAM_PACKET_BYTES {
        bail!("incoming stream packet exceeds limit: {} bytes", len);
    }
    let mut buf = vec![0u8; len];
    recv.read_exact(&mut buf)
        .await
        .context("failed reading stream packet payload")?;
    Ok(bincode::deserialize(&buf)?)
}

/// Validates and normalizes a wire relative path, rejecting absolute paths, drive prefixes,
/// and `..` traversal components.
pub fn sanitize_rel_path(rel: &str) -> Result<std::path::PathBuf> {
    let normalized = rel.replace('\\', "/");
    let trimmed = normalized.trim_matches('/');
    if trimmed.is_empty() {
        bail!("empty relative path");
    }
    let mut out = std::path::PathBuf::new();
    for part in trimmed.split('/') {
        if part.is_empty() || part == "." {
            continue;
        }
        if part == ".." || part.contains(':') || part.contains('\0') {
            bail!("unsafe path component in {:?}", rel);
        }
        out.push(part);
    }
    if out.as_os_str().is_empty() {
        bail!("relative path resolved to empty");
    }
    Ok(out)
}
