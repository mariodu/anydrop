use anyhow::{bail, Context, Result};
use base64::Engine;
use image::imageops::FilterType;
use quinn::{RecvStream, SendStream};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{Cursor, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use uuid::Uuid;
use walkdir::WalkDir;

use crate::compress::{decode_adaptive_chunk, encode_adaptive_chunk, STREAM_CHUNK_SIZE};
use crate::protocol::{
    read_stream_packet, sanitize_rel_path, write_stream_packet, FileEntryMeta, StreamPacket,
};

#[derive(Debug, Clone)]
pub struct LocalTransferItem {
    pub meta: FileEntryMeta,
    pub abs_path: PathBuf,
}

#[derive(Debug, Clone)]
pub struct TransferProgressUpdate {
    pub transfer_id: Uuid,
    pub current_file: String,
    pub bytes_done: u64,
    pub total_bytes: u64,
    pub wire_bytes: u64,
    pub speed_bps: u64,
}

/// Builds a recursive manifest for files and/or directories (modeling `SDAirDropFileZipper`'s
/// `FileBomPath`), plus an optional base64 PNG thumbnail if the first file is an image.
pub fn build_transfer_manifest(
    paths: &[PathBuf],
) -> Result<(Vec<LocalTransferItem>, Vec<FileEntryMeta>, u64, Option<String>)> {
    if paths.is_empty() {
        bail!("no files or folders selected for transfer");
    }

    let mut local_items = Vec::new();
    let mut metas = Vec::new();
    let mut total_bytes = 0u64;
    let mut next_index = 0u32;
    let mut preview_png_b64 = None;

    for root in paths {
        let root = root
            .canonicalize()
            .with_context(|| format!("path does not exist: {}", root.display()))?;
        let root_name = root
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "item".to_string());

        let md = fs::metadata(&root)?;
        if md.is_file() {
            let size = md.len();
            if preview_png_b64.is_none() {
                preview_png_b64 = try_generate_thumbnail(&root);
            }
            let meta = FileEntryMeta {
                index: next_index,
                rel_path: root_name,
                size,
                is_dir: false,
            };
            next_index += 1;
            total_bytes = total_bytes.saturating_add(size);
            local_items.push(LocalTransferItem {
                meta: meta.clone(),
                abs_path: root,
            });
            metas.push(meta);
        } else if md.is_dir() {
            let parent = root.parent().unwrap_or(Path::new(""));
            for entry in WalkDir::new(&root).follow_links(false) {
                let entry = entry?;
                let p = entry.path();
                let rel = p
                    .strip_prefix(parent)
                    .unwrap_or(p)
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().to_string())
                    .collect::<Vec<_>>()
                    .join("/");
                if rel.is_empty() {
                    continue;
                }
                let ft = entry.file_type();
                if ft.is_dir() {
                    let meta = FileEntryMeta {
                        index: next_index,
                        rel_path: rel,
                        size: 0,
                        is_dir: true,
                    };
                    next_index += 1;
                    local_items.push(LocalTransferItem {
                        meta: meta.clone(),
                        abs_path: p.to_path_buf(),
                    });
                    metas.push(meta);
                } else if ft.is_file() {
                    let size = entry.metadata()?.len();
                    if preview_png_b64.is_none() {
                        preview_png_b64 = try_generate_thumbnail(p);
                    }
                    let meta = FileEntryMeta {
                        index: next_index,
                        rel_path: rel,
                        size,
                        is_dir: false,
                    };
                    next_index += 1;
                    total_bytes = total_bytes.saturating_add(size);
                    local_items.push(LocalTransferItem {
                        meta: meta.clone(),
                        abs_path: p.to_path_buf(),
                    });
                    metas.push(meta);
                }
            }
        }
    }

    if metas.is_empty() {
        bail!("selected path(s) contained no transferable items");
    }

    Ok((local_items, metas, total_bytes, preview_png_b64))
}

fn try_generate_thumbnail(path: &Path) -> Option<String> {
    let ext = path.extension()?.to_string_lossy().to_ascii_lowercase();
    if !matches!(ext.as_str(), "png" | "jpg" | "jpeg" | "bmp" | "tiff" | "tif") {
        return None;
    }
    let md = fs::metadata(path).ok()?;
    if md.len() > 25 * 1024 * 1024 {
        return None;
    }
    let img = image::open(path).ok()?;
    let thumb = img.thumbnail(144, 144);
    let resized = if thumb.width() > 144 || thumb.height() > 144 {
        img.resize(144, 144, FilterType::Triangle)
    } else {
        thumb
    };
    let mut buf = Cursor::new(Vec::new());
    resized.write_to(&mut buf, image::ImageFormat::Png).ok()?;
    Some(base64::engine::general_purpose::STANDARD.encode(buf.into_inner()))
}

pub async fn stream_outgoing_items<F>(
    transfer_id: Uuid,
    items: &[LocalTransferItem],
    total_bytes: u64,
    send: &mut SendStream,
    mut on_progress: F,
) -> Result<(u64, u64)>
where
    F: FnMut(TransferProgressUpdate),
{
    let started = Instant::now();
    let mut last_emit = Instant::now() - Duration::from_secs(1);
    let mut bytes_done = 0u64;
    let mut wire_bytes = 0u64;
    let mut chunk_buf = vec![0u8; STREAM_CHUNK_SIZE];

    for item in items {
        if item.meta.is_dir {
            write_stream_packet(
                send,
                &StreamPacket::DirCreate {
                    rel_path: item.meta.rel_path.clone(),
                },
            )
            .await?;
            continue;
        }

        write_stream_packet(
            send,
            &StreamPacket::FileStart {
                index: item.meta.index,
                rel_path: item.meta.rel_path.clone(),
                size: item.meta.size,
            },
        )
        .await?;

        let path = item.abs_path.clone();
        let mut file = File::open(&path)
            .with_context(|| format!("failed opening source file {}", path.display()))?;
        let mut hasher = blake3::Hasher::new();

        loop {
            let n = file.read(&mut chunk_buf)?;
            if n == 0 {
                break;
            }
            let slice = &chunk_buf[..n];
            hasher.update(slice);
            let (compressed, encoded) = encode_adaptive_chunk(slice);
            wire_bytes = wire_bytes.saturating_add(encoded.len() as u64);
            bytes_done = bytes_done.saturating_add(n as u64);

            write_stream_packet(
                send,
                &StreamPacket::FileChunk {
                    index: item.meta.index,
                    compressed,
                    data: encoded,
                },
            )
            .await?;

            if last_emit.elapsed() >= Duration::from_millis(80) || bytes_done == total_bytes {
                last_emit = Instant::now();
                let secs = started.elapsed().as_secs_f64().max(0.001);
                on_progress(TransferProgressUpdate {
                    transfer_id,
                    current_file: item.meta.rel_path.clone(),
                    bytes_done,
                    total_bytes,
                    wire_bytes,
                    speed_bps: (bytes_done as f64 / secs) as u64,
                });
            }
            tokio::task::yield_now().await;
        }

        let digest_hex = hasher.finalize().to_hex().to_string();
        write_stream_packet(
            send,
            &StreamPacket::FileEnd {
                index: item.meta.index,
                blake3_hex: digest_hex,
            },
        )
        .await?;
    }

    write_stream_packet(send, &StreamPacket::Done { blake3_hex: None }).await?;
    Ok((bytes_done, wire_bytes))
}

/// Receives a stream of files/directories into `dest_dir`, using temporary `.anydrop-*.part`
/// files, BLAKE3 integrity verification, and collision-free top-level root renaming.
pub async fn receive_incoming_items<F>(
    transfer_id: Uuid,
    total_bytes: u64,
    dest_dir: &Path,
    recv: &mut RecvStream,
    mut on_progress: F,
) -> Result<Vec<PathBuf>>
where
    F: FnMut(TransferProgressUpdate),
{
    fs::create_dir_all(dest_dir)?;
    let started = Instant::now();
    let mut last_emit = Instant::now() - Duration::from_secs(1);
    let mut bytes_done = 0u64;
    let mut wire_bytes = 0u64;

    // Map top-level name -> collision-resolved top-level name inside dest_dir
    let mut root_remap: HashMap<String, String> = HashMap::new();
    let mut landed_roots: Vec<PathBuf> = Vec::new();

    struct ActiveFile {
        part_path: PathBuf,
        final_path: PathBuf,
        rel_display: String,
        file: File,
        hasher: blake3::Hasher,
        written: u64,
        expected: u64,
    }
    let mut active: Option<ActiveFile> = None;

    let resolve_dest = |rel: &str,
                        root_remap: &mut HashMap<String, String>,
                        landed_roots: &mut Vec<PathBuf>|
     -> Result<PathBuf> {
        let clean = sanitize_rel_path(rel)?;
        let mut comps = clean.components();
        let first = comps
            .next()
            .ok_or_else(|| anyhow::anyhow!("empty relative path"))?
            .as_os_str()
            .to_string_lossy()
            .to_string();
        let rest: PathBuf = comps.collect();

        let mapped_first = if let Some(existing) = root_remap.get(&first) {
            existing.clone()
        } else {
            let unique = pick_non_colliding_name(dest_dir, &first);
            landed_roots.push(dest_dir.join(&unique));
            root_remap.insert(first, unique.clone());
            unique
        };

        let full = if rest.as_os_str().is_empty() {
            dest_dir.join(mapped_first)
        } else {
            dest_dir.join(mapped_first).join(rest)
        };
        Ok(full)
    };

    loop {
        let pkt = read_stream_packet(recv).await?;
        match pkt {
            StreamPacket::DirCreate { rel_path } => {
                let dir_path = resolve_dest(&rel_path, &mut root_remap, &mut landed_roots)?;
                fs::create_dir_all(&dir_path)?;
            }
            StreamPacket::FileStart {
                index: _,
                rel_path,
                size,
            } => {
                if active.is_some() {
                    bail!("protocol error: FileStart received before previous FileEnd");
                }
                let final_path = resolve_dest(&rel_path, &mut root_remap, &mut landed_roots)?;
                if let Some(parent) = final_path.parent() {
                    fs::create_dir_all(parent)?;
                }
                let part_name = format!(
                    ".anydrop-{}-{}.part",
                    transfer_id,
                    Uuid::new_v4().simple()
                );
                let part_path = final_path
                    .parent()
                    .unwrap_or(dest_dir)
                    .join(part_name);
                let file = File::create(&part_path)?;
                active = Some(ActiveFile {
                    part_path,
                    final_path,
                    rel_display: rel_path,
                    file,
                    hasher: blake3::Hasher::new(),
                    written: 0,
                    expected: size,
                });
            }
            StreamPacket::FileChunk {
                index: _,
                compressed,
                data,
            } => {
                let st = active
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("FileChunk without active file"))?;
                wire_bytes = wire_bytes.saturating_add(data.len() as u64);
                let raw = decode_adaptive_chunk(compressed, &data)?;
                st.hasher.update(&raw);
                st.file.write_all(&raw)?;
                st.written = st.written.saturating_add(raw.len() as u64);
                bytes_done = bytes_done.saturating_add(raw.len() as u64);

                if last_emit.elapsed() >= Duration::from_millis(80) || bytes_done >= total_bytes {
                    last_emit = Instant::now();
                    let secs = started.elapsed().as_secs_f64().max(0.001);
                    on_progress(TransferProgressUpdate {
                        transfer_id,
                        current_file: st.rel_display.clone(),
                        bytes_done,
                        total_bytes,
                        wire_bytes,
                        speed_bps: (bytes_done as f64 / secs) as u64,
                    });
                }
            }
            StreamPacket::FileEnd {
                index: _,
                blake3_hex,
            } => {
                let mut st = active
                    .take()
                    .ok_or_else(|| anyhow::anyhow!("FileEnd without active file"))?;
                st.file.flush()?;
                drop(st.file);

                if st.written != st.expected {
                    let _ = fs::remove_file(&st.part_path);
                    bail!(
                        "size mismatch for {}: wrote {} bytes, expected {}",
                        st.rel_display,
                        st.written,
                        st.expected
                    );
                }
                let actual_hex = st.hasher.finalize().to_hex().to_string();
                if !actual_hex.eq_ignore_ascii_case(&blake3_hex) {
                    let _ = fs::remove_file(&st.part_path);
                    bail!(
                        "BLAKE3 integrity check failed for {}",
                        st.rel_display
                    );
                }
                fs::rename(&st.part_path, &st.final_path)?;
            }
            StreamPacket::Done { .. } => {
                if let Some(st) = active.take() {
                    let _ = fs::remove_file(&st.part_path);
                    bail!("incomplete file at stream Done: {}", st.rel_display);
                }
                break;
            }
            StreamPacket::Abort { reason } => {
                if let Some(st) = active.take() {
                    let _ = fs::remove_file(&st.part_path);
                }
                bail!("sender aborted transfer: {}", reason);
            }
            StreamPacket::RawBlobChunk { .. } => {
                bail!("unexpected RawBlobChunk during file transfer");
            }
        }
    }

    Ok(landed_roots)
}

fn pick_non_colliding_name(dir: &Path, desired: &str) -> String {
    if !dir.join(desired).exists() {
        return desired.to_string();
    }
    let p = Path::new(desired);
    let stem = p
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| desired.to_string());
    let ext = p.extension().map(|e| e.to_string_lossy().to_string());

    for n in 2..10_000 {
        let candidate = match &ext {
            Some(e) if !e.is_empty() => format!("{} ({}).{}", stem, n, e),
            _ => format!("{} ({})", stem, n),
        };
        if !dir.join(&candidate).exists() {
            return candidate;
        }
    }
    format!("{}-{}", desired, Uuid::new_v4().simple())
}
