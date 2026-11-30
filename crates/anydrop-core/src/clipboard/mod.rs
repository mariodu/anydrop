pub mod mock;

#[cfg(target_os = "macos")]
pub mod macos;

#[cfg(target_os = "windows")]
pub mod windows;

use anyhow::{bail, Result};
use image::{DynamicImage, GenericImageView, ImageBuffer, ImageFormat, Rgba};
use std::io::Cursor;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

use crate::protocol::{
    ClipboardFileMeta, PasteboardFetchTarget, PasteboardManifest, PeerOs,
};

#[derive(Debug, Clone, Default)]
pub struct LocalPasteboardSnapshot {
    pub plain_text: Option<String>,
    pub html: Option<String>,
    pub image_png: Option<Vec<u8>>,
    pub image_dimensions: Option<(u32, u32)>,
    pub files: Vec<PathBuf>,
}

impl LocalPasteboardSnapshot {
    pub fn is_empty(&self) -> bool {
        self.plain_text.is_none()
            && self.html.is_none()
            && self.image_png.is_none()
            && self.files.is_empty()
    }

    pub fn to_manifest(
        &self,
        generation_id: u64,
        device_id: Uuid,
        device_name: &str,
    ) -> PasteboardManifest {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let (has_plain_text, text_preview, text_byte_len) = match &self.plain_text {
            Some(t) if !t.is_empty() => {
                let preview: String = t.chars().take(96).collect();
                (true, Some(preview), t.len() as u64)
            }
            _ => (false, None, 0),
        };

        let files: Vec<ClipboardFileMeta> = self
            .files
            .iter()
            .enumerate()
            .filter_map(|(idx, p)| {
                let md = std::fs::metadata(p).ok()?;
                let name = p.file_name()?.to_string_lossy().to_string();
                Some(ClipboardFileMeta {
                    index: idx,
                    name,
                    size: if md.is_file() { md.len() } else { 0 },
                    is_dir: md.is_dir(),
                })
            })
            .collect();

        PasteboardManifest {
            generation_id,
            source_device_id: device_id,
            source_device_name: device_name.to_string(),
            source_os: PeerOs::current(),
            timestamp_ms: now_ms,
            has_plain_text,
            text_preview,
            text_byte_len,
            has_html: self.html.as_ref().map(|h| !h.is_empty()).unwrap_or(false),
            has_image_png: self.image_png.is_some(),
            image_dimensions: self.image_dimensions,
            image_byte_len: self.image_png.as_ref().map(|b| b.len() as u64).unwrap_or(0),
            files,
        }
    }
}

#[derive(Debug, Clone)]
pub enum FetchedClipboardPayload {
    Bytes(Vec<u8>),
    StagedPath(PathBuf),
}

pub trait RemoteClipFetcher: Send + Sync + 'static {
    fn fetch_blocking(
        &self,
        source_device_id: Uuid,
        generation_id: u64,
        target: PasteboardFetchTarget,
    ) -> Result<FetchedClipboardPayload>;
}

pub trait ClipboardBackend: Send + Sync + 'static {
    /// Polls if local clipboard changed by user action (ignoring AnyDrop's own remote-lazy writes).
    fn poll_local_change(&self) -> Result<Option<LocalPasteboardSnapshot>>;

    /// Installs a lazy/delayed-rendering promise on the OS clipboard so nothing is fetched
    /// over the network until the user presses `Cmd+V` / `Ctrl+V`.
    fn install_remote_manifest(
        &self,
        manifest: PasteboardManifest,
        fetcher: Arc<dyn RemoteClipFetcher>,
    ) -> Result<()>;
}

pub fn create_system_clipboard_backend() -> Result<Arc<dyn ClipboardBackend>> {
    #[cfg(target_os = "macos")]
    {
        Ok(Arc::new(macos::MacOsClipboardBackend::new()?))
    }
    #[cfg(target_os = "windows")]
    {
        Ok(Arc::new(windows::WindowsClipboardBackend::new()?))
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    {
        Ok(Arc::new(mock::MockClipboardBackend::new()))
    }
}

/// Converts any supported image buffer (e.g., macOS TIFF) into PNG + `(width, height)`.
pub fn encode_image_to_png(bytes: &[u8]) -> Result<(Vec<u8>, (u32, u32))> {
    let img = image::load_from_memory(bytes)?;
    let dims = img.dimensions();
    let mut out = Cursor::new(Vec::new());
    img.write_to(&mut out, ImageFormat::Png)?;
    Ok((out.into_inner(), dims))
}

pub fn inspect_png_dimensions(png_bytes: &[u8]) -> Option<(u32, u32)> {
    let reader = image::ImageReader::new(Cursor::new(png_bytes))
        .with_guessed_format()
        .ok()?;
    reader.into_dimensions().ok()
}

/// Wraps an HTML fragment in the Windows `HTML Format` (`CF_HTML` v0.9) byte-offset envelope.
pub fn wrap_cf_html(fragment: &str) -> Vec<u8> {
    const HEADER_TEMPLATE: &str = "Version:0.9\r\nStartHTML:0000000000\r\nEndHTML:0000000000\r\nStartFragment:0000000000\r\nEndFragment:0000000000\r\n";
    let prefix = "<html><body><!--StartFragment-->";
    let suffix = "<!--EndFragment--></body></html>";

    let start_html = HEADER_TEMPLATE.len();
    let start_frag = start_html + prefix.len();
    let end_frag = start_frag + fragment.len();
    let end_html = end_frag + suffix.len();

    let header = format!(
        "Version:0.9\r\nStartHTML:{:010}\r\nEndHTML:{:010}\r\nStartFragment:{:010}\r\nEndFragment:{:010}\r\n",
        start_html, end_html, start_frag, end_frag
    );
    let mut out = Vec::with_capacity(end_html);
    out.extend_from_slice(header.as_bytes());
    out.extend_from_slice(prefix.as_bytes());
    out.extend_from_slice(fragment.as_bytes());
    out.extend_from_slice(suffix.as_bytes());
    out
}

/// Extracts clean UTF-8 HTML from a Windows `CF_HTML` clipboard payload (or raw HTML).
pub fn unwrap_cf_html(raw: &[u8]) -> String {
    let trimmed = match raw.iter().position(|&b| b == 0) {
        Some(nul) => &raw[..nul],
        None => raw,
    };
    let text = String::from_utf8_lossy(trimmed);
    let parse_tag = |tag: &str| -> Option<usize> {
        let idx = text.find(tag)?;
        let rest = &text[idx + tag.len()..];
        let line_end = rest.find(['\r', '\n']).unwrap_or(rest.len());
        rest[..line_end].trim().parse::<usize>().ok()
    };

    if let (Some(sf), Some(ef)) = (parse_tag("StartFragment:"), parse_tag("EndFragment:")) {
        if sf <= ef && ef <= trimmed.len() {
            return String::from_utf8_lossy(&trimmed[sf..ef]).to_string();
        }
    }
    if let (Some(sh), Some(eh)) = (parse_tag("StartHTML:"), parse_tag("EndHTML:")) {
        if sh <= eh && eh <= trimmed.len() {
            return String::from_utf8_lossy(&trimmed[sh..eh]).to_string();
        }
    }
    text.into_owned()
}

/// Converts PNG bytes into a Windows `CF_DIB` (`BITMAPINFOHEADER` + bottom-up BGRA 32-bpp)
/// memory block so classic Win32 apps (Paint, Word, Explorer) can paste screenshots cleanly.
pub fn png_to_cf_dib(png_bytes: &[u8]) -> Result<Vec<u8>> {
    let img = image::load_from_memory(png_bytes)?.to_rgba8();
    let (width, height) = img.dimensions();
    if width == 0 || height == 0 {
        bail!("cannot encode empty image to CF_DIB");
    }
    let row_bytes = (width as usize) * 4;
    let image_size = row_bytes * (height as usize);
    let mut dib = Vec::with_capacity(40 + image_size);

    // BITMAPINFOHEADER (40 bytes, little-endian)
    dib.extend_from_slice(&40u32.to_le_bytes()); // biSize
    dib.extend_from_slice(&(width as i32).to_le_bytes()); // biWidth
    dib.extend_from_slice(&(height as i32).to_le_bytes()); // biHeight (positive = bottom-up)
    dib.extend_from_slice(&1u16.to_le_bytes()); // biPlanes
    dib.extend_from_slice(&32u16.to_le_bytes()); // biBitCount
    dib.extend_from_slice(&0u32.to_le_bytes()); // biCompression = BI_RGB
    dib.extend_from_slice(&(image_size as u32).to_le_bytes()); // biSizeImage
    dib.extend_from_slice(&2835i32.to_le_bytes()); // biXPelsPerMeter (~72 DPI)
    dib.extend_from_slice(&2835i32.to_le_bytes()); // biYPelsPerMeter
    dib.extend_from_slice(&0u32.to_le_bytes()); // biClrUsed
    dib.extend_from_slice(&0u32.to_le_bytes()); // biClrImportant

    for y in (0..height).rev() {
        for x in 0..width {
            let [r, g, b, a] = img.get_pixel(x, y).0;
            dib.extend_from_slice(&[b, g, r, a]);
        }
    }
    Ok(dib)
}

/// Converts a Windows `CF_DIB` (`BITMAPINFOHEADER` 24/32-bpp BI_RGB or BI_BITFIELDS) into PNG.
pub fn cf_dib_to_png(dib: &[u8]) -> Result<(Vec<u8>, (u32, u32))> {
    if dib.len() < 40 {
        bail!("CF_DIB buffer smaller than BITMAPINFOHEADER");
    }
    let header_size = u32::from_le_bytes([dib[0], dib[1], dib[2], dib[3]]) as usize;
    let width = i32::from_le_bytes([dib[4], dib[5], dib[6], dib[7]]);
    let height_raw = i32::from_le_bytes([dib[8], dib[9], dib[10], dib[11]]);
    let bpp = u16::from_le_bytes([dib[14], dib[15]]);
    let compression = u32::from_le_bytes([dib[16], dib[17], dib[18], dib[19]]);

    if width <= 0 || height_raw == 0 {
        bail!("invalid CF_DIB dimensions {}x{}", width, height_raw);
    }
    let top_down = height_raw < 0;
    let width_u = width as u32;
    let height_u = height_raw.unsigned_abs();

    let extra_masks = if compression == 3 && header_size == 40 {
        12usize // BI_BITFIELDS 3 DWORD color masks
    } else {
        0usize
    };
    let pixel_offset = header_size + extra_masks;
    if dib.len() < pixel_offset {
        bail!("truncated CF_DIB before pixel data");
    }
    let pixels = &dib[pixel_offset..];
    let stride = ((width_u as usize * bpp as usize + 31) / 32) * 4;
    if pixels.len() < stride * (height_u as usize) {
        bail!("truncated CF_DIB pixel buffer");
    }

    let mut img: ImageBuffer<Rgba<u8>, Vec<u8>> = ImageBuffer::new(width_u, height_u);
    for row in 0..height_u {
        let src_row = if top_down {
            row as usize
        } else {
            (height_u - 1 - row) as usize
        };
        let row_slice = &pixels[src_row * stride..];
        for col in 0..width_u {
            let px = match bpp {
                32 => {
                    let o = col as usize * 4;
                    let b = row_slice[o];
                    let g = row_slice[o + 1];
                    let r = row_slice[o + 2];
                    let a = row_slice[o + 3];
                    // Many Win32 GDI producers leave alpha=0 on opaque 32-bpp bitmaps
                    Rgba([r, g, b, if a == 0 { 255 } else { a }])
                }
                24 => {
                    let o = col as usize * 3;
                    Rgba([row_slice[o + 2], row_slice[o + 1], row_slice[o], 255])
                }
                _ => bail!("unsupported CF_DIB bit depth: {}", bpp),
            };
            img.put_pixel(col, row, px);
        }
    }

    let dyn_img = DynamicImage::ImageRgba8(img);
    let mut out = Cursor::new(Vec::new());
    dyn_img.write_to(&mut out, ImageFormat::Png)?;
    Ok((out.into_inner(), (width_u, height_u)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cf_html_wrap_and_unwrap_roundtrip() {
        let html = "<b>Hello Windows &amp; macOS 剪贴板!</b>";
        let wrapped = wrap_cf_html(html);
        let unwrapped = unwrap_cf_html(&wrapped);
        assert_eq!(unwrapped, html);
    }

    #[test]
    fn png_and_cf_dib_roundtrip() {
        let mut img: ImageBuffer<Rgba<u8>, Vec<u8>> = ImageBuffer::new(4, 3);
        img.put_pixel(0, 0, Rgba([255, 10, 20, 255]));
        img.put_pixel(3, 2, Rgba([30, 140, 250, 255]));
        let mut png_buf = Cursor::new(Vec::new());
        DynamicImage::ImageRgba8(img)
            .write_to(&mut png_buf, ImageFormat::Png)
            .unwrap();
        let png_bytes = png_buf.into_inner();

        let dib = png_to_cf_dib(&png_bytes).unwrap();
        let (png2, dims) = cf_dib_to_png(&dib).unwrap();
        assert_eq!(dims, (4, 3));
        let decoded = image::load_from_memory(&png2).unwrap().to_rgba8();
        assert_eq!(decoded.get_pixel(0, 0).0, [255, 10, 20, 255]);
        assert_eq!(decoded.get_pixel(3, 2).0, [30, 140, 250, 255]);
    }
}
