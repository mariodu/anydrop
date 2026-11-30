#![cfg(target_os = "windows")]

use anyhow::{anyhow, Result};
use parking_lot::Mutex;
use std::ffi::OsString;
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::path::PathBuf;
use std::ptr;
use std::sync::mpsc as std_mpsc;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tracing::{debug, warn};
use windows_sys::Win32::Foundation::{HWND, LPARAM, LRESULT, WPARAM};
use windows_sys::Win32::System::DataExchange::{
    AddClipboardFormatListener, CloseClipboard, EmptyClipboard, GetClipboardData,
    IsClipboardFormatAvailable, OpenClipboard, RegisterClipboardFormatW,
    RemoveClipboardFormatListener, SetClipboardData,
};
use windows_sys::Win32::System::LibraryLoader::GetModuleHandleW;
use windows_sys::Win32::System::Memory::{
    GlobalAlloc, GlobalLock, GlobalSize, GlobalUnlock, GMEM_MOVEABLE, GMEM_ZEROINIT,
};
use windows_sys::Win32::UI::Shell::{DragQueryFileW, HDROP};
use windows_sys::Win32::UI::WindowsAndMessaging::{
    CreateWindowExW, DefWindowProcW, DestroyWindow, DispatchMessageW, GetMessageW,
    GetWindowLongPtrW, PostMessageW, RegisterClassW, SetWindowLongPtrW, TranslateMessage,
    GWLP_USERDATA, HWND_MESSAGE, MSG, WM_CLIPBOARDUPDATE, WM_DESTROY, WM_RENDERALLFORMATS,
    WM_RENDERFORMAT, WNDCLASSW,
};

use super::{
    cf_dib_to_png, inspect_png_dimensions, png_to_cf_dib, unwrap_cf_html, wrap_cf_html,
    ClipboardBackend, FetchedClipboardPayload, LocalPasteboardSnapshot, RemoteClipFetcher,
};
use crate::protocol::{PasteboardFetchTarget, PasteboardManifest};

const CF_UNICODETEXT_ID: u32 = 13;
const CF_DIB_ID: u32 = 8;
const CF_HDROP_ID: u32 = 15;
const WM_APP_INSTALL_MANIFEST: u32 = 0x8000 + 42;
const WM_APP_SHUTDOWN: u32 = 0x8000 + 43;

struct ActiveWinRemote {
    manifest: PasteboardManifest,
    fetcher: Arc<dyn RemoteClipFetcher>,
}

struct WinSharedContext {
    latest_local: Mutex<Option<LocalPasteboardSnapshot>>,
    remote: Mutex<Option<ActiveWinRemote>>,
    fmt_remote_marker: u32,
    fmt_exclude_monitor: u32,
    fmt_html: u32,
    fmt_png: u32,
}

/// Native Win32 clipboard backend running an `HWND_MESSAGE` window loop with:
/// - `AddClipboardFormatListener` (`WM_CLIPBOARDUPDATE`) for instant local copy detection
/// - `SetClipboardData(format, 0)` + `WM_RENDERFORMAT` delayed rendering for true lazy pull
///   of PlainText (`CF_UNICODETEXT`), Rich HTML (`HTML Format`), Images (`PNG` + `CF_DIB`),
///   and Explorer File Copy-Paste (`CF_HDROP` `DROPFILES`)!
pub struct WindowsClipboardBackend {
    hwnd: isize,
    ctx: Arc<WinSharedContext>,
}

impl WindowsClipboardBackend {
    pub fn new() -> Result<Self> {
        let fmt_remote_marker = register_format("AnyDropRemoteMarker");
        let fmt_exclude_monitor =
            register_format("ExcludeClipboardContentFromMonitorProcessing");
        let fmt_html = register_format("HTML Format");
        let fmt_png = register_format("PNG");

        let ctx = Arc::new(WinSharedContext {
            latest_local: Mutex::new(None),
            remote: Mutex::new(None),
            fmt_remote_marker,
            fmt_exclude_monitor,
            fmt_html,
            fmt_png,
        });

        let (tx, rx) = std_mpsc::sync_channel::<Result<isize>>(1);
        let ctx_thread = ctx.clone();

        thread::Builder::new()
            .name("anydrop-win32-clipboard".into())
            .spawn(move || unsafe {
                let class_name = to_utf16_nul("AnyDropClipboardMsgWindow");
                let hinstance = GetModuleHandleW(ptr::null());
                let wc = WNDCLASSW {
                    style: 0,
                    lpfnWndProc: Some(clipboard_wnd_proc),
                    cbClsExtra: 0,
                    cbWndExtra: 0,
                    hInstance: hinstance,
                    hIcon: ptr::null_mut(),
                    hCursor: ptr::null_mut(),
                    hbrBackground: ptr::null_mut(),
                    lpszMenuName: ptr::null(),
                    lpszClassName: class_name.as_ptr(),
                };
                let _ = RegisterClassW(&wc);

                let hwnd = CreateWindowExW(
                    0,
                    class_name.as_ptr(),
                    class_name.as_ptr(),
                    0,
                    0,
                    0,
                    0,
                    0,
                    HWND_MESSAGE,
                    ptr::null_mut(),
                    hinstance,
                    ptr::null(),
                );
                if hwnd.is_null() {
                    let _ = tx.send(Err(anyhow!("CreateWindowExW(HWND_MESSAGE) failed")));
                    return;
                }

                let raw_ctx = Arc::into_raw(ctx_thread);
                SetWindowLongPtrW(hwnd, GWLP_USERDATA, raw_ctx as isize);

                if AddClipboardFormatListener(hwnd) == 0 {
                    let _ = Arc::from_raw(raw_ctx);
                    DestroyWindow(hwnd);
                    let _ = tx.send(Err(anyhow!("AddClipboardFormatListener failed")));
                    return;
                }

                let _ = tx.send(Ok(hwnd as isize));

                let mut msg: MSG = std::mem::zeroed();
                while GetMessageW(&mut msg, ptr::null_mut(), 0, 0) > 0 {
                    if msg.message == WM_APP_SHUTDOWN {
                        break;
                    }
                    TranslateMessage(&msg);
                    DispatchMessageW(&msg);
                }

                let _ = RemoveClipboardFormatListener(hwnd);
                SetWindowLongPtrW(hwnd, GWLP_USERDATA, 0);
                let _ = Arc::from_raw(raw_ctx);
                DestroyWindow(hwnd);
            })?;

        let hwnd = rx
            .recv_timeout(Duration::from_secs(5))
            .map_err(|_| anyhow!("timed out starting Win32 clipboard message loop"))??;

        Ok(Self { hwnd, ctx })
    }
}

impl Drop for WindowsClipboardBackend {
    fn drop(&mut self) {
        unsafe {
            let _ = PostMessageW(self.hwnd as HWND, WM_APP_SHUTDOWN, 0, 0);
        }
    }
}

impl ClipboardBackend for WindowsClipboardBackend {
    fn poll_local_change(&self) -> Result<Option<LocalPasteboardSnapshot>> {
        Ok(self.ctx.latest_local.lock().take())
    }

    fn install_remote_manifest(
        &self,
        manifest: PasteboardManifest,
        fetcher: Arc<dyn RemoteClipFetcher>,
    ) -> Result<()> {
        *self.ctx.remote.lock() = Some(ActiveWinRemote { manifest, fetcher });
        unsafe {
            if PostMessageW(self.hwnd as HWND, WM_APP_INSTALL_MANIFEST, 0, 0) == 0 {
                return Err(anyhow!("PostMessageW(WM_APP_INSTALL_MANIFEST) failed"));
            }
        }
        Ok(())
    }
}

unsafe extern "system" fn clipboard_wnd_proc(
    hwnd: HWND,
    msg: u32,
    wparam: WPARAM,
    lparam: LPARAM,
) -> LRESULT {
    let ptr_val = unsafe { GetWindowLongPtrW(hwnd, GWLP_USERDATA) };
    if ptr_val == 0 {
        return unsafe { DefWindowProcW(hwnd, msg, wparam, lparam) };
    }
    let ctx = unsafe { &*(ptr_val as *const WinSharedContext) };

    match msg {
        WM_CLIPBOARDUPDATE => {
            unsafe { handle_local_clipboard_update(hwnd, ctx) };
            0
        }
        WM_APP_INSTALL_MANIFEST => {
            unsafe { handle_install_delayed_formats(hwnd, ctx) };
            0
        }
        WM_RENDERFORMAT => {
            let format_id = wparam as u32;
            unsafe { handle_render_format(ctx, format_id) };
            0
        }
        WM_RENDERALLFORMATS => {
            // Do not eagerly pull remote network data on app exit; leave clean.
            0
        }
        WM_DESTROY => 0,
        _ => unsafe { DefWindowProcW(hwnd, msg, wparam, lparam) },
    }
}

unsafe fn open_clipboard_with_retry(hwnd: HWND) -> bool {
    for _ in 0..6 {
        if unsafe { OpenClipboard(hwnd) } != 0 {
            return true;
        }
        thread::sleep(Duration::from_millis(12));
    }
    false
}

unsafe fn handle_install_delayed_formats(hwnd: HWND, ctx: &WinSharedContext) {
    let manifest_opt = ctx.remote.lock().as_ref().map(|r| r.manifest.clone());
    let Some(manifest) = manifest_opt else {
        return;
    };

    if !unsafe { open_clipboard_with_retry(hwnd) } {
        warn!("Win32 OpenClipboard failed when installing lazy manifest");
        return;
    }
    let _ = unsafe { EmptyClipboard() };

    // 1. Write echo-suppression marker immediately
    let marker_bytes = manifest.generation_id.to_le_bytes();
    if let Some(hmem) = unsafe { alloc_hglobal_bytes(&marker_bytes) } {
        let _ = unsafe { SetClipboardData(ctx.fmt_remote_marker, hmem) };
    }

    // 2. Register NULL handles -> Windows Delayed Rendering (`WM_RENDERFORMAT` on Ctrl+V)!
    unsafe {
        if !manifest.files.is_empty() {
            let _ = SetClipboardData(CF_HDROP_ID, ptr::null_mut());
        } else {
            if manifest.has_image_png {
                let _ = SetClipboardData(ctx.fmt_png, ptr::null_mut());
                let _ = SetClipboardData(CF_DIB_ID, ptr::null_mut());
            }
            if manifest.has_html {
                let _ = SetClipboardData(ctx.fmt_html, ptr::null_mut());
            }
            if manifest.has_plain_text {
                let _ = SetClipboardData(CF_UNICODETEXT_ID, ptr::null_mut());
            }
        }
        let _ = CloseClipboard();
    }
}

unsafe fn handle_render_format(ctx: &WinSharedContext, format_id: u32) {
    let remote = {
        let guard = ctx.remote.lock();
        guard
            .as_ref()
            .map(|r| (r.manifest.clone(), r.fetcher.clone()))
    };
    let Some((manifest, fetcher)) = remote else {
        return;
    };

    debug!(
        format_id,
        gen = manifest.generation_id,
        "Win32 WM_RENDERFORMAT triggered on Ctrl+V"
    );

    if format_id == CF_HDROP_ID {
        let mut staged_paths = Vec::with_capacity(manifest.files.len());
        for file_meta in &manifest.files {
            match fetcher.fetch_blocking(
                manifest.source_device_id,
                manifest.generation_id,
                PasteboardFetchTarget::FileItem {
                    index: file_meta.index,
                },
            ) {
                Ok(FetchedClipboardPayload::StagedPath(p)) => staged_paths.push(p),
                Ok(_) => {}
                Err(e) => {
                    warn!("failed lazy-fetching file for CF_HDROP: {}", e);
                    return;
                }
            }
        }
        if let Some(hglobal) = unsafe { build_hdrop_hglobal(&staged_paths) } {
            let _ = unsafe { SetClipboardData(CF_HDROP_ID, hglobal) };
        }
        return;
    }

    if format_id == ctx.fmt_png || format_id == CF_DIB_ID {
        if let Ok(FetchedClipboardPayload::Bytes(png_bytes)) = fetcher.fetch_blocking(
            manifest.source_device_id,
            manifest.generation_id,
            PasteboardFetchTarget::ImagePng,
        ) {
            if format_id == ctx.fmt_png {
                if let Some(hmem) = unsafe { alloc_hglobal_bytes(&png_bytes) } {
                    let _ = unsafe { SetClipboardData(ctx.fmt_png, hmem) };
                }
            } else if let Ok(dib) = png_to_cf_dib(&png_bytes) {
                if let Some(hmem) = unsafe { alloc_hglobal_bytes(&dib) } {
                    let _ = unsafe { SetClipboardData(CF_DIB_ID, hmem) };
                }
            }
        }
        return;
    }

    if format_id == ctx.fmt_html {
        if let Ok(FetchedClipboardPayload::Bytes(html_utf8)) = fetcher.fetch_blocking(
            manifest.source_device_id,
            manifest.generation_id,
            PasteboardFetchTarget::Html,
        ) {
            let frag = String::from_utf8_lossy(&html_utf8);
            let mut cf_html = wrap_cf_html(&frag);
            cf_html.push(0);
            if let Some(hmem) = unsafe { alloc_hglobal_bytes(&cf_html) } {
                let _ = unsafe { SetClipboardData(ctx.fmt_html, hmem) };
            }
        }
        return;
    }

    if format_id == CF_UNICODETEXT_ID {
        if let Ok(FetchedClipboardPayload::Bytes(utf8)) = fetcher.fetch_blocking(
            manifest.source_device_id,
            manifest.generation_id,
            PasteboardFetchTarget::PlainText,
        ) {
            let text = String::from_utf8_lossy(&utf8).replace("\r\n", "\n").replace('\n', "\r\n");
            let utf16 = to_utf16_nul(&text);
            let raw_bytes = unsafe {
                std::slice::from_raw_parts(utf16.as_ptr() as *const u8, utf16.len() * 2)
            };
            if let Some(hmem) = unsafe { alloc_hglobal_bytes(raw_bytes) } {
                let _ = unsafe { SetClipboardData(CF_UNICODETEXT_ID, hmem) };
            }
        }
    }
}

unsafe fn handle_local_clipboard_update(hwnd: HWND, ctx: &WinSharedContext) {
    unsafe {
        if IsClipboardFormatAvailable(ctx.fmt_remote_marker) != 0
            || IsClipboardFormatAvailable(ctx.fmt_exclude_monitor) != 0
        {
            return;
        }
        if !open_clipboard_with_retry(hwnd) {
            return;
        }

        let mut snap = LocalPasteboardSnapshot::default();

        // 1. Explorer copied files (`CF_HDROP`)
        if IsClipboardFormatAvailable(CF_HDROP_ID) != 0 {
            let hdata = GetClipboardData(CF_HDROP_ID);
            if !hdata.is_null() {
                let hdrop = hdata as HDROP;
                let count = DragQueryFileW(hdrop, 0xFFFF_FFFF, ptr::null_mut(), 0);
                for idx in 0..count {
                    let len = DragQueryFileW(hdrop, idx, ptr::null_mut(), 0);
                    if len > 0 {
                        let mut buf = vec![0u16; (len + 1) as usize];
                        let actual = DragQueryFileW(hdrop, idx, buf.as_mut_ptr(), len + 1);
                        if actual > 0 {
                            let os_str = OsString::from_wide(&buf[..actual as usize]);
                            let p = PathBuf::from(os_str);
                            if p.exists() {
                                snap.files.push(p);
                            }
                        }
                    }
                }
            }
        }

        if snap.files.is_empty() {
            // 2. PNG or CF_DIB image
            if IsClipboardFormatAvailable(ctx.fmt_png) != 0 {
                if let Some(bytes) = read_hglobal_bytes(GetClipboardData(ctx.fmt_png)) {
                    snap.image_dimensions = inspect_png_dimensions(&bytes);
                    snap.image_png = Some(bytes);
                }
            } else if IsClipboardFormatAvailable(CF_DIB_ID) != 0 {
                if let Some(dib) = read_hglobal_bytes(GetClipboardData(CF_DIB_ID)) {
                    if let Ok((png, dims)) = cf_dib_to_png(&dib) {
                        snap.image_dimensions = Some(dims);
                        snap.image_png = Some(png);
                    }
                }
            }

            // 3. HTML Format
            if IsClipboardFormatAvailable(ctx.fmt_html) != 0 {
                if let Some(raw) = read_hglobal_bytes(GetClipboardData(ctx.fmt_html)) {
                    let clean = unwrap_cf_html(&raw);
                    if !clean.is_empty() {
                        snap.html = Some(clean);
                    }
                }
            }

            // 4. Unicode plain text
            if IsClipboardFormatAvailable(CF_UNICODETEXT_ID) != 0 {
                let h = GetClipboardData(CF_UNICODETEXT_ID);
                if !h.is_null() {
                    let locked = GlobalLock(h) as *const u16;
                    if !locked.is_null() {
                        let max_u16 = GlobalSize(h) / 2;
                        let mut len = 0usize;
                        while len < max_u16 && *locked.add(len) != 0 {
                            len += 1;
                        }
                        let slice = std::slice::from_raw_parts(locked, len);
                        let text = String::from_utf16_lossy(slice);
                        let _ = GlobalUnlock(h);
                        if !text.is_empty() {
                            snap.plain_text = Some(text);
                        }
                    }
                }
            }
        }

        let _ = CloseClipboard();
        if !snap.is_empty() {
            *ctx.latest_local.lock() = Some(snap);
        }
    }
}

unsafe fn alloc_hglobal_bytes(data: &[u8]) -> Option<*mut core::ffi::c_void> {
    unsafe {
        let hmem = GlobalAlloc(GMEM_MOVEABLE, data.len().max(1));
        if hmem.is_null() {
            return None;
        }
        let dst = GlobalLock(hmem) as *mut u8;
        if dst.is_null() {
            return None;
        }
        if !data.is_empty() {
            ptr::copy_nonoverlapping(data.as_ptr(), dst, data.len());
        }
        let _ = GlobalUnlock(hmem);
        Some(hmem)
    }
}

unsafe fn read_hglobal_bytes(handle: *mut core::ffi::c_void) -> Option<Vec<u8>> {
    if handle.is_null() {
        return None;
    }
    unsafe {
        let size = GlobalSize(handle);
        if size == 0 {
            return None;
        }
        let ptr = GlobalLock(handle) as *const u8;
        if ptr.is_null() {
            return None;
        }
        let vec = std::slice::from_raw_parts(ptr, size).to_vec();
        let _ = GlobalUnlock(handle);
        Some(vec)
    }
}

unsafe fn build_hdrop_hglobal(paths: &[PathBuf]) -> Option<*mut core::ffi::c_void> {
    if paths.is_empty() {
        return None;
    }
    // DROPFILES header = 20 bytes: { DWORD pFiles=20, POINT pt={0,0}, BOOL fNC=0, BOOL fWide=1 }
    let mut wide_list: Vec<u16> = Vec::new();
    for p in paths {
        wide_list.extend(p.as_os_str().encode_wide());
        wide_list.push(0);
    }
    wide_list.push(0); // Double-NUL terminator

    let total_size = 20 + wide_list.len() * 2;
    unsafe {
        let hmem = GlobalAlloc(GMEM_MOVEABLE | GMEM_ZEROINIT, total_size);
        if hmem.is_null() {
            return None;
        }
        let base = GlobalLock(hmem) as *mut u8;
        if base.is_null() {
            return None;
        }
        // pFiles = 20
        ptr::copy_nonoverlapping(20u32.to_le_bytes().as_ptr(), base, 4);
        // fWide = 1 at byte offset 16
        ptr::copy_nonoverlapping(1u32.to_le_bytes().as_ptr(), base.add(16), 4);
        // UTF-16 paths starting at offset 20
        ptr::copy_nonoverlapping(
            wide_list.as_ptr() as *const u8,
            base.add(20),
            wide_list.len() * 2,
        );
        let _ = GlobalUnlock(hmem);
        Some(hmem)
    }
}

fn register_format(name: &str) -> u32 {
    let w = to_utf16_nul(name);
    unsafe { RegisterClipboardFormatW(w.as_ptr()) }
}

fn to_utf16_nul(s: &str) -> Vec<u16> {
    std::ffi::OsStr::new(s)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}
