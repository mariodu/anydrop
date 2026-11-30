use anydrop_core::{
    AnyDropEngine, EngineEvent, LocalNodeStatus, PeerView, TransferRecord,
};
use serde::Serialize;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tauri::image::Image;
use tauri::menu::{Menu, MenuItem, PredefinedMenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::{AppHandle, Emitter, Manager, State, WindowEvent};
use tauri_plugin_notification::NotificationExt;
use tauri_plugin_opener::OpenerExt;
use tracing::warn;
use uuid::Uuid;

struct AppState {
    engine: Arc<AnyDropEngine>,
}

#[derive(Serialize)]
struct InitialAppState {
    status: LocalNodeStatus,
    peers: Vec<PeerView>,
    transfers: Vec<TransferRecord>,
}

#[tauri::command]
fn get_initial_state(state: State<'_, AppState>) -> InitialAppState {
    InitialAppState {
        status: state.engine.local_status(),
        peers: state.engine.list_peers(),
        transfers: state.engine.list_transfers(),
    }
}

#[tauri::command]
async fn connect_direct_peer(
    state: State<'_, AppState>,
    address: String,
) -> Result<PeerView, String> {
    let sock: SocketAddr = address
        .trim()
        .parse()
        .map_err(|e| format!("无效的 IP:端口 格式（示例 192.168.1.25:51234）: {}", e))?;
    state
        .engine
        .connect_direct(sock)
        .await
        .map_err(|e| e.to_string())
}

#[derive(Serialize)]
struct PairResultDto {
    sas_pin: String,
    accepted: bool,
}

#[tauri::command]
async fn initiate_pairing(
    state: State<'_, AppState>,
    peer_id: String,
) -> Result<PairResultDto, String> {
    let id = Uuid::parse_str(&peer_id).map_err(|e| e.to_string())?;
    let (sas_pin, accepted) = state
        .engine
        .initiate_pairing(id)
        .await
        .map_err(|e| e.to_string())?;
    Ok(PairResultDto { sas_pin, accepted })
}

#[tauri::command]
fn respond_pair_request(
    state: State<'_, AppState>,
    request_id: String,
    accept: bool,
) -> Result<(), String> {
    let id = Uuid::parse_str(&request_id).map_err(|e| e.to_string())?;
    state
        .engine
        .respond_pair_request(id, accept)
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn unpair_peer(state: State<'_, AppState>, peer_id: String) -> Result<(), String> {
    let id = Uuid::parse_str(&peer_id).map_err(|e| e.to_string())?;
    state.engine.unpair_peer(id).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn send_paths_to_peer(
    state: State<'_, AppState>,
    peer_id: String,
    paths: Vec<String>,
) -> Result<String, String> {
    let id = Uuid::parse_str(&peer_id).map_err(|e| e.to_string())?;
    let pb_list: Vec<PathBuf> = paths.into_iter().map(PathBuf::from).collect();
    let tid = state
        .engine
        .send_files(id, pb_list)
        .await
        .map_err(|e| e.to_string())?;
    Ok(tid.to_string())
}

#[tauri::command]
fn respond_transfer(
    state: State<'_, AppState>,
    transfer_id: String,
    accepted: bool,
    custom_dest_dir: Option<String>,
) -> Result<(), String> {
    let id = Uuid::parse_str(&transfer_id).map_err(|e| e.to_string())?;
    let dir = custom_dest_dir.map(PathBuf::from);
    state
        .engine
        .respond_transfer(id, accepted, dir)
        .map_err(|e| e.to_string())
}

#[tauri::command]
fn update_settings(
    state: State<'_, AppState>,
    device_name: Option<String>,
    download_dir: Option<String>,
    auto_accept_trusted: Option<bool>,
    clipboard_sync_enabled: Option<bool>,
) -> Result<LocalNodeStatus, String> {
    state
        .engine
        .update_settings(
            device_name,
            download_dir.map(PathBuf::from),
            auto_accept_trusted,
            clipboard_sync_enabled,
        )
        .map_err(|e| e.to_string())
}

#[tauri::command]
fn reveal_path_in_folder(app: AppHandle, path: String) -> Result<(), String> {
    app.opener()
        .reveal_item_in_dir(path)
        .map_err(|e| e.to_string())
}

fn show_main_window(app: &AppHandle) {
    if let Some(win) = app.get_webview_window("main") {
        let _ = win.show();
        let _ = win.unminimize();
        let _ = win.set_focus();
    }
}

fn setup_tray(app: &AppHandle) -> tauri::Result<()> {
    let show_item = MenuItem::with_id(app, "show", "打开 AnyDrop 空投面板", true, None::<&str>)?;
    let toggle_clip = MenuItem::with_id(
        app,
        "toggle_clip",
        "切换通用剪贴板同步",
        true,
        None::<&str>,
    )?;
    let open_dl = MenuItem::with_id(app, "open_dl", "打开接收文件夹", true, None::<&str>)?;
    let sep = PredefinedMenuItem::separator(app)?;
    let quit_item = MenuItem::with_id(app, "quit", "退出 AnyDrop", true, None::<&str>)?;

    let menu = Menu::with_items(app, &[&show_item, &toggle_clip, &open_dl, &sep, &quit_item])?;

    let icon = Image::from_bytes(include_bytes!("../icons/tray.png"))?;

    let _tray = TrayIconBuilder::new()
        .icon(icon)
        .tooltip("AnyDrop — 跨平台隔空投送与通用剪贴板")
        .menu(&menu)
        .show_menu_on_left_click(false)
        .on_menu_event(|app, event| match event.id.as_ref() {
            "show" => show_main_window(app),
            "toggle_clip" => {
                let state = app.state::<AppState>();
                let current = state.engine.local_status().clipboard_sync_enabled;
                if let Ok(new_status) =
                    state
                        .engine
                        .update_settings(None, None, None, Some(!current))
                {
                    let _ = app.emit("anydrop-status-updated", &new_status);
                }
            }
            "open_dl" => {
                let state = app.state::<AppState>();
                let dir = state.engine.local_status().download_dir;
                let _ = app.opener().open_path(dir, None::<&str>);
            }
            "quit" => {
                let state = app.state::<AppState>();
                state.engine.shutdown();
                app.exit(0);
            }
            _ => {}
        })
        .on_tray_icon_event(|tray, event| {
            if let TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                ..
            } = event
            {
                show_main_window(tray.app_handle());
            }
        })
        .build(app)?;

    Ok(())
}

pub fn run() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .try_init();

    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_notification::init())
        .plugin(tauri_plugin_opener::init())
        .setup(|app| {
            let engine = tauri::async_runtime::block_on(async {
                AnyDropEngine::start_default().await
            })
            .expect("failed to start AnyDrop core engine");

            let engine = Arc::new(engine);
            let mut rx = engine.subscribe();
            let app_handle = app.handle().clone();

            tauri::async_runtime::spawn(async move {
                while let Ok(ev) = rx.recv().await {
                    match &ev {
                        EngineEvent::IncomingTransferAsk {
                            sender_name,
                            file_count,
                            ..
                        } => {
                            show_main_window(&app_handle);
                            let _ = app_handle
                                .notification()
                                .builder()
                                .title("收到隔空投送请求")
                                .body(format!("{} 请求向你发送 {} 个文件", sender_name, file_count))
                                .show();
                        }
                        EngineEvent::IncomingPairRequest {
                            peer_name, sas_pin, ..
                        } => {
                            show_main_window(&app_handle);
                            let _ = app_handle
                                .notification()
                                .builder()
                                .title("收到设备信任配对请求")
                                .body(format!("{} 请求配对 (验证码: {})", peer_name, sas_pin))
                                .show();
                        }
                        _ => {}
                    }
                    if let Err(e) = app_handle.emit("anydrop-event", &ev) {
                        warn!("failed emitting event to webview: {}", e);
                    }
                }
            });

            app.manage(AppState { engine });
            setup_tray(app.handle())?;
            Ok(())
        })
        .on_window_event(|window, event| {
            // Keep daemon alive in Menu Bar / System Tray when closing window
            if let WindowEvent::CloseRequested { api, .. } = event {
                api.prevent_close();
                let _ = window.hide();
            }
        })
        .invoke_handler(tauri::generate_handler![
            get_initial_state,
            connect_direct_peer,
            initiate_pairing,
            respond_pair_request,
            unpair_peer,
            send_paths_to_peer,
            respond_transfer,
            update_settings,
            reveal_path_in_folder,
        ])
        .run(tauri::generate_context!())
        .expect("error while running AnyDrop Tauri application");
}
