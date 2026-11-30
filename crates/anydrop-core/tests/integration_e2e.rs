use anydrop_core::clipboard::mock::MockClipboardBackend;
use anydrop_core::clipboard::LocalPasteboardSnapshot;
use anydrop_core::config::ConfigStore;
use anydrop_core::{AnyDropEngine, EngineEvent, EngineOptions, TransferStatus};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn end_to_end_pairing_folder_airdrop_and_lazy_universal_clipboard() {
    let dir_mac = TempDir::new().unwrap();
    let dir_win = TempDir::new().unwrap();

    let store_mac = ConfigStore::open_at(dir_mac.path().join("cfg")).unwrap();
    let dl_mac = dir_mac.path().join("Downloads");
    fs::create_dir_all(&dl_mac).unwrap();
    store_mac
        .update(|c| {
            c.device_name = "Mario-MacBook-Pro".into();
            c.download_dir = dl_mac.clone();
        })
        .unwrap();

    let store_win = ConfigStore::open_at(dir_win.path().join("cfg")).unwrap();
    let dl_win = dir_win.path().join("Downloads");
    fs::create_dir_all(&dl_win).unwrap();
    store_win
        .update(|c| {
            c.device_name = "Studio-Windows11-PC".into();
            c.download_dir = dl_win.clone();
        })
        .unwrap();

    let clip_mac = Arc::new(MockClipboardBackend::new());
    let clip_win = Arc::new(MockClipboardBackend::new());

    let engine_mac = AnyDropEngine::start_with_options(EngineOptions {
        config_store: store_mac,
        enable_mdns: false,
        custom_clipboard: Some(clip_mac.clone()),
    })
    .await
    .unwrap();

    let engine_win = AnyDropEngine::start_with_options(EngineOptions {
        config_store: store_win,
        enable_mdns: false,
        custom_clipboard: Some(clip_win.clone()),
    })
    .await
    .unwrap();

    let mut win_events = engine_win.subscribe();
    let mut mac_events = engine_mac.subscribe();

    // 1. Connect Mac -> Windows directly over QUIC TLS 1.3
    let win_addr = SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        engine_win.local_status().listen_port,
    );
    let win_peer_view = engine_mac.connect_direct(win_addr).await.unwrap();
    assert_eq!(win_peer_view.device_name, "Studio-Windows11-PC");
    assert!(!win_peer_view.is_trusted);

    // 2. Test UNPAIRED AirDrop Ask -> Accept flow with a nested folder + compressible & binary files
    let src_folder = dir_mac.path().join("ProjectBundle");
    fs::create_dir_all(src_folder.join("sub")).unwrap();
    let text_body = "Hello cross-platform AirDrop!\n".repeat(1200);
    fs::write(src_folder.join("README.md"), text_body.as_bytes()).unwrap();
    fs::write(src_folder.join("sub/data.bin"), vec![0xABu8; 4096]).unwrap();

    let tid_unpaired = engine_mac
        .send_files(win_peer_view.device_id, vec![src_folder.clone()])
        .await
        .unwrap();

    // Windows receives `IncomingTransferAsk` prompt and accepts it
    let mut accepted_ask = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        let ev = tokio::time::timeout(Duration::from_secs(2), win_events.recv())
            .await
            .unwrap()
            .unwrap();
        if let EngineEvent::IncomingTransferAsk {
            transfer_id,
            file_count,
            is_trusted,
            ..
        } = ev
        {
            assert_eq!(transfer_id, tid_unpaired);
            assert_eq!(file_count, 2);
            assert!(!is_trusted);
            engine_win.respond_transfer(transfer_id, true, None).unwrap();
            accepted_ask = true;
            break;
        }
    }
    assert!(accepted_ask, "Windows must prompt user for unpaired transfer");

    // Wait for completion on Windows
    wait_transfer_completed(&mut win_events, tid_unpaired).await;
    assert_eq!(
        fs::read_to_string(dl_win.join("ProjectBundle/README.md")).unwrap(),
        text_body
    );
    assert_eq!(
        fs::read(dl_win.join("ProjectBundle/sub/data.bin")).unwrap(),
        vec![0xABu8; 4096]
    );

    // 3. Mutual 6-digit SAS PIN Pairing (Mac <-> Windows)
    let engine_win_ref = &engine_win;
    let pair_responder = async {
        loop {
            if let Ok(EngineEvent::IncomingPairRequest {
                request_id,
                sas_pin,
                ..
            }) = win_events.recv().await
            {
                engine_win_ref.respond_pair_request(request_id, true).unwrap();
                return sas_pin;
            }
        }
    };
    let (pair_res, responder_pin) = tokio::join!(
        engine_mac.initiate_pairing(win_peer_view.device_id),
        pair_responder
    );
    let (initiator_pin, accepted) = pair_res.unwrap();
    assert!(accepted);
    assert_eq!(
        initiator_pin, responder_pin,
        "Both OSes must derive identical 6-digit SAS PIN from mTLS certificates"
    );

    // 4. Test Universal Clipboard Lazy-Pull (Text + Cross-OS File Copy-Paste!)
    let copied_doc = dir_win.path().join("DesignSpec.txt");
    fs::write(&copied_doc, b"Cross-OS Finder/Explorer Ctrl+C -> Cmd+V file content!").unwrap();

    // User copies file on Windows (Ctrl+C in Explorer)
    clip_win.simulate_user_copy(LocalPasteboardSnapshot {
        plain_text: None,
        html: None,
        image_png: None,
        image_dimensions: None,
        files: vec![copied_doc],
    });

    // Mac receives lightweight `PasteboardAnnounce` (`remote_ready`) WITHOUT transferring file bytes yet
    let mut saw_remote_ready = false;
    while tokio::time::Instant::now() < tokio::time::Instant::now() + Duration::from_secs(4) {
        let ev = tokio::time::timeout(Duration::from_secs(3), mac_events.recv())
            .await
            .unwrap()
            .unwrap();
        if let EngineEvent::ClipboardActivity { direction, .. } = ev {
            if direction == "remote_ready" {
                saw_remote_ready = true;
                break;
            }
        }
    }
    assert!(saw_remote_ready);

    // Now simulate user pressing `Cmd+V` in macOS Finder (runs on blocking OS callback thread)
    let clip_mac_paste = clip_mac.clone();
    let staged_files = tokio::task::spawn_blocking(move || {
        clip_mac_paste.simulate_user_paste_files().unwrap()
    })
    .await
    .unwrap();

    assert_eq!(staged_files.len(), 1);
    assert_eq!(
        fs::read(&staged_files[0]).unwrap(),
        b"Cross-OS Finder/Explorer Ctrl+C -> Cmd+V file content!"
    );

    // Also test PlainText copy on Mac -> Lazy Paste on Windows
    clip_mac.simulate_user_copy(LocalPasteboardSnapshot {
        plain_text: Some("Universal Clipboard Mac -> Windows 你好世界!".into()),
        html: Some("<b>Universal Clipboard</b>".into()),
        image_png: None,
        image_dimensions: None,
        files: vec![],
    });

    loop {
        let ev = tokio::time::timeout(Duration::from_secs(3), win_events.recv())
            .await
            .unwrap()
            .unwrap();
        if let EngineEvent::ClipboardActivity { direction, .. } = ev {
            if direction == "remote_ready" {
                break;
            }
        }
    }

    let clip_win_paste = clip_win.clone();
    let pasted_text =
        tokio::task::spawn_blocking(move || clip_win_paste.simulate_user_paste_text().unwrap())
            .await
            .unwrap();
    assert_eq!(pasted_text, "Universal Clipboard Mac -> Windows 你好世界!");

    engine_mac.shutdown();
    engine_win.shutdown();
}

async fn wait_transfer_completed(
    rx: &mut tokio::sync::broadcast::Receiver<EngineEvent>,
    expected_id: uuid::Uuid,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while tokio::time::Instant::now() < deadline {
        let ev = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        if let EngineEvent::TransferUpdated { record } = ev {
            if record.transfer_id == expected_id
                && matches!(record.status, TransferStatus::Completed)
            {
                return;
            }
        }
    }
    panic!("timed out waiting for transfer {} completion", expected_id);
}
