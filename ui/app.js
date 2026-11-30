(() => {
  const tauri = window.__TAURI__;
  const invoke = tauri.core.invoke;
  const listen = tauri.event.listen;

  const state = {
    status: null,
    peers: [],
    transfers: new Map(),
    stagedPaths: [],
    activeAskId: null,
    activePairReqId: null,
  };

  const el = (id) => document.getElementById(id);

  function formatBytes(bytes) {
    if (!bytes || bytes <= 0) return "0 B";
    const units = ["B", "KB", "MB", "GB", "TB"];
    const i = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
    return `${(bytes / Math.pow(1024, i)).toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
  }

  function osLabelAndIcon(os) {
    switch ((os || "").toLowerCase()) {
      case "macos":
        return { icon: "💻", label: "macOS" };
      case "windows":
        return { icon: "🪟", label: "Windows" };
      case "linux":
        return { icon: "🐧", label: "Linux" };
      default:
        return { icon: "📱", label: "Device" };
    }
  }

  function toast(msg) {
    const box = document.createElement("div");
    box.className = "toast";
    box.textContent = msg;
    el("toast-container").appendChild(box);
    setTimeout(() => box.remove(), 3600);
  }

  function renderTopStatus() {
    const s = state.status;
    if (!s) return;
    const osInfo = osLabelAndIcon(s.os);
    const ipHint = s.lan_ips && s.lan_ips.length > 0 ? `${s.lan_ips[0]}:${s.listen_port}` : `UDP :${s.listen_port}`;
    el("local-subtitle").textContent = `${osInfo.icon} ${s.device_name} (${osInfo.label}) · 局域网地址 ${ipHint}`;
    el("toggle-clipboard").checked = !!s.clipboard_sync_enabled;
  }

  function renderStagedBar() {
    const bar = el("staged-bar");
    if (state.stagedPaths.length === 0) {
      bar.classList.add("hidden");
      return;
    }
    bar.classList.remove("hidden");
    const first = state.stagedPaths[0].split(/[\\/]/).pop();
    el("staged-summary").textContent =
      state.stagedPaths.length === 1
        ? `待投送: ${first}（点击下方设备立即发送）`
        : `待投送: ${first} 等共 ${state.stagedPaths.length} 项（点击下方设备立即发送）`;
  }

  function renderPeers() {
    const grid = el("peers-grid");
    const onlineCount = state.peers.filter((p) => p.is_connected || (p.addresses && p.addresses.length > 0)).length;
    el("peer-count-badge").textContent = `${onlineCount} 台在线`;

    if (state.peers.length === 0) {
      grid.innerHTML = `
        <div class="empty-radar">
          <div class="radar-wave"></div>
          <strong>正在局域网内搜索运行 AnyDrop 的 Windows / Mac 电脑...</strong>
          <p style="margin-top:6px;font-size:12px;">确保两台电脑连接同一路由器/交换机，或点击右上角「+ 手动连接 IP」直连。</p>
        </div>
      `;
      return;
    }

    grid.innerHTML = "";
    for (const peer of state.peers) {
      const osInfo = osLabelAndIcon(peer.os);
      const card = document.createElement("div");
      card.className = `peer-card ${peer.is_trusted ? "trusted" : ""}`;

      const addrText =
        peer.addresses && peer.addresses.length > 0
          ? peer.addresses[0]
          : peer.is_connected
          ? "已建立直连通道"
          : "离线 (已保存信任)";

      const trustHtml = peer.is_trusted
        ? `<span class="trust-pill ok">✓ 已信任 · 剪贴板同步中</span>`
        : `<span class="trust-pill ask">附近设备 · 投送需对方确认</span>`;

      card.innerHTML = `
        <div class="peer-top">
          <div class="os-avatar">${osInfo.icon}</div>
          <div style="min-width:0;flex:1;">
            <div class="peer-title" title="${peer.device_name}">${peer.device_name}</div>
            <div class="peer-sub">${osInfo.label} · ${addrText}</div>
          </div>
        </div>
        ${trustHtml}
        <div class="peer-actions">
          <button class="btn primary btn-send">${state.stagedPaths.length > 0 ? "投送暂存项" : "发送文件"}</button>
          <button class="btn ghost btn-pair">${peer.is_trusted ? "取消信任" : "配对信任"}</button>
        </div>
      `;

      card.querySelector(".btn-send").addEventListener("click", () => handleSendToPeer(peer));
      card.querySelector(".btn-pair").addEventListener("click", () => handlePairToggle(peer));
      grid.appendChild(card);
    }
  }

  function renderTransfers() {
    const listEl = el("transfer-list");
    const arr = Array.from(state.transfers.values()).reverse();
    if (arr.length === 0) {
      listEl.innerHTML = `<div class="empty-small">暂无文件传输记录</div>`;
      return;
    }

    listEl.innerHTML = "";
    for (const rec of arr.slice(0, 15)) {
      const pct = rec.total_bytes > 0 ? Math.min(100, Math.round((rec.bytes_done / rec.total_bytes) * 100)) : 100;
      const dirIcon = rec.direction === "outgoing" ? "📤 发往" : "📥 来自";
      let statusLabel = "";
      if (rec.status === "waiting_for_accept") statusLabel = "等待对方接受...";
      else if (rec.status === "transferring") statusLabel = `${formatBytes(rec.speed_bps)}/s · ${pct}%`;
      else if (rec.status === "completed") statusLabel = "✓ 传输完成";
      else if (rec.status === "declined") statusLabel = "已拒绝";
      else if (rec.status === "failed") statusLabel = `失败: ${rec.error || ""}`;

      let savedNote = "";
      if (rec.wire_bytes > 0 && rec.bytes_done > rec.wire_bytes * 1.06) {
        const ratio = Math.round((1 - rec.wire_bytes / rec.bytes_done) * 100);
        savedNote = ` · LZ4 省流 ${ratio}%`;
      }

      const item = document.createElement("div");
      item.className = "transfer-item";
      item.innerHTML = `
        <div class="transfer-top">
          <strong style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${rec.primary_name} (${rec.file_count}项)</strong>
          <span style="font-size:11.5px;color:#7dd3fc;white-space:nowrap;">${statusLabel}</span>
        </div>
        <div class="progress-track">
          <div class="progress-fill" style="width:${rec.status === "completed" ? 100 : pct}%"></div>
        </div>
        <div class="transfer-meta">
          <span>${dirIcon} ${rec.peer_name} · ${formatBytes(rec.total_bytes)}${savedNote}</span>
          ${
            rec.status === "completed" && rec.landed_paths && rec.landed_paths.length > 0
              ? `<button class="btn text-btn btn-reveal" style="color:#38bdf8;">显示文件</button>`
              : ""
          }
        </div>
      `;
      const revBtn = item.querySelector(".btn-reveal");
      if (revBtn) {
        revBtn.addEventListener("click", () => {
          invoke("reveal_path_in_folder", { path: rec.landed_paths[0] }).catch((e) => toast(String(e)));
        });
      }
      listEl.appendChild(item);
    }
  }

  function pushClipboardEvent(ev) {
    const feed = el("clip-feed");
    const placeholder = feed.querySelector(".empty-small");
    if (placeholder) placeholder.remove();

    let badgeText = "本机广播";
    let cls = "";
    if (ev.direction === "local_announced") {
      badgeText = "📤 已向信任设备宣告 (0字节预传)";
    } else if (ev.direction === "remote_ready") {
      badgeText = `📥 来自 ${ev.peer_name} · 按粘贴即拉取`;
      cls = "ready";
    } else if (ev.direction === "lazy_pulled") {
      badgeText = `⚡ 按需拉取完成 (${ev.peer_name})`;
      cls = "pulled";
    }

    const time = new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
    const row = document.createElement("div");
    row.className = "feed-item";
    row.innerHTML = `
      <div class="feed-top">
        <span class="feed-tag ${cls}">${badgeText}</span>
        <span style="font-size:11px;color:#64748b;">#${ev.generation_id % 1000} · ${time}</span>
      </div>
      <div class="feed-summary">${ev.summary}</div>
    `;
    feed.prepend(row);
    while (feed.children.length > 12) {
      feed.lastChild.remove();
    }
  }

  async function handleSendToPeer(peer) {
    let paths = [...state.stagedPaths];
    if (paths.length === 0) {
      const selected = await tauri.dialog.open({ multiple: true, directory: false });
      if (!selected) return;
      paths = Array.isArray(selected) ? selected : [selected];
    }
    if (paths.length === 0) return;

    try {
      await invoke("send_paths_to_peer", { peerId: peer.device_id, paths });
      state.stagedPaths = [];
      renderStagedBar();
      renderPeers();
      toast(`正在向 ${peer.device_name} 发起隔空投送...`);
    } catch (err) {
      toast(`发送失败: ${err}`);
    }
  }

  async function handlePairToggle(peer) {
    if (peer.is_trusted) {
      try {
        await invoke("unpair_peer", { peerId: peer.device_id });
        toast(`已取消对 ${peer.device_name} 的信任`);
      } catch (e) {
        toast(`操作失败: ${e}`);
      }
      return;
    }

    const pinHint = peer.sas_pin ? ` (验证码 ${peer.sas_pin})` : "";
    toast(`正在向 ${peer.device_name} 发起配对请求${pinHint}，请在对方电脑点击确认...`);
    try {
      const res = await invoke("initiate_pairing", { peerId: peer.device_id });
      if (res.accepted) {
        toast(`🎉 已与 ${peer.device_name} 完成双向信任配对！通用剪贴板已激活`);
      } else {
        toast(`${peer.device_name} 拒绝或超时未确认配对`);
      }
    } catch (e) {
      toast(`配对失败: ${e}`);
    }
  }

  function showIncomingAskModal(ev) {
    state.activeAskId = ev.transfer_id;
    const osInfo = osLabelAndIcon(ev.sender_os);
    el("ask-title").textContent = `${osInfo.icon} ${ev.sender_name} 想要向你发送 ${ev.file_count} 个文件`;
    el("ask-meta").textContent = `总大小 ${formatBytes(ev.total_bytes)}`;
    el("ask-pin").textContent = ev.sas_pin;

    const previewWrap = el("ask-preview-wrap");
    if (ev.preview_png_b64) {
      el("ask-preview-img").src = `data:image/png;base64,${ev.preview_png_b64}`;
      previewWrap.classList.remove("hidden");
    } else {
      previewWrap.classList.add("hidden");
    }

    const ul = el("ask-file-list");
    ul.innerHTML = "";
    for (const f of ev.file_names || []) {
      const li = document.createElement("li");
      li.textContent = `📄 ${f}`;
      ul.appendChild(li);
    }
    el("modal-ask").classList.remove("hidden");
  }

  function showIncomingPairModal(ev) {
    state.activePairReqId = ev.request_id;
    const osInfo = osLabelAndIcon(ev.peer_os);
    el("pair-title").textContent = `${osInfo.icon} ${ev.peer_name} 请求与本机配对`;
    el("pair-pin-code").textContent = ev.sas_pin;
    el("modal-pair").classList.remove("hidden");
  }

  function stageDroppedPaths(paths) {
    if (!paths || paths.length === 0) return;
    state.stagedPaths = paths;
    renderStagedBar();
    renderPeers();
    // If exactly 1 online trusted peer exists, offer super-smooth hint!
    const connectedTrusted = state.peers.filter((p) => p.is_trusted && (p.is_connected || p.addresses.length > 0));
    if (connectedTrusted.length === 1) {
      toast(`已暂存 ${paths.length} 个项目，点击「${connectedTrusted[0].device_name}」即可直传`);
    }
  }

  async function initDragDrop() {
    try {
      const webview = tauri.webview.getCurrentWebview();
      await webview.onDragDropEvent((event) => {
        const type = event.payload.type;
        if (type === "enter" || type === "over") {
          el("drag-overlay").classList.remove("hidden");
          el("drop-zone").classList.add("active-hover");
        } else if (type === "leave") {
          el("drag-overlay").classList.add("hidden");
          el("drop-zone").classList.remove("active-hover");
        } else if (type === "drop") {
          el("drag-overlay").classList.add("hidden");
          el("drop-zone").classList.remove("active-hover");
          stageDroppedPaths(event.payload.paths || []);
        }
      });
    } catch (err) {
      console.warn("Native webview drag-drop setup error:", err);
    }
  }

  function bindUiControls() {
    el("btn-pick-files").addEventListener("click", async () => {
      const res = await tauri.dialog.open({ multiple: true, directory: false });
      if (res) stageDroppedPaths(Array.isArray(res) ? res : [res]);
    });

    el("btn-pick-folder").addEventListener("click", async () => {
      const res = await tauri.dialog.open({ multiple: true, directory: true });
      if (res) stageDroppedPaths(Array.isArray(res) ? res : [res]);
    });

    el("btn-clear-staged").addEventListener("click", () => {
      state.stagedPaths = [];
      renderStagedBar();
      renderPeers();
    });

    el("toggle-clipboard").addEventListener("change", async (e) => {
      try {
        state.status = await invoke("update_settings", {
          deviceName: null,
          downloadDir: null,
          autoAcceptTrusted: null,
          clipboardSyncEnabled: e.target.checked,
        });
        toast(e.target.checked ? "通用剪贴板同步已开启" : "通用剪贴板同步已暂停");
      } catch (err) {
        toast(`设置更新失败: ${err}`);
      }
    });

    // Incoming Ask Modal buttons
    el("btn-ask-decline").addEventListener("click", async () => {
      if (!state.activeAskId) return;
      await invoke("respond_transfer", {
        transferId: state.activeAskId,
        accepted: false,
        customDestDir: null,
      }).catch(() => {});
      el("modal-ask").classList.add("hidden");
      state.activeAskId = null;
    });

    el("btn-ask-accept").addEventListener("click", async () => {
      if (!state.activeAskId) return;
      await invoke("respond_transfer", {
        transferId: state.activeAskId,
        accepted: true,
        customDestDir: null,
      }).catch((e) => toast(String(e)));
      el("modal-ask").classList.add("hidden");
      state.activeAskId = null;
    });

    el("btn-ask-save-as").addEventListener("click", async () => {
      if (!state.activeAskId) return;
      const folder = await tauri.dialog.open({ directory: true, multiple: false });
      if (!folder) return;
      await invoke("respond_transfer", {
        transferId: state.activeAskId,
        accepted: true,
        customDestDir: Array.isArray(folder) ? folder[0] : folder,
      }).catch((e) => toast(String(e)));
      el("modal-ask").classList.add("hidden");
      state.activeAskId = null;
    });

    // Pairing Modal buttons
    el("btn-pair-decline").addEventListener("click", async () => {
      if (!state.activePairReqId) return;
      await invoke("respond_pair_request", { requestId: state.activePairReqId, accept: false }).catch(() => {});
      el("modal-pair").classList.add("hidden");
      state.activePairReqId = null;
    });

    el("btn-pair-accept").addEventListener("click", async () => {
      if (!state.activePairReqId) return;
      await invoke("respond_pair_request", { requestId: state.activePairReqId, accept: true }).catch(() => {});
      el("modal-pair").classList.add("hidden");
      state.activePairReqId = null;
      toast("✓ 配对成功，双方已建立双向 mTLS 信任与通用剪贴板通道");
    });

    // Direct Connect Modal
    el("btn-direct-connect").addEventListener("click", () => {
      el("direct-error").classList.add("hidden");
      el("modal-direct").classList.remove("hidden");
      el("input-direct-addr").focus();
    });

    el("btn-direct-cancel").addEventListener("click", () => {
      el("modal-direct").classList.add("hidden");
    });

    el("btn-direct-submit").addEventListener("click", async () => {
      const addr = el("input-direct-addr").value.trim();
      if (!addr) return;
      try {
        const peer = await invoke("connect_direct_peer", { address: addr });
        el("modal-direct").classList.add("hidden");
        toast(`已连接至 ${peer.device_name}`);
      } catch (err) {
        const errEl = el("direct-error");
        errEl.textContent = String(err);
        errEl.classList.remove("hidden");
      }
    });

    // Settings Modal
    el("btn-settings").addEventListener("click", () => {
      if (!state.status) return;
      el("input-device-name").value = state.status.device_name;
      el("input-download-dir").value = state.status.download_dir;
      el("chk-auto-accept").checked = !!state.status.auto_accept_trusted;
      const ipStr =
        state.status.lan_ips && state.status.lan_ips.length > 0
          ? state.status.lan_ips.map((ip) => `${ip}:${state.status.listen_port}`).join(" , ")
          : `0.0.0.0:${state.status.listen_port}`;
      el("settings-lan-addr").textContent = ipStr;
      el("settings-cert-fp").textContent = `${state.status.cert_fingerprint.slice(0, 32)}...`;
      el("modal-settings").classList.remove("hidden");
    });

    el("btn-browse-dl").addEventListener("click", async () => {
      const dir = await tauri.dialog.open({ directory: true, multiple: false });
      if (dir) el("input-download-dir").value = Array.isArray(dir) ? dir[0] : dir;
    });

    el("btn-settings-close").addEventListener("click", () => {
      el("modal-settings").classList.add("hidden");
    });

    el("btn-settings-save").addEventListener("click", async () => {
      try {
        state.status = await invoke("update_settings", {
          deviceName: el("input-device-name").value,
          downloadDir: el("input-download-dir").value,
          autoAcceptTrusted: el("chk-auto-accept").checked,
          clipboardSyncEnabled: null,
        });
        renderTopStatus();
        el("modal-settings").classList.add("hidden");
        toast("本机设置已保存");
      } catch (err) {
        toast(`保存失败: ${err}`);
      }
    });
  }

  async function bootstrap() {
    bindUiControls();
    await initDragDrop();

    await listen("anydrop-status-updated", (e) => {
      state.status = e.payload;
      renderTopStatus();
    });

    await listen("anydrop-event", (e) => {
      const ev = e.payload;
      switch (ev.type) {
        case "peers_changed":
          state.peers = ev.peers || [];
          renderPeers();
          break;
        case "incoming_transfer_ask":
          showIncomingAskModal(ev);
          break;
        case "incoming_pair_request":
          showIncomingPairModal(ev);
          break;
        case "pair_completed":
          if (ev.accepted) toast(`已与 ${ev.peer_name} 建立信任配对`);
          break;
        case "transfer_updated":
          state.transfers.set(ev.record.transfer_id, ev.record);
          renderTransfers();
          break;
        case "clipboard_activity":
          pushClipboardEvent(ev);
          break;
      }
    });

    const init = await invoke("get_initial_state");
    state.status = init.status;
    state.peers = init.peers || [];
    for (const tr of init.transfers || []) {
      state.transfers.set(tr.transfer_id, tr);
    }
    renderTopStatus();
    renderPeers();
    renderTransfers();
  }

  window.addEventListener("DOMContentLoaded", bootstrap);
})();
