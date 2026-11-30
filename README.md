# AnyDrop — Windows ↔ macOS 跨平台隔空投送与通用剪贴板

[![Build & Release (macOS & Windows)](https://github.com/mariodu/anydrop/actions/workflows/build.yml/badge.svg)](https://github.com/mariodu/anydrop/actions/workflows/build.yml)

AnyDrop 是基于对 macOS 原生 `sharingd`（AirDrop）与 `useractivityd`（Universal Clipboard）静态逆向分析后设计的跨平台局域网文件空投与通用剪贴板桌面客户端，基于 **Rust 核心守护引擎 (`anydrop-core`) + Tauri 2.0** 构建。

---

## 核心特性（对标原生 AirDrop + 通用剪贴板）

1. **同一局域网零配置雷达发现 (`discovery.rs`)**
   - 内置纯 Rust `mdns-sd` 广播与监听 `_anydrop._udp.local.`（Windows 端无需额外安装 Apple Bonjour 服务）。
   - 支持手动 `IP:端口` 直连兜底（应对公司/酒店路由器开启 AP 组播隔离的场景）。
2. **TLS 1.3 双向证书认证 + 6 位安全配对码 (`crypto.rs`)**
   - 首次启动自动生成持久化 ECDSA P-256 X.509 设备身份证书。
   - 双端基于各自 TLS 证书指纹通过 BLAKE3 派生对称的 **6 位 SAS 配对验证码**（防中间人攻击）。
   - **未配对设备**：「每次询问接受/拒绝」模式（含缩略图预览与文件列表）；**已配对信任设备**：支持免确认直传与通用剪贴板自动同步。
3. **QUIC 多路复用 + 自适应块压缩文件/目录传输 (`transfer.rs` & `compress.rs`)**
   - 基于 `quinn` (QUIC over UDP)，大文件满速传输时绝不阻塞并发的剪贴板按需拉取流。
   - 支持**多文件与完整目录树拖放（Drag & Drop）**，先写入 `.anydrop-*.part` 临时文件，逐文件校验 **BLAKE3** 哈希并自动防重名（`report (2).pdf`）后原子落盘。
   - 复刻 `SDAirDropCompressor` 自适应块压缩：每 `512 KiB` 分块使用 `lz4_flex` 探测压缩收益，文本/代码/未压缩归档自动高速压缩，视频/图片/压缩包自动零拷贝直通。
4. **真正的按需延迟拉取通用剪贴板 (`clipboard/macos.rs` & `clipboard/windows.rs`)**
   - 复刻 `useractivityd` (`UCStreamCoderV2`) 架构：一端按下 `Cmd+C` / `Ctrl+C` 时**仅广播约 200 字节的轻量元数据清单（0 字节预传）**。
   - **macOS 端**：通过 Objective-C `NSPasteboardItemDataProvider` (`pasteboard:item:provideDataForType:`) 注册延迟回调，仅当用户真正按下 `Cmd+V` 时才跨网拉取对应格式；同时自动忽略 `org.nspasteboard.ConcealedType`（1Password 等密码管理器隐私内容）。
   - **Windows 端**：通过独立隐藏消息窗口 (`HWND_MESSAGE`) + `AddClipboardFormatListener` 监听变更，并使用 `SetClipboardData(format, NULL)` + **`WM_RENDERFORMAT` 延迟渲染**。
   - **全格式覆盖**：
     - 纯文本 (`UTF-8` ↔ `CF_UNICODETEXT`)
     - 富文本 HTML (`public.html` ↔ Windows `CF_HTML` 字节偏移头自动封装/拆解)
     - 截图与图片 (`PNG` / `TIFF` ↔ Windows `PNG` + `CF_DIB` 32位位图双格式兼容)
     - **Finder ↔ Windows 资源管理器跨系统直接复制粘贴文件/文件夹** (`public.file-url` ↔ `CF_HDROP` `DROPFILES`)

---

## 目录结构

```text
anydrop/
├── crates/
│   ├── anydrop-core/      # 跨平台核心库：QUIC mTLS、mDNS、自适应压缩、传输状态机、双端原生剪贴板
│   └── anydrop-cli/       # 命令行无头守护进程（便于调试或服务器运行）
├── src-tauri/             # Tauri 2.0 桌面壳（系统托盘/菜单栏常驻、原生文件拖放、系统通知）
└── ui/                    # 零前端构建依赖的现代面板 UI（雷达卡片、拖放区、配对弹窗、剪贴板时间线）
```

---

## 编译与运行指南

### 1. 在 macOS 上编译与运行

确保已安装 Rust (`rustup`) 与 Xcode Command Line Tools：

```bash
# 运行核心库单元测试与双节点端到端集成测试
cargo test -p anydrop-core

# 直接启动桌面端 GUI 应用（包含顶部菜单栏图标与拖放窗口）
cargo run -p anydrop-desktop --release
```

如需打包 `.app` / `.dmg` 安装包：

```bash
cargo install tauri-cli --version "^2.0.0"
cargo tauri build
```

### 2. 在 Windows 10 / 11 上编译与运行

1. 安装 [Rust (`rustup-init.exe`)](https://rustup.rs/) 与 **Visual Studio C++ Build Tools**（勾选“使用 C++ 的桌面开发”）。
2. Windows 11 已自带 Edge WebView2 Runtime（Windows 10 若缺失可安装微软官方 WebView2 Evergreen Runtime）。
3. 在项目根目录执行：

```powershell
# 编译并运行 Windows 桌面端（常驻右下角系统托盘）
cargo run -p anydrop-desktop --release

# 或打包生成 .msi / NSIS 安装程序
cargo install tauri-cli --version "^2.0.0"
cargo tauri build
```

> **Windows 防火墙提示**：首次在 Windows 上启动时，系统会弹出「Windows Defender 防火墙已阻止此应用的部分功能」，请勾选**「专用网络（家庭/工作网络）」**并点击**允许访问**，以确保局域网 UDP mDNS（5353）与 QUIC 端口互通。

---

## GitHub Actions 自动构建与发版

仓库已配置跨平台 CI/CD 工作流（[`.github/workflows/build.yml`](.github/workflows/build.yml)）：

- **日常提交 (`push` / `pull_request` -> `main`)**：
  - 自动在 `macos-latest` 与 `windows-latest` 上运行 `anydrop-core` 单元测试与双节点 QUIC TLS 1.3 端到端测试。
  - 自动产出并上传 Actions Artifacts：
    - `AnyDrop-macOS-universal`：同时支持 Apple Silicon (`arm64`) 与 Intel (`x86_64`) 的通用安装包 `.dmg`、`AnyDrop-macos-universal.app.tar.gz` 及 `anydrop-cli`。
    - `AnyDrop-Windows-x64`：Windows NSIS 安装程序 `*-setup.exe`、`.msi` 安装包及免安装便携包 `AnyDrop-windows-x64-portable.zip`。
- **正式发版 (`v*` 标签或手动触发)**：
  ```bash
  git tag v0.1.0
  git push origin v0.1.0
  ```
  推送标签（或在 GitHub Actions 页面手动 `Run workflow` 勾选 `publish_release`）后将自动创建 GitHub Release 并挂载双平台全部安装包。

