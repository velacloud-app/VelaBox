<p align="center">
  <img src="./branding/velabox-icon.svg" alt="VelaBox Logo" width="96" height="96" />
</p>

<h1 align="center">VelaBox</h1>

<p align="center">
  <strong>面向家庭 NAS 的纯 Go 单二进制影音自动化与内置家庭影院服务</strong>
</p>

<p align="center">
  <a href="https://github.com/velacloud-app/VelaBox/actions/workflows/ci.yml">
    <img src="https://github.com/velacloud-app/VelaBox/actions/workflows/ci.yml/badge.svg" alt="CI" />
  </a>
  <img src="https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white" alt="Go 1.26+" />
  <img src="https://img.shields.io/badge/Arch-amd64%20%7C%20arm64-26B8AB" alt="linux/amd64 & linux/arm64" />
  <img src="https://img.shields.io/badge/Storage-Pure%20Go%20SQLite%20WAL-123747" alt="Pure Go SQLite WAL" />
  <a href="./LICENSE">
    <img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="MIT License" />
  </a>
</p>

`VelaBox` 是一款专为家庭 NAS 打造的轻量级纯 Go（`CGO_ENABLED=0`）单二进制影音自动化与内置媒体中心服务，集成了 **VelaCinema 内置家庭影院、只读 WebDAV、M-Team 搜索与智能刷流、qBittorrent 增量同步、豆瓣/TMDB/Bangumi/Fanart 多源刮削与追更、AI 大模型媒体整理、96% 磁盘空间守卫** 以及采用 Vela 设计语言的离线中文 Web 控制台（内置 **Vela 海青 / Rosé Pine / Catppuccin** 明暗主题）。

无需 Python 运行时、无需外部数据库、无需额外安装 Emby 即可开箱即用，低内存占用、零外部 CDN，原生支持 `linux/amd64` 与 `linux/arm64`（群晖、威联通、Unraid、飞牛、树莓派及各类 ARM/x86 NAS）。

---

## 核心功能一览

1. **内置 VelaCinema 家庭影院 & 只读 WebDAV（零外部 Emby 依赖）**
   - **毫秒级内存快照浏览**：采用 CQRS 架构的不可变内存目录快照（`CatalogSnapshot`），支持大库下的瞬间检索、分类筛选、首页推荐轮换与智能合集查询，并在 Linux 上结合 `inotify` 实时监听与快速磁盘对账（`reconcile`）即时同步新增或缺失文件。
   - **多模式流媒体播放**：原生支持 `Range` 零拷贝（`sendfile`）**Direct Play**、低负载 **Live fMP4 Remux**（视频直通 + 音频实时转码）以及按需 **FFmpeg HLS 转码**，并发会话与临时缓存受控可配。
   - **内封/外挂 WebVTT 字幕双层缓存**：支持内封字幕提取与外挂 SRT/ASS/VTT 转换，使用 16 MiB 内存 LRU + 磁盘 gzip 持久化缓存与单飞合并（`singleflight`），复播与时间轴偏移微调（`±250ms` 等）亚毫秒级响应。
   - **64 MiB 热海报/缩略图内存 LRU**：结合纯 Go 缩略图缩放、多源海报/背景图/ClearLogo 刮削与无图视频抽帧兜底，大幅减少机械硬盘唤醒。
   - **多家庭档案、智能合集与安全媒体删除**：支持多用户档案（`profiles`）独立进度/收藏/想看、片头片尾跳过标记、手动与智能合集；支持通过 `DELETE /api/v1/media/items/{id}` 与 `DELETE /api/v1/media/files/{fileID}` 安全删除媒体及关联字幕/NFO/海报副文件与空目录，内置路径沙箱、活跃播放拦截与 `keep_forever` 永不清理锁保护。
   - **内置只读 WebDAV（`/webdav/`）**：严格遵循 RFC 4918 只读子集（`OPTIONS` / `PROPFIND` / `GET` / `HEAD`），兼容 Apple TV、Infuse、VidHub、Kodi、VLC 等客户端直连，默认 Fail-Closed 认证并防目录穿越与越界软链。

2. **M-Team 搜索、大包 RSS 与智能刷流引擎**
   - 原生对接 M-Team API v2（`x-api-key`、`genDlToken` 临时下载链解析），支持关键词/分类搜索及一键推送至 qBittorrent。
   - 内置限免大包聚合接口与标准 RSS 输出（`/api/v1/mteam/large-packs/rss`），可直接被外部下载器或刷流任务订阅。
   - 刷流任务支持限免/双免/排 H&R/体积区间筛选、大包按比例拆包（Fraction Download）、限免到期自动降速或删种，并保护订阅种子防误删、与磁盘空间守卫联动驱逐。

3. **qBittorrent 增量同步（`sync/maindata`）与全生命周期下载管理**
   - 优先通过 qBittorrent Web API v2 `/api/v2/sync/maindata` 执行增量差量同步（旧版或受限服务端自动降级全量接口），配合进程内 SWR 共享快照显著降低 qB 负载。
   - 按媒体类型（电影/剧集/动漫/刷流）自动规划分类、标签、保存路径、限速与做种策略；支持自动认领同哈希刷流种子并平滑升级为订阅任务。
   - 支持 Web 端暂停、继续、重检、删种/删文件，以及基于做种时长、分享率、不活跃时长与保护标记的自动删种规则。

4. **豆瓣同步、TMDB / Bangumi / Fanart 多源刮削与影视追更订阅**
   - 支持豆瓣用户「想看 / 在看 / 看过」同步与关键词检索：**默认支持免密钥 RSS / Web 模式**即可完成同步与基础检索；如需启用 Frodo 增强接口，可通过环境变量 `DOUBAN_FRODO_API_KEY` / `DOUBAN_FRODO_API_SECRET` 或配置文件按需开启。
   - 融合 **TMDB**（支持自定义 API 域名与图片域名 `tmdb.image_domain`）、**Bangumi**（动漫高精度中文元数据，免密钥）与 **Fanart.tv**（ClearLogo、高清背景图与艺术图）多源刮削，可选自动写出 Kodi `.nfo` 与本地图片副文件；全部外部数据源均支持独立 `HTTP/HTTPS/SOCKS5/SOCKS5h` 代理。
   - 自动按季/集追踪缺失剧集，支持交互式候选种子预览与手动选种、运行时 AI 防错种校验、订阅准确度体检以及已完结订阅归档。

5. **AI 大模型识别、硬链接 / Linux CoW Reflink 安全整理与 Emby 可选兼容**
   - 结合规则解析 + OpenAI 兼容大模型（OpenAI / DeepSeek / Qwen / Ollama 等）+ TMDB 识别复杂命名与多季短剧合集，支持 Web 端目标路径预览。
   - 支持原子 `hardlink`（同盘零双倍空间）、`copy` 模式在 Linux Btrfs/XFS 上自动优先使用内核 **CoW Reflink（`FICLONE` ioctl）** 实现 `O(1)` 零拷贝复制，以及 `softlink` / `move`。
   - 提供全局 **Dry-Run 演练模式**、二级分类、异常隔离目录（`.ai-organize-quarantine`）、指数退避重试上限与人工重试/忽略，以及批量整理前 SQLite 一致性快照备份。
   - **Emby 可选兼容（默认关闭 `emby.enabled: false`）**：按需启用后可同步 Emby 媒体库、导入观看历史/进度/收藏至 VelaCinema、执行全库 AI 缺集体检与馒头补种，以及无 Tag 教育资源按标题自动打标与目录整理。

6. **96% 磁盘空间守卫（5 级渐进清理 + 熔断保护）**
   - 自动巡检 DataDir、下载目录及全部媒体库所在物理分区，任意分区超过 `96%`（可调）时触发清理并迟滞释放至 `<=90%`，避免高频抖动。
   - **5 级渐进清理梯队**：
     - **Tier 1**：转码临时缓存、超限海报缓存、过期隔离区文件与旧数据库备份
     - **Tier 2**：满盘分区上非受保护的刷流种子（硬链接感知）
     - **Tier 3**：同一影片的冗余低优先版本（保留最佳画质版本）
     - **Tier 4**：超期已观看且未收藏/未锁定的旧媒体
     - **Tier 5**：超期未看且未锁定的旧媒体（默认关闭，谨慎开启）
   - 内置**熔断保护（Circuit Breaker）**：若清理后分区仍处于高危水位，自动拦截该分区的新增刷流与下载任务；始终绝对保护收藏条目、`keep_forever` 永不清理锁定以及正在播放（Direct/HLS/WebDAV）的媒体文件。

7. **离线单二进制控制台、统一日志中心、VelaPlay 生态联动与可选在线更新**
   - 离线内嵌 Web UI（预压缩 gzip + ETag，零外部 CDN），内置交互式新手引导与多主题明暗切换。
   - **统一日志中心**：内置 10 MiB 滚动磁盘日志（2 MiB 分段轮转）+ 5000 条内存热缓存，支持在 Web 端按模块、级别、关键词实时筛选、清空与导出下载。
   - **VelaPlay 生态联动**：提供 `/api/health`、`/api/velaplay/watch-status`、`/api/velaplay/download/search` 与 `/api/velaplay/queue`，实现外部播放器追剧状态同步、一键推种追更与连续剧队列播放。
   - **可选在线更新（透明披露）**：默认每隔 24 小时向 `https://download.velacloud.app/velabox/latest.json` 发起一次只读版本清单检查（`auto_apply` 默认为 `false`，绝不会在未经确认的情况下自动重启替换）；更新包强制 SHA-256 校验与冒烟自检。如希望完全离线零外联检查，只需在配置中设置 `auto_update.enabled: false`，或通过 `auto_update.feed_url` / 环境变量 `VELABOX_UPDATE_URL` 切换为自建更新源。

---

## 目录与架构概览

```text
.
├── branding/                  # 品牌矢量与图标资产（velabox-icon / logo / favicon）
├── cmd/velabox/               # 程序入口、调度器与模块依赖装配
├── configs/
│   └── config.example.yaml    # 与 internal/config/config.go 完全对齐的完整配置示例
├── internal/
│   ├── ai/                    # OpenAI 兼容大模型、文件名解析、TMDB 客户端与体检/校验引擎
│   ├── applog/                # 10 MiB 滚动分段存储与内存热缓存统一日志中心
│   ├── bangumi/               # Bangumi (bgm.tv) 动漫多源元数据与海报刮削客户端
│   ├── brush/                 # 智能刷流规则、大包拆包、限免清理与满盘空间驱逐
│   ├── config/                # YAML 配置加载、无锁原子快照、环境变量覆盖与脱敏持久化
│   ├── douban/                # 豆瓣 RSS / Web（默认免密钥）与可选 Frodo 同步检索客户端
│   ├── download/              # qB 分类下载规划、增量状态同步、刷流种子认领与自动删种
│   ├── emby/                  # 可选外部 Emby API 客户端、媒体库同步与观看历史导入
│   ├── embyaudit/             # Emby AI 全库缺集体检、未识别归位、补种与教育资源整理
│   ├── fanart/                # Fanart.tv ClearLogo 与高清艺术图刮削客户端
│   ├── media/                 # VelaCinema 媒体中心：扫描/inotify、CQRS 快照、海报 LRU、字幕缓存、安全删除
│   ├── model/                 # 统一领域模型与 API DTO 定义
│   ├── mteam/                 # M-Team API v2 客户端与大包 RSS 生成器
│   ├── netutil/               # 统一 HTTP/HTTPS/SOCKS5/SOCKS5h 代理构建与凭据脱敏
│   ├── organizer/             # AI 识别整理、硬链接 / Linux CoW Reflink (FICLONE)、隔离与重试
│   ├── qb/                    # qBittorrent Web API v2 客户端（含 sync/maindata 与路径映射）
│   ├── scheduler/             # 并发安全的定时任务调度器
│   ├── server/                # REST API 路由、鉴权与 CSRF 中间件、SWR 缓存及内嵌 ui/index.html
│   ├── storage/               # 96% 磁盘空间守卫（5 级渐进清理、硬链感知与熔断保护）
│   ├── store/                 # 纯 Go SQLite (WAL) 持久化、媒体索引查询与一致性备份
│   ├── subscribe/             # 影视追更订阅引擎、交互式预览选种与过滤规则
│   ├── transcode/             # FFmpeg Live fMP4 Remux、HLS 切片会话管理与视频抽帧
│   ├── updater/               # Fail-Closed 在线更新器（SHA-256 校验、冒烟自检、平台探测）
│   └── webdav/                # RFC 4918 只读 WebDAV 服务端（Fail-Closed 鉴权、安全软链校验）
├── Dockerfile                 # 多阶段静态编译（golang:1.26-alpine -> alpine:3.21 + ffmpeg）
├── docker-compose.yml         # Docker Compose 快速部署模板
├── Makefile                   # 常用构建、测试与多架构镜像构建命令
└── version.json               # 语义化版本基准定义
```

---

## 快速部署

### 1. 同盘原子硬链接 `/data` 卷规划（强烈推荐）

为了实现 **qBittorrent 做种与 VelaCinema / 媒体库共存且不占双倍硬盘空间**，请在宿主机同一存储池下规划统一根路径 `/data`，并将整个 `/data` 作为**单一挂载卷**同时映射给 `velabox` 与 `qbittorrent`（以及可选的 `emby`）：

```text
/data
├── downloads/
│   ├── movies/      # qB 电影下载目录
│   ├── tv/          # qB 剧集下载目录
│   ├── anime/       # qB 动漫下载目录
│   └── brush/       # qB 刷流目录（在 organizer.ignored_paths 中排除）
└── media/
    ├── movies/      # 电影库目录
    ├── tv/          # 剧集库目录
    ├── anime/       # 动漫库目录
    ├── education/   # 教育/课程库目录
    └── unknown/     # 未识别暂存目录
```

> 若分别挂载 `/downloads` 和 `/media` 两个独立 Docker Volume，容器内内核会将其识别为不同文件系统挂载点，导致硬链接跨设备失败（`EXDEV`）。统一挂载 `- /data:/data` 即可实现零空间占用的原子硬链接；在支持 CoW 的 Linux Btrfs/XFS 上，`copy` 模式也会自动调用 `FICLONE` 实现零拷贝克隆。

### 2. Docker Compose 快速启动

```bash
mkdir -p ./config
cp configs/config.example.yaml ./config/config.yaml
# 按需编辑 ./config/config.yaml（建议设置 VELABOX_API_KEY 或 server.api_key）

docker compose up -d --build
```

启动后访问 `http://<NAS_IP>:3000` 即可打开中文控制台，健康检查地址为 `GET /healthz`。

### 3. 纯静态二进制直接运行

在任意 Linux / macOS 主机上无需 Docker 即可独立运行（可选安装系统 `ffmpeg` / `ffprobe` 以启用 Remux/HLS 与内封字幕提取）：

```bash
# 从源码编译静态二进制到 bin/velabox
make build

# 查看版本号
./bin/velabox -version

# 使用配置文件启动（或通过 VELABOX_CONFIG 指定路径）
cp configs/config.example.yaml ./config.yaml
./bin/velabox -config ./config.yaml
```

### 4. 环境变量一览

通过环境变量注入的敏感密钥优先级高于 `config.yaml`，且**不会被回写明文到磁盘配置文件**。

| 变量名 | 默认值 | 说明 |
| --- | --- | --- |
| `TZ` | `Asia/Shanghai` | 服务/容器时区 |
| `PUID` / `PGID` | `0` / `0` | Docker 容器非 root 降权运行的用户/组 ID（建议与 qB 一致，如 `1000`） |
| `UMASK` | `022` | Docker 容器新建文件/目录权限掩码 |
| `VELABOX_CONFIG` | `/config/config.yaml`（裸机 `./config/velabox.yaml`） | YAML 配置文件路径（兼容回退 `NASTOOL_CONFIG`） |
| `VELABOX_DATA_DIR` | `/config` | SQLite 数据库、滚动日志、海报缓存与备份目录（兼容回退 `NASTOOL_DATA_DIR`） |
| `VELABOX_API_KEY` | - | 覆盖配置中的 `server.api_key`，强烈建议在暴露端口前配置 |
| `VELABOX_TRANSCODE_DIR` | `data_dir=/config` 时默认 `<TMPDIR>/velabox-transcode`，其余为 `<data_dir>/media_cache/transcode` | 自定义 FFmpeg HLS 临时转码切片缓存目录（避免机械盘频繁读写） |
| `VELABOX_UPDATE_URL` | `https://download.velacloud.app/velabox/latest.json` | 覆盖 `auto_update.feed_url`，切换自定义更新清单地址 |
| `MTEAM_API_KEY` | - | 覆盖配置中的 `mteam.api_key` |
| `EMBY_API_KEY` | - | 覆盖配置中的 `emby.api_key` |
| `AI_API_KEY` | - | 覆盖配置中的 `ai.api_key` |
| `TMDB_API_KEY` | - | 覆盖配置中的 `tmdb.api_key` |
| `FANART_API_KEY` | - | 覆盖配置中的 `fanart.api_key` |
| `DOUBAN_FRODO_API_KEY` | - | 可选，按需启用豆瓣 Frodo 增强接口的 API Key（默认免密钥 RSS/Web 模式无需配置） |
| `DOUBAN_FRODO_API_SECRET` | - | 可选，按需启用豆瓣 Frodo 增强接口的签名 Secret |
| `DOUBAN_FRODO_REFERER` | - | 可选，自定义豆瓣 Frodo 请求头 Referer |

> 进阶更新开关：Docker 环境默认禁用容器内二进制自更新（推荐直接拉取新镜像升级），非本机监听且未配置 `server.api_key` 时也会禁止 Web 触发在线更新；详见 [`SECURITY.md`](./SECURITY.md)。

---

## 安全与自托管部署建议

- **暴露端口前务必配置 API Key**：`server.api_key` 为空时接口默认免鉴权，仅适用于完全受信任的家庭局域网。将 `3000` 端口暴露在反向代理、VPN 或多人共享网络前，**强烈建议**通过 `VELABOX_API_KEY` 或 `server.api_key` 设置高强度随机密钥，并在反向代理层（Caddy / Nginx / Traefik）启用 HTTPS。
- **CSRF 同源保护**：写操作与在线更新等变更请求均校验 `Origin` / `Sec-Fetch-Site` 同源策略，阻断跨站请求伪造。
- **破坏性 `DELETE` 接口严格 Header-Only 鉴权**：删除媒体、清理日志、删除订阅或刷流任务等 `DELETE` 接口仅接受请求头 `X-API-Key` 或 `Authorization: Bearer <key>`，拒绝通过 URL Query 参数传递凭据，防止密钥泄漏到反向代理日志或浏览器历史；删除媒体同时内置目录沙箱、`keep_forever` 锁（返回 `423 Locked`）与活跃流保护（返回 `409 Conflict`）。
- **只读 WebDAV 默认 Fail-Closed（故障封闭）**：`media.webdav_allow_anonymous` 默认为 `false`。在未配置 `webdav_username`/`webdav_password` 且未配置 `server.api_key` 时，`/webdav/` 会拒绝所有请求并返回 `401 Unauthorized`；配置后也仅允许只读方法，禁止任何写/删操作。
- **外部更新源可控透明**：如在严格离线/隔离环境中运行，可在 `config.yaml` 中设置 `auto_update.enabled: false` 关闭周期性更新检查。

更多威胁模型、加固清单与漏洞私密披露流程请参阅 [`SECURITY.md`](./SECURITY.md)。

---

## 本地开发、测试与多架构镜像

前置依赖：Go `1.26+`、Node.js `22+`（供 `internal/server/ui_test.go` 校验内嵌前端 JS 语法），可选 `ffmpeg`/`ffprobe`。

```bash
# 静态分析检查
go vet ./...

# 运行全部单元测试（含竞态检测与内嵌 Web UI 校验）
go test -race -count=1 ./...

# 本地编译静态二进制到 bin/velabox
make build

# 使用示例配置本地运行
make run CONFIG=./configs/config.example.yaml

# 构建本地 Docker 镜像
make docker-build IMAGE=velabox TAG=latest

# 构建并推送 amd64 + arm64 多架构镜像
make docker-buildx-multiarch IMAGE=your-registry/velabox TAG=v1.6.2
```

---

## REST API 概览

所有 `/api/v1/*` JSON 接口统一返回格式：`{"code": 0, "message": "ok", "data": ...}`（异常时返回非零 `code` 与对应 HTTP 状态码）；`/api/health` 与 `/api/velaplay/*` 返回 VelaPlay 生态标准扁平 JSON。

### 鉴权说明

- 当 `server.api_key`（或 `VELABOX_API_KEY`）非空时：
  - 所有 `/api/*` 接口须携带 `X-API-Key: <key>` 或 `Authorization: Bearer <key>`（`/healthz`、`/api/health` 与首页 `/` 可公开探测，其中 `/api/health` 仅在鉴权通过后返回敏感能力字段）。
  - 所有 `DELETE` 接口严格仅允许通过请求头鉴权。
  - `/api/v1/mteam/large-packs/rss` 与海报代理支持 `?apikey=<key>`；VelaCinema 视频流、Remux、HLS 切片、字幕、海报与 M3U 播放列表支持短期作用域 HMAC `?token=<token>`，方便外置播放器直接拉流而无需暴露主 API Key。

### 核心端点列表

| 模块 | 方法与路径 | 说明 |
| --- | --- | --- |
| 基础与健康 | `GET /healthz` · `GET /` | 服务健康检查与版本探测 / 内嵌离线中文控制台 |
| 总览与配置 | `GET /api/v1/dashboard` · `GET/PUT /api/v1/config` | 仪表盘聚合汇总 / 脱敏读写配置（`***` 保留原密钥） |
| 在线更新 | `GET /api/v1/system/update` · `POST /api/v1/system/update/{check,apply,cancel,skip}` | 更新状态、手动检查、应用升级、取消下载与跳过版本 |
| VelaCinema 影院 | `GET /api/v1/media/{hub,stats,capabilities,libraries,items,items/{id},items/{id}/playinfo}` · `POST /api/v1/media/{progress,scan,reconcile,items/{id}/state,items/{id}/markers,items/{id}/hydrate}` · `DELETE /api/v1/media/items/{id}` · `DELETE /api/v1/media/files/{fileID}` | 首页推荐、浏览、详情、播放信息、进度/收藏/`keep_forever` 锁、跳过标记、扫描对账与安全删除媒体/文件 |
| 流媒体、字幕与 WebDAV | `GET /api/v1/media/{stream,remux,hls,subtitles,artwork}/...` · `GET /api/v1/media/items/{id}/playlist.m3u8` · `GET /api/v1/media/callback/progress` · `/webdav/` | Direct Play、Live fMP4 Remux、HLS 转码、WebVTT 字幕、海报、M3U 播放列表、外置播放器回调与只读 WebDAV |
| 家庭档案与合集 | `GET/POST /api/v1/media/profiles` · `DELETE /api/v1/media/profiles/{id}` · `GET/POST /api/v1/media/collections` · `GET/DELETE /api/v1/media/collections/{id}` · `POST /api/v1/media/collections/{id}/items` | 多用户档案管理、手动合集与智能合集 |
| VelaPlay 联动 | `GET /api/health` · `GET /api/velaplay/watch-status` · `POST /api/velaplay/download/search` · `GET /api/velaplay/queue` | 能力握手、追剧/入库状态聚合、一键推送追更与连续剧播放队列 |
| 磁盘空间守卫 | `GET /api/v1/storage/status` · `POST /api/v1/storage/cleanup` · `GET /api/v1/storage/logs` | 挂载分区水位与熔断状态、手动/演练清理与清理历史日志 |
| 统一日志中心 | `GET /api/v1/logs` · `DELETE /api/v1/logs` · `GET /api/v1/logs/download` | 多维度实时日志查询、清空日志与纯文本导出下载 |
| M-Team 与刮削源 | `GET/POST /api/v1/mteam/test` · `POST /api/v1/tmdb/test` · `POST /api/v1/fanart/test` · `POST /api/v1/mteam/{search,download}` · `GET /api/v1/mteam/large-packs` · `GET /api/v1/mteam/large-packs/rss` | 连通性测试、搜种推送、限免大包聚合与 RSS 输出 |
| 智能刷流 | `GET/POST /api/v1/brush/tasks` · `GET/PUT/DELETE /api/v1/brush/tasks/{id}` · `POST /api/v1/brush/tasks/{id}/run` · `POST /api/v1/brush/clean` · `GET /api/v1/brush/{torrents,stats}` | 刷流任务增删改查、手动运行、限免清理与统计 |
| qBittorrent | `GET /api/v1/qb/{status,torrents,tasks}` · `POST /api/v1/qb/{download,sync,sync-categories,auto-remove}` · `POST /api/v1/qb/torrents/{hash}/{action}` | 状态监控、实时种子控制、增量同步、分类同步与自动删种 |
| 豆瓣与订阅追更 | `POST /api/v1/douban/sync` · `GET /api/v1/douban/search` · `GET/POST /api/v1/subscriptions` · `GET /api/v1/subscriptions/{id}/{detail,poster}` · `PUT/DELETE /api/v1/subscriptions/{id}` · `POST /api/v1/subscriptions/{id}/{search,preview-search,download-torrents}` · `POST /api/v1/subscriptions/search-all` · `GET /api/v1/subscriptions/{unavailable,history}` | 豆瓣同步检索、追更订阅管理、交互式预览选种、缺集检索与历史归档 |
| 整理与 AI | `POST /api/v1/organizer/{analyze,sync-qb,sync-dirs,ai-organize,retry,ignore}` · `GET /api/v1/organizer/records` · `GET/POST /api/v1/ai/subscriptions/audit` | AI 识别预览、qB 入库、目录同步、校准整理、重试/忽略与订阅准确度体检 |
| Emby 可选集成 | `GET /api/v1/emby/{status,libraries,items,analysis,analysis/status}` · `POST /api/v1/emby/{sync,refresh,analysis/run,analysis/mteam-check,analysis/supplement,analysis/unrecognized/organize,analysis/education/tag,analysis/education/organize}` · `GET /api/v1/media/emby/users` · `POST /api/v1/media/emby/sync-watch` | 可选 Emby 媒体库同步、观看历史导入 VelaCinema、AI 缺集补种与无 Tag 教育资源整理 |

---

## 开源协议、致谢与社区

- **开源协议**：本项目基于 [MIT License](./LICENSE) 开源，归属于 [VelaCloud](https://velacloud.app) 工作室生态产品矩阵。
- **第三方致谢**：所有编译依赖的 Go 开源组件、Docker 运行时 FFmpeg 许可说明以及 Rosé Pine / Catppuccin 主题色板致谢请见 [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md)。
- **参与贡献**：欢迎提交 Issue 与 Pull Request，请先阅读 [`CONTRIBUTING.md`](./CONTRIBUTING.md) 与 [`CODE_OF_CONDUCT.md`](./CODE_OF_CONDUCT.md)。
- **变更记录**：各版本详细更新日志请参阅 [`CHANGELOG.md`](./CHANGELOG.md)。
- **安全反馈**：发现安全漏洞请勿公开提 Issue，请参阅 [`SECURITY.md`](./SECURITY.md) 私密报告。
