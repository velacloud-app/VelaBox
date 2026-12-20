# 更新日志 (Changelog)

本文件记录 **VelaBox** 的重要版本里程碑与变更内容，格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循 [语义化版本 2.0.0](https://semver.org/lang/zh-CN/)。

---

## [1.6.4] - 2026-12-20

### 新增功能
- **VelaCinema 媒体影院删除视频**：在 Web 控制台媒体影院详情弹窗、分季管理、单集卡片与多版本切换面板中全面补充视频删除入口，支持删除电影/视频、整部剧集、整季、单集及单个多版本文件。
- **安全删除确认与保护联动**：新增专用删除确认弹窗（`#cinema-delete-modal`），支持选择「同时删除磁盘文件/关联字幕与空目录」或「仅移除媒体库索引保留磁盘文件」，删除前自动停止正在播放的网页播放器，遇到 `keep_forever` 永不清理锁定（`423`）或活跃流保护（`409`）时明确提示并支持二次确认强制删除。

---

## [1.6.3] - 2026-12-20

### 依赖升级与 CI/容器优化
- 升级 Go 核心依赖：`modernc.org/sqlite` `v1.62.0 → v1.64.0`（支持 `SQLITE_PREPARE_PERSISTENT` 释放预处理语句 lookaside 内存并自动清理残留句柄）、`golang.org/x/sys` `v0.49.0 → v0.51.0`、`golang.org/x/text` `v0.44.0 → v0.45.0`。
- 升级 `Dockerfile` 运行时基础镜像 `alpine:3.21 → alpine:3.25`，获取最新系统安全补丁与 `ffmpeg` 版本。
- 全面升级 GitHub Actions 至原生 Node 24 版本（`actions/checkout@v7`、`actions/setup-go@v7`、`actions/setup-node@v7`、`docker/build-push-action@v7`、`docker/login-action@v4`、`docker/setup-buildx-action@v4`、`docker/setup-qemu-action@v4`、`softprops/action-gh-release@v3`），消除 Node 20 弃用警告。
- 优化 `.github/dependabot.yml`，按 `gomod` / `github-actions` / `docker` 生态启用分组（`groups`）合并策略。

---

## [1.6.2] - 2026-12-20

### 安全加固与配置增强
- 修复测试接口（`mteam` / `tmdb` / `fanart`）凭据外泄风险：当目标 `domain`、`base_url` 或 `proxy` 变更时拒绝复用已保存的脱敏密钥（`"***"`），并校验测试目标与代理地址屏蔽云元数据与链路本地地址（`169.254.0.0/16`、`fe80::/10` 等）。
- 修复海报缓存代理重定向 SSRF 风险：在 `CheckRedirect` 每一跳重新校验目标白名单并移除宽松 `/t/p/` 任意主机放行，强制校验自定义 `tmdb.image_domain` 端口一致。
- 为配置与刷流任务中的代理 URL 凭据、`rss_url` 查询令牌（`passkey` / `sign` / `token` 等）和日志脱敏器补充完整凭据掩码与原值回填保护。
- 为全局响应补充安全头（`X-Content-Type-Options: nosniff`、`X-Frame-Options: SAMEORIGIN`、`Referrer-Policy: no-referrer`），强化写操作 CSRF 同源校验（`Origin` / `Sec-Fetch-Site`），并在非回环无鉴权监听时输出启动警告、`/healthz` 状态标识及 Web 控制台提醒横幅。
- 支持通过环境变量 `VELABOX_API_KEY` 覆盖 `server.api_key`（运行时生效，不回写磁盘明文）。
- 豆瓣同步明确默认免密钥 RSS / Web 模式，移除源码中第三方 Frodo 凭据硬编码，改为通过环境变量（`DOUBAN_FRODO_API_KEY` / `DOUBAN_FRODO_API_SECRET` / `DOUBAN_FRODO_REFERER`）或配置按需启用。

### DevOps、工程卫生与开源社区规范
- 修正 `Dockerfile` 的 `VOLUME` 为 `["/config", "/data"]`（避免跨挂载点硬链接 `EXDEV`）并支持构建时 `VERSION` ldflags 注入与 OCI MIT 元数据；完善 `docker-compose.yml` 安全环境变量注释。
- 强化 `.github/workflows/ci.yml`（最小权限、`version.json` ldflags 注入、`govulncheck` 漏洞扫描），新增多架构发布流水线 `.github/workflows/release.yml`（静态二进制、`SHA256SUMS`、GHCR 镜像）与 `.github/dependabot.yml`。
- 匿名化测试样例中的路径、哈希与历史注释，统一 Bangumi User-Agent 仓库地址。
- 全面重写 [`README.md`](./README.md) 并同步 [`configs/config.example.yaml`](./configs/config.example.yaml) 与 `internal/config/config.go` 的全部最新配置项及默认值（修正 `emby.enabled: false`，补齐 `bangumi`、`fanart`、`tmdb.image_domain`、`media.download_artwork` 与 `media.custom_libraries`）。
- 新增开源社区与合规文档：[`SECURITY.md`](./SECURITY.md)、[`CONTRIBUTING.md`](./CONTRIBUTING.md)、[`CHANGELOG.md`](./CHANGELOG.md)、[`CODE_OF_CONDUCT.md`](./CODE_OF_CONDUCT.md)、[`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md)，以及 GitHub Issue / PR 模板。
- 清理公开版 [`AGENTS.md`](./AGENTS.md)，仅保留开放协作与架构/测试规范。

---

## [1.6.1] - 2026-12-20

### 新增功能
- **安全媒体删除 API**：新增 `DELETE /api/v1/media/items/{id}` 与 `DELETE /api/v1/media/files/{fileID}`，支持级联删除影片/剧集/单集/单文件，自动清理同名前缀字幕、`.nfo`、海报副文件及变空的受管目录，同时内置媒体库目录沙箱、`keep_forever` 永不清理锁保护（`423 Locked`）与活跃流播放拦截（`409 Conflict`）。
- **VelaPlay 生态契约修复**：完善 `/api/health` 能力声明（`can_delete_media`、`webdav_auth_mode` 等）与 `/api/velaplay/*` 追剧/队列同步契约。

---

## [1.6.0] - 2026-12-08

### 架构与性能全面升级
- **SQLite 持久化与并发升级**：全面优化 SQLite WAL 连接、批量写入与索引策略，显著降低大库读写延迟。
- **CQRS 内存目录快照（`CatalogSnapshot`）**：将热媒体库元数据与筛选索引常驻内存不可变快照，实现毫秒级浏览、检索与首页聚合。
- **媒体管线提速**：新增 64 MiB 热海报/缩略图内存 LRU、16 MiB 内存 + 磁盘 gzip 双层 WebVTT 字幕单飞缓存，以及 Linux Btrfs/XFS 上 `copy` 模式的 `O(1)` CoW Reflink（`FICLONE`）支持。
- **后台增量同步与 HTTP/UI 优化**：引入 qBittorrent `/api/v2/sync/maindata` 差量增量同步，优化 HTTP 预压缩 gzip、缓冲池与前端交互响应速度。

---

## [1.5.5] - 2026-12-08

### 优化与修复
- 优先展示最新入库的剧集分集更新，并支持 VelaCinema 首页推荐列表轮换展示。

---

## [1.5.4] - 2026-12-05

### 性能优化
- 新增进程内 SWR（Stale-While-Revalidate）热缓存（仪表盘、刷流统计、qB 状态、磁盘守卫与大包列表）、VelaCinema 并行查询与跨请求共享 qBittorrent 种子快照。

---

## [1.5.3] - 2026-12-05

### 新增功能
- 在内嵌离线 Web 控制台新增交互式聚光灯新手引导（Spotlight Walkthrough Tour），帮助新用户快速完成首次配置。

---

## [1.5.2] - 2026-12-02

### 新增功能
- 支持将可选外部 Emby 服务器的观看历史、续播进度与收藏状态一键同步导入至内置 VelaCinema（`GET /api/v1/media/emby/users`、`POST /api/v1/media/emby/sync-watch`）。

---

## [1.5.1] - 2026-12-02

### 优化与修复
- 磁盘文件被移除后即时隐藏软缺失条目，新增 Linux 实时 `inotify` 目录变更监听与快速磁盘对账接口（`POST /api/v1/media/reconcile`）。

---

## [1.5.0] - 2026-12-02

### 新增功能
- **统一 10 MiB 滚动日志中心**：新增 `internal/applog` 模块（2 MiB 分段滚动落盘 + 5000 条内存热缓存）与日志接口（`GET/DELETE /api/v1/logs`、`GET /api/v1/logs/download`），支持按模块、级别与关键词实时检索导出。
- 支持在 Web 端实时展示媒体库扫描与元数据刮削进度。

---

## [1.4.0] - 2026-12-02

### 新增功能
- **多源元数据与艺术图增强**：新增 **Bangumi**（`internal/bangumi`）与 **Fanart.tv**（`internal/fanart`）多源刮削，支持 ClearLogo、多源海报、本地图片副文件下载与纯 Go 缩略图生成。
- **统一代理支持**：新增 `internal/netutil`，为 M-Team、豆瓣、TMDB、Bangumi、Fanart、AI 等全部外部客户端提供统一 HTTP/HTTPS/SOCKS5/SOCKS5h 代理支持与日志凭据脱敏。

---

## [1.3.5] - 2026-12-02

### 优化与修复
- 当媒体条目缺少在线或本地海报时，自动使用 FFmpeg 提取视频关键帧并缓存为兜底缩略图。

---

## [1.3.4] - 2026-12-02

### 优化与修复
- 优化内置播放器连续剧自动连播体验，新增可切换的下一集播放提示。

---

## [1.3.3] - 2026-12-01

### 新增功能与修复
- 新增 **VelaPlay 双向生态集成接口**（`/api/health`、`/api/velaplay/watch-status`、`/api/velaplay/download/search`、`/api/velaplay/queue`），并修复剧集自动连播逻辑。

---

## [1.3.2] - 2026-12-01

### 体验重构与缺陷修复
- 默认关闭外部 Emby 集成（`emby.enabled: false`），将控制台全面独立为 VelaBox / VelaCinema 媒体中心体验。
- 集中修复磁盘空间守卫演练状态、Remux 字幕与进度偏移、qB v5 状态过滤、在线更新轮询与未保存 M-Team 连通测试等多项端到端闭环问题。

---

## [1.3.1] - 2026-12-01

### 性能优化
- 支持共享媒体根目录自动分区归类，并使用 SQLite CTE 显著加速智能合集查询性能。

---

## [1.3.0] - 2026-12-01

### 重大里程碑
- **内置 VelaCinema 家庭影院（`internal/media` & `internal/transcode`）**：无需外部 Emby 即可独立完成媒体库扫描、刮削、Direct Play / Live fMP4 Remux / FFmpeg HLS 播放、外挂/内封字幕、多家庭档案与智能合集。
- **内置只读 WebDAV（`internal/webdav`）**：新增 RFC 4918 只读 `/webdav/` 挂载服务，默认 Fail-Closed 鉴权，直接兼容 Infuse、VidHub、Apple TV、Kodi 与 VLC。
- **96% 磁盘空间守卫（`internal/storage`）**：新增 5 级渐进清理梯队、迟滞释放水位、硬链感知清理与满盘熔断保护。

---

## [1.2.1] - 2026-11-29

### 优化与修复
- 增强整理与 AI 解析引擎对多季短剧合集、纯集数命名兜底与媒体类型自动推断的支持。

---

## [1.2.0] - 2026-11-28

### 新增功能
- **Fail-Closed 在线更新器（`internal/updater`）**：新增官方版本清单检查、SHA-256 完整性校验、可执行文件冒烟自检、活动任务感知提示与 Web 控制台升级界面。

---

## [1.1.2] - 2026-11-28

### 优化与修复
- 为媒体整理失败任务增加指数退避重试上限，阻止永久性冲突死循环，并在 Web 端提供人工重试与忽略控制。

---

## [1.1.1] - 2026-11-27

### 新增功能
- 支持订阅下载自动认领并升级已存在的同哈希 qBittorrent 刷流种子（兼容 qB v4/v5）。
- 新增订阅详情面板、海报代理以及交互式候选种子预览与手动选种下载功能。

---

## [1.0.0] - 2026-11-22

### 初始发布
- 发布纯 Go 单二进制家庭 NAS 影音自动化服务 **VelaBox**，包含：
  - M-Team API v2 搜索、大包 RSS 聚合与智能刷流引擎。
  - qBittorrent 下载分类规划、种子同步与自动删种规则。
  - 豆瓣同步、影视追更订阅与完成归档。
  - OpenAI 兼容大模型 + TMDB 媒体识别与硬链接整理（含 Dry-Run 演练、隔离区与一致性备份）。
  - Emby 媒体库同步、AI 全库缺集体检、未识别文件归位、订阅准确度体检与无 Tag 教育资源按标题整理。
  - 内嵌离线中文 Web 控制台与 VelaBox 品牌等轴测图标资产。
