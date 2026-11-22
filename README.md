<p align="center">
  <img src="./branding/velabox-icon.svg" alt="VelaBox Logo" width="96" height="96" />
</p>

# VelaBox

`VelaBox` 是面向家庭 NAS 影音自动化场景的轻量级 Go 单二进制服务，采用 Vela 设计语言内嵌离线中文 Web 控制台（支持 Rosé Pine / Vela 海青 / Catppuccin 主题与明暗切换）、SQLite 持久化存储与完整 REST API，低内存占用、无 Python 运行时依赖，原生适配 `linux/amd64` 与 `linux/arm64`（群晖、威联通、Unraid、飞牛、树莓派、ARM NAS 等）。

## 核心功能一览

1. **M-Team 搜索、大包 RSS 与智能刷流引擎**
   - 原生对接 M-Team API v2（`x-api-key`、`genDlToken` 临时下载链解析），支持关键词/分类搜索及一键推送至 qBittorrent。
   - 内置限免大包聚合列表与标准 RSS 输出接口（`/api/v1/mteam/large-packs/rss`），可直接被外部下载器或刷流任务订阅。
   - 刷流任务支持限免/双免/排 H&R/体积区间筛选、大包按比例拆包（Fraction Download）、限免到期自动降速或删种，并保护订阅种子防误删。

2. **qBittorrent 下载全生命周期管理**
   - 按媒体类型（电影/剧集/动漫/刷流）自动规划 qBittorrent 分类、标签、保存路径与限速/做种策略。
   - 定时同步 qB 种子进度与状态入 SQLite，支持 Web 端直接暂停、继续、重检、删种/删文件，以及基于做种时长、分享率与不活跃时长的自动删种规则。

3. **豆瓣同步与影视自动订阅追更**
   - 支持豆瓣用户「想看 / 在看 / 看过」同步（轻量 RSS 模式与完整 Cookie 模式），并支持关键词搜索豆瓣条目一键加入订阅。
   - 自动按季/集追踪缺失剧集，定时检索 M-Team 候选种子、按清晰度/质量/正则/Free 优先级过滤并自动提交下载。

4. **Emby 媒体库同步、AI 全库体检与教育资源整理**
   - 定时拉取 Emby 媒体库清单与电影/剧集/集数/Tag 索引到本地数据库，为订阅去重与目录命名对齐提供上下文。
   - **AI 全库体检分析**：结合 TMDB 与 AI 自动分析每部剧集缺失的季/集，并在 M-Team（馒头）预检可用候选种子，由用户按需确认一键补全（订阅追更 / 立即搜种 / 选种下载 / 暂不补充）。
   - **无 Tag 教育资源按标题单独整理**：自动识别 Emby 中缺少 Tag 的教育/课程/启蒙资源，按标准化标题与学科分类独立归组，支持一键批量写入 Emby Tag 与演练/执行按标题目录整理。
   - 媒体整理完成后自动调用 Emby API 触发库刷新，新片秒级可见。

5. **AI 大模型识别与安全媒体整理**
   - 支持规则解析 + OpenAI 兼容大模型（OpenAI / DeepSeek / Qwen / Ollama 等）+ TMDB 辅助识别复杂命名文件，支持 Web 端识别与目标路径预览。
   - 支持 qB 已完成自动入库、监控目录同步及 AI 校准整理；提供 **Dry-Run 演练模式**、二级分类、异常隔离目录与批量执行前 SQLite 一致性备份。

6. **单二进制离线 Web UI 与 REST API**
   - 所有静态页面通过 `//go:embed` 编译进单个二进制文件，零外部 CDN 依赖，完全支持纯内网 NAS 离线访问。
   - 提供统一 JSON 响应格式、可选 API Key 鉴权与敏感配置密钥脱敏保存机制。

---

## 目录与架构概览

```text
.
├── branding/                  # 品牌矢量与图标资产（velabox-icon / logo / favicon）
├── cmd/velabox/               # 程序入口、调度器与模块装配
├── internal/
│   ├── ai/                    # OpenAI 兼容大模型与 TMDB 媒体识别 / 缺集分析
│   ├── brush/                 # 刷流规则、大包拆包与限免清理引擎
│   ├── config/                # YAML 配置加载、环境变量覆盖与原子持久化
│   ├── douban/                # 豆瓣用户 RSS / Cookie 同步与检索客户端
│   ├── download/              # qB 分类下载规划、状态同步与自动删种管理
│   ├── emby/                  # Emby API 客户端与媒体库索引同步
│   ├── embyaudit/             # AI 全库体检、缺集补全与无 Tag 教育资源整理
│   ├── model/                 # 统一领域模型定义
│   ├── mteam/                 # M-Team API v2 客户端与大包 RSS 生成
│   ├── organizer/             # AI 识别、硬链接/复制/移动整理与校准
│   ├── qb/                    # qBittorrent Web API v2 客户端与路径映射
│   ├── scheduler/             # 定时任务调度器
│   ├── server/                # REST API 路由、鉴权中间件与内嵌离线 Web UI
│   ├── store/                 # 纯 Go SQLite (WAL) 存储与一致性备份
│   └── subscribe/             # 影视订阅追更与候选种子筛选引擎
├── configs/config.example.yaml
├── Dockerfile                 # 多阶段静态编译 (golang:1.26-alpine -> alpine:3.21)
├── docker-compose.yml
├── Makefile
└── LICENSE                    # MIT License
```

---

## Docker 快速部署与硬链接卷规划

### 1. 同盘硬链接（Hardlink）目录规划（重要）

为了实现 **下载做种与 Emby 媒体库共存且不占双倍硬盘空间**，强烈建议在宿主机同一存储池下规划统一根路径 `/data`，并将整个 `/data` 作为**单一挂载卷**同时映射给 `velabox`、`qbittorrent` 和 `emby`：

```text
/data
├── downloads/
│   ├── movies/     # qB 电影下载目录
│   ├── tv/         # qB 剧集下载目录
│   ├── anime/      # qB 动漫下载目录
│   └── brush/      # qB 刷流目录（在 organizer.ignored_paths 中排除）
└── media/
    ├── movies/     # Emby 电影库目录
    ├── tv/         # Emby 剧集库目录
    ├── anime/      # Emby 动漫库目录
    └── unknown/    # 未识别暂存目录
```

> 若分别挂载 `/downloads` 和 `/media` 两个独立 Docker Volume，容器内内核会将其识别为不同挂载点，导致 `hardlink` 跨设备失败（`EXDEV`）。统一挂载 `- /data:/data` 即可彻底避免该问题。

### 2. 准备配置并启动

```bash
mkdir -p ./config
cp configs/config.example.yaml ./config/config.yaml
# 按需编辑 ./config/config.yaml 中的 M-Team / qBittorrent / Emby / AI 参数

docker compose up -d --build
```

启动后访问 `http://<NAS_IP>:3000` 即可打开中文控制台，健康检查地址为 `GET /healthz`。

### 3. 容器环境变量说明

| 变量名 | 默认值 | 说明 |
| --- | --- | --- |
| `TZ` | `Asia/Shanghai` | 容器时区 |
| `PUID` / `PGID` | `0` / `0` | 非 root 运行时的用户/组 ID（通过 `su-exec` 降权运行，推荐与 qB/Emby 一致，如 `1000`） |
| `UMASK` | `022` | 新建文件/目录权限掩码 |
| `VELABOX_CONFIG` | `/config/config.yaml` | 配置文件路径（兼容回退 `NASTOOL_CONFIG`） |
| `VELABOX_DATA_DIR` | `/config` | SQLite 数据库及备份目录（兼容回退 `NASTOOL_DATA_DIR`） |
| `MTEAM_API_KEY` | - | 可选，覆盖配置中的 `mteam.api_key` |
| `EMBY_API_KEY` | - | 可选，覆盖配置中的 `emby.api_key` |
| `AI_API_KEY` | - | 可选，覆盖配置中的 `ai.api_key` |
| `TMDB_API_KEY` | - | 可选，覆盖配置中的 `tmdb.api_key` |

---

## 本地构建与多架构镜像

```bash
# 运行全部单元测试（含竞态检测）
make test

# 本地编译静态二进制到 bin/velabox
make build

# 使用示例配置本地运行
make run CONFIG=./configs/config.example.yaml

# 构建本地 Docker 镜像
make docker-build IMAGE=velabox TAG=latest

# 构建并推送 amd64 + arm64 多架构镜像
make docker-buildx-multiarch IMAGE=your-registry/velabox TAG=v1.0.0
```

---

## REST API 概览

所有 JSON 接口统一返回格式：`{"code": 0, "message": "ok", "data": ...}`（异常时返回非零 `code` 与对应 HTTP 状态码）。

### 鉴权机制

- 当 `server.api_key` 为空时，接口免鉴权（适用于可信局域网）。
- 当 `server.api_key` 非空时：
  - 所有 `/api/v1/*` 接口须携带请求头 `X-API-Key: <key>` 或 `Authorization: Bearer <key>`。
  - `/healthz` 与 Web 页面 `/` 始终可访问。
  - `/api/v1/mteam/large-packs/rss` 额外支持通过查询参数 `?apikey=<key>` 鉴权，方便 RSS 客户端订阅。

### 端点列表

| 模块 | 方法与路径 | 说明 |
| --- | --- | --- |
| 基础 | `GET /healthz` · `GET /` | 健康检查 / 内嵌中文控制台 |
| 总览与配置 | `GET /api/v1/dashboard` · `GET/PUT /api/v1/config` | 全局汇总 / 脱敏读写配置（`***` 保留原密钥） |
| M-Team | `GET /api/v1/mteam/test` · `POST /api/v1/mteam/search` · `POST /api/v1/mteam/download` | 连通测试 / 搜种 / 解析下载链并推送至 qB |
| 大包 RSS | `GET /api/v1/mteam/large-packs` · `GET /api/v1/mteam/large-packs/rss` | 获取大包 JSON / 输出标准 RSS XML |
| 刷流 | `GET/POST /api/v1/brush/tasks` · `DELETE /api/v1/brush/tasks/{id}` · `POST /api/v1/brush/tasks/{id}/run` · `POST /api/v1/brush/clean` · `GET /api/v1/brush/torrents` | 刷流任务增删改查、手动运行、限免清理与种子记录 |
| qBittorrent | `GET /api/v1/qb/status` · `GET /api/v1/qb/torrents` · `GET /api/v1/qb/tasks` · `POST /api/v1/qb/download` · `POST /api/v1/qb/torrents/{hash}/{action}` · `POST /api/v1/qb/sync` · `POST /api/v1/qb/sync-categories` · `POST /api/v1/qb/auto-remove` | 下载状态、实时种子控制、同步、分类管理与自动删种 |
| 豆瓣与订阅 | `POST /api/v1/douban/sync` · `GET /api/v1/douban/search` · `GET/POST /api/v1/subscriptions` · `DELETE /api/v1/subscriptions/{id}` · `POST /api/v1/subscriptions/{id}/search` · `POST /api/v1/subscriptions/search-all` | 豆瓣同步搜索、订阅管理与单条/全量搜种 |
| Emby | `GET /api/v1/emby/status` · `GET /api/v1/emby/libraries` · `GET /api/v1/emby/items` · `POST /api/v1/emby/sync` · `POST /api/v1/emby/refresh` | 状态查询、媒体库、索引同步与全库刷新 |
| Emby AI 体检 | `GET /api/v1/emby/analysis` · `POST /api/v1/emby/analysis/run` · `POST /api/v1/emby/analysis/mteam-check` · `POST /api/v1/emby/analysis/supplement` · `POST /api/v1/emby/analysis/education/tag` · `POST /api/v1/emby/analysis/education/organize` | AI 全库缺集分析、馒头候选查种与确认补全、无 Tag 教育资源打标与按标题整理 |
| 整理与 AI | `POST /api/v1/organizer/analyze` · `POST /api/v1/organizer/sync-qb` · `POST /api/v1/organizer/sync-dirs` · `POST /api/v1/organizer/ai-organize` · `GET /api/v1/organizer/records` | AI 识别预览、qB 入库、目录同步、AI 校准与历史记录 |

---

## 开源协议

本项目基于 [MIT License](./LICENSE) 开源，归属于 [VelaCloud](https://velacloud.app) 工作室生态产品矩阵。

