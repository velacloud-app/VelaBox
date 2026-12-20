# VelaBox 开发与协作规范 (AGENTS.md)

本文件面向人类贡献者与 AI 编程助手，约定了 VelaBox 开源仓库的品牌命名、架构边界、代码风格、安全底线、验证命令与版本同步规则。

## 1. 品牌与命名体系

本项目归属于 **VelaCloud** 工作室产品矩阵，统一遵循 **「工作室 → 母名旗舰 + `Vela + 场景词` 衍生工具」** 的命名模式：

- **工作室**：**VelaCloud**（`VelaCloud Infrastructure LLC`，官网 `velacloud.app`）。
- **旗舰产品**：**Vela**（保持纯粹 4 字母母名，不添加 `VPN` / `Proxy` / `Link` 等后缀；面向 macOS / iOS / iPadOS 的原生规则分流网络客户端）。
- **本产品**：**VelaBox**（`Vela + Box`，面向家庭 NAS 的纯 Go 单二进制影音自动化与内置媒体中心服务，MIT 协议开源）。
- **内置与生态术语**：内置家庭影院模块统一命名为 **VelaCinema**；对外联动播放器兼容接口命名为 **VelaPlay**（`/api/velaplay/*`）。

## 2. 技术栈与架构约定

- **Go 模块与入口**：模块名为 `velabox`（Go `1.26+`，`CGO_ENABLED=0`），入口位于 `cmd/velabox/`，核心包位于 `internal/`：
  - 媒体与影院：`media`、`transcode`、`webdav`、`storage`
  - 刮削与识别：`ai`、`bangumi`、`douban`、`fanart`、`organizer`
  - 下载与刷流：`brush`、`download`、`mteam`、`qb`、`subscribe`
  - 兼容与基础设施：`applog`、`config`、`emby`、`embyaudit`、`model`、`netutil`、`scheduler`、`server`、`store`、`updater`
- **前端与视觉风格**：离线内嵌 Web UI 位于 `internal/server/ui/index.html`（通过 `//go:embed` 编译进单二进制，零外部 CDN），默认采用 `Vela · 海青` 色板（深海蓝 `#123747` + 海青 `#26B8AB`），并支持 Rosé Pine 与 Catppuccin 明暗主题切换。
- **配置与存储**：默认 YAML 配置为 `config.yaml`（示例文件 `configs/config.example.yaml` 须与 `internal/config/config.go` 的 schema 严格对齐，受 `TestConfigExampleYAMLMatchesSchema` 保护）；持久化数据库采用纯 Go SQLite（`modernc.org/sqlite`，WAL 模式）`velabox.db`。
- **环境变量命名**：新增配置项与测试统一使用 `VelaBox` / `VELABOX_*` 前缀（仅在运行时保留 `NASTOOL_CONFIG` / `NASTOOL_DATA_DIR` 等历史向后兼容读取，禁止在新代码中引入旧名称）。

## 3. 安全与隐私边界

- **零隐私泄漏**：严禁在源码、测试、日志、示例配置或文档中提交真实 NAS IP、主机名、局域网/公网域名、站点 API Key、qBittorrent/Emby 凭据、豆瓣 Cookie、Frodo 密钥或 AI/TMDB/Fanart 密钥。
- **凭据脱敏与隔离**：`GET /api/v1/config` 返回的敏感字段一律脱敏为 `***`；由环境变量注入的密钥仅在内存中生效，修改配置保存时不得回写明文到磁盘。
- **高危路径保护**：
  - `DELETE` 等破坏性接口严格仅接受请求头鉴权（`X-API-Key` / `Authorization: Bearer`），不得放行 URL Query 凭据。
  - 状态变更与在线更新路由须保持 CSRF 同源（`Origin` / `Sec-Fetch-Site`）校验。
  - WebDAV 默认维持只读与 Fail-Closed（`webdav_allow_anonymous: false`），媒体删除须始终校验路径沙箱、活跃播放状态与 `keep_forever` 锁。
- **测试隔离**：单元测试禁止发起真实外部网络请求，涉及第三方 API（M-Team、qB、豆瓣、TMDB、Bangumi、Fanart、AI、Emby、更新源）须通过 `httptest.NewServer` 或注入接口模拟。

## 4. 常用验证与构建命令

修改代码后提交前，请确保以下命令全部通过（运行内嵌 UI 测试需安装 Node.js `22+`）：

```sh
go vet ./...
go test -race -count=1 ./...
make build
```

## 5. 版本号管理规则

用户可见版本以根目录 `version.json`（纯语义化版本号，不含 `v` 前缀，如 `"1.6.1"`）为唯一基准。调整版本时必须同步更新以下位置（严禁篡改历史变更记录）：

1. `version.json`
2. `cmd/velabox/main.go` 中的默认 `var version = "v<version>"`
3. `internal/server/ui/index.html` 中的页面初始 `<span id="version-badge">v<version></span>` 与兜底 `'v<version>'`
4. `CHANGELOG.md` 中新增对应版本条目
5. 发布打 Tag 或通过 `make build VERSION=v<version>` 构建时保持与 `version.json` 一致

**递增策略**（统一遵循三段式语义化版本 `MAJOR.MINOR.PATCH`）：
- **日常修复与小改动（PATCH +1）**：常规 Bug 修复、小幅体验优化或配置调整递增第 3 位（如 `1.6.1` → `1.6.2`）；纯说明文档改动不触发版本号递增。
- **重要新能力或架构升级（MINOR +1，PATCH 归零）**：涉及新增核心模块、存储/协议级重构或 Web UI 重大改版时递增第 2 位并将第 3 位归零（如 `1.5.5` → `1.6.0`）。
- **主版本升级（MAJOR +1，后两位归零）**：仅在发生不兼容架构升级或正式主版本发布时递增第 1 位。
