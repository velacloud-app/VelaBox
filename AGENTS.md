# VelaBox 开发与协作规范 (AGENTS.md)

## 1. 品牌与命名体系

本项目归属于 **VelaCloud** 工作室产品矩阵，统一遵循 **「工作室 → 母名旗舰 + `Vela + 场景词` 衍生工具」** 的命名模式：

- **工作室**：**VelaCloud**（`VelaCloud Infrastructure LLC`，官网 `velacloud.app`）。
- **旗舰产品**：**Vela**（保持纯粹 4 字母母名，不添加 `VPN` / `Proxy` / `Link` 等后缀；macOS / iOS / iPadOS 原生规则分流客户端）。
- **本产品**：**VelaBox**（`Vela + Box`，家庭 NAS 纯 Go 单二进制影音自动化服务，MIT 协议开源）。
- **其他衍生工具**：同工作区下采用 `Vela + 短英文场景词` 命名（如 `VelaTap`、`VelaTerm`，以及后续 `VelaNote`、`VelaLog`、`VelaBook` 等）。

## 2. 技术栈与命名约定

- **Go 模块与入口**：模块名为 `velabox`（Go 1.26，`CGO_ENABLED=0`），入口位于 `cmd/velabox/`，核心包位于 `internal/`（`ai`、`brush`、`config`、`douban`、`download`、`emby`、`embyaudit`、`model`、`mteam`、`organizer`、`qb`、`scheduler`、`server`、`store`、`subscribe`）。
- **前端与视觉风格**：离线内嵌 Web UI 位于 `internal/server/ui/index.html`（通过 `//go:embed` 编译进单二进制，零外部 CDN），沿用 Vela 桌面端双色帆标（深海蓝 `#123747` + 海青 `#26B8AB`）与默认 `Vela · 海青` 色板。
- **配置与存储**：默认配置 `config.yaml`、SQLite（纯 Go WAL 模式）`velabox.db`；环境变量优先 `VELABOX_CONFIG` / `VELABOX_DATA_DIR`（运行时保留 `NASTOOL_CONFIG` / `NASTOOL_DATA_DIR` 与浏览器 `localStorage` 旧键名向后兼容，新增代码与测试统一使用 `VelaBox` / `VELABOX`）。
- **安全边界**：API 返回配置时敏感凭据一律脱敏为 `***`，严禁在日志、文档或公开源码中提交真实 NAS IP、站点 API Key、qBittorrent/Emby 凭据、豆瓣 Cookie 或 AI/TMDB 密钥。

## 3. 常用验证与构建命令

```sh
go vet ./...
go test -race -count=1 ./...
make build
```

## 4. 版本号管理规则

用户可见版本以根目录 `version.json`（纯语义化版本号，不含 `v` 前缀，如 `"1.0.0"`）为唯一基准。调整版本时必须同步更新以下位置（严禁篡改历史变更记录）：

1. `version.json`
2. `cmd/velabox/main.go` 中的默认 `var version = "v<version>"`
3. `internal/server/ui/index.html` 中的页面初始 `<span id="version-badge">v<version></span>` 与兜底 `'v<version>'`
4. 发布打 Tag 或通过 `make build VERSION=v<version>` 构建时保持与 `version.json` 一致

**递增策略**（全系统一三段式 `MAJOR.MINOR.PATCH`）：
- **日常代码变更**：每次有代码变更，交付或提交前**自行将小版本（第 3 位）`+1`**（例如 `1.0.0` → `1.0.1`），无需等待提醒；同一次任务的多处改动合并递增一次，纯文档/规范改动不触发递增。
- **大变更**：涉及核心模块新增、架构/存储结构级重构、Web UI 重大改版或跨模块重要能力升级时，将**中间版本号（第 2 位）`+1` 并将小版本归零**（例如 `1.0.5` → `1.1.0`）。
- **生产落地**：**仅当用户明确提出「生产落地」时**，将**第一位主版本号 `+1` 并将后两位归零**（例如 `1.2.4` → `2.0.0`）；未收到该指令前严禁自行递增第一位。
