# 安全策略 (Security Policy)

## 支持的版本 (Supported Versions)

VelaBox 遵循语义化版本规范，仅对当前最新的次版本分支提供主动安全修复：

| 版本分支 | 安全支持状态 |
| --- | --- |
| `1.6.x` | :white_check_mark: 积极维护与安全修复 |
| `< 1.6.0` | :x: 不再维护，请升级至最新 `1.6.x` 版本 |

---

## 私密报告安全漏洞 (Reporting a Vulnerability)

如果您在 VelaBox 中发现了安全漏洞，**请勿通过公开 GitHub Issue、Discussion 或 Pull Request 披露细节**。请通过以下任一私密渠道联系我们：

1. **GitHub Security Advisories（推荐）**：直接前往 [提交私密安全报告](https://github.com/velacloud-app/VelaBox/security/advisories/new)。
2. **安全响应邮箱**：发送加密或纯文本说明至 **[support@velacloud.app](mailto:support@velacloud.app)**（邮件主题请注明 `[VelaBox Security]`）。

### 报告中请尽量包含

- 受影响的 VelaBox 版本、运行环境（Docker / 裸机二进制 / OS 与架构）。
- 漏洞类型、复现步骤与最小验证请求（PoC）。
- 潜在影响评估（如越权读/删、认证绕过、路径穿越、SSRF 等）及修复建议（如有）。

### 响应时间承诺

- 我们通常会在 **72 小时内** 确认收到您的报告。
- 在评估和修复期间，我们将与您保持进度同步，并在发布修复版本后与您协商负责任的公开披露时间与致谢方式。

---

## 自托管威胁模型与安全加固指南 (Self-Hosting Threat Model)

VelaBox 设计为运行在家庭 NAS 上的单二进制服务，可管理下载器、整理媒体文件并直接删除本地影音文件。在非完全隔离的家庭局域网之外运行时，请务必遵循以下安全边界：

### 1. 可信局域网 vs. 反向代理与公网暴露

- **默认免鉴权仅限可信局域网**：当 `server.api_key`（及 `VELABOX_API_KEY`）为空时，API 与控制台默认免鉴权，仅适用于您完全信任的私有家庭局域网。
- **对外暴露前必须启用 API Key**：在通过端口映射、反向代理（Caddy / Nginx / Traefik）、内网穿透或多人共享网络暴露 `3000` 端口前，**务必**设置高强度随机密钥（推荐通过环境变量 `VELABOX_API_KEY` 注入，避免落盘明文）。
- **强制启用 HTTPS**：反向代理对外暴露时请终止 TLS 证书并转发 `X-Forwarded-Proto: https`，防止请求头 `X-API-Key` / `Authorization` 或 WebDAV Basic Auth 凭据在明文链路中被窃听。

### 2. API 鉴权、CSRF 同源保护与破坏性操作限制

- **恒定时间比对与请求头鉴权**：配置 `server.api_key` 后，`/api/*` 路由采用恒定时间比对校验 `X-API-Key` 或 `Authorization: Bearer <key>`。
- **CSRF 同源保护**：状态变更与在线更新路由校验浏览器请求头 `Origin` 与 `Sec-Fetch-Site`，阻止恶意第三方网页诱导已登录局域网浏览器发起跨站修改请求。
- **破坏性 `DELETE` 接口严格 Header-Only 鉴权**：删除媒体、清空日志、删除订阅或刷流任务等 `DELETE` 接口拒绝 URL 查询参数（如 `?apikey=`）传参，仅接受请求头鉴权，避免密钥残留在反向代理日志、浏览器历史或 `Referer` 头中。
- **媒体流短期作用域签名 Token**：视频 Direct Play、Remux、HLS 切片、字幕、海报与 M3U 播放列表使用由服务签发的资源级短期 HMAC Token，客户端无需在播放 URL 中暴露主 API Key。

### 3. 只读 WebDAV（`/webdav/`）默认 Fail-Closed

- `media.webdav_allow_anonymous` 默认值为 `false`（故障封闭策略）。
- 若未配置 `media.webdav_username` / `media.webdav_password` 且未设置 `server.api_key`，`/webdav/` 会拒绝所有请求并返回 `401 Unauthorized`。
- WebDAV 服务严格限定为只读方法（`OPTIONS` / `PROPFIND` / `GET` / `HEAD`），对 `PUT` / `DELETE` / `MKCOL` / `MOVE` 等写入方法一律返回 `405 Method Not Allowed`，并内置路径穿越拦截与符号链接白名单校验（禁止软链逃逸出已配置媒体库根目录或进入 `DataDir`）。

### 4. 破坏性媒体删除接口（`DELETE /api/v1/media/*`）安全边界

- **目录沙箱校验**：仅允许删除严格位于已配置媒体库根目录内的媒体文件及其同名前缀副文件（字幕 / NFO / 海报）与随后变空的受管目录，严禁触碰 `DataDir`、配置目录或任意库外路径（越界返回 `403 Forbidden`）。
- **永不清理锁与活跃流保护**：带有 `keep_forever` 锁定的条目（含所属剧集/季/子集层级）默认拒绝删除（返回 `423 Locked`）；正在进行 Direct Play、HLS 或 WebDAV 播放的文件默认拒绝删除（返回 `409 Conflict`），防止误删正在观看或珍藏的媒体。
- **整理记录留痕**：删除媒体不会破坏 `organized_sources` 去重保护与审计日志。

### 5. 可选外部更新检查（`auto_update`）

- **透明外联说明**：默认配置下 `auto_update.enabled: true` 会定期向 `https://download.velacloud.app/velabox/latest.json` 发起只读 GET 请求检查新版本元数据；`auto_update.auto_apply` 默认为 `false`，不会自动下载或重启服务。
- **Fail-Closed 安全校验**：执行在线升级时强制校验 HTTPS 清单、平台资产 SHA-256 哈希、文件写权限以及新二进制 `-version` 冒烟自检；若运行在 Docker 容器中或非本机监听且未配置 `server.api_key`，默认禁止通过 Web 接口触发二进制自更新。
- **完全离线禁用**：如处于完全离线或零外联审计环境，请在 `config.yaml` 中设置 `auto_update.enabled: false`，或通过 `VELABOX_UPDATE_URL` / `auto_update.feed_url` 指向内网私有更新清单。

### 6. 凭据脱敏与环境变量隔离

- `GET /api/v1/config` 对所有密钥与密码字段一律脱敏返回 `***`；客户端原样回传 `***` 时自动保留原值而不覆盖。
- 通过环境变量（`VELABOX_API_KEY`、`MTEAM_API_KEY`、`EMBY_API_KEY`、`AI_API_KEY`、`TMDB_API_KEY`、`FANART_API_KEY`、`DOUBAN_FRODO_API_KEY`、`DOUBAN_FRODO_API_SECRET`、`DOUBAN_FRODO_REFERER`）注入的密钥仅保存在运行时内存中，不会在保存配置时以明文写回磁盘 `config.yaml`。
