# 贡献指南 (Contributing to VelaBox)

感谢你对 **VelaBox** 的关注与支持！无论是修复 Bug、优化性能、完善文档还是提出新功能想法，我们都非常欢迎。参与贡献前请先阅读并遵守我们的 [行为准则 (Code of Conduct)](./CODE_OF_CONDUCT.md)。

---

## 开发环境准备 (Prerequisites)

| 工具 | 最低版本要求 | 说明 |
| --- | --- | --- |
| **Go** | `1.26+` | 纯 Go 编译（`CGO_ENABLED=0`），与 `go.mod` 保持一致 |
| **Node.js** | `22+` | 用于 `internal/server/ui_test.go` 校验内嵌离线 Web UI（`index.html`）的 JS 语法与 DOM 完整性 |
| **FFmpeg / FFprobe** | 可选 | 本地运行测试 Live fMP4 Remux、HLS 转码、内封字幕提取与视频帧抽帧功能时需要 |
| **Docker / Buildx** | 可选 | 本地验证容器镜像或多架构镜像（`linux/amd64`, `linux/arm64`）构建 |

---

## 获取源码与本地验证

```bash
git clone https://github.com/velacloud-app/VelaBox.git
cd VelaBox

# 静态检查
go vet ./...

# 运行全量单元测试（含竞态检测与内嵌前端测试）
go test -race -count=1 ./...

# 编译静态二进制
make build

# 使用示例配置启动本地调试实例
make run CONFIG=./configs/config.example.yaml
```

> CI（[`.github/workflows/ci.yml`](./.github/workflows/ci.yml)）会对每个 PR 自动执行 `go vet ./...`、`go test -race -count=1 ./...`、双架构静态编译（`linux/amd64` & `linux/arm64`）与 Docker 镜像构建验证。

---

## 代码风格与工程约束

1. **Go 代码规范**：
   - 提交前运行 `gofmt`（或 `goimports`）保持标准格式。
   - 保持纯 Go 无 CGO 依赖（`CGO_ENABLED=0`），新增第三方 Go 模块前请先评估必要性与开源协议兼容性（须与 MIT 兼容，并同步更新 [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md)）。
   - 配置读取统一使用 `cfgMgr.ReadOnly()`（无锁只读快照）或 `cfgMgr.Get()`（深拷贝），禁止修改 `ReadOnly()` 返回的指针及其内部切片。
2. **内嵌离线 Web UI（`internal/server/ui/index.html`）**：
   - 严禁引入任何外部 CDN 脚本、样式或远程字体链接，确保纯内网 NAS 离线可用。
   - 保持 HTML 元素 `id` 唯一并通过 `internal/server/ui_test.go` 的全部回归检查。
3. **配置 Schema 同步**：
   - 凡在 `internal/config/config.go` 中新增、修改或删除配置字段，请同步更新 [`configs/config.example.yaml`](./configs/config.example.yaml) 与 [`README.md`](./README.md)，并确保 `TestConfigExampleYAMLMatchesSchema` 严格校验通过。
4. **测试隔离与零隐私原则**：
   - 单元测试必须完全离线可重复，使用 `t.TempDir()` 与 `httptest.NewServer` 模拟外部服务，禁止依赖真实外网站点或个人环境。
   - 严禁在代码、测试、注释、日志示例或提交历史中写入真实 NAS IP、私有域名、API Key、Cookie 或密码。

---

## 提交规范 (Commit Conventions)

推荐使用 [Conventional Commits](https://www.conventionalcommits.org/) 格式，清晰表达变更范围与意图：

```text
<type>(<scope>): <concise summary>
```

常见类型：
- `feat`: 新增功能（例如 `feat(media): add custom library path support`）
- `fix`: 修复缺陷（例如 `fix(webdav): reject malformed percent-encoded path segments`）
- `perf`: 性能优化（例如 `perf(store): batch upsert scanned media files`）
- `refactor`: 代码重构（无行为变更）
- `test`: 补充或改进测试
- `docs`: 文档与配置示例更新
- `chore`: 构建脚本、CI 或依赖维护

---

## Pull Request 流程

1. Fork 本仓库并从 `main` 分支切出主题分支（如 `fix/webdav-etag` 或 `feat/subtitle-offset`）。
2. 保持单个 PR 聚焦于一个明确的问题或特性，避免混入无关格式化或版本文件改动（版本号一般由维护者在发版时统一协调递增）。
3. 为新增逻辑或 Bug 修复补充对应的单元测试，并在本地完整通过 `go vet ./...` 与 `go test -race -count=1 ./...`。
4. 按 [`.github/PULL_REQUEST_TEMPLATE.md`](./.github/PULL_REQUEST_TEMPLATE.md) 填写变更说明、测试结果与安全检查清单后发起 PR。

如果你对某个较大改动拿不准实现方向，欢迎先开一个 [Feature Request](https://github.com/velacloud-app/VelaBox/issues/new/choose) 讨论方案，避免重复返工。
