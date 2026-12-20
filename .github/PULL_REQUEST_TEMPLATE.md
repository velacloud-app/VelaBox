## 变更摘要 / Summary

<!-- 请简明说明本次 PR 解决的问题、实现的功能或优化点 -->

## 关联 Issue / Related Issues

<!-- 例如：Closes #123 -->

## 变更类型 / Type of Change

- [ ] Bug 修复 (`fix`)
- [ ] 新功能 (`feat`)
- [ ] 性能优化 (`perf`)
- [ ] 重构 (`refactor`)
- [ ] 文档或配置示例更新 (`docs`)
- [ ] 测试或 CI 改进 (`test` / `chore`)

## 验证与测试 / Verification

请勾选已在本地运行并通过的校验项：

- [ ] `go vet ./...`
- [ ] `go test -race -count=1 ./...`（包含 `internal/server/ui_test.go` 及 `TestConfigExampleYAMLMatchesSchema`）
- [ ] `make build`

<!-- 如有额外的手动验证步骤、性能对比数据或界面截图，可补充在下方 -->

## 安全与规范检查清单 / Checklist

- [ ] 确认未提交任何真实 NAS IP、私有域名、API Key、Cookie、密码或本地数据库/构建临时文件
- [ ] 若改动了 `internal/config/config.go`，已同步更新 `configs/config.example.yaml` 与 `README.md`
- [ ] 若改动了内嵌 Web UI（`internal/server/ui/index.html`），确认未引入外部 CDN 依赖
- [ ] 新增代码已补充离线可重复的单元测试，且遵循 `gofmt` 与项目命名规范
