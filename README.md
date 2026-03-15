# llm-api-with-oauth

这版在 v2 基础上新增了“导入官方产物 / 默认落盘文件”模式：

- Codex / ChatGPT：优先探测 CODEX_HOME/auth.json，默认是 ~/.codex/auth.json
- Claude：优先探测 ~/.claude/.credentials.json；macOS 还会尝试读取 Keychain 中的 Claude Code-credentials / Claude Code
- Antigravity：优先探测 ~/.config/opencode/antigravity-accounts.json（这是社区插件产物，不是 Google 官方公开产物）

如果默认位置没有、也没有用户配置路径，再回落到原来的 OAuth/手动导入流程。

## 新接口

- GET /v1/providers/{provider}/import/defaults
- POST /v1/providers/{provider}/import/scan

## 示例

```bash
go run . --config ./config.example.json
curl http://127.0.0.1:8787/v1/providers/codex/import/defaults
curl -X POST http://127.0.0.1:8787/v1/providers/codex/import/scan
```
