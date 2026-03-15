# oauth-token-router-v2

这个版本不依赖本机安装 `codex` / `opencode` / `claude` CLI。

它提供三条通道：

- `codex`：直接浏览器 OAuth（PKCE）-> 写 token 到本地 JSON -> 多账号轮转
- `antigravity`：直接 Google OAuth -> Antigravity 请求格式 -> 多账号轮转
- `claude`：只做手动 token 导入，不承诺自动订阅 OAuth

## 现实边界

### 1. Codex / ChatGPT
可以做到“**不安装 Codex CLI，也能浏览器登录并把 token 写文件**”，但是仍然需要当前可用的 OAuth client metadata。
所以你需要自己在环境变量或配置里提供：

- `CODEX_CLIENT_ID`

默认请求面向：

- `https://auth.openai.com/oauth/authorize`
- `https://auth.openai.com/oauth/token`
- `https://chatgpt.com/backend-api/codex`

### 2. Google Antigravity
这版参考的是当前社区主流插件的结构，但仍需要：

- `ANTIGRAVITY_CLIENT_ID`
- `ANTIGRAVITY_CLIENT_SECRET`

默认模型调用面向：

- `https://cloudcode-pa.googleapis.com/v1internal:generateContent`

### 3. Claude
官方政策风险最高，所以这里只保留“手动导入 token 文件 / setup-token 衍生 token”的入口，不做自动订阅桥接。

## 快速开始

先生成示例配置：

```bash
go run . --write-sample-config config.example.json
```

设置环境变量：

```bash
export CODEX_CLIENT_ID="your-current-codex-oauth-client-id"
export ANTIGRAVITY_CLIENT_ID="your-google-oauth-client-id"
export ANTIGRAVITY_CLIENT_SECRET="your-google-oauth-client-secret"
```

启动：

```bash
go run . --config ./config.example.json
```

## 主要接口

### 启动 OAuth

```bash
curl -X POST http://127.0.0.1:8787/v1/providers/codex/oauth/start   -H 'content-type: application/json'   -d '{"account_id":"codex-main"}'
```

```bash
curl -X POST http://127.0.0.1:8787/v1/providers/antigravity/oauth/start   -H 'content-type: application/json'   -d '{"account_id":"google-main","project_id":"my-project-id"}'
```

### 手动完成 OAuth

```bash
curl -X POST http://127.0.0.1:8787/v1/providers/codex/oauth/finish   -H 'content-type: application/json'   -d '{"input":"http://127.0.0.1:8787/oauth/callback/codex?code=...&state=..."}'
```

### 导入手动 token

```bash
curl -X POST http://127.0.0.1:8787/v1/accounts/import   -H 'content-type: application/json'   -d '{
    "provider":"claude",
    "account_id":"claude-1",
    "label":"manual",
    "token":{
      "access_token":"TOKEN",
      "refresh_token":"",
      "expires_at":"2030-01-01T00:00:00Z"
    }
  }'
```

### 查看账号和用量

```bash
curl http://127.0.0.1:8787/v1/providers/codex/accounts
curl http://127.0.0.1:8787/v1/providers/codex/accounts/codex-main/usage
```

### 选择下一个可用账号

```bash
curl -X POST http://127.0.0.1:8787/v1/providers/codex/select
```

### 调用 Codex 风格上游

```bash
curl -X POST http://127.0.0.1:8787/v1/providers/codex/invoke   -H 'content-type: application/json'   -d '{
    "path":"/responses",
    "body":{
      "model":"gpt-5",
      "input":"Say hello"
    }
  }'
```

### 调用 Antigravity generateContent

```bash
curl -X POST http://127.0.0.1:8787/v1/providers/antigravity/invoke   -H 'content-type: application/json'   -d '{
    "model":"claude-sonnet-4-6",
    "project_id":"my-project-id",
    "body":{
      "request":{
        "contents":[
          {"role":"user","parts":[{"text":"Hello"}]}
        ],
        "generationConfig":{"maxOutputTokens":256}
      }
    }
  }'
```
