# shou-openwebui2api

上海海洋大学定制版 Open WebUI 0.14.0 的 OpenAI 兼容反向代理。

- 自动完成统一身份认证 LDAP 登录（`POST /api/v1/auths/ldap`），维护并自动刷新 JWT
- 模拟官方网页端：后台维护 Socket.IO 网页会话（`user-join`）并附带浏览器同源头，满足上游“普通用户仅限通过平台网页使用”的限制
- 提供 OpenAI Chat Completions API（`/v1/chat/completions`，支持 SSE 流式、非流式、`stream_options.include_usage`、取消生成）
- 支持 OpenAI 原生 Function Calling：`tools` / `tool_choice` / `parallel_tool_calls` / `response_format` 透传给上游，`tool_calls` 增量与 `finish_reason: "tool_calls"` 原样返回（流式与非流式均可，多轮 `role: "tool"` 消息同样透传）
- 支持上游 HTTP/SOCKS5 代理、可选访问 Token、可选多账号轮询
- 提供 Docker 镜像（linux/amd64 + linux/arm64 + linux/arm/v7）与 GitHub Release 二进制

## 工作原理

```
OpenAI 客户端 ──Bearer <可选 ACCESS_TOKEN>──> 本代理 ──Bearer <自动刷新的 LDAP JWT>──> https://chat.shou.edu.cn
                                                    │
                                                    ├─ POST /api/v1/auths/ldap   {"user":"<工号>","password":"<密码>"}
                                                    ├─ WSS  /ws/socket.io/       40{"token":JWT} → 42["user-join",{"auth":{"token":JWT}}]
                                                    ├─ GET  /api/models
                                                    └─ POST /api/chat/completions (无状态模式, SSE)
```

上游响应为 Open WebUI SSE：

```
data: {"choices":[{"delta":{"content":"..."}}]}
data: [DONE]
```

代理将其转换为标准 OpenAI SSE 块（`chat.completion.chunk`，含 `index`、`finish_reason`、`usage`），并支持按客户端 `stream_options.include_usage` 在末尾附加 usage 块。

### 网页会话模拟

上游网关对普通用户账号（role=user）的接口调用有额外校验，仅靠 `Authorization: Bearer <JWT>` 会返回 403：

- `{"detail":"普通用户仅限通过平台网页使用，请刷新页面或重新登录。"}`：请求必须同时携带 `Cookie: token=<JWT>` 以及同源标记（`Origin` / `Referer` / `Sec-Fetch-Site: same-origin` 之一），并带浏览器 `User-Agent`。
- `{"detail":"网页会话已断开，请刷新页面后重试。"}`：该 JWT 还必须在 `/ws/socket.io/?EIO=4&transport=websocket` 上有活跃的 Socket.IO 会话——连接后发送 `40{"token":"<JWT>"}`，收到 `40{"sid":...}` 后发送 `42["user-join",{"auth":{"token":"<JWT>"}}]`。

本代理用 Go 标准库实现了一个最小 WebSocket / Engine.IO 客户端（`ws.go`）：每次登录后为账号在后台建立该会话并自动重连（指数退避），JWT 刷新时重建会话；聊天请求会先等待会话就绪。所有发往上游的业务请求都会附带上述 Cookie 与浏览器同源头。对 OpenAI 客户端完全透明。

## 环境变量

| 变量 | 必填 | 默认 | 说明 |
|---|---|---|---|
| `UPSTREAM_BASE_URL` | 否 | `https://chat.shou.edu.cn` | Open WebUI 站点地址 |
| `LDAP_USER` | 是 | — | 统一身份认证工号（可用 `USER` / `LDAP_ID` 别名） |
| `LDAP_PASSWORD` | 是 | — | 统一身份认证密码（可用 `PASSWORD` 别名；支持逗号分隔多组实现轮询） |
| `ACCESS_TOKEN` | 否 | 空 | 客户端访问本代理所需 Bearer Token；为空则不鉴权 |
| `PROXY_URL` | 否 | 空 | 上游代理，如 `http://127.0.0.1:7890`、`socks5://user:pass@host:1080`；亦支持 `HTTP_PROXY` / `HTTPS_PROXY` |
| `LISTEN_ADDR` | 否 | `:8080` | 监听地址 |
| `LOGIN_TTL` | 否 | `30m` | JWT 缓存有效期，到期或 401 时自动重新登录 |
| `UPSTREAM_TIMEOUT` | 否 | `0` | 单次请求超时（`0` 表示不限制，适合长流式输出） |
| `LOG_LEVEL` | 否 | `info` | `debug` / `info` / `warn` / `error` |

多账号：将 `LDAP_USER` 和 `LDAP_PASSWORD` 用逗号分隔且数量一致，例如 `LDAP_USER=1001,1002`、`LDAP_PASSWORD=pwd1,pwd2`；请求按轮询分配，某个账号登录失败时自动尝试下一个。

## Docker 运行

```bash
docker run -d --name shou2api \
  -p 8080:8080 \
  -e LDAP_USER='你的工号' \
  -e LDAP_PASSWORD='你的密码' \
  -e ACCESS_TOKEN='sk-your-optional-token' \
  -e PROXY_URL='http://host.docker.internal:7890' \
  ghcr.io/forstnova-arknights/shou-openwebui2api:latest
```

`docker-compose.yml` 提供了等价配置。

如果所在网络直连 GHCR 较慢，可改用南京大学镜像源 `ghcr.nju.edu.cn/forstnova-arknights/shou-openwebui2api:latest`（同一镜像，仅换了域名；国内部分网络可用）。

## API

### `GET /health`

返回 `{"status":"ok"}`（不触发登录）。

### `GET /v1/models`

转换上游 `GET /api/models` 为 OpenAI 模型列表，返回 `{"object":"list","data":[{"id":"...","object":"model","created":...,"owned_by":"open-webui"}]}`。

上游模型对象兼容 `{"id":...}` 与 `{"name":...}` 两种形式；`owned_by` 等元信息一并透传。

### `POST /v1/chat/completions`

请求体遵循 OpenAI Chat Completions 格式：

```json
{
  "model": "deepseek-flash",
  "messages": [{"role": "user", "content": "你好"}],
  "stream": true,
  "temperature": 0.7,
  "max_tokens": 1024,
  "stream_options": {"include_usage": true}
}
```

- `stream: true`（默认）：返回 `text/event-stream`，格式与 OpenAI 一致，以 `data: [DONE]` 结束
- `stream: false`：累积上游 SSE 增量后返回标准 `chat.completion` JSON
- `temperature` / `top_p` / `max_tokens` / `stop` / `presence_penalty` / `frequency_penalty` / `seed` 映射到 Open WebUI `params`
- 本代理始终以无状态模式调用上游（不创建、不传递 `chat_id`）；多轮对话由客户端每次携带完整 `messages`。上游带 `chat_id` 的“已保存会话”模式改为通过 Socket.IO 推送，HTTP 响应只有 `null`，不适合纯 API 代理
- 上游的思考过程（`delta.reasoning`）以 DeepSeek 兼容的 `delta.reasoning_content` 字段单独输出，不会混入 `content`；非流式响应在 `message.reasoning_content` 中返回
- 原生 Function Calling：请求中的 `tools`、`tool_choice`、`parallel_tool_calls`、`response_format` 会原样转发给上游（上游 Open WebUI 本身接受 OpenAI 格式的 tools，并按 OpenAI 形状返回 `tool_calls` 增量）。流式响应里 `delta.tool_calls` 分片（`index` / `id` / `type` / `function.name` / `function.arguments`）原样透传，结束块 `finish_reason` 为 `tool_calls`；非流式响应会把分片拼装为 `message.tool_calls` 数组，且当没有正文时 `message.content` 为 `null`。客户端随后发送的 `assistant`（含 `tool_calls`）与 `role: "tool"` 消息也会原样转发，多轮工具调用可直接工作

### `POST /v1/chats/{chat_id}/runs/cancel` 与 `DELETE /v1/chats/{chat_id}/runs/{run_id}`

无状态模式下没有 `chat_id`，客户端断开流式连接时代理会停止读取并关闭上游连接；上述取消接口仅作为兼容路由保留。

### 认证

设置 `ACCESS_TOKEN` 后，除 `/health` 外所有接口都要求 `Authorization: Bearer <ACCESS_TOKEN>`；未设置时直接放行。本代理不会把 `ACCESS_TOKEN` 透传给上游。

## Release 与构建

禁止本地编译：所有二进制与 Docker 镜像均由 `.github/workflows/release.yml` 在 GitHub Actions 中构建。

- 推送 `v*` tag 或手动触发 workflow 即发布 GitHub Release
- 产物：`shou-openwebui2api_linux_amd64.tar.gz`、`shou-openwebui2api_linux_arm64.tar.gz`、`shou-openwebui2api_linux_arm.tar.gz`（ARMv7）、`shou-openwebui2api_windows_amd64.zip`、`checksums.txt`
- 同时推送多架构镜像到 GHCR：`ghcr.io/<owner>/shou-openwebui2api:<tag>` 与 `:latest`，平台为 `linux/amd64`、`linux/arm64`、`linux/arm/v7`
- 本仓库与 GHCR 镜像为公开；不要在仓库、Issue、PR 或镜像标签中填写工号、密码或 Token

## 免责声明

仅用于本人校园账号的合法个人使用，请遵守学校网络与统一身份认证相关规定。
