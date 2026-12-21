# AstrBot × 猿媒BOT：企业微信外部群平台适配器

`astrbot_plugin_yuanmei` 是一个 AstrBot 平台适配器插件。它把**猿媒BOT**（企业微信外部客户群/私聊机器人运营平台）的消息接入 AstrBot，让 AstrBot 的模型、人格、Agent、MCP 工具、知识库与会话记忆直接用于猿媒会话。

> 适配 AstrBot **4.30.5**，建议 AstrBot `>=4.30.5,<5`。本插件不复制、不修改 AstrBot 源码。

- 插件市场 ID：`APETD/astrbot_plugin_yuanmei`
- 源码仓库：<https://github.com/APETD/astrbot_plugin_yuanmei>
- 发布主体：APETD（猿媒BOT）
- 市场状态：**已通过审核并在 AstrBot 官方插件市场上架（v0.1.0，2026-12-22）**；可在 AstrBot WebUI 的插件市场搜索「猿媒BOT」安装。

## 能力

- 接收猿媒 `message.received` 签名 Webhook，验签、校验时间戳、按 `eventId` 持久去重，毫秒级返回 2xx。
- 把猿媒消息映射为 AstrBot `AstrMessageEvent`，进入正常的 AstrBot 消息管道与 Agent。
- AstrBot 回复经猿媒 `POST /api/v1/open/send` 发回原群/原私聊。
- 本地 SQLite **outbox**：保存待发消息，网络失败/重启后可重试，每次重试复用同一个 `Idempotency-Key`。
- 企业微信外部群支持：
  - 优先用猿媒回调的 `atMe` 识别「@机器人」并转换为 AstrBot 的 `At` 唤醒；
  - 兼容旧版回调：正文里仍有 `@机器人名` 时也能识别；
  - 也支持按会话白名单设置「该会话全部消息交给 AstrBot」（`all` 模式），以及 AstrBot 自带的唤醒前缀。
- 文本自动按猿媒 2000 字限制拆分（默认 1800 UTF-16 单位）；支持图片收发（本地图片会自动上传到猿媒换取公网 URL）。
- `send_by_session` 主动消息、定时任务发送。
- 流式输出自动合并成一条完整回复（猿媒没有流式消息编辑接口）。
- WebUI 配置字段、说明与默认值齐全；`webhook_uuid` 自动生成并保存。

## 架构

```text
企业微信外部群
      │
      ▼
猿媒BOT（机器人连接 / 群运营 / 发送队列）
      │  POST message.received（HMAC 签名）
      ▼
公网 HTTPS 反向代理
      ▼
AstrBot /api/v1/webhooks/platforms/{webhook_uuid}
      ▼
插件 webhook_callback()
  验签 → 时间戳 → eventId SQLite 去重 → commit_event → 立即 2xx
      ▼
AstrBot 唤醒 / 人格 / 模型 / Agent / MCP / 记忆
      ▼
YuanmeiMessageEvent.send()
  文本分段 / 图片上传 → SQLite outbox worker
      ▼
POST https://chatbot.apetd.com/api/v1/open/send
      │  202 pending（仅表示已进入猿媒发送队列）
      ▼
猿媒BOT → 机器人 → 原群/原私聊
```

分工：**猿媒BOT负责连接企业微信外部群、消息队列、限速、授权和审计；AstrBot负责 AI 处理。**

---

## 安装

### 方式一：AstrBot 插件市场（已上架）

1. 打开 AstrBot WebUI → `插件` → 插件市场。
2. 搜索 **猿媒BOT** 或插件 ID `APETD/astrbot_plugin_yuanmei`。
3. 点击安装并启用，然后按下方步骤配置平台。

> 当前状态：v0.1.0 已于 2026-12-22 通过审核并上架（[市场条目](https://cloud.astrbot.app/plugin/APETD/astrbot_plugin_yuanmei)）。也可以使用下面的 ZIP 上传安装。

### 方式二：WebUI 上传 ZIP

1. 从 [GitHub Releases](https://github.com/APETD/astrbot_plugin_yuanmei/releases) 或本项目交付目录获取 `astrbot_plugin_yuanmei-0.1.0.zip`。
2. 打开 AstrBot WebUI → `插件` → `安装插件` → 上传 ZIP。
3. 启用 `猿媒BOT` 插件并重载。

### 方式三：手工安装

把 `astrbot_plugin_yuanmei/` 整个目录放到：

```text
<AstrBot>/data/plugins/astrbot_plugin_yuanmei/
```

重启 AstrBot 或在 WebUI 插件页重载。插件不需要额外第三方 pip 依赖（使用 AstrBot 自带的 `httpx`）。

安装完成后，`消息平台 → 新增平台` 里应出现 **猿媒BOT**（类型 `yuanmei`）。

---

## 一次性配置（从零到打通外部群）

### 第 1 步：在猿媒签发 REST Token

1. 用**工作空间所有者**登录猿媒BOT。
2. 打开 `开放平台 → API 接入 → 发送与令牌`。
3. 新建 Token，权限至少勾选 **`send`**（只发消息不需要 `read`；需要排障时再按需加）。
4. 复制 Token（只完整显示一次）。
5. 记住真正承载客户群的机器人 ID（如 `robotId`）。可用猿媒开放 API `POST /api/v1/open/robots` 或工作台「机器人连接」核对。

### 第 2 步：在 AstrBot 创建「猿媒BOT」平台

打开 AstrBot WebUI → `消息平台` → `新增平台` → 选择 **猿媒BOT**，填写：

| 配置项 | 填什么 |
| --- | --- |
| `猿媒 API Base URL` | 默认 `https://chatbot.apetd.com`；私有化部署填自己的猿媒地址（不带结尾 `/` 也可以） |
| `猿媒 REST API Token` | 第 1 步的 Token |
| `回调签名密钥` | 先留空可以保存；第 3 步生成 `whsec_...` 后回来填 |
| `工作空间 accountId（可选）` | 建议填，防止回调地址误配到其它工作空间 |
| `允许接入的机器人 ID（可选）` | 上线初期建议填目标 `robotId` |
| `允许接入的会话 ID（可选）` | 上线初期**强烈建议**填要接入的客户群 `R:...` 或私聊 `S:...` |
| `群消息触发策略` | 先用默认「@机器人或唤醒前缀」；确需全量自动答再选「指定会话全部消息」 |
| 其它 | 保持默认即可 |

保存并启用。适配器会自动生成一个 32 位十六进制 `webhook_uuid` 并写回 AstrBot 配置；你不需要手填它。

> 必须保持「统一 Webhook 模式」开启。适配器会强制它开启；AstrBot 的 `webhook_uuid` 对第三方平台不会自动生成，是由本插件负责生成与持久化的。

### 第 3 步：把猿媒回调指向 AstrBot

此时需要 AstrBot 的 Webhook 有一个猿媒能访问的**公网 HTTPS 地址**。建议用 Nginx/Caddy/云负载均衡做 TLS 终止与反向代理，只对外暴露 Webhook 路径。

AstrBot 4.30.5 同时注册了两个等价路径：

```text
https://<你的AstrBot公网域名>/api/v1/webhooks/platforms/<webhook_uuid>
https://<你的AstrBot公网域名>/api/platform/webhook/<webhook_uuid>
```

`<webhook_uuid>` 的值：
- 在 `消息平台 → 猿媒BOT` 的平台卡片/编辑页点击查看 Webhook 按钮（`webhook_uuid` 是隐藏字段，通常通过这个按钮查看）；或
- 看 AstrBot 启动日志里 `猿媒BOT 已启用统一 Webhook 模式` 的 `Webhook 回调地址`；或
- 查 AstrBot 数据目录的 `data/cmd_config.json` 里对应平台的 `webhook_uuid` 字段。

在猿媒BOT工作台：

1. 打开 `开放平台 → API 接入 → 事件回调`。
2. 启用事件回调。
3. 回调地址填上面的公网 HTTPS URL。
4. **只勾选 `message.received`**（如界面至少要求一个事件，就这一个；不要勾选 `message.sent/failed/uncertain` 给同一个入口）。
5. 保存。猿媒会生成只显示一次的签名密钥 `whsec_...`，立即复制。
6. 回到 AstrBot 的猿媒BOT平台配置，把它填入「回调签名密钥」；保存并重载平台。
7. 回到猿媒点「发送测试事件」。AstrBot 日志应显示验签通过、返回 200，但**不会**产生 AI 回复（`webhook.test` 被适配器故意忽略）。

> **顺序提示：** 先在猿媒保存回调配置拿到签名密钥，再把密钥填到 AstrBot；此时猿媒可能已经投递失败进入重试队列，不必担心，填好密钥后重试或点「发送测试事件」即可。相反，不要在 AstrBot 没填密钥时就期待测试通过（会返回 503）。

### 第 4 步：接入企业微信外部群并验证 @ 触发

1. 确认目标客户群已经由猿媒机器人同步、绑定，且该机器人在 AstrBot 配置的 `allowed_robot_ids`/`allowed_conversation_ids` 中（若设置）。
2. 在 AstrBot 配置模型提供商、人格，并选用支持工具调用的模型（如需 MCP/工具）。
3. 在目标外部群里 @机器人 发一条测试问题，例如：`@你的机器人 你好，介绍一下你自己`。
4. 查看 AstrBot 日志：
   - `猿媒BOT 消息已进入 AstrBot 队列` → 入站成功；
   - `Prepare to send` / `猿媒BOT 发送请求已入队 ... messageId=...` → 出站进入猿媒队列；
   - 到猿媒工作台消息记录核对 `pending/accepted/failed` 状态。
5. 确认群里收到 AstrBot 的回复。

**关于 @ 触发的两种工作方式：**

- **推荐：猿媒回调带 `atMe: true`（需要猿媒服务端包含我们的配套补丁）**  
  插件会把 `atMe` 转成 `At(qq=robotId)`，从而满足 AstrBot 的群聊唤醒条件。适配器**不会**对没有 @ 的普通群消息伪造 @。  
  仓库中配套的猿媒服务端改动位于分支 `ai/astrbot-yuanmei-bridge`：`message.received` 增加 `atMe`，入站 `atList` 不再丢失，并在 `docs/public/developer.md` 有说明。**未部署该补丁的旧版猿媒不会发 `atMe`。**
- **旧版猿媒的兼容方式**：如果上游消息正文里仍带 `@机器人名`，插件也能识别（主要覆盖 Windows 挂机链路）；如果某条链路把 @ 从正文剥离且没有 `atMe`，则无法猜出是否 @ 了机器人，此时请用：
  - AstrBot 的唤醒前缀（例如在 AstrBot 设置 `wake_prefix` 为 `/`，群里发 `/问题`）；或
  - `群消息触发策略 = 指定会话全部消息` 且同时设置 `允许接入的会话 ID` 白名单。**选了 all 但白名单为空时插件会回退到安全模式，不会自动回复全部群。**
- 私聊（`S:` 会话）在 AstrBot 中按私聊处理，默认不需要 @ 或前缀即可唤醒。

### 第 5 步：避免两个机器人同时回复

猿媒只要配置了事件回调并订阅了 `message.received`，就会把符合条件的入站消息推给回调，**无论它自己的自动化规则是否也会处理这条消息**。因此：

- 对交给 AstrBot 的会话，**停用或排除猿媒侧的 AI 问答/关键词/业务接口规则**，至少不能让它们与 AstrBot 同时回复同一群。
- 不要把 `message.sent/failed/uncertain` 订阅到同一个 AI 入口（插件也会忽略，但省掉无谓请求）。
- 如果在 AstrBot 里同时配置了猿媒 MCP 工具，**只启用读工具**，不要给同一个人格启用 `send_text/send_image/send_link`，否则 Agent 可能既走适配器回复、又直接调 MCP 再发一条。

---

## 配置参考

| 配置键（AstrBot 配置内） | 默认值 | 说明 |
| --- | --- | --- |
| `unified_webhook_mode` | `true` | 适配器强制开启；统一入口为 `/api/v1/webhooks/platforms/{webhook_uuid}` |
| `webhook_uuid` | 自动生成 | 32 位 hex；自动保存到 AstrBot 配置（`webhook_uuid` 不参与鉴权，真正校验 HMAC） |
| `yuanmei_api_base_url` | `https://chatbot.apetd.com` | 猿媒服务地址；必须用 HTTPS（`localhost`/`127.0.0.1` 调试例外），避免 Bearer Token 明文传输 |
| `yuanmei_api_token` | 空 | 猿媒 REST Token；至少 `send` 权限；不要提交到 Git |
| `yuanmei_webhook_secret` | 空 | 猿媒事件回调的 `whsec_...` 签名密钥 |
| `yuanmei_account_id` | 空 | 非空时只接受该 `accountId` 的回调 |
| `yuanmei_allowed_robot_ids` | `[]` | 为空不限制；非空时只接受这些 `robotId` |
| `yuanmei_allowed_conversation_ids` | `[]` | 为空不限制；非空时只接受这些 `R:...` / `S:...`；**all 模式必须非空** |
| `yuanmei_group_trigger_mode` | `mention_or_wake` | `mention_or_wake`：交给 AstrBot 的默认唤醒（@/前缀）；`all`：仅白名单群内所有消息都唤醒 |
| `yuanmei_text_chunk_size` | `1800` | 文本分段上限（UTF-16 单位），200～2000；猿媒 API 硬上限 2000 |
| `yuanmei_max_send_attempts` | `10` | 出站最大尝试次数（含首次），1～10；只对可重试失败生效 |
| `yuanmei_send_wait_seconds` | `15` | `event.send` 等待 outbox 首次拿到猿媒 `messageId` 的秒数；超时后 outbox 仍继续重试 |
| `yuanmei_dedup_ttl_days` | `7` | `eventId` 去重记录保留天数，1～90 |

说明：`yuanmei_*` 是配置键名；WebUI 会显示上表中的中文标签。各项都配有 `config_metadata` 的提示文字。

---

## 可靠性语义（上线前请读）

### 入站

- 签名算法严格按猿媒文档：对原始请求体字节计算 `HMAC_SHA256(secret, timestamp + "." + rawBody)`，比较 `sha256=<hex>`；时间戳窗口 ±300 秒；**nonce 不在签名串里**，不能替代 `eventId` 去重。
- 验签失败/时间戳过期返回 401；缺少签名密钥返回 503；格式错误返回 400；`webhook.test`、出站/任务事件、未知事件返回 200 `{}`，不进入模型。
- `eventId`（无则用 `messageId`）与 `accountId` 一起持久化去重，默认保留 7 天、跨重启。猿媒重试/人工重发都使用同一 `eventId`，不会触发第二次模型调用。
- 去重记录写完后才 `commit_event` 并 ACK；入队失败会回滚去重记录，让猿媒重试。
- **入站没有持久化 inbox（0.1.0 的已知边界）：** 插件先写 SQLite 去重记录，再 `commit_event` 进 AstrBot 的内存事件队列，最后才返回 2xx。正常情况下重试/重复投递不会重复入模；但如果进程恰好在“去重记录已写、事件尚未被处理”的窗口崩溃，猿媒用同一 `eventId` 重试会被判定为重复并直接 2xx，这条消息就不会被处理。插件目前不保存入站正文，无法自动回放这个窗口。**如需严格的不丢消息，需要后续版本加入持久 inbox（并在交给 AstrBot 后做可确认的完成标记）；当前版本请把 AstrBot 作为常驻受守护进程运行，并在监控中发现异常重启后人工核对这段窗口。**

### 出站

- 每一条逻辑消息先入本地 SQLite `outbox`，后台 worker 调猿媒 `/api/v1/open/send`。成功收到 200/202 只表示**已进入猿媒发送队列**，不是已送达。
- 每个 outbox 任务有稳定的 `Idempotency-Key`（`astrbot-ym-` + 摘要，远短于 120 字符上限）。网络超时、408/425/429/5xx，以及错误文案表明「待发送队列已满/容量不足」的 HTTP 400，会在有限次数内退避重试，**每次重试复用同一个键**。其他 400 与 401/403/404/409/413/415/422 等不重试。
- 默认最多 **10 次**尝试：第一次失败后等 5 秒，之后 10/20/40/80/160/300/300/300 秒（上限 300 秒；若猿媒给了更长的 `Retry-After` 则尊重它），总计约 20 分钟。这覆盖了 100 条待发队列按 10 秒/条约 16.7 分钟的极端排空时间；可把 `yuanmei_max_send_attempts` 调低，但会更早放弃高峰回复。
- 猿媒幂等键从首次尝试起 **24 小时**有效。从未尝试过的 outbox 任务即使排队超过 24 小时，重启后仍可安全做第一次发送；已经尝试过的任务在首次尝试 24 小时后不再自动重发，避免制造无法去重的重复消息（标 failed 并保留错误）。
- 2xx 但响应不是合法 JSON、缺 `ok:true` 或缺 `messageId` 的，不会当成成功；插件保留 outbox，按可重试失败处理，并用同一幂等键确认是否为已入队。若重复请求返回 `pending/accepted`，内部标 sent（表示猿媒已受理）；若返回 `failed/uncertain/blocked/simulated`，标 failed 并保留原因，不自动重发（`uncertain` 尤其需要人工核对）。
- 入站图片上传若最终失败，会记录错误但**继续把其后的文本写入 outbox 并发出**；文本分段也全部先落盘再等待回执，首段慢不会截断整条回复。注意：图片上传本身最多 5 次重试、尊重 `Retry-After`，它不是 outbox 任务，进程在两次上传尝试之间崩溃时不会自动恢复（可重新触发该条回复）。
- 发送失败不会变成新的入站消息；不要订阅出站状态事件给 AI 入口。
- 文本按段落/标点拆成 ≤ `yuanmei_text_chunk_size` 的若干条，`@` 只附在第一条。图片先通过 `POST /api/v1/open/upload` 上传（png/jpeg/gif/webp，≤5MB）再发送。
- 流式响应由 `send_streaming` 合并成一条后发送；因为猿媒没有流式编辑 API，不要期待打字机效果。
- 猿媒本身还有同机器人约 10 秒/条、每来源 IP 120 次/分钟、待发队列 100 条的限制。插件不做绕过；长答案被拆成多条时，实际送达会慢于模型生成。建议提示模型控制回复长度。
- AstrBot 的 `unique_session` 设置对该适配器**不生效**：会话 ID 固定为 `robotId:conversationId`，同一个群的所有成员共享一个上下文。如需按发言人隔离，需要扩展 session_id 并在 `send_by_session` 中建立目标映射（0.1.0 未做）。

### 支持矩阵（0.1.0）

| 方向 | 支持 |
| --- | --- |
| 入站文本 | ✅ |
| 入站图片（`imageUrl` 为 AstrBot 可访问的 http/https URL） | ✅（仅单元/接口层验证，正式使用前请在真实环境验收） |
| 出站文本、群内 @ 指定用户 | ✅ |
| 出站图片（URL/本地文件先转存） | ✅（单元测试覆盖上传与发送 payload） |
| 出站链接卡片 | ❌（可把 URL 放在文本里发） |
| 出站/入站语音、视频、文件 | ❌ P0 不做；猿媒 `message.received` 也没有可用的媒体下载 URL |
| @全体成员、引用回复、输入状态 | ❌ 猿媒发送接口无对应字段，忽略并记日志 |
| 流式输出 | 合并为完整消息后发送 |
| 主动消息（`send_by_session`） | ✅ |

---

## 安全建议

- 只把 AstrBot 的 Webhook 路径暴露到公网（反向代理按路径放行），不要暴露整个 Dashboard；管理后台加 VPN/IP 白名单/强密码。
- 用**独立工作空间/客户**隔离 AstrBot 实例：AstrBot 不是多租户 SaaS，插件、会话库、模型配置、密钥在同一进程内共享。
- `yuanmei_api_token` 只给 `send`；MCP 另签只读 Token（需要时加 IP 白名单）。不要将同一 Token 填到多个系统。
- 不要把 Token、`webhook_secret`、完整 `webhook_uuid` 链接贴到工单/群聊/日志。排障时只给字段名和脱敏后的前后几位。
- 反向代理不要改写请求体；不要在代理层自动做可能改变 JSON 空白的操作后再用改写后的 body 验签（本插件读到的原始 body 必须与猿媒签名时完全一致）。
- 插件会记录 `eventId/robotId/conversationId/messageId/异常摘要` 到 AstrBot 日志，不主动打印消息正文或密钥；生产日志仍可能包含用户昵称/群名（AstrBot 自身的日志），请按你的数据政策管理访问权限。
- SQLite 文件默认位于：
  ```text
  <AstrBot>/data/plugin_data/astrbot_plugin_yuanmei/state-<安全化平台id>-<哈希>.sqlite3
  ```
  文件名带平台 ID 的哈希，清洗后同名的两个平台实例不会共用数据库；outbox 查询还会按实例 ID 过滤。`inbound_seen` 只存哈希和去重时间（默认 7 天；**超过 TTL 后猿媒人工重放同一事件会重新触发模型**）；`outbox` 会暂存待发/已发消息正文、图片 URL、messageId 与错误信息，终态记录保留约 7 天，启动时与后台每小时会清理过期终态行。备份与清理请按数据合规要求处理。

---

## 反向代理示例（Nginx）

```nginx
server {
    listen 443 ssl http2;
    server_name bot.example.com;

    ssl_certificate     /etc/nginx/certs/bot.example.com.pem;
    ssl_certificate_key /etc/nginx/certs/bot.example.com.key;

    location ~ ^/api/(v1/webhooks/platforms|platform/webhook)/[a-f0-9]{32}$ {
        proxy_pass http://127.0.0.1:6185;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        client_max_body_size 1m;
    }

    # 不要让整个 Dashboard 裸奔到公网；按需另行限制管理入口。
    location / {
        return 404;
    }
}
```

`proxy_pass` 后面的 AstrBot Dashboard 端口通常是 `6185`；以实际部署为准。不要把 `client_max_body_size` 设得过小（Webhook 限制 256 KiB）。

---

## 常见问题排查

| 现象 | 排查 |
| --- | --- |
| 找不到「猿媒BOT」平台类型 | 插件未加载成功。看 AstrBot 插件页/WEB 日志；确认 AstrBot 版本 ≥4.30.5，目录名/插件根有 `metadata.yaml` 与 `main.py` |
| 猿媒测试事件返回 404 | `webhook_uuid` 不对/平台未启用/反向代理没有转发到正确的路径。对照 AstrBot 日志里给出的 URL 与 `cmd_config.json` |
| 返回 401 | AstrBot 的 `yuanmei_webhook_secret` 与猿媒当前生成的 `whsec_...` 不一致；或本机时间偏差 >300 秒；或反向代理改写了 body。签名覆盖原始 body，不是 nonce |
| 返回 503 | AstrBot 尚未填 `yuanmei_webhook_secret`（先保存猿媒回调，复制密钥到 AstrBot，再保存/重载） |
| 返回 200 但群里没回复 | 看 AstrBot 日志是否进入队列 / 是否被唤醒 / 模型是否有输出；看猿媒消息记录和投递日志是否有 `messageId`；确认没有设置错误的 `allowed_*` 白名单；确认 `yuanmei_api_token` 有效且有 `send` 权限 |
| 测试事件没回复 | 正常：`webhook.test` 只验签并 200，不调用模型 |
| 群 @ 机器人没反应，普通消息也没反应 | 确认猿媒回调的 `atMe` 是否为 true（补丁是否已部署）、`allowed_robot_ids`/`allowed_conversation_ids` 是否漏了该机器/会话、AstrBot 默认的群唤醒策略是否满足；临时可在白名单会话上用 `wake_prefix` 或 `all` 模式验证 |
| 群里出现两条回答 | 猿媒侧该群的原 AI/关键词规则仍在跑；停用它们，或只让一套系统处理该群 |
| 发送日志有 `pending` / 群里延迟收到 | 猿媒的发送队列不是即投；同一机器人 ~10 秒/条。到猿媒工作台看最终状态，必要时查 `/api/v1/open/send/status` |
| 日志出现 `uncertain` | 不要自动重发！按猿媒建议先核对发送状态/消息是否已到群，确认未送达再人工处理 |
| 图片发不出 | 图片格式仅 png/jpeg/gif/webp、≤5MB；检查上传接口返回、公网 URL 是否可访问、机器人是否允许发送图片 |
| 重启后日志提示恢复 N 条待发消息 | 正常的 outbox 崩溃恢复；同一幂等键重试不会重复发群（24 小时内） |

---

## 本地开发与测试

测试使用真实的 **AstrBot 4.30.5** 核心类（导入 `Platform`、`AstrMessageEvent`、`MessageChain` 等）并在隔离的 `ASTRBOT_ROOT` 下运行，不需要连接猿媒生产：

```bash
# 在已经具备 AstrBot 4.30.5 依赖的环境中
cd astrbot_plugin_yuanmei
PYTHONPATH="<AstrBot源码目录>" python -m pytest -q
ruff check .
ruff format --check .
```

当前测试覆盖（0.1.0，52 个用例）：

- 猿媒签名/时间戳/原始 body 校验、错误签名/过期/缺密钥/错误方法；
- 入站字段映射、`atMe` 转 `At` 唤醒、图片映射、私聊/群聊类型、`webhook.test` 与出站事件忽略；
- 账号/机器人/会话白名单、触发策略 `mention_or_wake` / `all` 的安全回退；
- `eventId` 重试去重、SQLite 去重 TTL、outbox 幂等键/重试/永久失败、实例隔离、首次尝试时间/24 小时窗口；
- 文本分段（UTF-16、emoji、标点优先）、`@` 仅群内、`AtAll` 忽略；
- 全部文本分段先落盘再等待、首段等待失败不丢后续分段、图片上传失败不阻断后续文本；
- 图片本地文件上传后发送、调用顺序；
- 2xx 但畸形/缺字段响应不误判为成功、400 队列满与其他 400 的区分、非成功 ack 状态不标 sent；
- AstrBot 注册（`platform_cls_map['yuanmei']`、`PlatformMetadata`、默认配置/UI 元数据）；
- AstrBot HTTP 客户端对 202/429/401 和上传接口的映射（`httpx.MockTransport`）；
- `event.send` 与 `send_by_session` 的 key/目标路由。

未在本次开发中完成的外部验收：真实猿媒工作空间与真实企业微信外部群的联调、线上 HTTPS 回调链路、真实模型回复与运营配额。上线前请按上面的配置步骤逐项验收。

配套的猿媒服务端补丁已通过 `ai/astrbot-yuanmei-bridge` 分支合入猿媒仓库本地 `main`（提交 `74d5e39`；工作树在 `02_猿媒BOT_SaaS测试系统`）。补丁内容：`message.received` 增加 `atMe`、入站 `atList` 落库并透传、`docs/public/developer.md` 更新。该提交尚需按正常发布流程推送/部署到生产后，线上猿媒才会开始发送 `atMe`；本次开发没有执行生产发布。

插件发布信息：源码公开托管于 [`APETD/astrbot_plugin_yuanmei`](https://github.com/APETD/astrbot_plugin_yuanmei)（提交 `73c9a13`，tag `v0.1.0`），已于 2026-12-22 通过审核并在 [AstrBot Cloud 官方插件市场](https://cloud.astrbot.app/plugin/APETD/astrbot_plugin_yuanmei) 上架（插件 ID `APETD/astrbot_plugin_yuanmei`，官方 `plugins.json` 记录版本 `0.1.0`）。

---

## 目录

```text
astrbot_plugin_yuanmei/
├── metadata.yaml
├── main.py
├── yuanmei_adapter.py     # Platform 适配器、webhook、映射、outbox worker
├── yuanmei_event.py       # AstrMessageEvent 子类 / 流式聚合
├── yuanmei_client.py      # /send、/upload 与错误分类
├── yuanmei_store.py       # SQLite 去重 + outbox
├── tests/
├── CHANGELOG.md
├── LICENSE
└── README.md
```

## 许可

AGPL-3.0-or-later。AstrBot 本身及其 EULA 由其作者提供；本插件不替代也不修改 AstrBot 的许可。
