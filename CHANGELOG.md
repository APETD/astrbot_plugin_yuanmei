# 更新日志

## 0.1.3

- 将平台适配器的注册和清理纳入 AstrBot 插件生命周期。热加载时启动已启用的猿媒实例，卸载时清理实例和注册项。
- 在准备图片前为回复的各段分配稳定幂等键，避免图片准备失败后其他消息段占用该键。重放时校验已有任务的内容，并复用内容相同的图片上传结果。
- 流式回复过滤推理、工具状态、音频块和其他控制帧，生成完成后按原顺序发送文本和图片。一次回复只记录一次发送指标。

## 0.1.2

- 在插件根目录的 `requirements.txt` 声明运行依赖 `httpx>=0.28.1`，供 AstrBot 安装插件时读取。

## 0.1.1

- 支持为旧版回调按 `robotId` 配置机器人自己的企微成员 ID，修复 `atMe: false` 但 `atList` 已包含机器人本人的群聊唤醒。
- 结构化 @ 列表按成员 ID 匹配。仅保留正文 @ 的旧链路按完整机器人昵称匹配，避免命中更长昵称的前缀。

## 0.1.0 — 2026-12-22

首个可分发版本。

- 新增 AstrBot 平台适配器 `yuanmei`，适配 AstrBot 4.30.5。
- 接入猿媒 `message.received` 签名 Webhook：原始字节 HMAC 校验、时间戳窗口、`eventId` SQLite 持久去重、快速 2xx。
- 猿媒消息 → AstrBot 文本/图片事件映射；`atMe`/旧版 `@机器人名` 转 `At` 以支持企业微信外部群 @ 唤醒。
- AstrBot 回复 → 猿媒 `/api/v1/open/send`：文本 UTF-16 安全分段、群 @、图片 `/api/v1/open/upload` 后发送、流式合并。
- 本地 SQLite outbox：稳定 `Idempotency-Key`、可重试失败退避、永久失败隔离、24 小时幂等窗口保护、重启恢复。
- 可靠发送：整条回复先全部落盘再等待回执；首段超时不影响后续分段；图片上传失败不阻断后续文本。
- 默认最多 10 次发送尝试，指数退避（5s 起、上限 300s，尊重 `Retry-After`），覆盖猿媒 100 条队列的排空窗口；HTTP 400 仅对“队列满/容量不足”重试。
- 2xx 非 JSON/缺 `ok`/缺 `messageId` 不再误判为成功；重复请求的 `failed/uncertain/blocked/simulated` 不记 sent、不自动重发。
- 修正 24 小时幂等窗口按首次尝试计时；首次尝试前排队超时仍可发送。outbox 与状态库按实例隔离，文件名带哈希避免碰撞。
- 强制 HTTPS API 地址（本机调试例外）；增加 `Content-Length` 预检查；终态 outbox 定期清理。
- 支持 `send_by_session` 主动发送。
- 平台 WebUI 配置项与中文提示完整；`webhook_uuid` 自动生成并写入 AstrBot 配置。
- 52 个 pytest 用例通过（在 AstrBot 4.30.5 源码核心环境、未连接真实猿媒服务的隔离条件）。
- 配套猿媒服务端补丁（独立分支）：`message.received` 增加 `atMe`，并透传入站 `atList`。
- 发布主体为 **APETD**（插件 ID `APETD/astrbot_plugin_yuanmei`），公开仓库 <https://github.com/APETD/astrbot_plugin_yuanmei>；v0.1.0 已于 2026-12-22 通过审核并在 AstrBot 官方插件市场上架。
- 已知边界：入站仍交给 AstrBot 内存事件队列，0.1.0 不含持久化入站 inbox；`unique_session` 对该适配器不生效。
