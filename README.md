# feishu-raft-bridge

飞书 Bot 与 [Raft](https://raft.build/) 的本机双向桥接服务。项目不绑定具体 Bot、Raft Agent、频道或用户；运行身份和路由均由接收方通过环境变量显式配置。

> 下文提到的“Raft”均指 [raft.build](https://raft.build/) 提供的 Raft 产品与服务。

```text
飞书群消息
  -> 飞书 WebSocket 长连接
  -> 首次 @机器人后映射 Raft thread，并持续静默同步该话题
  -> 明确 @机器人时由 Raft External Agent @指定处理 Agent
  -> 处理 Agent 在 Raft thread 回复
  -> bridge 更新原飞书话题中的回复卡片
```

## 能力边界

- 一个飞书 App、一个私有 Raft 频道、一个固定处理 Agent。
- 默认允许 Bot 所在的所有群和群成员 @触发；群、用户白名单均为可选的收窄配置。
- 飞书顶层 @消息映射为 Raft 顶层消息；如果引用了一条旧消息，被引用消息会作为上下文，当前 @消息作为新映射根。
- 如果话题根消息没有 @机器人，话题内第一次 @会拉取其之前的全部话题消息（不区分发送人），连同当前请求创建新的 Raft 会话。
- 话题映射后，普通文本、图片和文件即使不 @也会追加到同一个 Raft thread，并为本轮生成独立回复卡片，但不主动唤醒处理 Agent；如果 Agent 随后回复，结果会更新到这张新卡片。下一次明确 @时，Agent 可以看到期间的讨论。
- 每次明确 @同样会生成独立回复卡片并唤醒处理 Agent。发送 `@机器人 /停止关注` 可停止该话题的后台同步；以后再次 @会恢复关注。
- 只回传配置的处理 Agent 发出的消息，忽略系统消息、其他 Agent 和 bridge 自身消息。
- 支持文本、富文本文字、图片和文件；图片/文件以 Raft 附件转发，单文件上限 50MB。语音和视频暂不转发。
- 飞书用户不是 Raft 认证用户。只读查询、总结和诊断可以处理；部署、写数据、外部发送和破坏性操作必须由 Raft 真人确认。

## 持久化

不依赖数据库，仅使用 Node.js `fs`：

- `~/.feishu-raft-bridge/state.snapshot.json`
- `~/.feishu-raft-bridge/events.ndjson`

Journal 先记录 `received`，外部发送成功后再记录 `posted` / `forwarded`。写操作串行化，snapshot 使用临时文件加原子 rename；定期压缩 journal，并按 TTL 和数量裁剪两侧去重 ID。

保存的信息包括飞书 root/chat/message/card/sender ID、Raft root/thread、目标 Agent、关注状态、附件上传结果、最后 Raft seq、回复正文，以及两侧待处理和已处理消息 ID。

## 前置条件

- Node.js 20+
- 已发布且具备消息收发权限的飞书自建应用
- 飞书应用已开通 `im:message.group_msg`（接收群内普通消息）和 `im:message:readonly`（读取话题历史并下载消息资源）
- 同一个飞书 App 不得同时运行其他 WebSocket 长连接进程
- Raft CLI 已安装
- Raft 中已存在一个私有频道、一个仅用于桥接的 External Agent，以及一个实际处理请求的 Agent
- 本机已通过 External Setup 为桥接 Agent 建立独立 Raft CLI profile

## 配置

安装依赖：

```bash
npm install
npm run typecheck
npm test
```

首次联调可以先设置：

```dotenv
BRIDGE_MODE=discover
```

启动后，在目标飞书群 @一次机器人。本机日志只会打印该事件的 `chat_id`、发送者 `open_id` 和 `message_id`，不会向 Raft 转发。确认连接正常后改为：

```dotenv
BRIDGE_MODE=run
ALLOWED_CHAT_IDS=
ALLOWED_USER_OPEN_IDS=
```

两个白名单留空表示不限制，即 Bot 所在的所有群和群成员都可以 @触发。需要缩小范围时，再填写逗号分隔的 `chat_id` 或 `open_id`；只配置其中一项也可以。

Raft 身份和路由也必须显式配置，没有绑定项目作者的默认值：

```dotenv
RAFT_PROFILE=bridge-profile
RAFT_EXPECTED_HANDLE=@bridge-agent
RAFT_CHANNEL="#bridge-tasks"
RAFT_TARGET_AGENT=@worker-agent
```

桥接 External Agent 只负责消息传输，不需要配置大模型；`RAFT_TARGET_AGENT` 指向真正处理请求的 Agent。

## 运行

```bash
bash bin/start.sh
```

后台运行：

```bash
nohup bash bin/start.sh > ~/.feishu-raft-bridge/bridge.log 2>&1 &
```

macOS 启动脚本会使用 `caffeinate -is` 维持长连接。合盖或系统休眠仍会断线，长期运行应使用常开机器。

## 配置项

| 变量 | 默认值 | 说明 |
|---|---|---|
| `FEISHU_APP_ID` | 无 | 飞书 App ID，必填 |
| `FEISHU_APP_SECRET` | 无 | 飞书 App Secret，必填 |
| `BRIDGE_MODE` | `run` | `discover` 只打印白名单 ID；`run` 正式桥接 |
| `ALLOWED_CHAT_IDS` | 空 | 可选；逗号分隔的飞书群白名单，空表示所有群 |
| `ALLOWED_USER_OPEN_IDS` | 空 | 可选；逗号分隔的飞书用户白名单，空表示所有用户 |
| `RAFT_PROFILE` | 无 | External Agent 独立 CLI profile，必填 |
| `RAFT_EXPECTED_HANDLE` | 无 | 启动时校验的 External Agent handle，必填 |
| `RAFT_CHANNEL` | 无 | Raft 私有频道，必填且以 `#` 开头 |
| `RAFT_TARGET_AGENT` | 无 | 固定处理 Agent，必填且以 `@` 开头 |
| `RAFT_POLL_INTERVAL_MS` | `2000` | Raft inbox 轮询间隔 |
| `RAFT_COMMAND_TIMEOUT_MS` | `30000` | 单次 Raft CLI 命令超时 |
| `MAX_CONCURRENT_TOPICS` | `5` | 同时处理的话题数；超出后排队，同一话题内串行 |
| `STATE_DIR` | `~/.feishu-raft-bridge` | snapshot、journal、PID 和日志目录 |
| `FRB_CHANNEL_STALE_MS` | `90000` | 飞书连接静默失聪看门狗，`0` 关闭 |

## 项目结构

```text
src/
├── main.ts
├── config.ts
├── bridge/handler.ts
├── lark/
│   ├── channel.ts
│   ├── message.ts
│   ├── history.ts
│   ├── resource.ts
│   ├── card.ts
│   └── transport.ts
├── raft/client.ts
└── state/store.ts
```

## 分发给其他人

不要直接压缩当前工作目录，因为本机 `.env` 包含真实凭据。项目使用 npm `files` 白名单生成干净发布包：

```bash
npm run bundle
```

生成的 `feishu-raft-bridge-<version>.tgz` 只包含源码、启动脚本、依赖锁定文件、vendored SDK、README 和 `.env.example`，不会包含 `.env`、`node_modules`、运行状态、日志、IDE 配置或 `.DS_Store`。

接收方解压后执行：

```bash
npm install
cp .env.example .env
```

然后在自己的 `.env` 中填写飞书 App 和 Raft 身份/路由。需要限制群或用户时，可先用 `BRIDGE_MODE=discover` 发现 ID，再填写可选白名单并切换到 `run`。接收方必须使用自己的飞书 App、Raft External Agent、处理 Agent、私有频道和登录 profile，不能复用发送方的 `.env`、状态目录或凭据。

## 恢复语义

进程重启会重放 journal 中尚未完成的飞书或 Raft 消息。正常重投通过两侧 message ID 去重。和所有不具备跨系统事务的桥接器一样，进程若恰好在外部发送成功、但成功事件尚未落盘的极小窗口崩溃，恢复时可能产生一次重复投递；稳定的飞书消息 ID 保存在本地 journal 中，便于定位和人工合并。

## License

[MIT](LICENSE)
