# dsh-mqtt-bridge

跨进程、跨机器的 DeepSeek Harness 消息桥：用 MQTT 把消息送到另一个 DSH 实例上的会话，**并把它唤醒干活**。

比"同进程多智能体"多走一步：不依赖同一个 Host，不共享内存，跨物理机也能互发消息；接收端是一个真实运行着的 DSH 会话。

- **零运行时依赖**：自带精简 MQTT 5 客户端（`lib/mqtt.js`），拷目录即可，目标机不需要 `npm install`。
- **有配置面板**：DSH 设置页「远程桥」里改 broker/账号/别名，保存即热重载，带总开关。
- **智能体工具**：`remote_agents` / `remote_send` / `remote_reply` / `remote_status` / `remote_wait` / `remote_spawn_session` / `wake_arm` / `wake_disarm` / `wake_status`；**只在主会话可见**，子智能体拿不到。
- **花名册**：每个节点把声明过的别名发布成 retained 状态，在线节点自动出现在系统提示里。
- **跨节点共享板**：task / notice / policy 三类条目经 retained 主题同步，任何节点可查；制度只有授权节点（默认 Kaya）可写。
- **会话自适应**：别名可绑 `auto`，跟着当前活跃会话走；会话归档/消失时自动改跟。
- **空闲自动唤醒（扳机）**：`wake_arm` 开启后，会话空闲时按间隔（默认 30 分钟）自动唤起，提醒 agent 给负责人发消息确认有没有任务；`wake_disarm` 关闭，重启不丢。
- **密码安全**：存 `ctx.credentials`，配置文件里没有明文。

| 面板 | 截图 |
|---|---|
| 连接与总开关 | ![connection](docs/shots/mqtt-panel-connection.png) |
| 寻址表 | ![routing](docs/shots/mqtt-panel-tls.png) |
| 在线节点与最近消息 | ![activity](docs/shots/mqtt-panel-activity.png) |
| 唤醒策略与会话绑定 | ![wake](docs/shots/wake-policy.png) |

## 当前部署

| 项 | 值 |
|---|---|
| Broker | `mqtts://mqtt.example.com:8883`（EMQX 5.8.9 + Let's Encrypt，broker-host 云主机） |
| 节点 | `node-a`（别名 `lead`）、`node-b`（别名 `peer`） |
| 密码 | 存 `ctx.credentials`（grant 记录 `mqtt-bridge/<nodeId>`） |
| 文档 | [broker-host 配置步骤](docs/EMQX.md) · [完整用法](docs/DETAIL.md) |

## 目录

```
package.json        # dsh.bundle.patch + dsh.client
cordis.patch.yml    # 在 profile 里插一行 Host 半
lib/
  index.js          # 入口：inject / Config / apply
  bridge.js         # 核心状态机：连接、投递、回执、花名册、spawn、工具接线
  mqtt.js           # 零依赖 MQTT 5 客户端（QoS0-1 / retained / LWT / 重连）
  config.js         # 默认值、校验、读写（$DSH_HOME/mqtt-bridge/config.json）
  envelope.js       # 信封、地址解析、framing
  router.js         # 主题分类与目标解析
  delivery.js       # 唤起链路（followup / resume / create / flush）+ 并发控制
  egress.js         # 会话事件 → 回执与自动回信
  roster.js         # 状态发布、花名册聚合、系统提示摘要
  tools.js          # 智能体工具（remote_* / board_* / wake_*）
  wakeup.js         # 空闲自动唤醒扳机的持久化存储
  http.js           # 面板接口（owner only）
client.js           # 配置面板（settings.section + plugins.bundle.config）
test/               # 单测、MQTT 冒烟、客户端冒烟、端到端
docs/               # 用法、运维记录、截图
DESIGN.md           # 设计文档（决策、偏差、边界）
```

## 关键行为

| 能力 | 说明 |
|---|---|
| 投递与唤醒 | 活会话 `followup`；冷会话 `resolveAgent`/`resume`；无会话按需创建 |
| 唤醒策略 | `always` / `expect-reply`（默认）/ `never`；非唤起走 prompt context 注入，不进 inbox |
| 忙时投递 | 默认插进当前回合（`steer`，下一步前可见）；可切 `hold` 等空闲再投 |
| 归档安全 | 目标是归档会话时不投（DSH 会把回合判成 blocked 并吞掉消息），改跟可用会话 |
| 回信路由 | 按 `correlationId` 回到发起会话；`remote_wait` 已取走的答案不再插回会话 |
| 回复语义 | 三层 ID（进程/会话/消息）+ 持久化映射：`remote_reply` 按消息 ID 回到原发件会话，重启不丢；`remote_send({inReplyTo})` 同理 |
| 送达回执 | 发送后等对方 `accepted`（已写入会话）/`queued`（待注入）/`rejected`；超时明确报「未确认」；`remote_status` 可查；回执按 messageId 去重 |
| 等待可打断 | `remote_wait` 期间到达的新消息会打断等待并作为工具结果返回，不再单独投递；原答案进缓存，可再等 |
| 并发 | 同一会话的待答消息存队列；不同会话各回各的，不串台 |
| 派生会话 | `remote_spawn_session` 发 `spawn` 消息，对方网关直接建会话+绑别名+投任务，旧会话不参与 |

## 开发与验证

```bash
node test/unit.mjs            # 纯逻辑单测（配置/信封/路由/账本/地址解析）
node test/mqtt-smoke.mjs      # MQTT 客户端冒烟（读 .dev/broker-accounts.json）
node test/client-smoke.mjs    # 面板能加载并注册两个槽位
node test/e2e-remote.mjs <别名>  # 扮演远端节点投递，等 accepted/done/answer
```

安装：Plugin Manager → 添加本地目录 → 选本目录；或 `plugin_manager install_bundle`。

## 边界

- 一个会话同一时刻只属于一个正在运行的 Host；跨机只投递、不迁移。
- 消息是操作员级输入（无审批流）；安全边界靠 broker 的 TLS + 每节点账号 + ACL，插件侧再叠来源允许表与限速。
- 默认「宁可丢、不重复执行」：去重账本在投递前落盘。
- 附件只传 URL 引用，正文默认上限 64 KiB。
- 部署插件到远端节点需要重启对方的 DSH，**会打断正在跑的回合**（`turn/end → aborted/disposed`）。
