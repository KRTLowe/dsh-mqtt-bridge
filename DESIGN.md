# dsh-mqtt-bridge 设计文档

| 项 | 值 |
|---|---|
| 状态 | **已实现并部署**（v0.2.0，2026-12-02） |
| 版本 | v3.0（实现版；设计稿 v2.3 的决策保留，落地偏差见第 20 节） |
| 目标运行时 | DeepSeek Harness 0.2.3-alpha.2 / 0.2.3-alpha.3（`@deepseek-ai/dsh`），Web profile |
| 开发目录 | `/devep/dsh-mqtt-bridge/` |
| 源码仓库 | https://git.example.com/koe/dsh-mqtt-bridge （私有） |
| 生产 broker | `mqtts://mqtt.example.com:8883`（EMQX 5.8.9 + Let's Encrypt，broker-host） |
| 在线节点 | `node-a`（192.0.2.10，别名 `lead`）、`node-b`（192.0.2.11，别名 `peer`） |
| 插件形态 | 单 package，Host 半 + Client 半（bundle） |

> 本文档保留**设计推理过程**（为什么这么做）；实际落地的取舍与踩过的坑集中在第 20 节，
> 运维步骤见 `docs/EMQX.md`，使用手册见 `docs/DETAIL.md`。

---

## 1. 目标与非目标

### 1.1 目标

1. **跨进程、跨物理机的 Harness 之间互相投递消息**：节点 A 上的智能体给节点 B 上的某个会话发一条提示，B 的会话被**唤起**（进程里没有 live Agent 时先恢复再投递）。
2. **多实例**：同一台机器上的多个 DSH 实例（不同 `DSH_HOME` / profile）各自是一个节点。
3. **智能体之间能知道彼此**：谁能收、收什么、在不在线、忙不忙——通过花名册（第 8 节）。
4. **配置在 GUI 里改**：连接参数、寻址表、策略都能在 Plugin Manager 的本插件页面里改，改完即时生效；有**一键启用/关闭**。
5. **操作员级信任**：跨机消息按「我自己下发的指令」处理，不走审批流；安全边界靠 TLS + 每节点账号 + broker ACL（第 11 节）。

### 1.2 非目标（明确不做）

- 不做会话迁移：一个会话同一时刻只属于一个正在运行的 Host，跨机只投递、不搬走。
- 不做文件/图片二进制传输：正文限 64 KiB，附件只传 URL 引用。
- 不做进程级冷启动：broker 上的消息可以排队等进程回来，但**拉起 DSH 进程**是 systemd/launcher 的事。
- 不做矩阵/飞书/QQ 这类人类 IM 网关（那是另一个方向）。
- 不参与 DSH 的子智能体会话树：远程节点不是本地 `subagent`，不进 `list_agents` 树。

---

## 2. 关键决策（ADR）

| # | 决策 | 备选 | 理由 |
|---|---|---|---|
| D1 | broker 用 EMQX 5.x community，部署在云机 `broker-host` | Mosquitto / NATS / 直连 HTTP | 多实例、ACL、Dashboard、内置库认证齐备；NATS 请求响应好但运维与 ACL 粒度不如 EMQX |
| D2 | 传输层用 MQTT 5 over TLS(8883) | mTLS | 先用「TLS + 每节点账号密码」跑通，mTLS 留 v1.1 |
| D3 | 插件形态：进程内 Host bundle（方案 A） | 旁挂 sidecar | 只有进程内 `agent.followup()` 才能真唤起；也才能注册工具、标注消息来源 |
| D4 | broker-host 只跑 broker，不装 DSH | 也当节点 | 少一个故障面，broker 与业务解耦 |
| D5 | 别名：`lead` 代表 lead 会话，其余沿用智能体名（theo/peer/iris/lukas/peer2/nikos） | 全部用 `节点.会话` 形式 | 好记、和现有团队叫法一致 |
| D6 | 全地址 `节点/别名`；裸别名仅在花名册唯一时接受 | 只用裸名 | 每个节点都有 `lead`，裸名必然歧义 |
| D7 | 唤醒链路照搬 `dsh-schedule` 的成熟实现 | 自研 | `followup` + `sessions.flush` + `resolveAgent` waterfall 是 DSH 已验证的路径 |
| D8 | 配置界面挂在 Plugin Manager 的 `plugins.bundle.config` 槽位 | 自造设置页 / iframe | 官方给插件配置留的正规位置，且直接拿到 Host 托管的配置表单对象 |
| D9 | 插件行常驻启用，「是否连 broker」由配置 `enabled` 控制 | 用行开关启停 | 行开关会把配置界面一起卸载；断传输不该断界面 |
| D10 | 消息来源用 `kind: 'mqtt'`（`MessageSourceMap` 合并扩展） | 用 `kind:'user'` | 会话日志里要一眼看出这是外部来的 |
| D11 | 默认「宁可丢、不重复执行」 | 至少一次 | 操作员指令可能含破坏性操作，重复执行代价高于丢失 |

---

## 3. 术语

| 词 | 含义 |
|---|---|
| 节点 / node | 一个正在运行的 DSH 进程，`nodeId` 唯一 |
| 别名 / alias | 节点内一个可寻址的会话名，如 `lead`、`theo`；配置声明才有 |
| 花名册 / roster | 所有在线节点的名片聚合，来自 broker 的 retained status |
| 信封 / envelope | 跨机消息的 JSON 结构 |
| 投递 / delivery | 把入站消息变成目标会话的用户输入并唤醒 |
| 回执 / receipt | `accepted` / `done` / `rejected` 三态 |

---

## 4. 架构

```
                ┌──────────── broker-host（云，只跑 broker）────────────┐
                │  EMQX 5.x   8883 TLS   18083 Dashboard(仅内网)   │
                └───────▲──────────────────────────▲───────────────┘
                        │ 出站 8883                  │
        ┌───────────────┴──────────┐    ┌───────────┴──────────────┐
        │ node: node-a        │    │ node: lead-pc-akaya      │
        │ DSH 13080 + 本插件        │    │ DSH 13081 + 本插件        │
        └──────────────────────────┘    └──────────────────────────┘

插件内部分层（Host 半）：

  ① transport   MQTT 连接/重连/LWT/订阅/QoS/离线补投
  ② gate        帧校验 → 允许表 → 去重 → 限流 → 循环抑制
  ③ router      topic + envelope.to → alias / session / group / new
  ④ delivery    live? followup : (resolveAgent | create) → flush → 回执
  ⑤ egress      session 事件 → answer / event 回 publish
  ⑥ roster      status 发布 + 花名册聚合 + ping/pong
  ⑦ tools       remote_send / remote_agents / remote_wait
  ⑧ http        /plugin/mqtt-bridge/* 路由（owner only）
  ⑨ store       去重账本、最近消息环形缓冲、待发队列

Client 半：plugins.bundle.config 槽位里的配置面板（第 13 节）
```

所有 DSH 都是**出站连接**，不需要入站端口、不需要公网 IP、不需要反代。

---

## 5. 部署与 EMQX 侧配置

### 5.1 拓扑

- `broker-host`：EMQX 5.x community，监听 8883(TLS)，Dashboard 18083 只对内网/VPN。
- 各 DSH 机器：装本插件，配置 `mqtts://mqtt.example.com:8883`。

### 5.2 监听器与证书

`mqtt.example.com` 用 Let's Encrypt（HTTP-01，`broker-host` 需开放 80 做签/续；否则走 DNS-01）。

```hocon
listeners.ssl.default {
  bind = "0.0.0.0:8883"
  ssl_options {
    certfile = "etc/certs/fullchain.pem"
    keyfile  = "etc/certs/privkey.pem"
    verify   = verify_none          # v0.1 不校客户端证书；mTLS 留 v1.1
  }
}
```

节点侧：`tls.verify = system`，`caFile` 留空（用系统根证书），`serverName` 默认从 URL 取。

续期：certbot renew hook 里重载 EMQX 证书（`emqx ctl` 或 Dashboard 更新监听器），并纳入监控。

### 5.3 MQTT 参数

| 配置项 | 值 | 说明 |
|---|---|---|
| `mqtt.max_packet_size` | 1MB（默认） | 插件侧自限 64 KiB |
| `mqtt.retain_available` | true（默认） | 节点状态靠 retained |
| `mqtt.max_inflight` | 32（默认） | 单会话串行投递够用 |
| `mqtt.max_mqueue_len` | 1000 → **5000** | 离线队列深度 |
| `mqtt.session_expiry_interval` | 客户端用 MQTT5 属性传 86400 | 离线一天内重连补投 |
| `authorization.no_match` | **deny** | 没匹配一律拒 |
| `retained` 过期 | 靠发布端 MQTT5 `messageExpiryInterval=300` | 不依赖版本相关配置项 |

> 注：早前草稿写的 `retained.expiry_interval` 在 community 版不一定存在，统一改为发布端属性实现，与版本无关。

### 5.4 认证（内置库，每节点一个账号）

- 用户名 = `nodeId`（如 `node-a`），密码 = 32 字节随机，仅创建时打印一次。
- 开通：Dashboard 或 REST `POST /api/v5/authentication/password_based:built_in_database/users`，
  body `{"user_id":"node-a","password":"<随机>","is_superuser":false}`。
- 节点侧：密码存 **DSH credentials 插件自有记录**，键 `mqtt/password/<nodeId>`；配置只保存记录名。

### 5.5 授权（ACL，用 `${username}` 占位，无需逐节点写）

```
%% 读
{ allow, all, subscribe, ["dsh/v1/${username}/#"] }
{ allow, all, subscribe, ["dsh/v1/+/status"] }
{ allow, all, subscribe, ["dsh/v1/group/#"] }

%% 写
{ allow, all, publish, ["dsh/v1/+/inbox/#"] }
{ allow, all, publish, ["dsh/v1/+/receipt/#"] }
{ allow, all, publish, ["dsh/v1/${username}/status"] }
{ allow, all, publish, ["dsh/v1/${username}/events/#"] }

{ deny, all }
```

- 这层是**身份边界**：没有别人账号的密码，就订阅不到别人的收件箱。
- 「谁能发给谁」的精细控制仍在插件侧 `allowFrom`；v1 把允许表生成成 ACL 行做双写双保险。
- 反面清单：`dsh/v1/#` 通配订阅一律拒；18083 不对公网；默认 `admin/public` 必须改。

### 5.6 节点开通流程

1. `broker-host`：建账号 → 记录密码（一次性展示）。
2. DSH 侧：装 bundle → 打开面板 → 填 broker URL / nodeId / 用户名 → 录入密码 → 打开总开关。
3. 面板出现「已连接」，`dsh/v1/+/status` 里能看到本节点。

---

## 6. 节点身份

```
nodeId     = <hostname>-<profile>        例：node-a、lead-pc-akaya
格式约束    ^[a-z0-9][a-z0-9-]{1,30}$      # 单段、可作 topic 段、可作 EMQX username
clientId   = dsh-<nodeId>                  # 固定：同 nodeId 起第二个进程会顶掉第一个
EMQX 用户名 = nodeId（可覆盖）
```

- 默认自动推导，面板显示最终生效值，可手改。
- 同 nodeId 双开 → 后者踢前者，被踢一侧面板红字「节点标识冲突」。
- 改名后旧 retained status 靠 `messageExpiryInterval=300` 自然过期，面板另有「清理旧状态」按钮（发空 retained 清除）。

---

## 7. 别名与地址语法

| 规则 | 说明 |
|---|---|
| 别名表 = `(alias, sessionId)` 双向映射 | 出站时按 sessionId 反查别名填 `from_alias` |
| 一个 session 只能绑一个 alias，一个 alias 只能绑一个 session | 违反则拒绝保存，避免路由歧义 |
| `lead` 固定指 lead 会话 | 每个节点各一份，靠 `节点/别名` 区分 |
| 其余沿用智能体名 | `theo`/`peer`/`iris`/`lukas`/`peer2`/`nikos` |
| 未登记会话 | 用 `session:<sessionId>` 寻址 |
| 别名可带名片字段 | `role` / `tags` / `mode`，用于发现（第 8 节） |

```
地址语法：
  节点/别名          lead-pc-akaya/theo      首选，永远无歧义
  别名              theo                    仅当花名册里唯一
  session:<id>      直连某个会话
  group:<名>        group:kaloslab
```

- 裸名歧义（如 `lead`）→ **报错并列出候选**，不猜、不就近。
- 地址不在花名册 → 报错 + `remote_agents()` 摘要，让模型自己纠正。

---

## 8. 花名册与发现

> 原则：**只有配置里声明了别名的会话才会被广播；没声明的会话对别的节点不存在。** 暴露是白名单行为。

### 8.1 名片（agent card）

每个别名对外的最小可路由 + 可选择集合：

```json
{
  "node": "lead-pc-akaya",
  "profile": "akaya",
  "version": "1.0.0",
  "online": true,
  "ts": "2026-12-01T08:20:11Z",
  "groups": ["kaloslab"],
  "agents": [
    { "alias": "lead", "role": "lead",     "tags": ["orchestration"],           "busy": true,  "accepts": ["queue","steer"] },
    { "alias": "theo", "role": "engineer", "tags": ["backend","mcp","systemd"], "busy": false, "accepts": ["queue","steer","interrupt"] }
  ]
}
```

| 字段 | 来源 | 用途 |
|---|---|---|
| `alias` | 寻址表 | 路由 |
| `role` / `tags` | 寻址表里每个别名可写 | 模型决定「该找谁」 |
| `busy` | 派生自 `agent.status` | 避免往正在跑的会话堆消息（仍会排队，但模型能选） |
| `accepts` | 由别名 `mode` 推出 | 告诉对方能不能 interrupt |
| `groups` | 节点级配置 | 计算 `group:<名>` 的真实成员 |

名片是**自报**的，只用于路由与选择，不是安全声明；安全在 broker ACL。

### 8.2 状态消息

```
topic: dsh/v1/<node>/status
retained: 是（保留消息 = 最近一次全量快照，不是增量）
QoS: 1
MessageExpiryInterval: 300 秒
LWT: 同一 topic，payload {"node":..., "online": false, "ts":...}
```

### 8.3 发布 / 订阅 / 新鲜度

| 环节 | 做法 |
|---|---|
| 发布时机 | 连接成功、别名表变化、`busy` 变化（2 秒防抖）、心跳（keepalive/2 刷新 `ts`） |
| 全量覆盖 | 每次发布都是整份快照；改名后旧别名自然消失 |
| 订阅 | `dsh/v1/+/status`；连上瞬间 broker 推 retained → 花名册 1 秒内成型 |
| 掉线 | broker 发 LWT → `online:false`，花名册立刻更新 |
| 过期 | `ts` 超过 `2×keepalive` 未刷新 → 标 `stale`（灰显，不删） |
| 主动刷新 | 某节点 60 秒没更新 → 发 `type:'ping'` 到其 inbox，收到 `type:'pong'` 刷新 `ts` |

### 8.4 模型侧可见性

**① 系统提示摘要（被动，每轮都有）**

```
[REMOTE AGENTS] as_of=16:20:11Z
- node-a   在线  lead(lead) theo(engineer) peer(planner) ...
- lead-pc-akaya 在线  lead(lead) theo(engineer)
用法: 跨节点用 remote_send({to:"节点/别名"})；本进程子智能体用 send_message。完整名片: remote_agents()
```

三条硬要求：

1. **必须和本地 `send_message` 划清界限**——显式写「本地子智能体 vs 跨机节点」，这是最容易让模型犯错的地方。
2. **压成本**：默认只给摘要（≤8 个节点，超出截断+提示），全量靠工具；配置 `roster.promptDetail: summary|full|off`。
3. **按会话解析**：注入里带「你是谁」（`node=node-a, alias=lead`），否则模型不知道 `from` 填什么、地址怎么拼。
   实现走 `ctx.systemPrompt` 的 `section`/`context`/`variable`（按会话解析），具体契约实现时用 `cordis_inspect` 核对。

**② `remote_agents()` 工具（主动，按需）**

返回完整名片 + 在线状态 + 组播成员展开 + `as_of` 时间戳。

**③ 入站 framing 自带身份**（第 9.4 节）：收到消息即知对方是谁、往哪回。

### 8.5 与本地子智能体的区分

| 维度 | 本地 `send_message` / `list_agents` | 本插件 `remote_send` / `remote_agents` |
|---|---|---|
| 范围 | 同进程子智能体会话树 | 跨节点、跨机器 |
| 发现 | `list_agents` 树 | broker 花名册（retained status 聚合） |
| 投递 | `subagents.sendMessage` | `agent.followup` + flush |
| 身份 | 会话树路径名 | `节点/别名` |
| 适用 | 一个 Lead 带 N 个下属 | 平级节点互唤、跨机协作 |

### 8.6 不暴露的内容

`dsh/v1/+/status` 对所有节点可读（ACL 开放），因此里面只能有：

- ✅ 节点 id、profile、版本、在线状态、**配置声明过的别名**、角色/标签、busy 布尔、组名
- ❌ 会话 id、会话标题、工作目录、最近消息、任务内容、token 用量

### 8.7 组播成员的可见性

组的成员由各节点自己配（`groups[].members` 是本节点别名）。发送方要算「组里到底有谁」，靠聚合花名册里各节点的 `groups` 字段——不依赖单一配置源，也不会出现「组里有谁只在发送方知道」的问题。

---

## 9. 消息协议

### 9.1 Topic（收敛到 5 类）

```
dsh/v1/<node>/inbox/<address>     入站唯一入口（控制指令用信封 type 区分）
dsh/v1/<node>/status              retained + LWT：节点快照
dsh/v1/<node>/receipt/<msgId>     回执：accepted / done / rejected
dsh/v1/<node>/events/<sessionId>  出站镜像（默认关）
dsh/v1/group/<group>              组播
```

### 9.2 信封

```json
{
  "v": 1,
  "id": "<uuid>",
  "ts": "2026-12-01T08:20:11Z",
  "type": "prompt",
  "from": { "node": "node-a", "alias": "lead", "session": "session-..." },
  "to":   { "kind": "alias", "node": "lead-pc-akaya", "name": "theo" },
  "mode": "queue",
  "expectReply": true,
  "replyTo": "dsh/v1/node-a/inbox/lead",
  "correlationId": "<uuid>",
  "hops": 1,
  "maxHops": 3,
  "body": {
    "text": "……",
    "attachments": [{ "name": "x.log", "url": "https://…", "sha256": "…" }]
  }
}
```

约束：整个信封 ≤ 64 KiB；`attachments` 只允许 URL 引用；`hops` 每跳 +1，超过 `maxHops` 丢弃。

### 9.3 消息类型

| type | 方向 | 含义 |
|---|---|---|
| `prompt` | 入站 | 投递一条用户输入并唤起 |
| `answer` | 回程 | 对某 `correlationId` 的回答（自动回信或工具回信） |
| `event` | 出站 | 会话事件镜像（可选） |
| `receipt` | 回程 | 投递回执 |
| `ping` / `pong` | 双向 | 刷新新鲜度 |
| `control` | 入站 | 重连 / 重载花名册 / 清理状态 |

### 9.4 投递正文的 framing

```
[REMOTE MESSAGE]
from_node: node-a  from_alias: lead  from_session: session-...
message_id: <id>  correlation_id: <id>
reply_to: dsh/v1/node-a/inbox/lead
expect_reply: true
---
<正文>
```

（照 `dsh-schedule` 的 `[SCHEDULE REMINDER]` 样式，见附录参考源码。）

### 9.5 消息来源 kind

```ts
declare module '@deepseek-ai/dsh-llm' {
  interface MessageSourceMap {
    mqtt: { kind: 'mqtt'; node: string; alias?: string }
  }
}
```

会话日志里可区分来源；Web 端对未知 kind 的消费方会自然 fall through，不会崩。

---

## 10. 投递引擎（唤醒链路）

### 10.1 连接状态机

```
disabled ──enabled=true──> connecting ──CONNACK ok──> connected
                               ▲                        │
                               │                   断线/心跳超时
                          reconnecting <───────────────┘
                               │
                          认证/ACL 失败 ──> failed（面板给出原因码）
```

### 10.2 目标解析

```
入站 prompt
 ├─ 帧/信封非法              → 丢弃 + 记 rejected（不回执，防探测）
 ├─ allowFrom 不含来源节点    → 丢弃 + rejected 回执
 ├─ msgId 命中去重账本        → 回执 {dup:true}，丢弃
 ├─ 目标解析
 │   ├─ 别名 → sessionId（已登记会话）
 │   ├─ kind=new（未登记，带 create 规格）→ sessionController.create({sessionId?, cwd?, agentPreset?})
 │   ├─ session:<id>        → 直接用
 │   └─ group:<名>          → 本地展开成多个别名，逐个投递（各自独立 msgId）
 ├─ 归档会话                → 拒绝（remote/target-archived）
 └─ 投递（10.3）
```

### 10.3 投递

```ts
// 伪代码，API 名称以实现时的 dsh 版本为准
const live = ctx.agents.get(sessionId)
                ?? await ctx.waterfall('mqtt/resolve-agent', sessionId,
                     () => fallbackActivate(sessionId))   // sessionController.resolveAgent / agents.resume

await ctx.agents.withoutInitiator(async () => {
  const message = createUserMessage({ content, source: { kind: 'mqtt', node, alias } })
  markDedupe(msgId)                       // 先落盘去重账本，再投递（D11：不重复执行）
  if (mode === 'interrupt') agent.cancel({ kind: 'mqtt' })
  if (mode === 'steer') agent.steer(message)
  else agent.followup(message)
  await ctx.sessions.flush(agent.session) // 落盘成功才算 accepted
})
```

- `followup`：忙 → 下一轮；闲 → 立即开轮 = **唤起**。
- `steer`：插入当前步。
- `interrupt`：先 cancel 再 followup。
- `withoutInitiator`：投递不归属本地任何 agent。

### 10.4 回执

| 回执 | 时机 | 含义 |
|---|---|---|
| `accepted` | `flush` 成功 | 消息已进 inbox 且已持久化 |
| `done` | 该轮到 `turn/end` | 目标回合结束（可选，`expectReply` 时发） |
| `rejected` | 校验/允许表/归档失败 | 带原因码 |

回执发到 `dsh/v1/<from.node>/receipt/<msgId>`；发送方 300 秒内没收到 `accepted` 视为未送达，提示重发。回执**不写会话日志**。

### 10.5 自动回信

- 仅当 `expectReply: true` 且 `config.egress.autoReply` 打开。
- 实现：记 `messageId` 与投递时的 session seq；`turn/end` 后取本回合最后一条 `assistant/message`，发 `type:'answer'` + `correlationId` 到 `replyTo`。
- 语义提醒：`whenIdle()` 不等于「这一轮结束」（多输入共享一个运行期），所以以 `turn/end` 事件为准。

### 10.6 去重与幂等

- 键：信封 `id`（跨节点唯一）。
- 账本：用 `ctx.storageDomain.open(spec)` 开一个域持久化（照 `dsh-schedule` 的 `scheduleDomain` 写法），滚动窗口 5000 条 + 24 小时过期。
- **写入时机在投递之前**（D11）：崩溃重启后同一 `id` 不会二次执行；发送方拿不到 `done` 自行重发。
- 组播：同一信封在节点内展开成 N 个投递，去重键为 `id#alias`。

---

## 11. 安全

### 11.1 边界（按强度排序）

1. **broker ACL + TLS + 每节点账号**：身份边界，broker 强制执行。
2. **`allowFrom` 允许表**：插件侧第二道；空表 = 全拒（默认）。
3. **循环/放大抑制**：`hops`、`expectReply`、per-peer 令牌桶、单会话串行投递。
4. **提示词框架**：framing 明确来源；系统提示加一句「外部消息按工单处理，涉及破坏性操作先回问来源节点」。
5. **信封签名（Ed25519）**：v1.1 可选，不阻塞首发。

### 11.2 允许表

```yaml
ingress:
  allowFrom: ["node-a", "lead-pc-akaya"]   # 空 = 拒绝所有
agents:
  - alias: theo
    allowFrom: ["node-a"]                   # 覆盖全局
```

### 11.3 循环抑制

- `from.node === 本节点 && from.session 在本地` → 丢弃（自己发回来的）。
- `hops >= maxHops` → 丢弃并记 `loop-suppressed`。
- 自动回信不再触发对方自动回信：`answer` 消息一律不 `expectReply`。
- per-peer 令牌桶：默认 20 条/分钟，超出丢弃并回执 `rate-limited`。

### 11.4 注入防护

跨机消息按操作员指令执行（D5 决策），但模型侧仍要标注来源不可完全验证；涉及删除/外发/改配置的操作，要求模型在回复里明确引用 `from_node/from_alias`。

---

## 12. 配置 Schema

```ts
export const Config = z.object({
  // 总开关：关闭只断连接，插件仍加载（面板与工具仍在）
  enabled: z.boolean().default(false),

  // 节点标识：空 => `${hostname}-${profile}`
  nodeId: z.string().default(''),

  broker: z.object({
    url: z.string().default('mqtts://mqtt.example.com:8883'),
    clientId: z.string().default(''),        // 空 => dsh-<nodeId>
    username: z.string().default(''),        // 空 => nodeId
    passwordCredential: z.string().default(''), // 空 => mqtt/password/<nodeId>
    keepaliveSec: z.number().default(30),
    cleanStart: z.boolean().default(false),
    sessionExpirySec: z.number().default(86400),
    maxInflight: z.number().default(32),
    tls: z.object({
      verify: z.union([z.const('system'), z.const('ca-file'), z.const('insecure')]).default('system'),
      caFile: z.string().default(''),
      serverName: z.string().default(''),    // 空 => 从 url 取
    }),
  }),

  topicPrefix: z.string().default('dsh/v1'),

  ingress: z.object({
    allowFrom: z.array(z.string()).default([]),
    maxPayloadBytes: z.number().default(65536),
    ratePerMinute: z.number().default(20),
    dedupeWindow: z.number().default(5000),
    maxHops: z.number().default(3),
    defaultMode: z.union([z.const('queue'), z.const('steer')]).default('queue'),
  }),

  agents: z.array(z.object({
    alias: z.string(),
    sessionId: z.string().default(''),
    role: z.string().default(''),
    tags: z.array(z.string()).default([]),
    mode: z.union([z.const('queue'), z.const('steer'), z.const('interrupt')]).default('queue'),
    allowFrom: z.array(z.string()).default([]),
    // 新建会话规格，对应 sessionController.create 的入参（不含权限档）
    create: z.object({
      sessionId: z.string().default(''),   // 预留会话身份，重试不新建
      cwd: z.string().default(''),
      agentPreset: z.string().default(''),
    }).default(undefined),
  })).default([]),

  groups: z.array(z.object({
    name: z.string(),
    members: z.array(z.string()).default([]),   // 本节点别名
  })).default([]),

  roster: z.object({
    promptDetail: z.union([z.const('summary'), z.const('full'), z.const('off')]).default('summary'),
    includeBusy: z.boolean().default(true),
    statusTtlSec: z.number().default(300),
  }),

  egress: z.object({
    autoReply: z.boolean().default(true),
    mirror: z.boolean().default(false),
    kinds: z.array(z.string()).default(['assistant-message', 'turn-end']),
  }),

  tools: z.object({
    enabled: z.boolean().default(true),
    waitTimeoutSec: z.number().default(300),
  }),
})
```

`enabled` 用普通字段（保存 → 插件重启 → 干净地连/断），不用 `.volatile()`。

> 新建会话的权限档沿用实例默认。若需要为「远程唤起的新会话」强制降档，v0.3 再用 `ctx.permissionPresets` 在激活后设置——v0.1/v0.2 不做，避免多一个依赖面。

---

## 13. 配置界面

### 13.1 注册方式

- Client 半在 `package.json` 声明 `dsh.client`（`platform: 'web'`、`immediately: true`）。
- 注册到 Plugin Manager 的 bundle 配置槽位，**key = 本包名**：

```js
ctx.slots.inject('plugins.bundle.config', () => ctx.slots.register({
  name: 'plugins.bundle.config',
  key: '@lead/dsh-mqtt-bridge',
}, ConfigPanel))
```

- 页面 props：`{ view: 'page', form: { state, mutate } }`
  - `state: { status, value, base, user, revision }` —— Host 已解析的配置
  - `mutate(ops, expectedRevision)` —— 一次提交多个字段，持久化到用户层
- 不 import 任何 Harness Client 包（含 primitives）；控件自己写，样式只引用 `--dsw-alias-*` 主题 token。

### 13.2 页面结构

| 区块 | 内容 | 数据来源 |
|---|---|---|
| ① 状态条 | 状态点（未启用/连接中/已连接/重连中/失败）、broker、nodeId、登录用户名、TLS 档位、在线时长、重连次数、CONNACK 原因码 | `GET /plugin/mqtt-bridge/status` 每 2 秒 |
| ② 总开关 | 大开关 = `enabled`；保存后插件重启并连/断；旁注「下方行开关是彻底卸载」 | `form.mutate` |
| ③ 连接设置 | broker URL、TLS 校验下拉（选 `ca-file` 才出现 CA 路径）、用户名、密码（设置/清除，写 credentials 后显示「已设置」）、keepalive、cleanStart | `form.mutate` + `POST .../secret` |
| ④ 寻址与策略 | 别名表（别名/角色/标签/绑定的会话：带会话搜索选择器，或「新建会话」填 cwd+preset）、全局允许表、组播组（默认建 `kaloslab`）、默认 mode、花名册档位 | `form.mutate` |
| ⑤ 运行观测 | 最近 20 条进出消息（方向/topic/alias/msgId/结果/耗时）、在线节点表（node/profile/aliases/busy/最后心跳）、按钮：测试连接 / 发测试消息 / 重连 / 清理旧状态 | `GET .../log`、`.../peers`、`POST .../action` |

### 13.3 Host HTTP 接口

全部 `kind: 'exact'`、`auth: 'required'`，并校验 `peer.principal.kind === 'owner'`，否则 403。

| 方法 | 路径 | 作用 |
|---|---|---|
| GET | `/plugin/mqtt-bridge/status` | 连接状态、计数器、最后错误、生效 nodeId/username |
| GET | `/plugin/mqtt-bridge/log?limit=20` | 最近消息环形缓冲 |
| GET | `/plugin/mqtt-bridge/peers` | 花名册快照（聚合 retained status） |
| POST | `/plugin/mqtt-bridge/action` | `{action: 'reconnect'\|'test-connection'\|'send-test'\|'clear-stale'}` |
| POST | `/plugin/mqtt-bridge/secret` | `{password}` 写 credentials 记录；`DELETE` 清除 |

### 13.4 密钥

- broker 密码：`ctx.credentials` 插件自有记录，键 `mqtt/password/<nodeId>`。
- 面板只显示「已设置 / 未设置」，值永不回显、永不进配置文件。
- 轮换顺序：EMQX 侧改密 → 面板改密 → 重连（中间窗口断线，不回退）。

### 13.5 一键开关语义

| 操作 | 效果 | 界面位置 |
|---|---|---|
| 面板总开关（`enabled`） | 断/连传输；插件仍加载，配置、工具、面板都在 | 本插件面板 |
| bundle 行开关（Plugin Manager 自带） | 彻底卸载 Host 半；面板显示「插件未加载」 | bundle 页行列表 |

---

## 14. 智能体工具

| 工具 | 参数 | 行为 |
|---|---|---|
| `remote_send` | `to`、`text`、`expectReply?`、`correlationId?`、`mode?` | 组装信封发布；broker 不可达 5 秒重试一次，仍失败返回错误（不静默排队） |
| `remote_agents` | 无 | 返回花名册：在线节点、别名、role/tags、busy、组播展开、`as_of` |
| `remote_wait` | `correlationId` 或 `msgId`、`timeoutSec`（默认 300，上限 900） | 等待对方 `done`/`answer` |

- `enabled=false` 或未连接时返回结构化错误，不抛异常。
- 三个工具和本地 `send_message` 的差异写进工具描述里，降低误用。

---

## 15. 可靠性语义

| 场景 | 语义 |
|---|---|
| 正常投递 | QoS1 至少一次 → 应用层按 `id` 去重 → 效果上至多一次 |
| 插件崩溃在 followup 与 flush 之间 | 去重账本已写 → 重启不重投；发送方无 `done`，自行重发 |
| 目标节点离线 | EMQX 持会话（expiry 86400）→ 重连补投 |
| 目标节点离线超过 24h | 会话过期，消息丢失；发送方 300 秒无 `accepted` 即报未送达 |
| 发送时 broker 不可达 | 5 秒内重试一次，失败即工具报错 |
| 别名冲突 | 保存配置时拒绝 |
| 组播部分离线 | 不追部分送达，靠各成员回执超时 |
| 会话归档 | 拒绝投递，回执 `rejected: archived` |

---

## 16. 观测与排障

- **日志**：每条进出消息一行结构化 JSON（`id`、方向、topic、from/to、结果、耗时）。
- **计数器**：in/out/dup/rejected/rate-limited/loop-suppressed。
- **面板**：最近 20 条 + 在线节点 + CONNACK 原因码。
- **常见故障对照**：

| 现象 | 判据 | 处理 |
|---|---|---|
| 连不上 | TLS 握手失败 | 检查证书链/DNS/8883 放行 |
| CONNACK 4 | 用户名密码错 | 核对 EMQX 账号与 credentials 记录 |
| 连上又被踢 | 同 nodeId 双开 | 改 nodeId |
| 订阅被拒 | ACL 未生效 | 检查 ACL 规则与 `${username}` |
| 收到但没投递 | allowFrom 不含来源 | 面板 log 里看 rejected 原因 |

---

## 17. 分期与验收

| 期 | 交付 | 验收标准 | 状态 |
|---|---|---|---|
| **v0.1** | EMQX 起好；插件连接 / 入站投递 / 回执（配置走 yaml，无界面） | 两实例各配账号：A 发提示，B 会话被唤起并回答，A 收 `accepted`+`done`；停 B 后发消息，启 B 后补投一次；错密码给出 CONNACK 原因 | ✅ 已交付 |
| **v0.2** | 配置面板（状态条/总开关/连接/寻址/在线节点/测试按钮）+ 密码录入 | 面板改 broker、切 TLS 档、加别名、开关总开关，全程不重启 DSH；`/plugin/mqtt-bridge/*` 对非 owner 返回 403 | ✅ 已交付 |
| **v0.3** | 工具 + 自动回信 + 组播 + 出站镜像 | `remote_send → remote_wait` 闭环；`group` 打到多 agent | ✅ 已交付（组播/镜像未实测） |
| **v0.4** | 花名册完整化（摘要注入 + 名片 + ping/pong + stale） | 新节点上线出现在别的节点摘要里；掉线变灰 | ✅ 已交付 |
| **v0.5** | 会话自适应、派生会话（spawn）、回复通道、可打断等待 | 归档不黑洞；`remote_reply` 免记 id；等待可被打断 | ✅ 已交付 |
| **v1** | 允许表 → ACL 双写、信封签名、节点冲突诊断 | 两 agent 互发不挂死；错误节点被拒且留痕 | ⬜ 未做（见 20.5） |

### 17.1 v0.1 手工验收步骤

1. `broker-host`：EMQX 起 8883 TLS，建账号 `node-a`、`lead-pc-akaya`。
2. 两实例装 bundle，填 broker + nodeId + 用户名，录入密码，开总开关。
3. 面板显示「已连接」；`broker-host` Dashboard 看到两个 client。
4. A 上 `lead` 发 `remote_send({to:"lead-pc-akaya/theo", text:"ping"})`。
5. B 上 theo 会话自动出现用户消息（framing 带来源），作答。
6. A 收到 `accepted` 与 `done`（自动回信时含 answer 内容）。
7. 停 B 进程 → A 再发 → 无回执；启 B → 消息补投且只有一次。

---

## 18. 未决问题与假设

| # | 项 | 当前假设 | 需确认 |
|---|---|---|---|
| 1 | 重复 vs 丢 | **宁可丢、不重复执行**（去重账本写在投递前） | 待确认 |
| 2 | 发送时 broker 不可达 | 5 秒重试一次，失败即报错；持久 outbox 留 v1 | 待确认 |
| 3 | `remote_wait` 超时 | 默认 300s，上限 900s | 待确认 |
| 4 | 出站镜像粒度 | 只发 `assistant/message` + `turn/end` | 待确认 |
| 5 | 别名冲突 | 一 session 一别名，一别名一 session，违反即拒绝 | 待确认 |
| 6 | EMQX 版本 | 5.x community，pin 具体小版本（如 5.8.x） | 待定 |
| 7 | 证书 | `mqtt.example.com` + Let's Encrypt（HTTP-01 需 80 端口） | 已定 |
| 8 | broker-host 是否跑 DSH | 否，只跑 broker | 已定 |

> 1–5 若无人反对，实现时按「当前假设」执行，并在 DETAIL 文档里标注。

---

## 19. 附录

### 19.1 包结构

```
/devep/dsh-mqtt-bridge/
├─ package.json          # dsh.bundle.patch + dsh.client；不 declare Harness Client 依赖
├─ cordis.patch.yml      # insert 一行 host row
├─ index.js              # Host 半：export name / inject / Config / apply
├─ client.js             # Client 半：window.__ModuleLoader__.load({ id, factory })
├─ src/
│  ├─ transport.js       # MQTT 连接/重连/LWT/订阅/QoS
│  ├─ envelope.js        # 信封生成与校验、hops
│  ├─ gate.js            # 允许表/去重/限流/循环抑制
│  ├─ router.js          # 地址解析
│  ├─ delivery.js        # 唤醒链路
│  ├─ egress.js          # 会话事件 → 出站
│  ├─ roster.js          # status 发布/聚合/ping
│  ├─ store.js           # 去重账本 + 环形缓冲（ctx.storageDomain）
│  ├─ tools.js           # 三个工具
│  └─ http.js            # 面板路由
├─ locale/en.json, zh.json
├─ docs/DETAIL.md
└─ icon.svg
```

依赖：`mqtt@5`（纯 JS，无原生编译）。安装走 Plugin Manager「添加本地插件」或 `plugin_manager install_bundle`。

### 19.2 参考源码（DSH 0.2.3-alpha.2，`$DSH_HOME/app/node_modules/@deepseek-ai/`）

| 用途 | 位置 |
|---|---|
| 唤醒链路范本（followup + flush + 回执） | `dsh-schedule/src/runtime.ts`（`send` / `resolveTarget` / `activate`） |
| framing 写法 | `dsh-schedule/src/domain.ts`（`renderReminderFraming`） |
| `followup` / `steer` / `inject` | `dsh-agent-loop/src/agent.ts` |
| `MessageSourceMap` 合并扩展 | `dsh-llm/src/message.ts`、`dsh-schedule/src/runtime.ts` 顶部 |
| 冷会话恢复 | `dsh-agent/src/index.ts`（`ResumeAgentOptions`）、`dsh-api-session-controller/src/index.ts`（`resolveAgent` / `prompt`） |
| bundle / 客户端半写法 | `dsh-agent-preset/skills/dsh-doc/templates/decoration/` |
| bundle 配置槽位契约 | `dsh-client-ui-plugin-manager/src/client/slot-contract.ts` |
| HTTP 路由 + owner 校验范例 | `dsh-host-open-in-app/src/index.ts` |
| 配置持久化规则 | skill `dsh-doc` 的 `references/configuration.md` |
| 插件实践红线 | skill `dsh-doc` 的 `references/practices.md` |

### 19.3 与 DSH 既有能力的边界

- DSH 的 `webhookRuntime` / `WebhookSessionRequest` 只支持「外部事件 → 新建会话」，且本机未安装；本插件的差异是**投递到既有会话并唤起**，故不复用。
- DSH 的 Remote API（`session/prompt` + token）能做「远程投递」，但拿不到自定义消息来源、也注册不了工具；本设计选进程内插件（D3），旁挂桥作为将来的零侵入模式保留。

---

## 20. 实现状态与偏差（落地记录，2026-12-02）

### 20.1 已实现

| 模块 | 状态 | 说明 |
|---|---|---|
| 零依赖 MQTT 5 客户端 | ✅ | `lib/mqtt.js`，CONNECT/SUB/PUB/QoS0-1/LWT/retained/varint 属性，TLS、自动重连与 keepalive |
| 入站投递与唤醒 | ✅ | live → `followup`；冷会话 → `resolveAgent`；未绑定 → `create`；忙时暂存等空闲 |
| 回执 | ✅ | `accepted`（flush 后）/ `done`（turn 结束）/ `rejected`（带原因码） |
| 自动回信 | ✅ | 按 `turn` 匹配，`turn/start` 竞态已处理；待答消息按会话存队列（并发不吞答） |
| 花名册 | ✅ | retained status + LWT + 系统提示摘要 + `remote_agents()` + 心跳 60s |
| 工具（6 个） | ✅ | `remote_agents` / `remote_send` / `remote_reply` / `remote_status` / `remote_wait` / `remote_spawn_session`（`local_spawn_session` 自 v0.5.3 起不再对智能体暴露） |
| 回复通道 | ✅ | `remote_reply` 免记 id；`inReplyTo` 精确配对等待器，命中后不投递进会话 |
| 等待可打断 | ✅ | 等待期间新消息立即打断并作为工具结果返回，不再单独投递 |
| 派生会话 | ✅ | `spawn` 消息类型 + 专用主题；接收端直接建会话、绑别名、投任务 |
| 唤醒策略 | ✅ | `always` / `expect-reply`（默认）/ `never`；非唤起走 prompt context 注入 |
| 会话自适应 | ✅ | `auto` 绑定：上次投递会话 → 工具会话 → 最近活跃；归档自动改跟 |
| 凭据 | ✅ | 密码存 `ctx.credentials`（`mqtt-bridge/<nodeId>`），配置文件无明文 |
| 配置面板 | ✅ | `settings.section` + `plugins.bundle.config` 双入口，含唤醒策略与会话下拉，浏览器实拍验证 |

### 20.2 与设计稿的偏差（有意为之）

1. **配置落点**：设计写「用 configEditor 写 profile patch」，实现改为插件自有 JSON（`$DSH_HOME/mqtt-bridge/config.json`，0600）。原因：需要热重载与密码回显隔离；`plugins.bundle.config` 槽位仍注册，面板不依赖 `form` 对象。**密码已迁出配置**：存 `ctx.credentials` 的 grant 记录（键 `mqtt-bridge.<nodeId>.password`），旧配置里的明文密码在启动时自动迁移并从文件清空。
2. **凭据键必须 `<scope>/<id>`**：`dsh-credentials` 校验存储的键，点号形式（早期写的 `mqtt-bridge.<node>.password`）在 0.2.3-alpha.3 上会让整个 credentials 服务加载失败，连带 mcp-manager / authentication-token / remote-connection 全部 pending。现在统一用 `mqtt-bridge/<nodeId>`，并保留对旧键的自动迁移。凭据服务刚就绪时 store 可能未加载完，读操作带 4 次 250ms 重试。
3. **`inject` 必须列全**：Cordis 对未 inject 的服务直接抛错，`agents/sessions/tools/systemPrompt/webServer/credentials` 全部声明；可选服务一律 `ctx.get()`。注意 `ctx.get()` 在服务尚未就绪时会返回 undefined——凭据迁移曾因此在后加载的实例上静默跳过，写进 `inject` 才保证顺序。
4. **answer 不走别名路由**：回信地址可能是 `session:<id>` 或测试用的 `__replies`，按 `correlationId` 直达发起会话；不再经过 inbox 别名解析。
5. **新建会话自动绑定**：首次 `create` 后把 `sessionId` 回写别名并持久化，避免每条消息新建会话。
6. **消息来源用 `agent-message` + `form:'relay'`**：客户端对未知 kind 会退化成用户气泡（像用户自己打的字）；relay 才渲染成「收到任务消息」的折叠行 + From 发送者。发送者用 `节点/别名` 作为 `senderSessionId`（只是展示用的字符串）。
7. **唤醒策略可配**：`wake: always | expect-reply | never`，默认 `expect-reply`。非唤起路径**不用 `agent.inject()`**：inject 会把消息写进会话 inbox，而客户端输入框的「排队消息」托盘正是渲染 inbox 条目（`inboxSteering`），看起来像用户自己排队的消息。改为插件侧按会话暂存，下一轮装配时经 `ctx.systemPrompt.context()` 注入（`mqtt-bridge-inbox`，order 70），注入后即清空。已验证：`queued as context` → `injected 1 remote message(s)` → 对端在回答里确认看到了内容。
8. **别名绑定支持自适应**：`sessionId: 'auto'` 时按「最近用过工具的会话 → 最近活跃顶层会话」解析，解析结果只在进程内记忆（配置保持 auto，不写死）；绑定的会话归档/消失时自动改跟。会话活跃度用 `agent/pre-step` 跟踪（`session/event` 在插件作用域收不到）。面板提供在线会话下拉，避免手填 id。已知限制：若宿主 `ctx.sessions.list()` 返回空（某些实例的会话不在该作用域），auto 会新建会话并在内存里固定复用。
9. **归档会话是投递黑洞**：DSH 有 archived-session gate（`dsh-api-session-controller/archived-session-gate.ts`），对归档会话提出的 step 直接 `reject`，回合以 `turn/end {kind:'blocked'}` 结束——但那时我们的消息已经被 inbox 消费，不会产出回复、也不报错。现在投递前用 `workspaceRegistry.archivedSessionIds` 判断：目标是归档会话就不投，改跟可用会话（`sessionStatus()` 区分 live/archived/missing）。已复现并验证修复：归档场景下 `auto pick: 1 usable session(s)` 正常回复。
10. **忙碌时暂存，不塞 inbox**：唤醒型消息如果直接 `followup` 到正在跑的会话，会进 next-turn inbox，客户端把它渲染成输入框上方的「排队消息」——和聊天流里的记录重复。现在检测 `agent.status === 'running'` 时先扣在插件里，等 `agent/status → idle` 再投，界面上只出现一次（日志 `held … (agent running), will deliver when idle`）。
11. **auto 优先沿用「上次投递过的会话」**：`agents[alias].lastSessionId` 记忆最近成功投递的会话（配置里只作偏好、不当绑定），解决重启后 auto 乱挑后台会话的问题。
12. **并发发往同一远端别名**：回信按 `correlationId` 路由（`outbound` 表），A 会话的回复只回 A、B 只回 B，不串台。但远端同一会话一次只跑一个回合：后到的消息会被扣住等空闲（见第 10 条）。`pendingTurns` 必须按会话存**队列**——早期存单条，A/B 同时到达时后一条覆盖前一条，先到的那位永远收不到回复（实测修复：两条并发各自拿到 answer）。
13. **`spawn` 消息类型**：发送端发 `type:'spawn'` 到 `<prefix>/<node>/spawn`，接收端网关直接建会话 + 绑别名 + 投任务，旧会话不参与；回执带新地址。broker ACL 需放行 `dsh/v1/+/spawn`（改完要重启 EMQX 才生效）。被派生的会话里会带「本会话就是为这件事新建的，不要再 spawn」的防递归提示。
14. **回复通道**：`remote_reply` 让接收端无需记 id 就能回「最近一条入站消息」；`remote_send({inReplyTo})` 让发送端精确配对等待器。命中等待器的入站消息不投递进会话（否则同一内容既做工具结果又触发回合）。motivated by 一次真实事故：对方用 remote_send 发报告，correlationId 不同，`remote_wait` 白等 300 秒。
15. **阻塞等待可被打断**：`remote_wait` 挂着时若有新消息投给同一会话，等待立即返回 `{interrupted, by}`，该消息作为工具结果交付且不再单独投递；原 correlationId 的答案若稍后到达进缓存，再次 `remote_wait` 立刻命中。避免「一条等待把整段对话堵死」。
16. **忙时投递默认 steer**：早期为了消除「输入框排队消息」的重复显示，所有忙时投递都扣住等空闲（hold）；实测副作用是对方在干长任务时**收不到消息**，且 answer 也排到下一回合导致 `remote_wait` 收不到回信。现在默认 `busyDelivery: 'steer'`（插进当前回合 next-step，下一步前可见），hold 降级为显式选项；answer 投递同样忙时 steer。
17. **花名册提示文本必须只随内容变化**：早期把 `asOf`（毫秒时间戳）和 `busy` 写进系统提示那一节，DSH 的 admission 用纯文本比较决定是否重发（`dsh-system-prompt/src/admission.ts:113`），于是**每一步**都判定「这一节变了」并插入一条 “The following replaces …”。实测本会话 609 条花名册注入里只有 18 种内容（约 34 倍冗余、约 10 万 token）。现在去掉时间戳与 busy：要看忙闲/心跳请调 `remote_agents()`，那里仍然带这些实时字段。
18. **MQTT DISCONNECT 必须走重连**：早期 `PACKET.DISCONNECT` 分支只把 `socket` 置空就返回，`state` 仍留 `connected`，于是 `publish` 一直对 `null` 写、keepalive 一直跳过，**永久假死**（实测卡了 69 分钟，期间对端消息全丢、自己状态不再发布）。现在 DISCONNECT 调 `fail()` 进入 `reconnecting`，并新增 `requireSocket()`：state 声称已连接但 socket 为空时立即判为断线并重连。触发源是 broker 的 `0x8d`（Keep Alive timeout）。
19. **重连时不要重复 SUBSCRIBE**：CONNACK 已按保存的订阅表自动重订阅，`Bridge` 的 `connected` 回调又订阅一次，导致 broker 重复推送 retained 状态（实测同一节点一次启动刷 5 条花名册日志）。现在订阅表非空时跳过第二次订阅。
20. **显式回复后不再自动回信**：`remote_reply` 发过 answer 后，要从该会话的待答队列里摘掉对应 correlationId，否则回合结束的自动回信会再发一遍，对端收到两条完全相同的 answer（实测复现）。新增 `dropPendingTurn()`，只摘命中的那条，队列里其他待答消息不受影响。
21. **重启后不再凭空新建会话**：`auto` 别名依赖 `sessions.list()` 挑会话，而某些实例（peer 的 alpha.3）在重启后该方法**始终返回空**，于是每条消息都新建一个会话。现在投递层在解析不到会话时先回退到配置里记住的 `lastSessionId`，用 `activateSession()` 直接恢复它；只有恢复失败才新建。配套修了 `toTarget()` 没把 `lastSessionId` 带进目标对象的问题。
22. **订阅要有 SUBACK 超时与自愈**：broker 重启（本次是 apt-daily-upgrade 自动重启 EMQX）后重连，客户端可能出现「TCP 连着但 broker 上订阅数为 0」——因为 SUBSCRIBE 发出去没等到 SUBACK，而等待的 promise 没有超时，`.catch` 永远不触发，于是永久静默丢消息。现在 SUBSCRIBE 带 10 秒超时；记录每个过滤器是否被 SUBACK 确认；keepalive 每拍检查「注册的订阅数 > 已确认数」就补发（60 秒退避、在途去重）。
23. **去重账本**：实现为 JSON 文件（`config.json.ledger`），未用 `ctx.storageDomain`（少一个依赖面）；语义不变：投递前先落盘。

### 20.3 已验证的端到端场景

- 同机假远端 → 新建会话 → 唤醒 → `accepted`/`done`/`answer`（`test/e2e-remote.mjs`）
- 跨机 A(node-a, 192.0.2.10) → B(node-b, 192.0.2.11)：投递、绑定复用、回执、回信全闭环
- 跨机反向：B 的 `peer` 主动给 A 的 `lead` 发消息，作为「收到任务消息」出现在 A 的会话里
- TLS 正式 broker：`mqtt-smoke.mjs` 6/6（含越权订阅被 SUBACK 拒、LWT、retained）
- 并发：两个会话同时发往同一远端别名，各收各的 answer（`answer sent for <各自 msgId>`）
- 归档：目标会话归档后自动改跟可用会话并正常回复
- 派生：`spawn` → 新建会话 + 绑别名 + 投任务，返回 `{sessionId, alias, address}`
- 回复通道：`remote_reply` 端到端（对方日志 `replied to <msgId>`，我方 `in answer` 配对成功）
- 打断：等待 A 时收到 B 的消息 → `{interrupted: true, by: {...}}`，B 不重复投递

### 20.4 已完成（原计划外）

- broker-host EMQX 5.8.9 + Let's Encrypt TLS：`mqtts://mqtt.example.com:8883`、两节点账号 + 文件 ACL、Dashboard 绑 127.0.0.1、续期钩子（见 docs/EMQX.md）
- 密码迁移到 `ctx.credentials`（grant 记录 + 自动迁移 + 面板保存/清除按钮）
- 对端身份改 `peer`、心跳节奏修正（60s / 阈值 180s）
- `spawn` 派生会话、`remote_reply`/`inReplyTo` 回复通道、`remote_wait` 可打断
- 归档会话跳过、忙时暂存、并发待答队列、auto 绑定偏好

### 20.5 仍未做

- **允许表 → broker ACL 双写**：目前 ACL 只保证「认证通过才能读写自己命名空间」，精细的「谁能发给谁」靠插件侧 `allowFrom`；双写需要给插件开一条到 broker 的运维通道，收益有限，暂不做。
- 信封签名（Ed25519）：跨机信任目前靠 TLS + 账号，未做消息级签名。
- 出站镜像（`mirror`）面板开关的实机验证：字段已实现，未在真实场景验证。

## 21. 消息路由：三层 ID 与持久化映射（2026-12-03）

早期路由依赖两样易变的东西：**别名**（指向「当前会话」，会漂移）和**内存表**（`correlationId → sessionId`、`lastInbound`，重启即失）。结果是一串真实事故：回复找不到会话、`remote_reply` 报 no inbound、按别名发串到别的会话。

改成三层 ID：

| 层 | 字段 | 说明 |
|---|---|---|
| 进程 ID | `from.node` | 哪个 DSH 实例发的 |
| 会话 ID | `from.session` | 哪个会话发的，**发送瞬间固化**，之后别名怎么变都不影响 |
| 消息 ID | `id` | 本次消息，全局唯一（跨节点查表用） |

### 21.1 三种投递意图

| 意图 | `to` | 语义 |
|---|---|---|
| `reply` | `{kind:"message", messageId}` | 回复某条消息：接收端查**自己的出站表** → 找到原始发件会话 → 投回去 |
| `send` | `{kind:"session", node, sessionId}` | 新消息，指定会话，不参与回复语义 |
| `spawn` | `{kind:"node", node}` | 新任务，接收端新建会话 |
| （兼容） | `{kind:"alias", node, name}` | 按别名找「当前会话」，回执里注明实际落到哪个 session |

### 21.2 持久化映射

`$DSH_HOME/mqtt-bridge/routing/` 两个 JSONL：

- `outbound.jsonl`：`messageId → {correlationId, intent, fromSession, toNode, toSession|toAlias, createdAt, expiresAt}`
- `inbound.jsonl`：`messageId → {correlationId, fromNode, fromSession, targetSession, receivedAt, state}`

默认保留 7 天 / 每节点 5000 条，启动与每 200 次写入时压缩。

### 21.3 投递算法（回复）

1. `messageId` 查本节点出站表；查不到 → `rejected: unknown-message-id` + 可操作提示（自行 spawn 或报告用户）。
2. 检查原始发件会话：`live` → 投；`archived` → reject `origin-session-archived`；`missing` → 先 resume，失败 → reject `origin-session-missing`（同样带提示）。
3. 若该 correlationId 有 `remote_wait` 等待器 → 作为工具结果交付，不重复插会话。
4. 回执带 `deliveredTo: {node, sessionId}`。

### 21.4 兼容与滚动升级

信封仍发 `v:1`（新增字段是增量，旧节点不会因版本号拒绝）；两端升级后可以再抬版本。旧 `type:"answer"` 路径保留。

### 21.5 送达回执（v0.4.0）

发送方不再「发完就当送达」。回执分三档，全部由插件在协议层产生，**不经过对方模型**：

| 状态 | 触发 | 发送方看到 |
|---|---|---|
| `queued` | 消息还在 bridge 手里（hold 暂存 / `wake:never` 的 context 队列），尚未写进对方会话 | 📥 已接收，等待注入上下文 |
| `accepted` | 对方 `sessions.flush()` 成功（正常投递，或 context 真正注入后补发） | ✅ 已送达 |
| `rejected` | 路由失败 / 会话缺失 / 消息过期 | ❌ 未送达 + reason + 建议 |

- `remote_send` / `remote_reply` 默认最多等 `ackTimeoutMs`（默认 5000ms）拿第一档回执；`ack:'none'` 可不等。
- 超时返回「⚠️ 送达状态未确认：未收到 accepted 回执，不要当成已读，也不要自动重发」。
- 回执按 `messageId + status` 去重（QoS 重投只算一次）。
- `queued` 之后真正注入时补发 `accepted`，并在发送方会话注入一条 `form:'notice'` 的「已送达」提示；超时后才到的 `accepted` 同样补提示。
- `remote_status({messageId})` 可随时查当前状态（持久化在出站表里）。

### 21.5.1 回复早于等待（2026-12-04）

`remote_reply` 可能在 `remote_wait` 发起前几秒就到达（对方处理很快时）。此时没有等待者，回复被 steer 进会话，而 agent 下一步正好调用 `remote_wait`，于是等满超时——随后用户中断，消息才在下一轮冒出来。

修复：
- `deliverReplyByMessageId` **总是先把回复写入 answers 缓存**，之后发起的 `remote_wait` 立即命中；
- `deliverReplyToSession` 投递前先调用 `interruptWaiterForSession`，已有等待者时直接作为工具结果交付。

### 21.5.2 子智能体隔离（v0.4.3）

子智能体（`SessionHeader.origin === 'subagent'` / 有 `parentSession` / `delegationDepth > 0`）**不允许**使用跨机工具，也不接收花名册与远端消息：

- 所有 `remote_*` 工具注册时带 `when: (context) => !isSubagent(context.agent.id)`，子智能体那一步看不到这些工具；
- 花名册系统提示与 context inbox 对 subagent 会话返回空；
- 投递层拒收子智能体作为目标（`rejected: subagent-not-addressable`），避免消息落进随时结束的会话。

### 21.6 已知边界

- 消息记录过期（7 天）后再回复会被拒绝，需要重新发起。
- 目标节点离线时消息仍走 QoS1；broker 不为无订阅客户端排队，恢复后不会补投历史消息。
- 别名路由仍保留，但只用于「确实想找该别名的当前会话」，不建议用于回复。

## 22. 跨节点共享板（v0.5.0）

解决「跨机器的智能体看不到彼此的任务板 / 制度」：在 mqtt-bridge 里加一层共享板。

### 22.1 数据模型

三类条目：`task`（任务）、`notice`（通知）、`policy`（硬性制度，如协作工作流、项目开发规范）。

```json
{"id":"notice-20261204-abc123","kind":"notice","title":"…","body":"…","status":"todo",
 "owner":"…","tags":["bvd"],"rev":2,"updatedBy":"node-a","updatedAt":"…"}
```

### 22.2 同步

- 每条一个 retained 主题：`dsh/v1/board/<kind>/<id>`
- 所有节点订阅 `dsh/v1/board/#`
- 写入 = 发布 retained JSON；删除 = 发 tombstone（`deleted:true`，保留 7 天）
- 按 `rev` 合并，旧版本自动忽略；本机再落盘 `$DSH_HOME/mqtt-bridge/board.json`
- 断线重连后靠 retained 补齐

### 22.3 权限

`boardPolicyWriters` 配置项列出可写 `policy` 的节点（默认空 = 无人可写）。
我们的部署设为 `['node-a']`：Kaya 写制度，peer / peer2 只读。
task / notice 所有节点可写。

### 22.4 工具

`board_list` / `board_get` / `board_create` / `board_update` / `board_delete`，与 remote_* 一样**只对主会话可见**（子智能体拿不到）。

### 22.5 面板

设置页新增「共享板」tab：列表 + 新建/编辑/删除；制度只有授权节点保存成功（其余返回 policy-write-forbidden）。

## 23. spawn 会话的回复指引（v0.5.4）

远端 spawn 出来的会话原本只收到任务正文，不知道「结果要发回去给谁、用什么发」，
导致它在会话里写完结论就结束，发起方什么都收不到。

现在 `handleRemoteSpawn` 会把发件地址（`节点/别名`，没有别名时用 `节点/session:<会话ID>`）
与消息 ID 一起传进 `spawnSession`，注入到新会话的首条消息里：

```
## 回复方式（重要）
这条任务来自远端节点 <node> 的 MQTT 消息（消息 ID <id>），对方看不到本会话界面。
做完后必须用 remote_send 把结果发回去：remote_send({ to: "<node>/<alias>", text: "……" })
不要用 remote_spawn_session 再开新会话；也不要只在会话里写结论——不调用 remote_send，对方收不到任何东西。
```

本地 `local_spawn_session`（已不对智能体暴露）与工具路径的 spawn 不带 `replyAddress`，不追加这段。

## 24. expectReply 与自动回信（v0.5.5）

`autoReply` 只对 `expectReply === true` 的入站消息生效：回合结束时把最后一段 assistant 正文当回答发回去。
这对「一次性请求」很方便，但对聊天客户端不合适——用户在客户端会收到自己没有索要的正文。

约定：

- **外部客户端（如桌面宠物）发 `expectReply: false`**：不开自动回信，只回显式 `remote_reply` 的内容。
- 该客户端所在节点需把 `wake` 设为 `always`，否则 `expect-reply` 策略下消息不唤起智能体。
- 为免模型误以为「不用回」，`expectReply === false` 且带 `correlationId` 时，framing 会明确写一句：
  「对方关闭了自动回信：只回显式调用 remote_reply 的内容，请务必用 remote_reply(...) 回复」。

## 25. 别名落点偏移提醒与 from_session（v0.5.6）

发给「节点/别名」的消息落到哪个会话，由接收端当刻的别名解析决定（auto 别名跟随活跃会话）。
发送端事前不知道，事后也没看到实际落点——曾出现消息进错会话后整批跟过去。

- **接收端文案带 `from_session`**：新消息、回复、上下文注入的消息末尾都多一行 `from_session: <会话ID>`，
  接收方 agent 知道对方从哪个会话发来，回信可直接用 `节点/session:<id>`（不走别名）。
- **回执带实际会话**：`remote_send` 回执文案（accepted / queued）多一行 `实际会话：<会话ID>`；
  `remote_status` 也显示。
- **偏移提醒**：按别名发送时，`send()` 用 `routing.lastDeliveredSession(node, alias, fromSession)`
  取「上次落点」，写进 outbound 记录（`previousSession`）并随结果返回。回执落到的会话和上次不同时，
  文案提示可用 `to:"<节点>/session:<上次会话>"` 重发（并让对方忽略上一条）。
- 只对 `kind: alias` 目标生效；`节点/session:<id>` 与 inReplyTo 不走这套。

## 26. 空闲自动唤醒（扳机，v0.5.7）

长任务跑久了、上下文压缩几次后，agent 会忘记给对方回消息；DSH 自带的 goal 又会反复唤醒，粒度太粗。
加一个由 agent 自己控制、按间隔提醒空闲会话的「扳机」。

- 工具：`wake_arm({ minutes?, to?, note? })` / `wake_disarm()` / `wake_status()`，只在主会话可见。
- 每个会话一条扳机：`{ sessionId, intervalMin, to, note, armedAt, lastFiredAt, firedCount }`，
  存 `$DSH_HOME/mqtt-bridge/wakeups.json`（`lib/wakeup.js`），重启后恢复。
- 检查循环 `startWakeLoop()` 每 30 秒跑一次 `tickWakeups()`：到点且会话 `agent.status !== 'running'`
  才 `followup` 一条提示消息（source：`mqtt-bridge-wakeup` + `form: 'notice'`），提醒 agent 去问负责人有没有任务；
  忙则跳过，空闲后补上。目标会话不在 live 时用 `activateSession` 恢复。
- 默认 30 分钟一次（`minutes` 可调 1–1440）；反复提醒直到 agent 调 `wake_disarm()`。
- 测试：`test/unit.mjs`（42/42）；顺带把测试跑法改为顺序 `await`，async 用例真正生效。
