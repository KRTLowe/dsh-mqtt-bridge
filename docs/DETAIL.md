# 远程桥（MQTT）

跨进程、跨机器的 DeepSeek Harness 之间投递消息并唤起目标会话。它补的是 DSH 自带能力的空档：`send_message` 只能触达同一进程的子智能体，而本插件让另一台机器上的 DSH 会话被唤起来干活。

## 能做什么

- **唤起会话**：给某个节点上的某个别名发一条消息，对方会话被唤醒；进程里没有 live Agent 时先恢复，未绑定的别名按配置新建会话。
- **五个工具**：`remote_agents` / `remote_send` / `remote_reply` / `remote_status` / `remote_wait` / `remote_spawn_session`（`local_spawn_session` 已不再暴露给智能体），配 `节点/别名` 寻址。
- **知道彼此**：每个节点把「配置里声明过的别名」发布成 retained 状态；在线节点与别名会自动出现在系统提示的花名册摘要里。
- **回执与回信**：`accepted` / `done` / `rejected`；`expectReply` 时对方回合结束自动回发最后一段回答，或用 `remote_reply` 显式回复。
- **派生会话**：`remote_spawn_session` 让对方网关直接开一个新会话承载这件事，旧会话完全不参与。
- **唤醒策略**：`always` / `expect-reply`（默认）/ `never`；不需要回信的消息只注入上下文，不打扰。
- **配置面板**：设置页里改 broker、账号、别名（可自动跟随当前会话）、唤醒策略，保存即热重载。

## 怎么配

1. 一个 MQTT broker（EMQX / Mosquitto 都行），每节点一个账号，ACL 按 `dsh/v1/<节点>/#` 隔离。
2. 安装本 bundle，打开设置页的「远程桥」。
3. 填 Broker 地址（`mqtt://` 或 `mqtts://`）、节点标识（`host-profile`，单段）、用户名与密码。
4. 「允许来源节点」填对端节点标识——留空表示谁都不许，这是默认的安全姿态。
5. 别名表加一条：别名 + 会话 id（或留空并填一个新建会话目录）。
6. 保存，打开开关。状态条变「已连接」后，另一个节点就能把消息投到 `节点/别名`。

## 边界（明确的限制）

- 一个会话同一时刻只能属于一个正在运行的 Host；跨机只投递，不迁移。
- 附件只传 URL 引用，正文上限可配（默认 64 KiB）。
- 消息是操作员级输入（不做审批流），安全边界靠 broker 的 TLS + 账号 + ACL；插件侧另有来源允许表和限速。
- 默认「宁可丢、不重复执行」：去重账本在投递前落盘，进程崩溃重启后同一条指令不会被二次执行。
- 只对配置中声明了别名的会话生效；未声明的会话不会出现在任何节点的花名册里。

## 排查

- 状态条显示 CONNACK 原因码（密码错、被顶号、ACL 拒绝可区分）。
- 「最近消息」表里能看到每条收发的方向、对端与结果（含被拒原因）。
- 插件日志：`$DSH_HOME/mqtt-bridge/bridge.log`；配置文件：`$DSH_HOME/mqtt-bridge/config.json`（0600）。

## 多线路：一条对话一个别名

同一个节点上可以挂多个别名，每个别名绑死一个会话——这样两条互不相干的对话
就能各自独立，互不串台。

**接收端**（例如 peer 那台）的 `config.json`：

```json
{
  "agents": [
    { "alias": "peer",  "sessionId": "session-xxxx", "role": "主线路" },
    { "alias": "alpha",  "sessionId": "session-aaaa" },
    { "alias": "beta",   "sessionId": "session-bbbb" }
  ]
}
```

**发送端**（例如 lead 那台）按地址区分：

- 会话 A 用 `remote_send({ to: "node-b/alpha", ... })`
- 会话 B 用 `remote_send({ to: "node-b/beta", ... })`

### 为什么不会串

| 环节 | 靠什么保证 |
|---|---|
| 入站 | 主题 `dsh/v1/node-b/inbox/alpha` 只命中 `alpha` 绑的会话 |
| 回程 | 每条出站消息一个 `correlationId`，回信用它查 `outbound` 表拿到发起会话 |
| 并发 | 同一会话的待答消息存队列，一个回合结束各回各的 |

实测：两条线路同时发送，α 的正文只会出现在 α 的会话里（β 会话里 0 次），
回信也分别落到各自的发起会话。

### 注意

- **别用 `auto` 绑这两条线路**：`auto` 会在会话归档时漂移，把上下文带到别处。要长期稳定就显式绑会话（面板下拉里点选即可）。
- 一个别名只能绑一个会话；同一别名下的并发消息在远端是**串行**处理的。

## 派生会话（spawn）

远端需要「另起一条线」时，不用先投递再让接收方自己转交——发送端直接发一条 `spawn` 消息，
接收端网关在投递前就把它落成新会话，**旧会话完全不参与**。

### 工具

| 工具 | 作用 |
|---|---|
| `remote_spawn_session({ to, task, alias?, cwd?, preset?, takeoverAlias? })` | 在远端节点新建会话，把 task 交进去，返回新地址 `节点/别名` |

`takeoverAlias`：把对方某个现有别名的控制权转给新会话（后续发到该别名的消息进入新会话）。

### 协议

- 主题：`<prefix>/<节点>/spawn`（QoS 1，不保留）
- 信封：`type: "spawn"`，`body: { text, alias?, cwd?, preset?, takeoverAlias? }`
- 回执：`accepted` 带 `{ sessionId, alias, address }`；另发一条 `answer` 携带同样的 JSON，便于 `remote_wait` 同步拿到地址

### broker ACL 必须放行

EMQX 的发布规则要加 `dsh/v1/+/spawn`，否则消息会被**静默丢弃**（QoS1 发布不会报错，只是收不到）：

```erlang
{allow, all, publish, ["dsh/v1/+/inbox/#", "dsh/v1/+/receipt/#", "dsh/v1/+/spawn",
                       "dsh/v1/${username}/status", "dsh/v1/${username}/events/#"]}.
```

改完 `acl.conf` 仅 `emqx ctl authz cache-clean all` **不够**，实测需要 `systemctl restart emqx` 才生效。

## 回复远端消息

收到远端消息后有两种回法，**别混用**：

| 场景 | 用什么 | 为什么 |
|---|---|---|
| 你在回复那条消息（对方可能在 `remote_wait` 等） | `remote_reply({ text })` | 自动对上原消息的 `correlationId` 和回信地址，等待器立刻拿到结果 |
| 你要说的是另一件新事 | `remote_send({ to, text })` | 新消息、新回合，不参与配对 |

**反例**：对方用 `remote_wait` 等 A 的回复，你却用 `remote_send` 发了一条内容相同的新消息——
两者 `correlationId` 不同，等待器配不上，对方只能挂到超时（实测 300 秒白等）。

### 发送端也可以精确配对

```js
remote_send({ to: "node-a/lead", text: "完整报告…", inReplyTo: "<收到的 correlation_id>" })
```

带 `inReplyTo` 的消息到达后，若本机有对应的等待器，会**直接作为工具结果交付**，
不再投递进会话、也不触发新回合（避免同一内容出现两次）。

### 超时诊断

`remote_wait` 超时返回的错误里带提示，说明「对方可能用了 remote_send 新消息而不是 remote_reply」，
不再需要人猜。

## 等待会被打断

`remote_wait` 是阻塞的，但**不会把整段对话堵死**：等待期间若有新消息要投给这个会话，
等待会立即返回，新消息直接作为工具结果交付——

```json
{
  "interrupted": true,
  "waitedFor": "原来等的 correlationId",
  "by": { "from": {"node":"…","alias":"…"}, "text": "新消息正文", "messageId": "…" },
  "note": "处理完后可再调用 remote_wait(correlationId) 继续等原消息"
}
```

被用作打断的那条消息**不会再单独投递**（否则同一内容会出现两次：工具结果一次、回合一次）。
原消息如果在这之后到达，会进回答缓存；再次 `remote_wait` 同一个 id 会立刻返回。

适用场景：会话同时在等 A 的消息，B 又发来一条——先看 B，再回头看 A。

## 忙时怎么投

目标会话正在跑回合时，默认**插进当前回合**（DSH 的 `next-step` inbox），agent 在下一步之前就能读到；
面板「忙时投递」可以改成 `hold`（扣住等空闲，旧的保守行为）。

| 配置 | 忙时行为 | 适用 |
|---|---|---|
| `steer`（默认） | `agent.steer()` 插入当前回合，下一步前可见 | 希望对方尽快看到、能中途调整方向 |
| `hold` | 扣在插件里，等 `agent/status → idle` 再投 | 不想打断对方的长任务，宁可晚点 |

远程回答（answer）也走同一策略：目标忙时 steer 进当前回合，空闲才 `followup` 开新回合。

## 回复与路由（三层 ID）

每条消息带三层标识：**进程 ID**（`from.node`）、**会话 ID**（`from.session`，发送时固化）、**消息 ID**（`id`）。

### 回复

```js
remote_reply({ text })                      // 回复本会话最近一条入站消息
remote_reply({ text, messageId: "<id>" })   // 回复指定消息
```

服务端按持久化的 `messageId → 发件进程/发件会话` 映射投递，**重启后依然有效**。
查不到记录（超过 7 天或从未收到）会返回：

```
no-inbound-message: ... 可以自行开启新会话（remote_spawn_session），或向用户报告并请求决策。
```

### 新消息 / 新任务

```js
remote_send({ text, node: "node-b", toSession: "session-xxx" })   // 指定会话（新消息）
remote_send({ text, to: "node-b/session:session-xxx" })          // 同上，字符串写法
remote_spawn_session({ to: "node-b", task: "..." })               // 指定进程，新建会话
```

### 三种「收件人找不到」

| 情况 | 回执 reason | 处理 |
|---|---|---|
| 消息记录不存在/过期 | `unknown-message-id` | 自行 spawn 新会话，或报告用户 |
| 原会话已归档 | `origin-session-archived` | 同上 |
| 原会话已不存在 | `origin-session-missing` | 同上（会先尝试从磁盘恢复） |

投递成功的回执带 `deliveredTo: { node, sessionId }`，可以确认实际落在哪个会话。

## 送达回执

`remote_send` / `remote_reply` 默认会等对方回执（最多 `ackTimeoutMs`，默认 5000ms）：

| 返回 | 含义 |
|---|---|
| ✅ 消息已送达 | 对方已写入会话并持久化（`accepted`） |
| 📥 消息已接收，等待注入上下文 | 还在对方 bridge 手里（`queued`）；注入后会补发「已送达」 |
| ❌ 消息未送达 | 明确失败，附原因与建议 |
| ⚠️ 送达状态未确认 | 5 秒内没收到回执；**不要当成已读，也不要自动重发** |

- 写 `ack: "none"` 可立即返回，不等回执。
- `remote_status({ messageId })` 随时查某条消息的当前状态。
- 重复回执按 `messageId` 去重，只显示一次。
- 回执里会显示「实际会话：<会话ID>」——这次实际落到对方哪个会话。
- 按别名发送时，若这次落到的会话和上次不同，会多一行 ⚠️ 提醒，并给出 `to:"节点/session:<上次会话>"` 的重发写法。
- 接收到的消息末尾带 `from_session: <会话ID>`（发送方的会话），回信可直接 `节点/session:<id>`。

## 跨节点共享板

三类条目，所有节点共享：

| kind | 用途 | 谁能写 |
|---|---|---|
| `task` | 任务、负责人、状态 | 所有节点 |
| `notice` | 广播通知 | 所有节点 |
| `policy` | 硬性制度（协作工作流、项目规范） | 仅 `boardPolicyWriters` 里的节点（默认 Kaya） |

工具：`board_list` / `board_get` / `board_create` / `board_update` / `board_delete`。

```js
board_list({ kind: "policy" })          // 看有哪些制度
board_get({ id: "policy-20261204-…" })  // 读全文
board_create({ kind: "task", title: "…", body: "…", status: "todo" })
```

同步靠 retained 主题 `dsh/v1/board/<kind>/<id>`，重启/断线后自动补齐；本机落盘 `board.json`。

## 空闲自动唤醒（扳机）

长任务跑久了、上下文压缩几次后，agent 可能忘记回消息；goal 又会反复唤醒。扳机补这个缺口：

- `wake_arm({ minutes?, to?, note? })`：给当前会话装一个「空闲自动唤醒」扳机（`minutes` 默认 30，范围 1–1440）。
  - `to`：到点后建议发消息的地址（可选，如 `node-a/lead`）
  - `note`：补充说明（可选，会放在唤起提示里）
- `wake_disarm()`：关闭当前会话的扳机。
- `wake_status()`：查看当前会话的扳机状态（是否开启、间隔、下次还有多久）。

行为：

- 每 30 秒检查一次；**到点且会话空闲**（没有正在跑的回合）才唤起；忙时跳过，空闲后补上。
- 唤起方式：给会话 `followup` 一条「空闲自动唤醒」提示（source 是 `mqtt-bridge-wakeup` 的 notice，不是用户消息）。
- 反复提醒直到 `wake_disarm()`；扳机存 `$DSH_HOME/mqtt-bridge/wakeups.json`，DSH 重启后还在。
- 只能装在主会话（子智能体拿不到这些工具）。
