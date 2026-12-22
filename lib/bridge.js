/**
 * Bridge：插件的核心状态机。
 *
 *   配置 → MQTT 连接 → 订阅 → 入站门禁/路由/投递 → 回执与回答
 *                        ↘ 花名册发布与聚合
 *                        ↘ 智能体工具 / 面板 HTTP
 */
import { randomUUID } from 'node:crypto'
import { appendFileSync, statSync, renameSync, mkdirSync, existsSync, readFileSync, writeFileSync, unlinkSync } from 'node:fs'
import { dirname } from 'node:path'
import { loadConfig, saveConfig, configPath, CONFIG_SPEC, DEFAULTS } from './config.js'
import { MqttConnection } from './mqtt.js'
import { Ledger, RingLog, RateLimiter } from './store.js'
import { createEnvelope, validateEnvelope, parseAddress, renderFraming } from './envelope.js'
import { classifyTopic } from './router.js'
import { handleInbound, activateSession, defaultReplyTo } from './delivery.js'
import { publishStatus, buildCard, mergeCard, rosterSnapshot, renderRosterPrompt, staleThresholdMs } from './roster.js'
import { wireEgress } from './egress.js'
import { RoutingStore } from './routing.js'
import { BoardStore, makeBoardId } from './board.js'
import { WakeupStore, WAKE_DEFAULT_MINUTES, WAKE_MIN_MINUTES, WAKE_MAX_MINUTES } from './wakeup.js'
import { registerTools } from './tools.js'
import { registerHttp } from './http.js'

export class Bridge {
  /**
   * @param {import('@deepseek-ai/cordis').Context} ctx 插件上下文
   * @param {{version: string, profile: string}} meta 版本与 profile 名
   */
  constructor(ctx, meta) {
    this.ctx = ctx
    this.version = meta.version
    this.profile = meta.profile
    this.config = { ...DEFAULTS }
    this.configIssues = []
    this.nodeId = 'unset'
    this.topicPrefix = DEFAULTS.topicPrefix
    this.conn = null
    /** 凭据服务里取到的 broker 密码（或旧配置迁移而来）。 */
    this.resolvedPassword = ''
    /** 不唤醒的消息：按会话暂存，下一轮装配成上下文，不进 inbox。 */
    this.contextInbox = new Map()
    /** 会话活跃时间（sessionId → ts），用于「自动跟随当前会话」。 */
    this.activity = new Map()
    /** 最近一次调用本插件工具的会话。 */
    this.lastToolSessionId = ''
    /** auto 绑定在进程内的解析结果（会话还在就继续用，避免每条消息乱跳）。 */
    this.autoResolved = new Map()
    /** 会话正忙时暂存的唤醒消息：等它空闲再投，避免出现在客户端「排队消息」区。 */
    this.holds = new Map()
    /** 每个会话最近一条入站消息：remote_reply 不用记 id 就能回。 */
    this.lastInbound = new Map()
    /** 会话 → 正在等待的 correlationId 集合（用于被新消息打断）。 */
    this.waiterBySession = new Map()
    this.ledger = null
    /** 持久化路由表：消息 ID → 发件会话 / 来源。 */
    this.routing = null
    /** 跨节点共享板（task / notice / policy）。 */
    this.board = null
    this.ringLog = new RingLog(200)
    this.limiter = new RateLimiter(DEFAULTS.ratePerMinute)
    /** @type {Map<string, object>} */
    this.roster = new Map()
    this.pendingTurns = new Map()
    this.resumedAgents = new Map()
    this.waiters = new Map()
    /** 等待「送达回执」的发送方：messageId → {resolve, timer}。 */
    this.ackWaiters = new Map()
    /** 回执去重：messageId → Set(status)。 */
    this.receiptSeen = new Map()
    /** 等待超时的消息：迟到回执只对这些补 notice。 */
    this.ackTimedOut = new Set()
    /** 已回过 queued、等真正注入后补「已送达」的消息。 */
    this.ackFollowup = new Set()
    this.answers = new Map()
    this.outbound = new Map()
    this.counters = { inbound: 0, outbound: 0, rejected: 0, duplicates: 0, answered: 0 }
    this.connectedAt = 0
    this.disposers = []
    this.rosterDirty = false
    this.lastStatusAt = 0
    this.pingTimer = null
    /** 空闲自动唤醒（扳机）的持久化表。 */
    this.wakeups = null
    /** 扳机检查循环。 */
    this.wakeTimer = null
  }

  /** 记一条诊断日志（同时写文件，便于没有 journal 的宿主排障）。 */
  log(level, message) {
    const line = `[mqtt-bridge] ${message}`
    try {
      const file = `${dirname(this.configPath || '/tmp/mqtt-bridge.log')}/bridge.log`
      mkdirSync(dirname(file), { recursive: true })
      try {
        if (statSync(file).size > 2 * 1024 * 1024) renameSync(file, `${file}.1`)
      } catch { /* 文件不存在 */ }
      appendFileSync(file, `${new Date().toISOString()} ${level} ${message}\n`)
    } catch { /* 写不了就只走 logger */ }
    const logger = this.ctx?.logger
    try {
      if (level === 'error') logger?.error?.(line)
      else if (level === 'warn') logger?.warn?.(line)
      else logger?.info?.(line)
    } catch {
      /* logger 不可用就算了 */
    }
    if (level === 'error' || level === 'warn') console.log(line)
  }

  /** 记一条审计（面板可见）。 */
  audit(entry) {
    this.ringLog.push(entry)
  }

  /** 启动：读配置、装路由/工具/事件、按需连接。 */
  async start() {
    this.loadConfiguration()
    await this.resolvePassword()
    // 注册失败（例如热重载时旧实例的路由/工具尚未释放）不能拖垮整个桥：
    // 否则 start() 会中断在 applyConnection 之前，连接永远建不起来。
    try {
      this.disposers.push(registerHttp(this))
    } catch (error) {
      this.log('warn', `http routes not installed: ${String(error?.message || error)}`)
    }
    if (this.config.toolsEnabled) {
      try {
        this.disposers.push(registerTools(this))
      } catch (error) {
        this.log('warn', `tools not installed: ${String(error?.message || error)}`)
      }
    }
    // 用 agent/pre-step 跟踪「谁正在跑」：每个会话每步都会经过这里。
    this.disposers.push(this.ctx.on('agent/status', (payload) => {
      if (payload?.status === 'idle' && payload.agent) void this.drainHeld(payload.agent)
      // busy 变了尽快广播，否则对端最多要等一个心跳周期（60s）才看到。
      this.scheduleStatusPublish()
    }))
    this.disposers.push(this.ctx.on('agent/pre-step', async (payload, next) => {
      try {
        this.noteActivity(payload?.agent?.id || payload?.agent?.session?.id)
      } catch { /* 跟踪失败不影响主流程 */ }
      return next()
    }))
    this.disposers.push(this.wirePrompt())
    this.wireContextInbox()
    this.disposers.push(wireEgress(this))
    this.startPingLoop()
    this.startWakeLoop()
    await this.applyConnection('startup')
  }

  /** 停止：断开、卸载监听。 */
  stop() {
    for (const dispose of this.disposers.splice(0)) {
      try {
        dispose?.()
      } catch { /* 忽略 */ }
    }
    if (this.pingTimer) {
      clearInterval(this.pingTimer)
      this.pingTimer = null
    }
    if (this.wakeTimer) {
      clearInterval(this.wakeTimer)
      this.wakeTimer = null
    }
    this.persistContextInbox()
    this.teardownConnection()
    this.ledger?.dispose()
    this.ledger = null
    /** 持久化路由表：消息 ID → 发件会话 / 来源。 */
    this.routing = null
    /** 跨节点共享板（task / notice / policy）。 */
    this.board = null
  }

  /** 读配置并准备账本。 */
  loadConfiguration() {
    const loaded = loadConfig()
    this.config = loaded.value
    this.configIssues = loaded.issues
    this.configPath = loaded.path
    this.nodeId = this.config.nodeId
    this.topicPrefix = this.config.topicPrefix
    if (!this.ledger) {
      this.ledger = new Ledger({ file: `${configPath()}.ledger` })
      this.ledger.load()
    }
    if (!this.routing) {
      this.routing = new RoutingStore({ dir: dirname(configPath()) + '/routing' })
      this.routing.load()
    }
    if (!this.board) {
      this.board = new BoardStore({
        file: dirname(configPath()) + '/board.json',
        policyWriters: this.config.boardPolicyWriters || [],
      })
      this.board.load()
    }
    if (!this.wakeups) {
      this.wakeups = new WakeupStore({ file: dirname(configPath()) + '/wakeups.json' })
      this.wakeups.load()
    }
    this.limiter = new RateLimiter(this.config.ratePerMinute)
    this.restoreContextInbox()
    if (loaded.issues.length > 0) this.log('warn', `config issues: ${loaded.issues.join('; ')}`)
  }

  /** 面板保存后热重载。 */
  reload(reason) {
    this.log('info', `reload: ${reason}`)
    this.loadConfiguration()
    void this.applyConnection(reason)
  }

  /** 按当前配置建立或断开连接。 */
  async applyConnection(reason) {
    this.log('info', `applyConnection(${reason}) enabled=${this.config.enabled} node=${this.nodeId}`)
    this.teardownConnection()
    if (!this.config.enabled) {
      this.log('info', `bridge disabled (${reason})`)
      return
    }
    const willCard = {
      node: this.nodeId,
      profile: this.profile,
      online: false,
      ts: new Date().toISOString(),
    }
    const conn = new MqttConnection({
      url: this.config.brokerUrl,
      clientId: this.config.clientId,
      username: this.config.username || undefined,
      password: this.resolvedPassword || undefined,
      keepaliveSec: this.config.keepaliveSec,
      cleanStart: this.config.cleanStart,
      sessionExpirySec: this.config.sessionExpirySec,
      will: {
        topic: `${this.topicPrefix}/${this.nodeId}/status`,
        payload: JSON.stringify(willCard),
        qos: 1,
        retain: true,
        messageExpirySec: this.config.sessionExpirySec,
      },
      tls: {
        verify: this.config.tlsVerify,
        caFile: this.config.caFile,
        serverName: this.config.serverName,
      },
    })
    this.conn = conn
    conn.on('error', (error) => this.log('warn', `mqtt error: ${String(error?.message || error)}`))
    conn.on('state', ({ state }) => {
      this.log('info', `state -> ${state}`)
      if (state === 'connected') this.connectedAt = Date.now()
    })
    conn.on('connected', () => {
      this.log('info', `connected to ${this.config.brokerUrl} as ${this.config.clientId}`)
      // CONNACK 内部已经按保存的订阅表重订阅过了；这里再订阅一次会让 broker 重发一遍
      // retained 状态（实测同一节点日志刷 5 条）。首次连接（订阅表为空）才需要在这里登记。
      if (conn.subscriptions.size === 0) {
        conn.subscribe(this.subscriptionMap()).catch((error) => {
          this.log('error', `subscribe failed: ${String(error?.message || error)}`)
        })
      }
      void publishStatus(this)
    })
    conn.on('disconnected', ({ reason }) => this.log('warn', `disconnected: ${reason}`))
    conn.on('message', (message) => {
      void this.onMessage(message).catch((error) => {
        this.log('error', `message handling failed: ${String(error?.message || error)}`)
      })
    })
    // 先把订阅登记上，连接成功后自动下发。
    conn.subscribe(this.subscriptionMap())
    conn.start()
  }

  /** 断开并释放连接。 */
  teardownConnection() {
    if (!this.conn) return
    this.log('info', 'teardownConnection')
    try {
      this.conn.stop()
    } catch { /* 忽略 */ }
    this.conn = null
    this.connectedAt = 0
  }

  /** 需要订阅的主题。 */
  subscriptionMap() {
    const map = {}
    map[`${this.topicPrefix}/${this.nodeId}/inbox/#`] = 1
    map[`${this.topicPrefix}/${this.nodeId}/receipt/#`] = 1
    map[`${this.topicPrefix}/${this.nodeId}/spawn`] = 1
    map[`${this.topicPrefix}/+/status`] = 1
    map[`${this.topicPrefix}/board/#`] = 1
    for (const group of this.config.groups) {
      map[`${this.topicPrefix}/group/${group.name}`] = 1
    }
    return map
  }

  /** 一条入站消息。 */
  async onMessage({ topic, payload, retain }) {
    const classified = classifyTopic(topic, this.topicPrefix, this.nodeId)

    // 共享板：retained 主题，空 payload 表示清除（删除）。
    if (classified.kind === 'board') {
      await this.handleBoardMessage(classified, payload).catch((error) => {
        this.log('warn', `board message failed: ${String(error?.message || error)}`)
      })
      return
    }

    const text = payload.toString('utf8')
    let parsed
    try {
      parsed = JSON.parse(text)
    } catch {
      this.log('warn', `non-JSON payload on ${topic}`)
      return
    }

    if (classified.kind === 'status') {
      if (classified.node === this.nodeId) return
      mergeCard(this, parsed)
      return
    }

    if (classified.kind === 'receipt') {
      this.counters.inbound += 1
      this.handleReceipt(parsed)
      this.audit({ direction: 'in', kind: 'receipt', id: parsed?.correlationId || parsed?.id, result: 'receipt' })
      return
    }

    if (classified.kind === 'spawn') {
      if (classified.node !== this.nodeId) return
      if (retain === true) return
      const checked = validateEnvelope(parsed)
      if (!checked.ok) {
        this.counters.rejected += 1
        this.log('warn', `spawn rejected: ${checked.error}`)
        return
      }
      if (checked.env.from.node === this.nodeId) return
      this.counters.inbound += 1
      await this.handleRemoteSpawn(checked.env)
      return
    }

    if (classified.kind !== 'inbox' && classified.kind !== 'group') return
    if (retain === true) return // retained 只用于状态，不接受投递

    const checked = validateEnvelope(parsed)
    if (!checked.ok) {
      this.counters.rejected += 1
      this.log('warn', `inbound rejected: ${checked.error}`)
      this.audit({ direction: 'in', topic, result: `rejected:${checked.error}` })
      return
    }
    const env = checked.env
    if (env.from.node === this.nodeId) return // 自己发的，忽略

    // 回信类：按 correlationId 直达发起会话，不参与别名路由（回复地址可能是 session:/__replies）。
    if (env.type === 'answer') {
      this.counters.answered += 1
      this.resolveAnswer(env)
      this.audit({ direction: 'in', kind: 'answer', id: env.correlationId || env.id, from: env.from.node, result: 'answer' })
      return
    }
    if (env.type === 'ping') {
      await this.publishEnvelope(`${this.topicPrefix}/${env.from.node}/inbox/${env.from.alias || '__probe'}`, createEnvelope({
        type: 'pong',
        from: { node: this.nodeId },
        to: { kind: 'alias', node: env.from.node, name: env.from.alias || '__probe' },
        body: { text: '' },
      })).catch(() => {})
      return
    }
    if (env.type === 'pong') {
      const card = this.roster.get(env.from.node)
      if (card) card.at = Date.now()
      return
    }

    // 带 inReplyTo 的消息是「对某条出站消息的回复」：直接解析等待器，不再投进会话，
    // 否则同一个内容会既作为工具结果、又作为一条新消息触发回合。
    if (env.inReplyTo && this.waiters.has(env.inReplyTo)) {
      const waiter = this.waiters.get(env.inReplyTo)
      this.waiters.delete(env.inReplyTo)
      clearTimeout(waiter.timer)
      waiter.resolve({
        from: env.from,
        text: env.body?.text || '',
        at: new Date().toISOString(),
        messageId: env.id,
        via: 'inReplyTo',
      })
      await this.sendReceipt(env, 'accepted', { consumed: 'inReplyTo' })
      this.audit({ direction: 'in', kind: 'reply', id: env.id, from: env.from.node, result: 'matched-waiter' })
      this.log('info', `inReplyTo ${String(env.inReplyTo).slice(0, 8)} matched a waiter, not delivered into session`)
      return
    }

    this.counters.inbound += 1
    await handleInbound(this, env, { group: classified.group, address: classified.address })
  }

  /**
   * 处理共享板的一条 retained 记录。
   * @param {{boardKind?: string, id?: string}} classified
   * @param {Buffer} payload
   */
  async handleBoardMessage(classified, payload) {
    const id = classified.id || ''
    if (!id) return
    if (payload.length === 0) {
      this.board?.remove(id, this.nodeId)
      return
    }
    let entry
    try {
      entry = JSON.parse(payload.toString('utf8'))
    } catch {
      this.log('warn', `board entry ${id}: non-JSON payload`)
      return
    }
    if (!entry || entry.id !== id) return
    const result = this.board?.apply(entry, { fromRemote: true })
    if (result && !result.ok) {
      this.log('warn', `board entry ${id} ignored: ${result.reason}`)
      return
    }
    this.log('info', `board ${entry.kind} ${id} rev ${entry.rev} from ${entry.updatedBy}`)
  }

  /** 发布一条共享板记录（retained）。 */
  async publishBoardEntry(entry) {
    if (!this.conn || this.conn.state !== 'connected') throw new Error('not connected to broker')
    await this.conn.publish(`${this.topicPrefix}/board/${entry.kind}/${entry.id}`, JSON.stringify(entry), {
      qos: 1,
      retain: true,
      messageExpirySec: entry.expiresAt ? Math.max(60, Math.floor((entry.expiresAt - Date.now()) / 1000)) : undefined,
    })
  }

  /**
   * 新建共享板条目。
   * @param {{kind: string, title: string, body?: string, status?: string, owner?: string, tags?: string[]}} args
   */
  async boardCreate(args) {
    const kind = String(args?.kind || '')
    const id = makeBoardId(kind || 'item')
    const now = new Date().toISOString()
    const entry = {
      id,
      kind,
      title: String(args?.title || ''),
      body: String(args?.body || ''),
      ...(args?.status ? { status: String(args.status) } : {}),
      ...(args?.owner ? { owner: String(args.owner) } : {}),
      ...(Array.isArray(args?.tags) ? { tags: args.tags.map(String) } : {}),
      rev: 1,
      updatedBy: this.nodeId,
      updatedAt: now,
      createdAt: Date.now(),
    }
    const result = this.board.apply(entry)
    if (!result.ok) throw new Error(result.reason)
    await this.publishBoardEntry(result.entry)
    return result.entry
  }

  /**
   * 更新共享板条目。
   * @param {string} id
   * @param {{title?: string, body?: string, status?: string, tags?: string[], owner?: string, expectedRev?: number}} patch
   */
  async boardUpdate(id, patch = {}) {
    const current = this.board.get(String(id))
    if (!current) throw new Error(`board entry "${id}" not found`)
    if (patch.expectedRev !== undefined && Number(patch.expectedRev) !== Number(current.rev)) {
      throw new Error(`rev conflict: 当前 ${current.rev}，期望 ${patch.expectedRev}`)
    }
    const entry = {
      ...current,
      ...(patch.title !== undefined ? { title: String(patch.title) } : {}),
      ...(patch.body !== undefined ? { body: String(patch.body) } : {}),
      ...(patch.status !== undefined ? { status: String(patch.status) } : {}),
      ...(patch.owner !== undefined ? { owner: String(patch.owner) } : {}),
      ...(patch.tags !== undefined ? { tags: patch.tags.map(String) } : {}),
      rev: Number(current.rev) + 1,
      updatedBy: this.nodeId,
      updatedAt: new Date().toISOString(),
    }
    const result = this.board.apply(entry)
    if (!result.ok) throw new Error(result.reason)
    await this.publishBoardEntry(result.entry)
    return result.entry
  }

  /** 删除共享板条目（发布 tombstone）。 */
  async boardDelete(id) {
    const result = this.board.remove(String(id), this.nodeId)
    if (!result.ok) throw new Error(result.reason)
    await this.publishBoardEntry(result.entry)
    return result.entry
  }

  /** 把还没注入的 context 队列落盘，重启后不丢。 */
  persistContextInbox() {
    try {
      const sessions = {}
      for (const [sessionId, list] of this.contextInbox) {
        if (Array.isArray(list) && list.length > 0) sessions[sessionId] = list
      }
      const file = dirname(configPath()) + '/context-inbox.json'
      if (Object.keys(sessions).length === 0) {
        try { unlinkSync(file) } catch { /* 不存在 */ }
        return
      }
      writeFileSync(file, JSON.stringify({ version: 1, sessions }), { mode: 0o600 })
    } catch { /* 持久化失败不影响主流程 */ }
  }

  /** 启动时恢复 context 队列。 */
  restoreContextInbox() {
    try {
      const file = dirname(configPath()) + '/context-inbox.json'
      if (!existsSync(file)) return
      const raw = JSON.parse(readFileSync(file, 'utf8'))
      for (const [sessionId, list] of Object.entries(raw?.sessions || {})) {
        if (Array.isArray(list) && list.length > 0) this.contextInbox.set(sessionId, list)
      }
      this.log('info', `restored ${this.contextInbox.size} pending context session(s)`)
    } catch { /* 坏文件忽略 */ }
  }

  /** 收到回执：唤醒等待者。 */
  handleReceipt(env) {
    let body = {}
    try {
      body = JSON.parse(env?.body?.text || '{}')
    } catch { /* 忽略坏回执 */ }
    const messageId = body?.msgId || env?.correlationId || ''
    const status = body?.status || 'unknown'
    if (!messageId) return

    // 按 messageId + status 去重：QoS 重投不会重复计数、重复通知。
    const seen = this.receiptSeen.get(messageId) || new Set()
    if (seen.has(status)) return
    seen.add(status)
    this.receiptSeen.set(messageId, seen)
    if (this.receiptSeen.size > 500) {
      const oldest = this.receiptSeen.keys().next().value
      this.receiptSeen.delete(oldest)
    }

    if (status === 'rejected') {
      this.counters.rejected += 1
      this.audit({ direction: 'in', kind: 'receipt', id: messageId, result: `rejected:${body?.reason || 'unknown'}` })
    } else {
      this.audit({ direction: 'in', kind: 'receipt', id: messageId, result: status })
      this.routing?.updateOutbound(messageId, { state: status, stateAt: Date.now(), deliveredTo: body?.deliveredTo || null })
    }

    // 唤醒等待回执的发送方
    const waiter = this.ackWaiters.get(messageId)
    if (waiter && (status === 'accepted' || status === 'queued' || status === 'rejected')) {
      this.ackWaiters.delete(messageId)
      clearTimeout(waiter.timer)
      if (status === 'queued') this.ackFollowup.add(messageId)
      waiter.resolve({ status, body, at: new Date().toISOString() })
    }

    // 迟到回执：发送方早就等超时了，但消息其实送到了——补一条 notice，避免 agent 误判。
    if (status === 'accepted' && !waiter && (this.ackTimedOut.has(messageId) || this.ackFollowup.has(messageId))) {
      this.ackTimedOut.delete(messageId)
      this.ackFollowup.delete(messageId)
      const record = this.routing?.findOutbound(messageId)
      if (record?.fromSession && record.stateAt) {
        const live = this.ctx.agents?.get?.(record.fromSession)
        if (live && typeof live.inject === 'function') {
          const target = body?.deliveredTo?.sessionId || record.toSession || record.toAlias || ''
          live.inject({
            id: `msg-${randomUUID()}`,
            role: 'user',
            content: [{ type: 'text', text: `✅ 消息已送达\n接收方：${record.toNode} / 会话 ${target}\n回执：accepted（对方已写入会话上下文并持久化）` }],
            source: { kind: 'mqtt-bridge-delivery', form: 'notice', summary: `消息 ${String(messageId).slice(0, 8)} 已送达` },
          })
          this.log('info', `late delivery notice injected for ${String(messageId).slice(0, 8)}`)
        }
      }
    }
  }

  /**
   * 等一条回执（queued / accepted / rejected）。
   * @param {string} messageId
   * @param {number} timeoutMs
   * @returns {Promise<{status: string, body: any, at: string}>}
   */
  waitForAck(messageId, timeoutMs = this.config.ackTimeoutMs || 5000) {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.ackWaiters.delete(messageId)
        this.ackTimedOut.add(messageId)
        if (this.ackTimedOut.size > 500) {
          const oldest = this.ackTimedOut.values().next().value
          this.ackTimedOut.delete(oldest)
        }
        reject(new Error('ack-timeout'))
      }, Math.max(200, timeoutMs))
      if (typeof timer.unref === 'function') timer.unref()
      this.ackWaiters.set(messageId, { resolve, timer })
    })
  }

  /**
   * 判断一个会话现在能不能投递。
   * @param {string} sessionId
   * @returns {Promise<{ok: true, sessionId: string, state: string} | {ok: false, code: string, hint: string}>}
   */
  async resolveDeliverableSession(sessionId) {
    if (!sessionId) {
      return { ok: false, code: 'origin-session-missing', hint: '原消息没有记录发件会话；可以自行开启新会话（remote_spawn_session），或向用户报告并请求决策。' }
    }
    const status = this.sessionStatus(sessionId)
    if (status === 'live') return { ok: true, sessionId, state: 'live' }
    if (status === 'archived') {
      return {
        ok: false,
        code: 'origin-session-archived',
        hint: '原会话已归档，无法投递。可以自行开启新会话（remote_spawn_session），或向用户报告并请求决策。',
      }
    }
    try {
      await activateSession(this, sessionId)
      return { ok: true, sessionId, state: 'resumable' }
    } catch {
      return {
        ok: false,
        code: 'origin-session-missing',
        hint: '原会话已不存在或会话记录已过期。可以自行开启新会话（remote_spawn_session），或向用户报告并请求决策。',
      }
    }
  }

  /**
   * 按消息 ID 投递一条回复：查本节点出站表 → 找到原始发件会话 → 投进去。
   * @param {Record<string, any>} env
   * @param {string} messageId
   */
  async deliverReplyByMessageId(env, messageId) {
    const record = this.routing?.findOutbound(messageId)
    if (!record) {
      await this.sendReceipt(env, 'rejected', {
        reason: 'unknown-message-id',
        messageId,
        hint: '消息记录不存在或已过期（默认保留 7 天）。可以自行开启新会话（remote_spawn_session），或向用户报告并请求决策。',
      })
      this.audit({ direction: 'in', kind: 'reply', id: env.id, from: env.from.node, result: 'rejected:unknown-message-id' })
      this.log('warn', `reply for unknown message ${String(messageId).slice(0, 12)} rejected`)
      return
    }
    const prepared = await this.resolveDeliverableSession(record.fromSession)
    if (!prepared.ok) {
      await this.sendReceipt(env, 'rejected', {
        reason: prepared.code,
        messageId,
        sessionId: record.fromSession,
        hint: prepared.hint,
      })
      this.audit({ direction: 'in', kind: 'reply', id: env.id, from: env.from.node, result: `rejected:${prepared.code}` })
      this.log('warn', `reply ${env.id.slice(0, 8)} rejected: ${prepared.code} (${String(record.fromSession).slice(0, 12)})`)
      return
    }
    const key = env.correlationId || record.correlationId
    // 先把回复缓存起来：即使此刻没有 remote_wait 在等（回复早到了几秒），
    // 之后发起的 remote_wait 也能立刻拿到，而不是干等到超时。
    if (key) {
      this.answers.set(key, {
        from: env.from,
        text: env.body?.text || '',
        at: new Date().toISOString(),
        messageId: env.id,
      })
      if (this.answers.size > 200) {
        const oldest = this.answers.keys().next().value
        this.answers.delete(oldest)
      }
    }
    const waiter = key ? this.waiters.get(key) : undefined
    if (waiter) {
      this.waiters.delete(key)
      clearTimeout(waiter.timer)
      waiter.resolve({
        from: env.from,
        text: env.body?.text || '',
        at: new Date().toISOString(),
        messageId: env.id,
        via: 'message-id',
      })
      this.log('info', `reply ${String(key).slice(0, 8)} consumed by remote_wait (message-id routing)`)
    } else {
      await this.deliverReplyToSession(prepared.sessionId, env)
    }
    await this.sendReceipt(env, 'accepted', {
      messageId,
      sessionId: prepared.sessionId,
      deliveredTo: { node: this.nodeId, sessionId: prepared.sessionId },
    })
    this.audit({ direction: 'in', kind: 'reply', id: env.id, from: env.from.node, result: `delivered:${prepared.state}` })
  }

  /**
   * 把一条回复写成 relay 消息投进指定会话（忙则 steer）。
   * @param {string} sessionId
   * @param {Record<string, any>} env
   */
  async deliverReplyToSession(sessionId, env) {
    // 该会话可能正卡在 remote_wait 上：直接作为工具结果交付，避免消息卡在收件箱里。
    if (this.interruptWaiterForSession(sessionId, env)) return
    const agent = await activateSession(this, sessionId)
    const sender = env.from.alias ? `${env.from.node}/${env.from.alias}` : env.from.node
    const message = {
      id: `msg-${randomUUID()}`,
      role: 'user',
      content: [{
        type: 'text',
        text: [
          `Agent ${sender} replied:`,
          '',
          env.body?.text || '',
          '',
          '---',
          `message_id: ${env.id}  correlation_id: ${env.correlationId || ''}  via: mqtt`,
          ...(env.from?.session ? [`from_session: ${env.from.session}`] : []),
        ].join('\n'),
      }],
      source: { kind: 'agent-message', form: 'relay', senderSessionId: sender },
    }
    await this.ctx.agents.withoutInitiator(async () => {
      if (agent.status === 'running') agent.steer(message)
      else agent.followup(message)
      await this.ctx.sessions.flush(agent.session)
    })
    this.rememberInbound(sessionId, env)
    this.routing?.recordInbound({
      messageId: env.id,
      correlationId: env.correlationId || '',
      fromNode: env.from.node,
      fromSession: env.from.session || '',
      fromAlias: env.from.alias || '',
      targetSession: sessionId,
      state: 'delivered',
    })
    this.log('info', `reply from ${env.from.node} delivered to ${sessionId}${agent.status === 'running' ? ' (steered)' : ''}`)
  }

  resolveAnswer(env) {
    const key = env.correlationId || env.id
    const record = {
      from: env.from,
      text: env.body?.text || '',
      at: new Date().toISOString(),
      messageId: env.id,
    }
    this.answers.set(key, record)
    if (this.answers.size > 200) {
      const oldest = this.answers.keys().next().value
      this.answers.delete(oldest)
    }
    const waiter = this.waiters.get(key)
    if (waiter) {
      // remote_wait 正等着它：答案已经从工具结果返回给调用方了，
      // 再往会话里插一条就成了「同一个回复出现两次」。
      this.waiters.delete(key)
      clearTimeout(waiter.timer)
      waiter.resolve(record)
      this.log('info', `answer ${String(key).slice(0, 8)} consumed by remote_wait, not re-inserted into the session`)
      return
    }
    // 没有等待者：作为一条消息投回发起会话，让对话历史连续。
    const origin = this.outbound.get(key)
    if (origin?.sessionId) {
      void this.deliverAnswerToSession(origin.sessionId, env).catch((error) => {
        this.log('warn', `answer delivery failed: ${String(error?.message || error)}`)
      })
    }
  }

  /** 把远端回答写成一条用户消息投回发起会话。 */
  async deliverAnswerToSession(sessionId, env) {
    const agent = await activateSession(this, sessionId)
    const sender = env.from.alias ? `${env.from.node}/${env.from.alias}` : env.from.node
    const message = {
      id: `msg-${randomUUID()}`,
      role: 'user',
      // 与入站消息同款来源：客户端渲染成 relay 上下文块（From + 内容），不是用户气泡。
      content: [{
        type: 'text',
        text: [
          `Agent ${sender} replied:`,
          '',
          env.body?.text || '',
          '',
          '---',
          `message_id: ${env.id}  correlation_id: ${env.correlationId || ''}  via: mqtt`,
          ...(env.from?.session ? [`from_session: ${env.from.session}`] : []),
        ].join('\n'),
      }],
      source: { kind: 'agent-message', form: 'relay', senderSessionId: sender },
    }
    await this.ctx.agents.withoutInitiator(async () => {
      // 目标会话正忙：插进当前回合的 next-step，让等待中的 agent 立刻看到；
      // 空闲才用 followup 开新回合。
      if (agent.status === 'running') agent.steer(message)
      else agent.followup(message)
      await this.ctx.sessions.flush(agent.session)
    })
    this.routing?.recordInbound({
      messageId: env.id,
      correlationId: env.correlationId || '',
      fromNode: env.from.node,
      fromSession: env.from.session || '',
      fromAlias: env.from.alias || '',
      targetSession: sessionId,
      state: 'answer',
    })
    this.log('info', `answer from ${env.from.node} delivered to ${sessionId}${agent.status === 'running' ? ' (steered)' : ''}`)
  }

  /** 等一个 correlationId 的回答。 */
  async waitForReply(correlationId, timeoutSec, sessionId = '') {
    const existing = this.answers.get(correlationId)
    if (existing) return existing
    if (this.waiters.has(correlationId)) throw new Error(`already waiting on ${correlationId}`)
    return new Promise((resolve, reject) => {
      const forget = () => {
        this.waiters.delete(correlationId)
        if (sessionId) {
          const set = this.waiterBySession.get(sessionId)
          if (set) {
            set.delete(correlationId)
            if (set.size === 0) this.waiterBySession.delete(sessionId)
          }
        }
      }
      const timer = setTimeout(() => {
        forget()
        reject(new Error(`timeout after ${timeoutSec}s waiting for ${correlationId}`))
      }, timeoutSec * 1000)
      if (typeof timer.unref === 'function') timer.unref()
      this.waiters.set(correlationId, {
        resolve: (value) => { forget(); resolve(value) },
        reject: (error) => { forget(); reject(error) },
        timer,
        sessionId,
      })
      if (sessionId) {
        const set = this.waiterBySession.get(sessionId) || new Set()
        set.add(correlationId)
        this.waiterBySession.set(sessionId, set)
      }
    })
  }

  /**
   * 有新消息要投给某个会话时，先看它是不是卡在 remote_wait 上。
   * 是的话把等待打断，把新消息直接交给工具返回，避免整段对话被一条等待堵住。
   *
   * @param {string} sessionId 目标会话
   * @param {Record<string, any>} env 新到的信封
   * @returns {boolean} 是否真的打断了一个等待
   */
  interruptWaiterForSession(sessionId, env) {
    const set = sessionId ? this.waiterBySession.get(sessionId) : undefined
    if (!set || set.size === 0) return false
    const correlationId = [...set][0]
    const waiter = this.waiters.get(correlationId)
    if (!waiter) return false
    const value = {
      interrupted: true,
      waitedFor: correlationId,
      by: {
        from: env.from,
        text: env.body?.text || '',
        messageId: env.id,
        at: env.ts || new Date().toISOString(),
      },
      note: `等待 ${correlationId} 时收到新消息，已先返回它；处理完后可再调用 remote_wait(correlationId) 继续等原消息。`,
    }
    this.log('info', `remote_wait ${correlationId.slice(0, 8)} interrupted by ${env.id.slice(0, 8)} from ${env.from.node}`)
    this.audit({ direction: 'in', kind: 'interrupt', id: env.id, from: env.from.node, result: `interrupted-wait:${correlationId.slice(0, 8)}` })
    waiter.resolve(value)
    return true
  }

  /** 记住某别名新建出来的会话，避免每条消息都新建。 */
  rememberSessionForAlias(alias, sessionId) {
    const agent = this.config.agents.find((item) => item.alias === alias)
    if (!agent || agent.sessionId === sessionId) return
    agent.sessionId = sessionId
    // 持久化到配置文件，重启后仍然认这个会话。
    const agents = this.config.agents.map((item) => ({
      alias: item.alias,
      ...(item.sessionId ? { sessionId: item.sessionId } : {}),
      ...(item.role ? { role: item.role } : {}),
      ...(item.tags?.length ? { tags: item.tags } : {}),
      ...(item.mode ? { mode: item.mode } : {}),
      ...(item.allowFrom?.length ? { allowFrom: item.allowFrom } : {}),
      ...(item.createCwd ? { createCwd: item.createCwd } : {}),
      ...(item.createPreset ? { createPreset: item.createPreset } : {}),
    }))
    const saved = saveConfig({ agents })
    if (!saved.ok) this.log('warn', `persist alias binding failed: ${saved.issues.join('; ')}`)
    this.log('info', `alias ${alias} now bound to ${sessionId}`)
  }

  /** 归档会话 id 集合（DSH 会对归档会话拒绝运行回合）。 */
  archivedIds() {
    try {
      const registry = typeof this.ctx.get === 'function' ? this.ctx.get('workspaceRegistry') : undefined
      return registry?.archivedSessionIds ?? []
    } catch {
      return []
    }
  }

  /** 会话状态：live（可投递）/ archived（归档，不能跑回合）/ missing。 */
  sessionStatus(sessionId) {
    if (!sessionId) return 'missing'
    if (this.archivedIds().includes(sessionId)) return 'archived'
    return this.ctx.sessions?.get?.(sessionId) ? 'live' : 'missing'
  }

  /** 记录会话活跃时间（只留最近若干条，避免无限增长）。 */
  noteActivity(sessionId) {
    if (!sessionId) return
    this.activity.set(sessionId, Date.now())
    if (this.activity.size > 50) {
      const oldest = [...this.activity.entries()].sort((a, b) => a[1] - b[1])[0]
      if (oldest) this.activity.delete(oldest[0])
    }
  }

  /** 记住这个别名最近一次成功投递的会话（用于重启后继续跟随同一对话）。 */
  rememberLastSession(alias, sessionId) {
    const agent = (this.config.agents || []).find((item) => item.alias === alias)
    if (!agent || !sessionId || agent.lastSessionId === sessionId) return
    agent.lastSessionId = sessionId
    try {
      saveConfig({ agents: this.config.agents })
    } catch { /* 写盘失败不影响投递 */ }
  }

  /** 记下「这个会话用过我们的工具」——最强的「这就是当前对话」信号。 */
  noteToolSession(sessionId) {
    if (!sessionId) return
    this.lastToolSessionId = sessionId
    this.noteActivity(sessionId)
  }

  /** 是否子智能体会话（自动跟随时排除）。 */
  isChildSession(session) {
    const header = session?.header || {}
    return header.origin === 'subagent' || Boolean(header.parentSession)
  }

  /**
   * 自动挑选「当前会话」：优先最近用过本插件工具的那个，否则取最近活跃的顶层会话。
   * @returns {string} 会话 id，没有则空串
   */
  autoSessionId(alias = '') {
    const preferred = alias
      ? (this.config.agents || []).find((item) => item.alias === alias)?.lastSessionId
      : ''
    const archived = new Set(this.archivedIds())
    const sessions = (this.ctx.sessions?.list?.() ?? []).filter((session) => !archived.has(session.id))
    const live = new Set(sessions.filter((session) => !this.isChildSession(session)).map((session) => session.id))
    // 上次成功投递过的会话最贴近「我们正在聊的那个」，优先沿用。
    if (preferred && live.has(preferred)) return preferred
    if (this.lastToolSessionId && live.has(this.lastToolSessionId)) return this.lastToolSessionId
    let best = ''
    let bestAt = 0
    for (const id of live) {
      const at = this.activity.get(id) || 0
      if (at > bestAt) {
        bestAt = at
        best = id
      }
    }
    if (best) return best
    // 没有任何活跃记录时，取最近创建的一个顶层会话。
    const created = sessions.filter((session) => !this.isChildSession(session))
    return created.length > 0 ? created[created.length - 1].id : ''
  }

  /** 列出可绑定的会话，供面板下拉用。 */
  listSessions() {
    const sessions = this.ctx.sessions?.list?.() ?? []
    const archived = new Set(this.archivedIds())
    return sessions
      .filter((session) => !this.isChildSession(session) && !archived.has(session.id))
      .map((session) => ({
        id: session.id,
        cwd: session.header?.cwd || '',
        createdAt: session.header?.createdAt || null,
        lastActive: this.activity.get(session.id) || null,
        isToolSession: session.id === this.lastToolSessionId,
      }))
      .sort((a, b) => (b.lastActive || 0) - (a.lastActive || 0))
  }

  /** 会话正忙时先把唤醒消息扣住，空闲了再投。 */
  holdForIdle(agent, item) {
    const key = agent.id
    const list = this.holds.get(key) || []
    list.push({ ...item, agent, at: Date.now() })
    this.holds.set(key, list)
    this.log('info', `held ${item.env.id} for ${String(key).slice(0, 12)} (agent ${agent.status}), will deliver when idle`)
  }

  /** 把暂存的消息投出去（agent 空闲时调用）。 */
  async drainHeld(agent) {
    const key = agent.id
    const list = this.holds.get(key)
    if (!list || list.length === 0) return
    this.holds.delete(key)
    for (const item of list) {
      try {
        await this.ctx.agents.withoutInitiator(async () => {
          agent.followup(item.message)
          const flushed = await this.ctx.sessions.flush(agent.session)
          if (flushed === false) throw new Error('Session persistence did not acknowledge the message')
        })
        this.rememberInbound(key, item.env)
        this.routing?.recordInbound({
          messageId: item.env.id,
          correlationId: item.env.correlationId || '',
          fromNode: item.env.from.node,
          fromSession: item.env.from.session || '',
          fromAlias: item.env.from.alias || '',
          targetSession: key,
          state: 'delivered',
        })
        if (item.env.expectReply === true) this.trackPendingTurn(key, item.env)
        this.log('info', `delivered held ${item.env.id} to ${String(key).slice(0, 12)} after idle`)
      } catch (error) {
        this.log('error', `held delivery failed for ${item.env.id}: ${String(error?.message || error)}`)
      }
    }
  }

  /** 记一条「只进上下文」的远端消息。 */
  queueContextForSession(sessionId, env) {
    const list = this.contextInbox.get(sessionId) || []
    list.push(env)
    this.contextInbox.set(sessionId, list)
    this.log('info', `queued as context for ${sessionId.slice(0, 12)} (${list.length} pending)`)
  }

  /**
   * 把待注入的远端消息装配进提示词。
   *
   * 走 systemPrompt.context 而不是 agent.inject：inject 会把消息塞进会话 inbox，
   * 而客户端的输入框队列正是读 inbox 的，看上去就像用户自己排队的消息。
   * context 只参与装配，不产生用户消息、不进队列。
   */
  wireContextInbox() {
    if (typeof this.ctx.systemPrompt?.context !== 'function') {
      this.log('warn', 'context inbox: systemPrompt.context not available')
      return
    }
    try {
      this.disposeContextInbox = this.ctx.systemPrompt.context({
        name: 'mqtt-bridge-inbox',
        order: 70,
        text: (assembly) => {
          const sessionId = assembly?.session?.id
          if (!sessionId) return ''
          // 子智能体不接收跨机消息，也不展示花名册。
          if (this.isSubagent(assembly?.session)) return ''
          const pending = this.contextInbox.get(sessionId)
          if (!pending || pending.length === 0) return ''
          this.contextInbox.delete(sessionId)
          // 真正注入到上下文后，才补发「已送达」并记录入站映射。
          for (const env of pending) {
            void this.sendReceipt(env, 'accepted', {
              alias: this.aliasForSession(sessionId) || '',
              sessionId,
              injected: true,
              deliveredTo: { node: this.nodeId, sessionId },
            }).catch(() => {})
            this.routing?.recordInbound({
              messageId: env.id,
              correlationId: env.correlationId || '',
              fromNode: env.from?.node || '',
              fromSession: env.from?.session || '',
              fromAlias: env.from?.alias || '',
              targetSession: sessionId,
              state: 'delivered',
            })
            this.rememberInbound(sessionId, env)
          }
          const blocks = pending.map((env) => {
            const who = env.from?.alias ? `${env.from.node}/${env.from.alias}` : String(env.from?.node || 'unknown')
            const head = `[REMOTE MESSAGE] from ${who} at ${env.ts || ''}`
            const meta = [
              `message_id: ${env.id}`,
              ...(env.from?.session ? [`from_session: ${env.from.session}`] : []),
              ...(env.replyTo ? [`reply_to: ${env.replyTo}`] : []),
              'via: mqtt',
            ].join('  ')
            return `${head}\n${env.body?.text || ''}\n---\n${meta}`
          })
          this.log('info', `injected ${blocks.length} remote message(s) into prompt context for ${sessionId.slice(0, 12)}`)
          return blocks.join('\n\n')
        },
      })
      this.log('info', 'context inbox registered')
    } catch (error) {
      this.log('warn', `context inbox unavailable: ${String(error?.message || error)}`)
    }
  }

  /** 本节点 broker 密码的凭据记录名；凭据服务要求 `<scope>/<id>`。 */
  credentialKey() {
    return `mqtt-bridge/${this.nodeId}`
  }

  /** 早期版本用的非法键（点号），仅用于迁移。 */
  legacyCredentialKey() {
    return `mqtt-bridge.${this.nodeId}.password`
  }

  /** 凭据服务（可选）。 */
  credentialStore() {
    if (typeof this.ctx.get !== 'function') return undefined
    try {
      return this.ctx.get('credentials')
    } catch {
      return undefined
    }
  }

  /** 当前是否有密码（凭据或旧配置）。 */
  hasPassword() {
    return Boolean(this.resolvedPassword)
  }

  /**
   * 取密码：优先凭据库；旧配置里的密码自动迁移进凭据库并从配置文件抹掉。
   * @returns {Promise<string>} 密码（可能为空）
   */
  async resolvePassword() {
    const store = this.credentialStore()
    const legacy = this.config.password || ''
    if (!store || typeof store.readRecord !== 'function') {
      this.resolvedPassword = legacy
      this.log('warn', `password: no credentials service, using config value (${legacy ? 'set' : 'empty'})`)
      return this.resolvedPassword
    }

    // 凭据服务刚就绪时 store 可能还没加载完，短重试几次。
    let record
    let readError = ''
    for (let attempt = 0; attempt < 4; attempt += 1) {
      try {
        record = await store.readRecord(this.credentialKey())
      } catch (error) {
        readError = String(error?.message || error)
        record = undefined
      }
      if (record !== undefined) break
      await new Promise((resolve) => setTimeout(resolve, 250))
    }
    const stored = record?.payload?.password
    if (typeof stored === 'string' && stored) {
      this.resolvedPassword = stored
      this.log('info', 'password: from credentials')
      if (legacy) {
        this.config.password = ''
        saveConfig({ password: '' })
      }
      return this.resolvedPassword
    }

    // 兼容早期写入的点号键，迁移到合法键。
    if (typeof store.readRecord === 'function') {
      try {
        const legacyRecord = await store.readRecord(this.legacyCredentialKey())
        const legacyPassword = legacyRecord?.payload?.password
        if (typeof legacyPassword === 'string' && legacyPassword) {
          await this.writeCredential(legacyPassword)
          if (typeof store.deleteRecord === 'function') {
            await store.deleteRecord(this.legacyCredentialKey())
          }
          this.log('info', 'password: migrated from legacy credential key')
          return this.resolvedPassword
        }
      } catch { /* 旧键不存在是正常情况 */ }
    }

    if (legacy) {
      try {
        await this.writeCredential(legacy)
        this.config.password = ''
        saveConfig({ password: '' })
        this.log('info', 'password: migrated from config into credentials')
        return this.resolvedPassword
      } catch (error) {
        this.log('warn', `password: migration failed, keeping config value: ${String(error?.message || error)}`)
      }
    }
    this.resolvedPassword = legacy
    this.log('warn', `password: none available${readError ? ` (read error: ${readError})` : ''}`)
    return this.resolvedPassword
  }

  /** 写入凭据记录。 */
  async writeCredential(password) {
    const store = this.credentialStore()
    if (!store || typeof store.modifyRecord !== 'function') {
      throw new Error('this host has no credentials service')
    }
    await store.modifyRecord(this.credentialKey(), async (current) => ({
      kind: 'grant',
      payload: { ...(current?.payload || {}), password },
    }))
    this.resolvedPassword = password
  }

  /** 清除凭据记录。 */
  async clearCredential() {
    const store = this.credentialStore()
    if (store && typeof store.deleteRecord === 'function') {
      for (const key of [this.credentialKey(), this.legacyCredentialKey()]) {
        try {
          await store.deleteRecord(key)
        } catch { /* 键不存在 */ }
      }
    }
    this.resolvedPassword = ''
    /** 不唤醒的消息：按会话暂存，下一轮装配成上下文，不进 inbox。 */
    this.contextInbox = new Map()
    /** 会话活跃时间（sessionId → ts），用于「自动跟随当前会话」。 */
    this.activity = new Map()
    /** 最近一次调用本插件工具的会话。 */
    this.lastToolSessionId = ''
    /** auto 绑定在进程内的解析结果（会话还在就继续用，避免每条消息乱跳）。 */
    this.autoResolved = new Map()
    /** 会话正忙时暂存的唤醒消息：等它空闲再投，避免出现在客户端「排队消息」区。 */
    this.holds = new Map()
    /** 每个会话最近一条入站消息：remote_reply 不用记 id 就能回。 */
    this.lastInbound = new Map()
    /** 会话 → 正在等待的 correlationId 集合（用于被新消息打断）。 */
    this.waiterBySession = new Map()
  }

  /** 别名 → 会话。 */
  aliasForSession(sessionId) {
    if (!sessionId) return undefined
    return this.config.agents.find((agent) => agent.sessionId === sessionId)?.alias
  }

  /** 别名绑定的会话是否在跑。 */
  /** 状态变化后合并发布（2 秒去抖），避免每个 agent 事件都发一条。 */
  scheduleStatusPublish() {
    if (this.statusPublishTimer) return
    this.statusPublishTimer = setTimeout(() => {
      this.statusPublishTimer = null
      void this.publishStatusNow().catch(() => {})
    }, 2000)
    if (typeof this.statusPublishTimer.unref === 'function') this.statusPublishTimer.unref()
  }

  /**
   * 这个会话是不是子智能体（subagent）。
   * 判据取自 SessionHeader：origin === 'subagent'，或带 parentSession / delegationDepth > 0。
   * @param {string | {id?: string, header?: any}} sessionOrId 会话对象或 id
   */
  isSubagent(sessionOrId) {
    if (!sessionOrId) return false
    let header
    if (typeof sessionOrId === 'string') {
      header = this.ctx.sessions?.get?.(sessionOrId)?.header
    } else if (sessionOrId.header) {
      header = sessionOrId.header
    } else if (sessionOrId.id) {
      header = this.ctx.sessions?.get?.(sessionOrId.id)?.header
    }
    if (!header) return false
    return header.origin === 'subagent' || Boolean(header.parentSession) || (header.delegationDepth ?? 0) > 0
  }

  isAgentBusy(agent) {
    const sessionId = this.effectiveSessionId(agent)
    if (!sessionId) return false
    const live = this.ctx.agents?.get?.(sessionId)
    return live ? live.status !== 'idle' : false
  }

  /**
   * 别名当前实际对应的会话。
   * 绑定为 auto 时不能直接查 'auto'（那永远查不到 agent，busy 永远是 false），
   * 要和投递走同一套解析：进程内已选中的 → autoSessionId 挑一个。
   */
  effectiveSessionId(agent) {
    if (!agent?.sessionId) return ''
    if (agent.sessionId !== 'auto') return agent.sessionId
    const cached = this.autoResolved?.get(agent.alias)
    if (cached && this.sessionStatus(cached) !== 'missing') return cached
    const picked = this.autoSessionId?.(agent.alias)
    if (picked) this.autoResolved?.set(agent.alias, picked)
    return picked || ''
  }

  /** 来源节点是否允许。 */
  isAllowed(node) {
    return this.config.allowFrom.includes(node)
  }

  /** 发回执。 */
  async sendReceipt(env, status, extra = {}) {
    const topic = `${this.topicPrefix}/${env.from.node}/receipt/${env.id}`
    const receipt = createEnvelope({
      type: 'receipt',
      from: { node: this.nodeId },
      to: { kind: 'receipt', node: env.from.node },
      correlationId: env.id,
      body: { text: JSON.stringify({ status, msgId: env.id, node: this.nodeId, ...extra }) },
    })
    try {
      await this.publishEnvelope(topic, receipt)
    } catch (error) {
      this.log('warn', `receipt publish failed: ${String(error?.message || error)}`)
    }
  }

  /** 回一条回答给来源。 */
  async publishAnswer(env, text) {
    const topic = this.replyTopicOf(env)
    const target = this.addressToTarget(topic)
    const answer = createEnvelope({
      type: 'answer',
      from: { node: this.nodeId, ...(this.aliasForSession(env.__sessionId) ? { alias: this.aliasForSession(env.__sessionId) } : {}) },
      to: target,
      correlationId: env.correlationId || env.id,
      replyTo: '',
      body: { text },
    })
    await this.publishEnvelope(topic, answer)
  }

  /** 来源要求的回信主题。 */
  replyTopicOf(env) {
    const replyTo = typeof env.replyTo === 'string' && env.replyTo.startsWith(`${this.topicPrefix}/`)
      ? env.replyTo
      : defaultReplyTo(env)
    return replyTo
  }

  /** 主题 → 信封的 to 字段。 */
  addressToTarget(topic) {
    const parts = String(topic).split('/')
    const base = this.topicPrefix.split('/').length
    const node = parts[base]
    const address = parts.slice(base + 2).join('/')
    if (address.startsWith('session:')) return { kind: 'session', sessionId: address.slice(8), node }
    return { kind: 'alias', node, name: address }
  }

  /** 发布一个信封。 */
  async publishEnvelope(topic, env) {
    if (!this.conn || this.conn.state !== 'connected') {
      throw new Error(`not connected to broker (${this.conn ? this.conn.state : 'no connection'})`)
    }
    const payload = JSON.stringify(env)
    if (payload.length > this.config.maxPayloadBytes) {
      throw new Error(`payload ${payload.length}B exceeds maxPayloadBytes ${this.config.maxPayloadBytes}`)
    }
    await this.conn.publish(topic, payload, { qos: 1 })
    this.counters.outbound += 1
  }

  /** 发一条出站镜像事件。 */
  publishEvent(sessionId, kind, data) {
    if (!this.conn || this.conn.state !== 'connected') return
    const topic = `${this.topicPrefix}/${this.nodeId}/events/${sessionId}`
    const env = createEnvelope({
      type: 'event',
      from: { node: this.nodeId, session: sessionId },
      to: { kind: 'event', sessionId },
      body: { text: JSON.stringify({ kind, ...data }) },
    })
    this.conn.publish(topic, JSON.stringify(env), { qos: 0 }).catch(() => {})
  }

  /**
   * 工具路径发送。
   * @param {{to: string, text: string, expectReply?: boolean, correlationId?: string, mode?: string}} args
   * @param {{agent?: {id: string}}} [exec]
   */
  async sendFromTool(args, exec) {
    const sessionId = exec?.agent?.id
    return this.send({ ...args, sessionId })
  }

  /** HTTP 测试路径发送。 */
  async sendFromHttp(args) {
    // 允许测试接口指定「发件会话」，这样回复才能按消息 ID 回到它（生产路径由工具自动带）。
    return this.send({ ...args, sessionId: args.sessionId || undefined })
  }

  /** 统一的发送实现。 */
  async send(args) {
    const { to, text } = args
    if (!this.config.enabled) throw new Error('remote bridge is disabled: enable it in Plugin settings')
    if (!this.conn || this.conn.state !== 'connected') {
      throw new Error(`not connected to broker (${this.conn ? this.conn.state : 'no connection'})`)
    }
    if (typeof text !== 'string' || text.trim() === '') throw new Error('text is required')

    const fromSession = args.sessionId || ''
    const intent = args.inReplyTo ? 'reply' : (args.intent || 'send')
    const target = this.resolveSendTarget(args)
    // 别名目标的「上次落点」：回执回来时用它判断这次有没有落到别的会话（偏移提醒）。
    const previousSession = target.envelopeTarget?.kind === 'alias' && fromSession
      ? (this.routing?.lastDeliveredSession(target.envelopeTarget.node, target.envelopeTarget.name, fromSession) || '')
      : ''
    const alias = this.aliasForSession(fromSession)
    const correlationId = args.correlationId || randomUUID()
    const expectReply = args.expectReply !== false
    const replyAddress = alias ? alias : fromSession ? `session:${fromSession}` : '__replies'
    const env = createEnvelope({
      type: 'prompt',
      intent,
      from: {
        node: this.nodeId,
        ...(fromSession ? { session: fromSession } : {}),
        ...(alias ? { alias } : {}),
      },
      to: target.envelopeTarget,
      mode: args.mode || 'queue',
      expectReply,
      replyTo: `${this.topicPrefix}/${this.nodeId}/inbox/${replyAddress}`,
      correlationId,
      ...(args.inReplyTo ? { inReplyTo: String(args.inReplyTo) } : {}),
      hops: 1,
      maxHops: this.config.maxHops,
      body: { text },
    })
    await this.publishEnvelope(target.topic, env)
    // 持久化映射：以后对方按 messageId 回复时，靠它找回发件会话。
    this.routing?.recordOutbound({
      messageId: env.id,
      correlationId,
      intent,
      fromSession,
      toNode: target.envelopeTarget?.node || '',
      toSession: target.envelopeTarget?.sessionId || '',
      toAlias: target.envelopeTarget?.name || '',
      ...(previousSession ? { previousSession } : {}),
    })
    if (fromSession) this.outbound.set(correlationId, { sessionId: fromSession, to: target.address, at: Date.now() })
    this.audit({ direction: 'out', id: env.id, correlationId, to: target.address, topic: target.topic, chars: text.length, intent })
    return {
      messageId: env.id,
      correlationId,
      to: target.address,
      topic: target.topic,
      expectReply,
      intent,
      ...(previousSession ? { previousSession } : {}),
    }
  }

  /**
   * 解析发送目标：支持「回复某条消息」「指定会话」「节点/别名」三种写法。
   * @param {Record<string, any>} args
   * @returns {{address: string, topic: string, envelopeTarget: Record<string, any>}}
   */
  resolveSendTarget(args) {
    if (args.inReplyTo) {
      const inbound = this.routing?.findInbound(String(args.inReplyTo))
      let node = String(args.node || inbound?.fromNode || '').trim()
      if (!node && args.to) node = this.nodeFromAddress(String(args.to))
      if (!node) throw new Error('reply needs a target node: pass to:"节点/别名" or node:"节点"')
      return {
        address: `${node}/message:${String(args.inReplyTo)}`,
        topic: `${this.topicPrefix}/${node}/inbox/__reply`,
        envelopeTarget: { kind: 'message', node, messageId: String(args.inReplyTo) },
      }
    }
    if (args.node && args.toSession) {
      return {
        address: `${args.node}/session:${args.toSession}`,
        topic: `${this.topicPrefix}/${args.node}/inbox/session:${args.toSession}`,
        envelopeTarget: { kind: 'session', node: String(args.node), sessionId: String(args.toSession) },
      }
    }
    return this.resolveOutboundAddress(String(args.to || ''))
  }

  /** 从 "节点/别名" 里取节点部分。 */
  nodeFromAddress(raw) {
    const address = parseAddress(raw)
    return address.node || ''
  }

  /** 把外部地址解析成主题与信封 to。 */
  resolveOutboundAddress(raw) {
    const address = parseAddress(raw)
    if (address.kind === 'group') {
      return {
        address: `group:${address.name}`,
        topic: `${this.topicPrefix}/group/${address.name}`,
        envelopeTarget: { kind: 'group', name: address.name },
      }
    }
    if (address.kind === 'session') {
      const sessionId = address.sessionId
      return {
        address: raw,
        topic: `${this.topicPrefix}/${this.nodeId}/inbox/session:${sessionId}`,
        envelopeTarget: { kind: 'session', sessionId, node: this.nodeId },
      }
    }
    if (address.node) {
      // 节点/session:<id> 明确指定会话，不走别名解析。
      if (address.name.startsWith('session:')) {
        const sessionId = address.name.slice(8)
        return {
          address: raw,
          topic: `${this.topicPrefix}/${address.node}/inbox/session:${sessionId}`,
          envelopeTarget: { kind: 'session', node: address.node, sessionId },
        }
      }
      return {
        address: raw,
        topic: `${this.topicPrefix}/${address.node}/inbox/${address.name}`,
        envelopeTarget: { kind: 'alias', node: address.node, name: address.name },
      }
    }
    // 裸别名：在本节点或花名册里找唯一项
    const local = this.config.agents.find((agent) => agent.alias === address.name)
    if (local) {
      return {
        address: `${this.nodeId}/${local.alias}`,
        topic: `${this.topicPrefix}/${this.nodeId}/inbox/${local.alias}`,
        envelopeTarget: { kind: 'alias', node: this.nodeId, name: local.alias },
      }
    }
    const candidates = []
    for (const card of this.roster.values()) {
      if (!card.online) continue
      if (card.agents.some((agent) => agent.alias === address.name)) {
        candidates.push(`${card.node}/${address.name}`)
      }
    }
    if (candidates.length === 1) {
      const node = candidates[0].split('/')[0]
      return {
        address: candidates[0],
        topic: `${this.topicPrefix}/${node}/inbox/${address.name}`,
        envelopeTarget: { kind: 'alias', node, name: address.name },
      }
    }
    if (candidates.length > 1) {
      throw new Error(`ambiguous alias "${address.name}": use one of ${candidates.join(', ')}`)
    }
    throw new Error(`unknown address "${raw}": see remote_agents() for available nodes`)
  }

  /**
   * 派生一个独立会话并把任务交进去。
   *
   * @param {{task: string, cwd?: string, preset?: string, alias?: string, takeover?: boolean, takeoverAlias?: string, callerSessionId?: string, originAlias?: string}} args
   * @returns {Promise<{sessionId: string, alias: string, address: string, takeover: boolean}>}
   */
  async spawnSession(args) {
    const { ctx } = this
    const task = String(args?.task || '').trim()
    if (!task) throw new Error('task is required')

    const controller = typeof ctx.get === 'function' ? ctx.get('sessionController') : undefined
    if (!controller || typeof controller.create !== 'function') throw new Error('no Session creation provider')

    const created = await controller.create({
      ...(args.cwd ? { cwd: String(args.cwd) } : {}),
      ...(args.preset ? { agentPreset: String(args.preset) } : {}),
    })
    const sessionId = created?.sessionId
    if (!sessionId) throw new Error('Session creation returned no identity')

    const callerAlias = args.takeoverAlias || this.aliasForSession(args.callerSessionId) || ''
    let alias = String(args.alias || '').trim()
    if (!alias) {
      const base = args.originAlias || callerAlias || 'task'
      let index = 1
      const taken = new Set((this.config.agents || []).map((item) => item.alias))
      while (taken.has(`${base}-${index}`)) index += 1
      alias = `${base}-${index}`
    }
    if ((this.config.agents || []).some((item) => item.alias === alias && item.sessionId !== sessionId)) {
      throw new Error(`alias "${alias}" already exists on this node`)
    }

    const takeover = Boolean(args.takeoverAlias) || (args.takeover === true && Boolean(callerAlias))
    const agents = [...(this.config.agents || [])]
    if (takeover) {
      for (const item of agents) {
        if (item.alias === callerAlias) item.sessionId = sessionId
      }
      this.autoResolved.delete(callerAlias)
    }
    if (!agents.some((item) => item.alias === alias)) {
      agents.push({
        alias,
        sessionId,
        role: takeover ? `接管自 ${callerAlias}` : '派生会话',
        tags: ['spawned'],
        mode: 'queue',
      })
    }
    this.config.agents = agents
    saveConfig({ agents })

    const agent = await activateSession(this, sessionId)
    const who = callerAlias || (args.callerSessionId ? String(args.callerSessionId).slice(0, 12) : (args.originAlias || 'local'))
    const replyAddress = String(args.replyAddress || '')
    const hint = [
      `New session spawned by ${who}.`,
      '',
      task,
      '',
      '（本会话就是为这件事新建的，直接在这里做；不要为了同一件事再 spawn 一个会话。）',
    ]
    if (replyAddress) {
      hint.push(
        '',
        '## 回复方式（重要）',
        `这条任务来自远端节点 ${args.originNode || who} 的 MQTT 消息（消息 ID ${args.originMessageId || '未知'}），对方看不到本会话界面。`,
        `做完后必须用 remote_send 把结果发回去：remote_send({ to: "${replyAddress}", text: "……" })`,
        '不要用 remote_spawn_session 再开新会话；也不要只在会话里写结论——不调用 remote_send，对方收不到任何东西。',
      )
    }
    const message = {
      id: `msg-${randomUUID()}`,
      role: 'user',
      content: [{
        type: 'text',
        text: hint.join('\n'),
      }],
      source: { kind: 'agent-message', form: 'relay', senderSessionId: who },
    }
    await ctx.agents.withoutInitiator(async () => {
      agent.followup(message)
      const flushed = await ctx.sessions.flush(agent.session)
      if (flushed === false) throw new Error('Session persistence did not acknowledge the message')
    })

    void publishStatus(this).catch(() => {})
    this.log('info', `spawned ${sessionId.slice(0, 12)} as ${this.nodeId}/${alias}${takeover ? ` (took over ${callerAlias})` : ''}`)
    this.audit({ direction: 'out', kind: 'spawn', id: sessionId, to: `${this.nodeId}/${alias}`, result: takeover ? `takeover:${callerAlias}` : 'spawned' })
    return { sessionId, alias, address: `${this.nodeId}/${alias}`, takeover }
  }

  /** 记住某会话最近一条入站消息，供 remote_reply 使用。 */
  rememberInbound(sessionId, env) {
    if (!sessionId) return
    this.lastInbound.set(sessionId, { env, at: Date.now() })
    if (this.lastInbound.size > 200) {
      const oldest = [...this.lastInbound.entries()].sort((a, b) => a[1].at - b[1].at)[0]
      if (oldest) this.lastInbound.delete(oldest[0])
    }
  }

  /**
   * 回复本会话最近一条入站消息：自动对上它的 correlationId 与 replyTo。
   * @param {string} sessionId 调用方会话
   * @param {string} text 回复正文
   * @returns {Promise<{correlationId: string, to: string}>}
   */
  async replyLastInbound(sessionId, text, messageId = '') {
    const record = messageId
      ? this.routing?.findInbound(String(messageId))
      : this.routing?.lastInboundFor(sessionId)
    if (!record) {
      throw new Error(
        'no-inbound-message: 本会话没有可回复的远端消息（可能没有收到过，或路由记录已过期）。'
        + '可以自行开启新会话（remote_spawn_session），或向用户报告并请求决策。',
      )
    }
    if (record.targetSession && sessionId && record.targetSession !== sessionId) {
      throw new Error(`message-not-in-this-session: 该消息属于会话 ${String(record.targetSession).slice(0, 12)}，不能在当前会话回复。`)
    }
    if (!this.config.enabled) throw new Error('remote bridge is disabled: enable it in Plugin settings')
    if (!this.conn || this.conn.state !== 'connected') throw new Error('not connected to broker')
    if (typeof text !== 'string' || text.trim() === '') throw new Error('text is required')
    const sent = await this.send({
      text,
      inReplyTo: record.messageId,
      node: record.fromNode,
      sessionId,
      correlationId: record.correlationId || undefined,
      expectReply: false,
    })
    // 已用 remote_reply 显式答过：从待答队列摘掉，避免回合结束再自动回一遍。
    this.dropPendingTurn(sessionId, record.correlationId || record.messageId)
    this.audit({ direction: 'out', kind: 'reply', id: sent.messageId, to: record.fromNode, result: `replied:${text.length}chars` })
    this.log('info', `replied to ${String(record.messageId).slice(0, 8)} from ${record.fromNode} (${text.length} chars)`)
    return { correlationId: record.correlationId, to: record.fromNode, messageId: sent.messageId, inReplyTo: record.messageId }
  }

  /** 收到远端 spawn 请求：直接在本节点开新会话并把任务交进去，不经过现有会话。 */
  async handleRemoteSpawn(env) {
    const fromNode = env.from.node
    if (!this.isAllowed(fromNode)) {
      await this.sendReceipt(env, 'rejected', { reason: 'not-allowed' })
      this.audit({ direction: 'in', kind: 'spawn', id: env.id, from: fromNode, result: 'rejected:not-allowed' })
      return
    }
    if (env.hops > env.maxHops) {
      await this.sendReceipt(env, 'rejected', { reason: 'hop-limit' })
      return
    }
    if (this.ledger.has(env.id)) {
      await this.sendReceipt(env, 'accepted', { duplicate: true })
      return
    }
    if (!this.limiter.take(fromNode)) {
      await this.sendReceipt(env, 'rejected', { reason: 'rate-limited' })
      return
    }
    try {
      const replyAddress = env.from.alias
        ? `${fromNode}/${env.from.alias}`
        : (env.from.session ? `${fromNode}/session:${env.from.session}` : `${fromNode}`)
      const spawn = await this.spawnSession({
        task: env.body.text,
        alias: env.body.alias,
        cwd: env.body.cwd,
        preset: env.body.preset,
        takeoverAlias: env.body.takeoverAlias,
        originAlias: env.from.alias || env.from.node,
        replyAddress,
        originNode: fromNode,
        originMessageId: env.id,
      })
      this.ledger.add(env.id)
      await this.sendReceipt(env, 'accepted', { sessionId: spawn.sessionId, alias: spawn.alias, address: spawn.address })
      // 额外发一条 answer，让发送端能同步拿到新地址。
      await this.publishAnswer(env, JSON.stringify({ kind: 'spawn', ...spawn })).catch(() => {})
      this.audit({ direction: 'in', kind: 'spawn', id: env.id, from: fromNode, result: `spawned:${spawn.alias}` })
    } catch (error) {
      const message = String(error?.message || error)
      this.log('error', `spawn failed for ${env.id}: ${message}`)
      await this.sendReceipt(env, 'rejected', { reason: 'spawn-failed', message })
      this.audit({ direction: 'in', kind: 'spawn', id: env.id, from: fromNode, result: `rejected:${message}` })
    }
  }

  /** 向远端节点请求派生一个会话（发送端）。 */
  async sendSpawn(args, sessionId) {
    if (!this.config.enabled) throw new Error('remote bridge is disabled: enable it in Plugin settings')
    if (!this.conn || this.conn.state !== 'connected') throw new Error('not connected to broker')
    const task = String(args?.task || '').trim()
    if (!task) throw new Error('task is required')
    // spawn 的目标是一个「进程」，允许裸节点名（之前这里错走别名解析，裸节点名一律失败）。
    const parsed = parseAddress(String(args.to || ''))
    const node = String(parsed.node || parsed.name || '').trim()
    if (!node || /\s/.test(node)) throw new Error('spawn needs a node id, e.g. "node-b" or "node-b/alias"')
    const alias = this.aliasForSession(sessionId)
    const correlationId = randomUUID()
    const env = createEnvelope({
      type: 'spawn',
      intent: 'spawn',
      from: { node: this.nodeId, ...(alias ? { alias } : {}), ...(sessionId ? { session: sessionId } : {}) },
      to: { kind: 'node', node },
      expectReply: true,
      replyTo: `${this.topicPrefix}/${this.nodeId}/inbox/${alias || (sessionId ? `session:${sessionId}` : '__replies')}`,
      correlationId,
      hops: 1,
      maxHops: this.config.maxHops,
      body: {
        text: task,
        ...(args.alias ? { alias: String(args.alias) } : {}),
        ...(args.cwd ? { cwd: String(args.cwd) } : {}),
        ...(args.preset ? { preset: String(args.preset) } : {}),
        ...(args.takeoverAlias ? { takeoverAlias: String(args.takeoverAlias) } : {}),
      },
    })
    await this.publishEnvelope(`${this.topicPrefix}/${node}/spawn`, env)
    this.routing?.recordOutbound({
      messageId: env.id,
      correlationId,
      intent: 'spawn',
      fromSession: sessionId || '',
      toNode: node,
      toAlias: args.alias ? String(args.alias) : '',
    })
    if (sessionId) this.outbound.set(correlationId, { sessionId, to: `${node}/*spawn*`, at: Date.now() })
    this.audit({ direction: 'out', kind: 'spawn', id: env.id, to: node, result: 'requested' })
    return { messageId: env.id, correlationId, node }
  }

  /**
   * 记录一个待回信的回合。
   *
   * 同一个会话可能同时挂着多个待答消息（多个会话并发发给同一个远端别名时，
   * 远端会在一个回合里一起处理）。这里必须存队列，不能存单条——否则后一条
   * 会覆盖前一条，先到的那位永远收不到回复。
   */
  trackPendingTurn(sessionId, env) {
    const list = this.pendingTurns.get(sessionId) || []
    const record = { env: { ...env, __sessionId: sessionId }, turn: null, lastText: '', at: Date.now() }
    record.timer = setTimeout(() => {
      const current = this.pendingTurns.get(sessionId) || []
      const next = current.filter((item) => item !== record)
      if (next.length > 0) this.pendingTurns.set(sessionId, next)
      else this.pendingTurns.delete(sessionId)
    }, 10 * 60 * 1000)
    if (typeof record.timer.unref === 'function') record.timer.unref()
    list.push(record)
    this.pendingTurns.set(sessionId, list)
  }

  /**
   * 摘掉某会话里指定 correlationId 的待答记录（已被显式回复后不再自动回信）。
   * @param {string} sessionId
   * @param {string} correlationId
   */
  dropPendingTurn(sessionId, correlationId) {
    const list = this.pendingTurns.get(sessionId)
    if (!list || list.length === 0) return
    const next = list.filter((item) => item.env?.correlationId !== correlationId)
    if (next.length > 0) this.pendingTurns.set(sessionId, next)
    else this.pendingTurns.delete(sessionId)
  }

  /** 花名册快照（面板与工具）。 */
  rosterSnapshot() {
    return rosterSnapshot(this)
  }

  /** 清掉离线的花名册条目。 */
  clearRoster() {
    for (const [node, card] of this.roster) {
      if (!card.online) this.roster.delete(node)
    }
  }

  /** 立即发布一次状态。 */
  async publishStatusNow() {
    await publishStatus(this)
  }

  /** 面板重连。 */
  reconnect(reason) {
    this.log('info', `reconnect: ${reason}`)
    void this.applyConnection(reason)
  }

  /** 系统提示里的花名册摘要。 */
  wirePrompt() {
    const systemPrompt = this.ctx.systemPrompt
    if (!systemPrompt || typeof systemPrompt.section !== 'function') return () => {}
    try {
      const dispose = systemPrompt.section({
        name: 'mqtt-bridge-roster',
        order: 60,
        text: (assemble) => {
          if (this.isSubagent(assemble?.session)) return ''
          return renderRosterPrompt(this, assemble?.session?.id)
        },
      })
      return () => {
        try {
          dispose?.()
        } catch { /* 忽略 */ }
      }
    } catch (error) {
      this.log('warn', `roster prompt not installed: ${String(error?.message || error)}`)
      return () => {}
    }
  }

  /** 每 60 秒检查一次花名册新鲜度，必要时 ping。 */
  startPingLoop() {
    this.pingTimer = setInterval(() => {
      if (!this.conn || this.conn.state !== 'connected') return
      const now = Date.now()
      const staleMs = staleThresholdMs(this.config)
      for (const card of this.roster.values()) {
        if (!card.online) continue
        if (now - card.at > staleMs) {
          void this.publishEnvelope(`${this.topicPrefix}/${card.node}/inbox/__probe`, createEnvelope({
            type: 'ping',
            from: { node: this.nodeId, alias: '__probe' },
            to: { kind: 'alias', node: card.node, name: '__probe' },
            body: { text: '' },
          })).catch(() => {})
        }
      }
      // 自己的状态每 60 秒刷新一次，保证别的节点看到的心跳新鲜
      if (now - this.lastStatusAt > 60 * 1000) void publishStatus(this)
    }, 60000)
    if (typeof this.pingTimer.unref === 'function') this.pingTimer.unref()
  }

  /** 启动「空闲自动唤醒」的检查循环：每 30 秒看一遍有没有到点的扳机。 */
  startWakeLoop() {
    if (this.wakeTimer) return
    this.wakeTimer = setInterval(() => { void this.tickWakeups() }, 30000)
    if (typeof this.wakeTimer.unref === 'function') this.wakeTimer.unref()
    // 启动后立刻检查一次：补上停机期间错过的提醒。
    void this.tickWakeups()
  }

  /**
   * 给某个会话装/更新一个「空闲自动唤醒」扳机。
   * @param {string} sessionId
   * @param {{minutes?: number, to?: string, note?: string}} [options]
   */
  armWake(sessionId, options = {}) {
    if (!sessionId) throw new Error('sessionId is required')
    if (!this.wakeups) {
      this.wakeups = new WakeupStore({ file: dirname(configPath()) + '/wakeups.json' })
      this.wakeups.load()
    }
    const minutes = Number(options.minutes ?? WAKE_DEFAULT_MINUTES)
    if (!Number.isFinite(minutes) || minutes < WAKE_MIN_MINUTES || minutes > WAKE_MAX_MINUTES) {
      throw new Error(`minutes must be between ${WAKE_MIN_MINUTES} and ${WAKE_MAX_MINUTES}`)
    }
    const current = this.wakeups.get(sessionId)
    const record = this.wakeups.set({
      sessionId,
      intervalMin: minutes,
      to: options.to ? String(options.to) : '',
      note: options.note ? String(options.note) : '',
      armedAt: current?.armedAt || Date.now(),
      lastFiredAt: current?.lastFiredAt || 0,
      firedCount: current?.firedCount || 0,
    })
    this.log('info', `wake armed for ${sessionId.slice(0, 12)} every ${minutes} min${record.to ? ` -> ${record.to}` : ''}`)
    return record
  }

  /** 关闭某会话的扳机。 */
  disarmWake(sessionId) {
    const existed = this.wakeups?.remove(sessionId) || false
    if (existed) this.log('info', `wake disarmed for ${String(sessionId).slice(0, 12)}`)
    return existed
  }

  /** 扳机状态（给工具/诊断用）。 */
  wakeStatus(sessionId) {
    const record = this.wakeups?.get(sessionId)
    if (!record) return { armed: false }
    const base = record.lastFiredAt || record.armedAt || 0
    const dueAt = base + record.intervalMin * 60000
    return {
      armed: true,
      ...record,
      nextDueAt: dueAt,
      nextInMin: Math.max(0, Math.round((dueAt - Date.now()) / 60000)),
    }
  }

  /**
   * 检查所有扳机；到点且目标会话空闲就唤起。
   * @param {number} [now]
   * @returns {Promise<number>} 本次触发个数
   */
  async tickWakeups(now = Date.now()) {
    if (!this.wakeups) return 0
    let fired = 0
    for (const trigger of [...this.wakeups.list()]) {
      try {
        const sessionId = trigger.sessionId
        if (!sessionId) continue
        if (this.isSubagent(sessionId)) continue
        const base = trigger.lastFiredAt || trigger.armedAt || 0
        if (now < base + trigger.intervalMin * 60000) continue
        if (this.sessionStatus(sessionId) === 'archived') {
          this.log('info', `wake due for ${sessionId.slice(0, 12)} but session is archived, skipped`)
          continue
        }
        let agent = this.ctx.agents?.get?.(sessionId)
        if (!agent) {
          try {
            agent = await activateSession(this, sessionId)
          } catch (error) {
            this.log('warn', `wake cannot activate ${sessionId.slice(0, 12)}: ${String(error?.message || error)}`)
            continue
          }
        }
        if (!agent) continue
        // 只有「没任务、等下一步指示」时才提醒：正在跑就不打断。
        if (agent.status === 'running') continue
        await this.fireWake(trigger, agent, now)
        fired += 1
      } catch (error) {
        this.log('warn', `wake tick failed: ${String(error?.message || error)}`)
      }
    }
    return fired
  }

  /** 真的唤醒一次会话：投一条提示消息并落盘。 */
  async fireWake(trigger, agent, now = Date.now()) {
    const minutes = trigger.intervalMin || WAKE_DEFAULT_MINUTES
    const count = (trigger.firedCount || 0) + 1
    const lines = [
      '⏰ [空闲自动唤醒]',
      `你之前启用的自动唤醒到点了（每 ${minutes} 分钟一次，第 ${count} 次）。`,
      trigger.to
        ? `请给负责人 ${trigger.to} 发一条消息，确认有没有新的任务安排（例如 remote_send({ to: "${trigger.to}", text: "……" })）。`
        : '请给负责人发一条消息，确认有没有新的任务安排。',
    ]
    if (trigger.note) lines.push(`补充说明：${trigger.note}`)
    lines.push('如果暂时没有任务：可以继续等待，扳机会在下一间隔再提醒；如果不再需要提醒，调用 wake_disarm() 关闭。')
    const message = {
      id: `msg-${randomUUID()}`,
      role: 'user',
      content: [{ type: 'text', text: lines.join('\n') }],
      source: { kind: 'mqtt-bridge-wakeup', form: 'notice', summary: '空闲自动唤醒' },
    }
    const run = async () => {
      agent.followup(message)
      await this.ctx.sessions?.flush?.(agent.session)
    }
    if (typeof this.ctx.agents?.withoutInitiator === 'function') await this.ctx.agents.withoutInitiator(run)
    else await run()
    trigger.lastFiredAt = now
    trigger.firedCount = count
    this.wakeups.set(trigger)
    this.log('info', `wake fired for ${trigger.sessionId.slice(0, 12)} (count ${count})`)
  }

  /** 面板状态快照。 */
  statusSnapshot() {
    const conn = this.conn
    const connState = conn ? conn.state : 'disabled'
    return {
      enabled: this.config.enabled,
      state: connState,
      connected: connState === 'connected',
      brokerUrl: this.config.brokerUrl,
      nodeId: this.nodeId,
      clientId: this.config.clientId,
      username: this.config.username,
      tlsVerify: this.config.tlsVerify,
      lastError: conn?.lastError || null,
      lastReason: conn?.lastReason || null,
      reconnectAttempts: conn?.reconnectAttempts ?? 0,
      uptimeSec: this.connectedAt ? Math.round((Date.now() - this.connectedAt) / 1000) : 0,
      subscriptions: conn ? Object.keys(this.subscriptionMap()) : [],
      counters: { ...this.counters },
      rosterSize: this.roster.size,
      routing: this.routing?.stats() || null,
      wakeups: (this.wakeups?.list() || []).map((item) => ({
        sessionId: item.sessionId,
        intervalMin: item.intervalMin,
        to: item.to || '',
        firedCount: item.firedCount || 0,
      })),
      configPath: this.configPath,
      configIssues: this.configIssues,
      version: this.version,
      profile: this.profile,
      aliases: this.config.agents.map((agent) => ({
        alias: agent.alias,
        sessionId: agent.sessionId,
        busy: this.isAgentBusy(agent),
      })),
      groups: this.config.groups,
    }
  }
}

export { CONFIG_SPEC, DEFAULTS, configPath, buildCard, renderFraming }
