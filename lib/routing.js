/**
 * 持久化路由表：把「消息 ID → 发件进程 / 发件会话」的映射落到磁盘。
 *
 * 两张表：
 *   outbound.jsonl —— 我发出去的消息（messageId → 发件会话、目标节点）
 *   inbound.jsonl  —— 我收到的消息（messageId → 来源、投递到的会话）
 *
 * 追加写 + 定期压缩；重启后重新加载，保证「回复」不依赖内存状态。
 */
import { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, statSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'

const DEFAULT_TTL_MS = 7 * 24 * 60 * 60 * 1000
const DEFAULT_MAX_ENTRIES = 5000
const COMPACT_AT_BYTES = 4 * 1024 * 1024

/**
 * @typedef {object} OutboundRecord
 * @property {string} messageId
 * @property {string} correlationId
 * @property {'reply'|'send'|'spawn'} intent
 * @property {string} fromSession
 * @property {string} toNode
 * @property {string} [toSession]
 * @property {string} [toAlias]
 * @property {number} createdAt
 * @property {number} expiresAt
 *
 * @typedef {object} InboundRecord
 * @property {string} messageId
 * @property {string} correlationId
 * @property {string} fromNode
 * @property {string} fromSession
 * @property {string} [fromAlias]
 * @property {string} targetSession
 * @property {number} receivedAt
 * @property {string} state
 */

export class RoutingStore {
  /**
   * @param {object} options
   * @param {string} options.dir 存放目录
   * @param {number} [options.ttlMs]
   * @param {number} [options.maxEntries]
   */
  constructor(options) {
    this.dir = options.dir
    this.ttlMs = options.ttlMs ?? DEFAULT_TTL_MS
    this.maxEntries = options.maxEntries ?? DEFAULT_MAX_ENTRIES
    this.outboundFile = join(this.dir, 'outbound.jsonl')
    this.inboundFile = join(this.dir, 'inbound.jsonl')
    /** @type {Map<string, OutboundRecord>} */
    this.outbound = new Map()
    /** @type {Map<string, InboundRecord>} */
    this.inbound = new Map()
    /** @type {Map<string, InboundRecord[]>} 按 targetSession 分组，按时间升序 */
    this.inboundBySession = new Map()
    this.loaded = false
    this.appended = 0
  }

  /** 读入两张表（文件不存在则视为空）。 */
  load() {
    if (this.loaded) return
    mkdirSync(this.dir, { recursive: true })
    this.#loadFile(this.outboundFile, (record) => this.#indexOutbound(record))
    this.#loadFile(this.inboundFile, (record) => this.#indexInbound(record))
    this.loaded = true
    this.prune()
  }

  /** @private */
  #loadFile(file, index) {
    if (!existsSync(file)) return
    let text = ''
    try {
      text = readFileSync(file, 'utf8')
    } catch {
      return
    }
    for (const line of text.split('\n')) {
      if (line.trim() === '') continue
      let record
      try {
        record = JSON.parse(line)
      } catch {
        continue // 半行（进程被杀）跳过
      }
      if (record && typeof record.messageId === 'string') index(record)
    }
  }

  /** @private */
  #indexOutbound(record) {
    this.outbound.set(record.messageId, record)
  }

  /** @private */
  #indexInbound(record) {
    this.inbound.set(record.messageId, record)
    const target = record.targetSession
    if (!target) return
    const list = this.inboundBySession.get(target) || []
    list.push(record)
    list.sort((a, b) => a.receivedAt - b.receivedAt)
    this.inboundBySession.set(target, list)
  }

  /**
   * 记一条出站消息。
   * @param {Omit<OutboundRecord,'createdAt'|'expiresAt'> & {createdAt?: number, expiresAt?: number}} record
   */
  recordOutbound(record) {
    const now = Date.now()
    const full = { ...record, createdAt: record.createdAt ?? now, expiresAt: record.expiresAt ?? now + this.ttlMs }
    this.outbound.set(full.messageId, full)
    this.#append(this.outboundFile, full)
  }

  /**
   * 记一条入站消息。
   * @param {Omit<InboundRecord,'receivedAt'> & {receivedAt?: number}} record
   */
  recordInbound(record) {
    const full = { ...record, receivedAt: record.receivedAt ?? Date.now() }
    this.#indexInbound(full)
    this.#append(this.inboundFile, full)
  }

  /**
   * 更新一条出站记录的状态（追加一行，加载时后写覆盖先写）。
   * @param {string} messageId
   * @param {Record<string, any>} patch
   */
  updateOutbound(messageId, patch) {
    const current = this.outbound.get(messageId)
    if (!current) return false
    const next = { ...current, ...patch, updatedAt: Date.now() }
    this.outbound.set(messageId, next)
    this.#append(this.outboundFile, next)
    return true
  }

  /**
   * 查我发出去的消息。
   * @param {string} messageId
   * @returns {OutboundRecord | undefined}
   */
  findOutbound(messageId) {
    const record = this.outbound.get(messageId)
    if (!record) return undefined
    if (record.expiresAt && record.expiresAt < Date.now()) return undefined
    return record
  }

  /**
   * 同一目标（节点 + 别名）上一次成功投递落在哪个会话。
   * 用于回执后判断「别名这次解析到的会话」和上次是否一致（偏移提醒）。
   * @param {string} toNode
   * @param {string} toAlias
   * @param {string} [fromSession] 只统计这个发件会话（省略则不限）
   * @returns {string} 会话 id；没有记录返回空串
   */
  lastDeliveredSession(toNode, toAlias, fromSession = '') {
    if (!toNode || !toAlias) return ''
    let best = ''
    let bestAt = -1
    for (const record of this.outbound.values()) {
      if (record.toNode !== toNode || record.toAlias !== toAlias) continue
      if (fromSession && record.fromSession !== fromSession) continue
      const sessionId = record.deliveredTo?.sessionId
      if (!sessionId) continue
      const at = Number(record.stateAt || record.updatedAt || record.createdAt || 0)
      if (at > bestAt) {
        bestAt = at
        best = sessionId
      }
    }
    return best
  }

  /**
   * 查我收到的某条消息。
   * @param {string} messageId
   * @returns {InboundRecord | undefined}
   */
  findInbound(messageId) {
    return this.inbound.get(messageId)
  }

  /**
   * 某会话最近收到的一条入站消息（回复用）。
   * @param {string} sessionId
   * @returns {InboundRecord | undefined}
   */
  lastInboundFor(sessionId) {
    const list = this.inboundBySession.get(sessionId)
    if (!list || list.length === 0) return undefined
    for (let i = list.length - 1; i >= 0; i -= 1) {
      const record = list[i]
      if (record.state === 'delivered' || record.state === 'interrupted') return record
    }
    return undefined
  }

  /** 清理过期与超量记录，必要时重写文件。 */
  prune() {
    const now = Date.now()
    let removed = 0
    for (const [id, record] of [...this.outbound]) {
      if (record.expiresAt && record.expiresAt < now) {
        this.outbound.delete(id)
        removed += 1
      }
    }
    const inboundList = [...this.inbound.values()].sort((a, b) => a.receivedAt - b.receivedAt)
    const overflow = Math.max(0, inboundList.length - this.maxEntries)
    for (let i = 0; i < inboundList.length; i += 1) {
      const record = inboundList[i]
      const expired = now - record.receivedAt > this.ttlMs
      if (i < overflow || expired) {
        this.inbound.delete(record.messageId)
        const list = this.inboundBySession.get(record.targetSession)
        if (list) {
          const next = list.filter((item) => item.messageId !== record.messageId)
          if (next.length > 0) this.inboundBySession.set(record.targetSession, next)
          else this.inboundBySession.delete(record.targetSession)
        }
        removed += 1
      }
    }
    if (removed > 0 || this.#needsCompact(this.outboundFile) || this.#needsCompact(this.inboundFile)) {
      this.#rewrite()
    }
  }

  /** @private */
  #needsCompact(file) {
    try {
      return existsSync(file) && statSync(file).size > COMPACT_AT_BYTES
    } catch {
      return false
    }
  }

  /** 重写两张表（原子替换）。 */
  #rewrite() {
    mkdirSync(this.dir, { recursive: true })
    this.#writeAtomic(this.outboundFile, [...this.outbound.values()])
    this.#writeAtomic(this.inboundFile, [...this.inbound.values()])
    this.appended = 0
  }

  /** @private */
  #writeAtomic(file, records) {
    const tmp = `${file}.tmp`
    writeFileSync(tmp, records.map((record) => JSON.stringify(record)).join('\n') + (records.length > 0 ? '\n' : ''), { mode: 0o600 })
    renameSync(tmp, file)
  }

  /** @private */
  #append(file, record) {
    try {
      mkdirSync(dirname(file), { recursive: true })
      appendFileSync(file, JSON.stringify(record) + '\n', { mode: 0o600 })
      this.appended += 1
      if (this.appended % 200 === 0) this.prune()
    } catch {
      /* 路由表写失败不阻断消息投递 */
    }
  }

  /** 统计（面板/诊断用）。 */
  stats() {
    return {
      dir: this.dir,
      outbound: this.outbound.size,
      inbound: this.inbound.size,
      ttlDays: Math.round(this.ttlMs / 86400000),
    }
  }
}
