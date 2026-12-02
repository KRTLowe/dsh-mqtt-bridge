/**
 * 去重账本与最近消息环形缓冲。
 *
 * 账本先落盘再投递：进程崩溃重启后同一 id 的指令不会被二次执行
 * （设计决策 D11：宁可丢、不重复执行）。
 */
import { readFileSync, writeFileSync, mkdirSync, existsSync } from 'node:fs'
import { dirname } from 'node:path'

/** 去重账本。 */
export class Ledger {
  /**
   * @param {object} options
   * @param {string} options.file 落盘路径
   * @param {number} [options.maxEntries] 最多记多少条
   * @param {number} [options.ttlMs] 多久后可以忘掉
   */
  constructor({ file, maxEntries = 5000, ttlMs = 24 * 3600 * 1000 }) {
    this.file = file
    this.maxEntries = maxEntries
    this.ttlMs = ttlMs
    /** @type {Map<string, number>} id → 时间戳 */
    this.entries = new Map()
    this.saveTimer = null
  }

  /** 从磁盘恢复。 */
  load() {
    try {
      if (!existsSync(this.file)) return
      const parsed = JSON.parse(readFileSync(this.file, 'utf8'))
      const now = Date.now()
      for (const [id, time] of Object.entries(parsed || {})) {
        if (typeof time === 'number' && now - time < this.ttlMs) this.entries.set(id, time)
      }
    } catch {
      /* 坏文件就当空账本 */
    }
  }

  /** 是否已处理过。 */
  has(id) {
    return this.entries.has(id)
  }

  /** 记一条并安排落盘。 */
  add(id) {
    this.entries.set(id, Date.now())
    this.prune()
    this.scheduleSave()
  }

  /** 清掉过期与超量的条目。 */
  prune() {
    const now = Date.now()
    for (const [id, time] of this.entries) {
      if (now - time > this.ttlMs) this.entries.delete(id)
    }
    while (this.entries.size > this.maxEntries) {
      const oldest = this.entries.keys().next().value
      this.entries.delete(oldest)
    }
  }

  /** 延迟落盘，避免每条消息都写盘。 */
  scheduleSave() {
    if (this.saveTimer) return
    this.saveTimer = setTimeout(() => {
      this.saveTimer = null
      this.flush()
    }, 300)
    if (typeof this.saveTimer.unref === 'function') this.saveTimer.unref()
  }

  /** 立即落盘。 */
  flush() {
    try {
      mkdirSync(dirname(this.file), { recursive: true })
      writeFileSync(this.file, JSON.stringify(Object.fromEntries(this.entries)), { mode: 0o600 })
    } catch {
      /* 落盘失败不影响本进程内的去重 */
    }
  }

  /** 停止并落盘。 */
  dispose() {
    if (this.saveTimer) {
      clearTimeout(this.saveTimer)
      this.saveTimer = null
    }
    this.flush()
  }
}

/** 最近消息环形缓冲，供面板与排障查看。 */
export class RingLog {
  /** @param {number} [limit] 容量 */
  constructor(limit = 200) {
    this.limit = limit
    /** @type {Record<string, unknown>[]} */
    this.items = []
  }

  /** 记一条。 */
  push(entry) {
    this.items.push({ at: new Date().toISOString(), ...entry })
    if (this.items.length > this.limit) this.items.splice(0, this.items.length - this.limit)
  }

  /** 取最近 n 条（新的在后）。 */
  list(n = 20) {
    return this.items.slice(-n)
  }

  /** 清空。 */
  clear() {
    this.items = []
  }
}

/** 令牌桶限速器（按来源节点）。 */
export class RateLimiter {
  /**
   * @param {number} perMinute 每分钟允许条数
   */
  constructor(perMinute) {
    this.perMinute = perMinute
    /** @type {Map<string, {tokens: number, at: number}>} */
    this.buckets = new Map()
  }

  /**
   * 取一个令牌。
   * @param {string} key 来源标识
   * @returns {boolean} 是否放行
   */
  take(key) {
    const now = Date.now()
    const capacity = this.perMinute
    const bucket = this.buckets.get(key) || { tokens: capacity, at: now }
    const elapsed = (now - bucket.at) / 60000
    bucket.tokens = Math.min(capacity, bucket.tokens + elapsed * capacity)
    bucket.at = now
    if (bucket.tokens < 1) {
      this.buckets.set(key, bucket)
      return false
    }
    bucket.tokens -= 1
    this.buckets.set(key, bucket)
    return true
  }
}
