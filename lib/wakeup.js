/**
 * 空闲自动唤醒（扳机）的持久化存储。
 *
 * 每个会话一条：
 *   { sessionId, intervalMin, to, note, armedAt, lastFiredAt, firedCount }
 *
 * 文件：`<mqtt-bridge>/wakeups.json`。插件启动时恢复，重启后扳机还在。
 */
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { dirname } from 'node:path'

export const WAKE_DEFAULT_MINUTES = 30
export const WAKE_MIN_MINUTES = 1
export const WAKE_MAX_MINUTES = 1440

export class WakeupStore {
  /**
   * @param {{file: string}} options
   */
  constructor(options) {
    this.file = options.file
    /** @type {Map<string, object>} */
    this.triggers = new Map()
    this.loaded = false
  }

  load() {
    if (this.loaded) return
    this.loaded = true
    if (!existsSync(this.file)) return
    try {
      const raw = JSON.parse(readFileSync(this.file, 'utf8'))
      for (const item of raw?.triggers || []) {
        if (item && typeof item.sessionId === 'string' && item.sessionId) {
          this.triggers.set(item.sessionId, item)
        }
      }
    } catch {
      /* 坏文件当作空 */
    }
  }

  save() {
    try {
      mkdirSync(dirname(this.file), { recursive: true })
      const tmp = `${this.file}.tmp`
      const payload = { version: 1, triggers: [...this.triggers.values()] }
      writeFileSync(tmp, JSON.stringify(payload), { mode: 0o600 })
      renameSync(tmp, this.file)
    } catch {
      /* 写盘失败不影响在线使用 */
    }
  }

  /** 取某会话的扳机。 */
  get(sessionId) {
    return this.triggers.get(sessionId)
  }

  /** 列出全部扳机（按建立时间升序）。 */
  list() {
    return [...this.triggers.values()].sort((a, b) => (a.armedAt || 0) - (b.armedAt || 0))
  }

  /** 写入/更新一条扳机并落盘。 */
  set(input) {
    const sessionId = String(input?.sessionId || '')
    if (!sessionId) throw new Error('sessionId is required')
    const intervalMin = Number(input.intervalMin)
    const record = {
      sessionId,
      intervalMin: Number.isFinite(intervalMin) && intervalMin > 0 ? intervalMin : WAKE_DEFAULT_MINUTES,
      to: String(input.to || ''),
      note: String(input.note || '').slice(0, 500),
      armedAt: Number(input.armedAt) || Date.now(),
      lastFiredAt: Number(input.lastFiredAt) || 0,
      firedCount: Number(input.firedCount) || 0,
    }
    this.triggers.set(sessionId, record)
    this.save()
    return record
  }

  /** 删除一条扳机。 */
  remove(sessionId) {
    const existed = this.triggers.delete(sessionId)
    if (existed) this.save()
    return existed
  }

  stats() {
    return { file: this.file, armed: this.triggers.size }
  }
}
