/**
 * 跨节点共享板：task / notice / policy 三类条目。
 *
 * 同步方式：每条记录一个 retained MQTT 主题 `<prefix>/board/<kind>/<id>`，
 * 所有节点订阅 `<prefix>/board/#`，收到后按 rev 合并；本地再落盘一份镜像，
 * 断线/重启后先读盘、再靠 retained 补齐。
 *
 * policy（制度）只有 `policyWriters` 里的节点能写，其余节点只读。
 */
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { dirname } from 'node:path'

export const BOARD_KINDS = new Set(['task', 'notice', 'policy'])
export const BOARD_STATUSES = new Set(['todo', 'in_progress', 'blocked', 'done'])
const TOMBSTONE_TTL_MS = 7 * 24 * 60 * 60 * 1000

/** 生成一个可读的条目 id。 */
export function makeBoardId(kind) {
  const stamp = new Date().toISOString().slice(0, 10).replace(/-/g, '')
  const rand = Math.random().toString(36).slice(2, 8)
  return `${kind}-${stamp}-${rand}`
}

/**
 * @typedef {object} BoardEntry
 * @property {string} id
 * @property {'task'|'notice'|'policy'} kind
 * @property {string} title
 * @property {string} body
 * @property {string} [status]
 * @property {string} [owner]
 * @property {string[]} [tags]
 * @property {number} rev
 * @property {string} updatedBy
 * @property {string} updatedAt
 * @property {number} [createdAt]
 * @property {boolean} [deleted]
 * @property {number} [expiresAt]
 */

export class BoardStore {
  /**
   * @param {{file: string, policyWriters?: string[], maxBodyBytes?: number}} options
   */
  constructor(options) {
    this.file = options.file
    this.policyWriters = options.policyWriters || []
    this.maxBodyBytes = options.maxBodyBytes ?? 16384
    /** @type {Map<string, BoardEntry>} */
    this.entries = new Map()
    this.loaded = false
  }

  load() {
    if (this.loaded) return
    this.loaded = true
    if (!existsSync(this.file)) return
    try {
      const raw = JSON.parse(readFileSync(this.file, 'utf8'))
      for (const entry of raw?.entries || []) {
        if (entry && typeof entry.id === 'string') this.entries.set(entry.id, entry)
      }
    } catch {
      /* 坏文件当作空板 */
    }
    this.prune()
  }

  save() {
    try {
      mkdirSync(dirname(this.file), { recursive: true })
      const tmp = `${this.file}.tmp`
      const payload = { version: 1, entries: [...this.entries.values()] }
      writeFileSync(tmp, JSON.stringify(payload), { mode: 0o600 })
      renameSync(tmp, this.file)
    } catch {
      /* 写盘失败不影响在线使用 */
    }
  }

  /**
   * 校验并合并一条记录。
   * @param {BoardEntry} entry
   * @param {{fromRemote?: boolean}} [options]
   * @returns {{ok: true, entry: BoardEntry} | {ok: false, reason: string}}
   */
  apply(entry, options = {}) {
    const checked = this.validate(entry)
    if (!checked.ok) return checked
    const value = checked.entry
    if (value.kind === 'policy' && !this.policyWriters.includes(value.updatedBy)) {
      return { ok: false, reason: `policy-write-forbidden: ${value.updatedBy} 无权写制度` }
    }
    const existing = this.entries.get(value.id)
    if (existing && Number(existing.rev) >= Number(value.rev)) {
      return { ok: false, reason: `stale-rev: 本地 rev ${existing.rev} >= 收到 ${value.rev}` }
    }
    this.entries.set(value.id, value)
    this.save()
    void options
    return { ok: true, entry: value }
  }

  /**
   * 校验字段。
   * @param {BoardEntry} input
   * @returns {{ok: true, entry: BoardEntry} | {ok: false, reason: string}}
   */
  validate(input) {
    if (!input || typeof input !== 'object') return { ok: false, reason: 'entry must be an object' }
    const id = String(input.id || '')
    if (!/^[A-Za-z0-9._:-]{1,128}$/.test(id)) return { ok: false, reason: 'bad id' }
    const kind = String(input.kind || '')
    if (!BOARD_KINDS.has(kind)) return { ok: false, reason: `bad kind "${kind}"` }
    const title = String(input.title || '').trim()
    if (!title || title.length > 200) return { ok: false, reason: 'title must be 1..200 chars' }
    const body = String(input.body ?? '')
    if (Buffer.byteLength(body) > this.maxBodyBytes) {
      return { ok: false, reason: `body too large (>${this.maxBodyBytes} bytes); 请改用文件路径引用` }
    }
    const status = input.status === undefined ? undefined : String(input.status)
    if (status !== undefined && !BOARD_STATUSES.has(status)) return { ok: false, reason: `bad status "${status}"` }
    const rev = Number(input.rev)
    if (!Number.isSafeInteger(rev) || rev < 1) return { ok: false, reason: 'rev must be a positive integer' }
    const updatedBy = String(input.updatedBy || '')
    if (!updatedBy) return { ok: false, reason: 'updatedBy missing' }
    const updatedAt = String(input.updatedAt || new Date().toISOString())
    return {
      ok: true,
      entry: {
        id,
        kind,
        title,
        body,
        ...(status ? { status } : {}),
        ...(input.owner ? { owner: String(input.owner) } : {}),
        ...(Array.isArray(input.tags) && input.tags.length ? { tags: input.tags.map(String).slice(0, 20) } : {}),
        rev,
        updatedBy,
        updatedAt,
        createdAt: Number(input.createdAt) || Date.now(),
        ...(input.deleted === true ? { deleted: true } : {}),
        ...(typeof input.expiresAt === 'number' ? { expiresAt: input.expiresAt } : {}),
      },
    }
  }

  /** 删除（写一条 tombstone，保留 7 天供其他节点同步）。 */
  remove(id, updatedBy) {
    const existing = this.entries.get(id)
    if (!existing) return { ok: false, reason: 'not-found' }
    if (existing.kind === 'policy' && !this.policyWriters.includes(updatedBy)) {
      return { ok: false, reason: 'policy-write-forbidden' }
    }
    const tombstone = { ...existing, rev: Number(existing.rev) + 1, updatedBy, updatedAt: new Date().toISOString(), deleted: true }
    this.entries.set(id, tombstone)
    this.save()
    return { ok: true, entry: tombstone }
  }

  /** 清理过期与旧墓碑。 */
  prune() {
    const now = Date.now()
    let changed = false
    for (const [id, entry] of [...this.entries]) {
      const expired = typeof entry.expiresAt === 'number' && entry.expiresAt < now
      const staleTombstone = entry.deleted === true && now - Date.parse(entry.updatedAt || '') > TOMBSTONE_TTL_MS
      if (expired || staleTombstone) {
        this.entries.delete(id)
        changed = true
      }
    }
    if (changed) this.save()
  }

  /**
   * 列出条目。
   * @param {{kind?: string, status?: string, tag?: string}} [filter]
   */
  list(filter = {}) {
    this.prune()
    return [...this.entries.values()]
      .filter((entry) => entry.deleted !== true)
      .filter((entry) => !filter.kind || entry.kind === filter.kind)
      .filter((entry) => !filter.status || entry.status === filter.status)
      .filter((entry) => !filter.tag || (entry.tags || []).includes(filter.tag))
      .sort((a, b) => (b.updatedAt || '').localeCompare(a.updatedAt || ''))
  }

  /** 取一条（不含 tombstone）。 */
  get(id) {
    const entry = this.entries.get(id)
    if (!entry || entry.deleted === true) return undefined
    return entry
  }

  stats() {
    const live = [...this.entries.values()].filter((entry) => entry.deleted !== true)
    return {
      file: this.file,
      total: live.length,
      tasks: live.filter((entry) => entry.kind === 'task').length,
      notices: live.filter((entry) => entry.kind === 'notice').length,
      policies: live.filter((entry) => entry.kind === 'policy').length,
      policyWriters: this.policyWriters,
    }
  }
}
