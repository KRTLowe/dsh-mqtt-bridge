/**
 * 配置：默认值、读写、校验。
 *
 * 配置不写进 profile 的 patch（那是用户的文件），而是插件自己在
 * `$DSH_HOME/mqtt-bridge/config.json` 维护一份，权限 0600。
 * 面板改的就是这份文件，改完热生效（reconnect），不用重启 DSH。
 */
import { readFileSync, writeFileSync, mkdirSync, renameSync, existsSync } from 'node:fs'
import { hostname } from 'node:os'
import { dirname, join } from 'node:path'

/** 每个键的类型与默认值；降级校验器与面板都按这份表来。 */
export const CONFIG_SPEC = {
  enabled: { type: 'boolean', default: false, label: '总开关' },
  nodeId: { type: 'string', default: '', label: '节点标识' },
  topicPrefix: { type: 'string', default: 'dsh/v1', label: '主题前缀' },

  brokerUrl: { type: 'string', default: 'mqtt://127.0.0.1:1883', label: 'Broker 地址' },
  clientId: { type: 'string', default: '', label: 'Client ID' },
  username: { type: 'string', default: '', label: '用户名' },
  password: { type: 'string', default: '', label: '密码' },
  keepaliveSec: { type: 'number', default: 30, min: 5, max: 3600, label: 'Keepalive（秒）' },
  cleanStart: { type: 'boolean', default: false, label: '每次重连清空会话' },
  sessionExpirySec: { type: 'number', default: 86400, min: 60, max: 604800, label: '会话过期（秒）' },
  tlsVerify: { type: 'string', default: 'system', enum: ['system', 'ca-file', 'insecure'], label: 'TLS 校验' },
  caFile: { type: 'string', default: '', label: 'CA 文件' },
  serverName: { type: 'string', default: '', label: 'TLS SNI' },

  allowFrom: { type: 'array', default: [], label: '允许来源节点' },
  boardPolicyWriters: { type: 'array', default: [], label: '可写制度的节点' },
  maxPayloadBytes: { type: 'number', default: 65536, min: 1024, max: 1048576, label: '载荷上限（字节）' },
  ratePerMinute: { type: 'number', default: 20, min: 1, max: 600, label: '每节点限速（条/分）' },
  maxHops: { type: 'number', default: 3, min: 1, max: 8, label: '最大跳数' },

  agents: { type: 'array', default: [], label: '别名表' },
  groups: { type: 'array', default: [], label: '组播组' },

  wake: { type: 'string', default: 'always', enum: ['always', 'expect-reply', 'never'], label: '唤醒策略' },
  busyDelivery: { type: 'string', default: 'steer', enum: ['steer', 'hold'], label: '忙时投递' },
  ackTimeoutMs: { type: 'number', default: 5000, min: 200, max: 30000, label: '送达回执等待（毫秒）' },
  autoReply: { type: 'boolean', default: true, label: '自动回信' },
  autoReplyMaxChars: { type: 'number', default: 4000, min: 100, max: 32000, label: '回信截断' },
  mirror: { type: 'boolean', default: false, label: '出站镜像' },
  rosterPrompt: { type: 'string', default: 'summary', enum: ['off', 'summary', 'full'], label: '花名册注入' },

  toolsEnabled: { type: 'boolean', default: true, label: '注册智能体工具' },
  waitTimeoutSec: { type: 'number', default: 300, min: 5, max: 900, label: '等待超时（秒）' },
}

/** 默认值快照。 */
export const DEFAULTS = Object.fromEntries(
  Object.entries(CONFIG_SPEC).map(([key, spec]) => [key, spec.default]),
)

/** 配置目录。 */
export function configDir() {
  const home = process.env.DSH_HOME || join(process.env.HOME || '/root', '.dsh')
  return join(home, 'mqtt-bridge')
}

/** 配置文件路径。 */
export function configPath() {
  return join(configDir(), 'config.json')
}

/** 把字符串收敛成可做 topic 段 / EMQX 用户名的形式。 */
export function sanitizeNodeId(raw) {
  return String(raw)
    .toLowerCase()
    .replace(/[^a-z0-9-]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 31)
}

/**
 * 推导本节点标识：`hostname-profile`。
 * @param {string} [configured] 配置里的显式值
 * @returns {string}
 */
export function deriveNodeId(configured) {
  if (configured && String(configured).trim() !== '') return sanitizeNodeId(configured)
  const host = sanitizeNodeId(hostname().split('.')[0] || 'dsh')
  const profile = sanitizeNodeId(process.env.DSH_PROFILE || 'web')
  return `${host}-${profile}`.slice(0, 31)
}

/**
 * 校验并归一化一份配置。
 * @param {unknown} raw 用户给的原始配置
 * @returns {{ok: true, value: Record<string, unknown>, issues: string[]} | {ok: false, issues: string[]}}
 */
export function validateConfig(raw) {
  const input = raw === undefined || raw === null ? {} : raw
  const issues = []
  if (typeof input !== 'object' || Array.isArray(input)) {
    return { ok: false, issues: ['config must be an object'] }
  }
  const value = { ...DEFAULTS }
  for (const key of Object.keys(input)) {
    if (!(key in CONFIG_SPEC)) issues.push(`unknown key "${key}"`)
  }
  for (const [key, spec] of Object.entries(CONFIG_SPEC)) {
    const given = input[key]
    if (given === undefined) continue
    if (spec.type === 'array') {
      if (!Array.isArray(given)) { issues.push(`${key} must be an array`); continue }
      if ((key === 'allowFrom' || key === 'boardPolicyWriters') && given.some((v) => typeof v !== 'string')) {
        issues.push(`${key} must be an array of strings`)
        continue
      }
      if ((key === 'agents' || key === 'groups') && given.some((v) => typeof v !== 'object' || v === null)) {
        issues.push(`${key} must be an array of objects`)
        continue
      }
      value[key] = given
      continue
    }
    if (spec.type === 'boolean') {
      if (typeof given !== 'boolean') { issues.push(`${key} must be a boolean`); continue }
      value[key] = given
      continue
    }
    if (spec.type === 'number') {
      if (typeof given !== 'number' || !Number.isFinite(given)) { issues.push(`${key} must be a number`); continue }
      if (spec.min !== undefined && given < spec.min) { issues.push(`${key} must be >= ${spec.min}`); continue }
      if (spec.max !== undefined && given > spec.max) { issues.push(`${key} must be <= ${spec.max}`); continue }
      value[key] = given
      continue
    }
    // string
    if (typeof given !== 'string') { issues.push(`${key} must be a string`); continue }
    if (spec.enum && !spec.enum.includes(given)) {
      issues.push(`${key} must be one of ${spec.enum.join(', ')}`)
      continue
    }
    value[key] = given
  }
  value.nodeId = deriveNodeId(value.nodeId)
  if (!/^[a-z0-9][a-z0-9-]{1,30}$/.test(value.nodeId)) {
    issues.push(`nodeId "${value.nodeId}" must match ^[a-z0-9][a-z0-9-]{1,30}$`)
  }
  if (!value.clientId) value.clientId = `dsh-${value.nodeId}`
  if (!value.username) value.username = value.nodeId

  // 别名表：一别名一会话，一会话一别名。
  const seenAlias = new Map()
  const seenSession = new Map()
  const agents = []
  for (const [index, rawAgent] of value.agents.entries()) {
    if (typeof rawAgent !== 'object' || rawAgent === null) continue
    const alias = String(rawAgent.alias || '').trim()
    if (!alias) { issues.push(`agents[${index}].alias is required`); continue }
    if (!/^[a-z0-9][a-z0-9_-]{0,31}$/i.test(alias)) {
      issues.push(`agents[${index}].alias "${alias}" must be alphanumeric`)
      continue
    }
    if (seenAlias.has(alias)) { issues.push(`duplicate alias "${alias}"`); continue }
    seenAlias.set(alias, index)
    const sessionId = String(rawAgent.sessionId || '').trim()
    // 'auto' = 自动跟随当前活跃会话，允许多个别名共用。
    if (sessionId && sessionId !== 'auto') {
      if (seenSession.has(sessionId)) { issues.push(`session ${sessionId} bound to two aliases`); continue }
      seenSession.set(sessionId, alias)
    }
    const mode = ['queue', 'steer', 'interrupt'].includes(rawAgent.mode) ? rawAgent.mode : 'queue'
    agents.push({
      alias,
      sessionId,
      role: String(rawAgent.role || ''),
      tags: Array.isArray(rawAgent.tags) ? rawAgent.tags.map(String) : [],
      mode,
      allowFrom: Array.isArray(rawAgent.allowFrom) ? rawAgent.allowFrom.map(String) : [],
      createCwd: String(rawAgent.createCwd || ''),
      lastSessionId: String(rawAgent.lastSessionId || ''),
      createPreset: String(rawAgent.createPreset || ''),
    })
  }
  value.agents = agents

  const groups = []
  const seenGroup = new Set()
  for (const [index, rawGroup] of value.groups.entries()) {
    if (typeof rawGroup !== 'object' || rawGroup === null) continue
    const name = String(rawGroup.name || '').trim()
    if (!name) { issues.push(`groups[${index}].name is required`); continue }
    if (seenGroup.has(name)) { issues.push(`duplicate group "${name}"`); continue }
    seenGroup.add(name)
    const members = Array.isArray(rawGroup.members) ? rawGroup.members.map(String) : []
    for (const member of members) {
      if (!seenAlias.has(member)) issues.push(`group "${name}" member "${member}" is not a declared alias`)
    }
    groups.push({ name, members })
  }
  value.groups = groups

  return issues.length > 0 ? { ok: false, issues } : { ok: true, value, issues: [] }
}

/**
 * 读配置；文件不存在或损坏时返回默认值并带上问题说明。
 * @returns {{value: Record<string, unknown>, issues: string[], path: string, exists: boolean}}
 */
export function loadConfig() {
  const path = configPath()
  if (!existsSync(path)) {
    const validated = validateConfig({})
    return { value: validated.value || { ...DEFAULTS }, issues: [], path, exists: false }
  }
  let raw
  try {
    raw = JSON.parse(readFileSync(path, 'utf8'))
  } catch (error) {
    const validated = validateConfig({})
    return {
      value: validated.value || { ...DEFAULTS },
      issues: [`config file is unreadable: ${String(error?.message || error)}`],
      path,
      exists: true,
    }
  }
  const validated = validateConfig(raw)
  if (!validated.ok) {
    return { value: { ...DEFAULTS, ...(typeof raw === 'object' && raw ? raw : {}) }, issues: validated.issues, path, exists: true }
  }
  return { value: validated.value, issues: [], path, exists: true }
}

/**
 * 原子写配置（先写临时文件再 rename）。
 * @param {Record<string, unknown>} patch 要合并的键
 * @returns {{ok: true, value: Record<string, unknown>} | {ok: false, issues: string[]}}
 */
export function saveConfig(patch) {
  const current = loadConfig()
  const merged = { ...current.value, ...patch }
  const validated = validateConfig(merged)
  if (!validated.ok) return { ok: false, issues: validated.issues }
  const dir = dirname(configPath())
  mkdirSync(dir, { recursive: true, mode: 0o700 })
  const tmp = `${configPath()}.tmp`
  writeFileSync(tmp, `${JSON.stringify(validated.value, null, 2)}\n`, { mode: 0o600 })
  renameSync(tmp, configPath())
  return { ok: true, value: validated.value }
}
