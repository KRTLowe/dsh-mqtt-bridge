/**
 * 信封：跨机消息的结构、生成、校验与投递正文的 framing。
 *
 * 主题只负责路由粗筛，真正的目标、来源、回执地址都在信封里。
 */
import { randomUUID } from 'node:crypto'

/**
 * 信封版本。
 * 滚动升级期间仍发 v1（新增字段 intent / to.kind='message' 对旧节点是增量，
 * 不会被版本检查挡掉）；两端都升级后可以再抬版本号。
 */
export const ENVELOPE_VERSION = 1
/** 接受的版本集合（为将来留位）。 */
export const SUPPORTED_VERSIONS = new Set([1, 2])

/** 允许的消息类型。 */
export const TYPES = new Set(['prompt', 'answer', 'event', 'receipt', 'ping', 'pong', 'control', 'spawn'])

/** 允许的投递模式。 */
export const MODES = new Set(['queue', 'steer', 'interrupt'])

/**
 * 造一个信封。
 * @param {object} input 各部分
 * @returns {Record<string, unknown>}
 */
export function createEnvelope(input) {
  return {
    v: ENVELOPE_VERSION,
    id: input.id || randomUUID(),
    ts: new Date().toISOString(),
    type: input.type || 'prompt',
    from: input.from,
    to: input.to || null,
    intent: input.intent || 'send',
    mode: input.mode || 'queue',
    expectReply: input.expectReply === true,
    replyTo: input.replyTo || '',
    correlationId: input.correlationId || '',
    hops: input.hops ?? 1,
    maxHops: input.maxHops ?? 3,
    body: input.body || { text: '' },
  }
}

/**
 * 校验一个解析后的信封。
 * @param {unknown} value
 * @returns {{ok: true, env: Record<string, any>} | {ok: false, error: string}}
 */
export function validateEnvelope(value) {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return { ok: false, error: 'envelope is not an object' }
  }
  const env = value
  if (!SUPPORTED_VERSIONS.has(env.v)) return { ok: false, error: `unsupported envelope version ${String(env.v)}` }
  if (typeof env.id !== 'string' || env.id.length < 8 || env.id.length > 128) {
    return { ok: false, error: 'id missing or malformed' }
  }
  if (!TYPES.has(env.type)) return { ok: false, error: `unknown type ${String(env.type)}` }
  if (typeof env.from !== 'object' || env.from === null) return { ok: false, error: 'from missing' }
  if (typeof env.from.node !== 'string' || !env.from.node) return { ok: false, error: 'from.node missing' }
  if (typeof env.body !== 'object' || env.body === null) return { ok: false, error: 'body missing' }
  if (typeof env.body.text !== 'string') return { ok: false, error: 'body.text must be a string' }
  if (env.mode !== undefined && !MODES.has(env.mode)) return { ok: false, error: `unknown mode ${String(env.mode)}` }
  const hops = env.hops === undefined ? 1 : env.hops
  const maxHops = env.maxHops === undefined ? 3 : env.maxHops
  if (typeof hops !== 'number' || typeof maxHops !== 'number') return { ok: false, error: 'hops/maxHops must be numbers' }
  if (!Number.isFinite(hops) || !Number.isFinite(maxHops)) return { ok: false, error: 'hops/maxHops must be finite' }
  return { ok: true, env: { ...env, hops, maxHops } }
}

/**
 * 把地址字符串解析成结构。
 * 支持：`节点/别名`、`别名`、`session:<id>`、`group:<名>`。
 * @param {string} text
 * @returns {{kind: 'alias'|'session'|'group', node?: string, name?: string, sessionId?: string, raw: string}}
 */
export function parseAddress(text) {
  const raw = String(text || '').trim()
  if (raw.startsWith('session:')) return { kind: 'session', sessionId: raw.slice(8), raw }
  if (raw.startsWith('group:')) return { kind: 'group', name: raw.slice(6), raw }
  const slash = raw.indexOf('/')
  if (slash > 0) return { kind: 'alias', node: raw.slice(0, slash), name: raw.slice(slash + 1), raw }
  return { kind: 'alias', name: raw, raw }
}

/**
 * 渲染投递正文。模型必须从这段里知道「谁发的、怎么回」。
 * @param {Record<string, any>} env 信封
 * @returns {string}
 */
export function renderFraming(env) {
  const lines = [
    '[REMOTE MESSAGE]',
    `from_node: ${env.from.node}`,
    ...(env.from.alias ? [`from_alias: ${env.from.alias}`] : []),
    ...(env.from.session ? [`from_session: ${env.from.session}`] : []),
    ...(env.inReplyTo ? [`in_reply_to: ${env.inReplyTo}`] : []),
    `message_id: ${env.id}`,
    ...(env.correlationId ? [`correlation_id: ${env.correlationId}`] : []),
    ...(env.replyTo ? [`reply_to: ${env.replyTo}`] : []),
    `expect_reply: ${env.expectReply === true}`,
    ...(env.correlationId
      ? [
          ...(env.expectReply === true
            ? []
            : ['对方关闭了自动回信：只回显式调用 remote_reply 的内容，请务必用 remote_reply(...) 回复，否则对方收不到任何东西。']),
          '回复这条消息请用 remote_reply({ text })（自动对上 correlationId、回到本会话）。',
          `不要用 remote_send 按别名再发一条——除非带上 inReplyTo: "${env.correlationId}"，否则会投到对方别名的当前会话，可能串台。`,
        ]
      : []),
    '---',
    env.body.text,
  ]
  return lines.join('\n')
}

/**
 * 收集一条 assistant 消息里的纯文本。
 * @param {unknown} message 模型消息
 * @returns {string}
 */
export function assistantText(message) {
  if (typeof message !== 'object' || message === null) return ''
  const content = message.content
  if (!Array.isArray(content)) return ''
  return content
    .filter((block) => block && block.type === 'text' && typeof block.text === 'string')
    .map((block) => block.text)
    .join('\n')
    .trim()
}
