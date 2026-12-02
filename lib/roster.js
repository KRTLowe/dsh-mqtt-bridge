/**
 * 花名册：把本节点的可寻址智能体发布成 retained 状态，并聚合别的节点。
 *
 * 原则：只有配置里声明了别名的会话才会被广播；没声明的不存在。
 */
import { assistantText } from './envelope.js'

/** 多久没收到某节点的更新就判定为 stale（与心跳节奏对齐：3 个 keepalive，最少 180 秒）。 */
export function staleThresholdMs(config) {
  return Math.max((config.keepaliveSec || 30) * 3 * 1000, 180000)
}

/** 本节点状态主题。 */
export function statusTopic(bridge) {
  return `${bridge.topicPrefix}/${bridge.nodeId}/status`
}

/**
 * 生成本节点名片。
 * @param {import('./bridge.js').Bridge} bridge
 * @param {{online?: boolean}} [state]
 * @returns {Record<string, unknown>}
 */
export function buildCard(bridge, state = {}) {
  const agents = bridge.config.agents.map((agent) => ({
    alias: agent.alias,
    ...(agent.role ? { role: agent.role } : {}),
    ...(agent.tags.length > 0 ? { tags: agent.tags } : {}),
    busy: bridge.isAgentBusy(agent),
    accepts: agent.mode === 'queue' ? ['queue', 'steer'] : agent.mode === 'steer' ? ['queue', 'steer'] : ['queue', 'steer', 'interrupt'],
  }))
  return {
    node: bridge.nodeId,
    profile: bridge.profile,
    version: bridge.version,
    online: state.online !== false,
    ts: new Date().toISOString(),
    groups: bridge.config.groups.map((group) => group.name),
    agents,
  }
}

/** 发布 retained 状态（连接成功后调用）。 */
export async function publishStatus(bridge) {
  if (!bridge.conn || bridge.conn.state !== 'connected') return
  try {
    await bridge.conn.publish(statusTopic(bridge), JSON.stringify(buildCard(bridge)), {
      qos: 1,
      retain: true,
      messageExpirySec: bridge.config.sessionExpirySec,
    })
    bridge.rosterDirty = false
    bridge.lastStatusAt = Date.now()
  } catch (error) {
    bridge.log('warn', `publish status failed: ${String(error?.message || error)}`)
  }
}

/**
 * 收到别的节点的状态：更新花名册。
 * @param {import('./bridge.js').Bridge} bridge
 * @param {Record<string, any>} card
 */
export function mergeCard(bridge, card) {
  if (!card || typeof card.node !== 'string' || card.node === bridge.nodeId) return
  const previous = bridge.roster.get(card.node)
  bridge.roster.set(card.node, {
    node: card.node,
    profile: card.profile,
    version: card.version,
    online: card.online !== false,
    ts: card.ts,
    groups: Array.isArray(card.groups) ? card.groups : [],
    agents: Array.isArray(card.agents) ? card.agents : [],
    at: Date.now(),
  })
  const changed = !previous
    || previous.online !== (card.online !== false)
    || JSON.stringify(previous.agents) !== JSON.stringify(card.agents)
  if (changed) {
    bridge.log('info', `roster: ${card.node} ${card.online === false ? 'offline' : 'online'} (${(card.agents || []).map((a) => a.alias).join(',')})`)
  }
}

/**
 * 花名册快照（面板与工具用）。
 * @param {import('./bridge.js').Bridge} bridge
 * @returns {{nodes: object[], local: object, asOf: string}}
 */
export function rosterSnapshot(bridge) {
  const staleMs = staleThresholdMs(bridge.config)
  const now = Date.now()
  const nodes = [...bridge.roster.values()]
    .map((entry) => ({
      node: entry.node,
      profile: entry.profile,
      version: entry.version,
      online: entry.online,
      stale: now - entry.at > staleMs,
      ageSec: Math.round((now - entry.at) / 1000),
      groups: entry.groups,
      agents: entry.agents,
    }))
    .sort((a, b) => a.node.localeCompare(b.node))
  return {
    nodes,
    local: {
      node: bridge.nodeId,
      profile: bridge.profile,
      agents: buildCard(bridge).agents,
      groups: bridge.config.groups,
    },
    asOf: new Date().toISOString(),
  }
}

/**
 * 系统提示里的花名册摘要。
 * @param {import('./bridge.js').Bridge} bridge
 * @param {string} [sessionId] 当前会话（用来标出“你在这里”）
 * @returns {string}
 */
export function renderRosterPrompt(bridge, sessionId) {
  const detail = bridge.config.rosterPrompt
  if (detail === 'off') return ''
  const snapshot = rosterSnapshot(bridge)
  const online = snapshot.nodes.filter((node) => node.online && !node.stale)
  if (online.length === 0) return ''

  const myAlias = bridge.aliasForSession(sessionId)
  // 文本必须只随「内容」变化：带上时间戳会让每一步装配都判定为「这一节变了」，
  // DSH 于是每步都插一条 “The following replaces …”，实测 609 条里有 18 种内容。
  // busy 同理——它是随时抖动的状态，要看忙闲请调 remote_agents()。
  const lines = [
    '[REMOTE AGENTS]',
    `本节点: ${bridge.nodeId}${myAlias ? `（你在本节点的别名: ${myAlias}）` : ''}。跨节点用 remote_send({to:"节点/别名"})；本进程子智能体用 send_message。`,
  ]
  const shown = detail === 'full' ? online : online.slice(0, 8)
  for (const node of shown) {
    const names = node.agents
      .map((agent) => `${agent.alias}${agent.role ? `(${agent.role})` : ''}`)
      .join(' ')
    lines.push(`- ${node.node} 在线 ${names}`)
  }
  if (shown.length < online.length) lines.push(`…… 还有 ${online.length - shown.length} 个节点，用 remote_agents() 查看完整名片`)
  if (detail !== 'full') lines.push('完整名片（含能力标签）: remote_agents()')
  return lines.join('\n')
}

/** 判断一个别名绑定的会话当前是否在跑。 */
export function busyOf(agent) {
  if (!agent || typeof agent.status !== 'string') return false
  return agent.status !== 'idle'
}

/** 从 assistant 消息里抓文本（导出给 egress 复用）。 */
export { assistantText }
