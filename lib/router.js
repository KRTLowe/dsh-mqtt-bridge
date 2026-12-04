/**
 * 路由：把「主题 + 信封」解析成本节点上的投递目标。
 *
 * 主题只做粗筛（别人的收件箱 / 组播 / 控制），精确目标看信封的 `to`。
 */

/**
 * @typedef {object} Target
 * @property {string} alias 别名（组播展开后的单个成员名）
 * @property {string} [sessionId] 已绑定的会话
 * @property {string} mode 投递模式
 * @property {{cwd?: string, agentPreset?: string}} [create] 需要新建会话时的规格
 */

/**
 * 解析一个入站信封的目标。
 * @param {Record<string, any>} env 已校验的信封
 * @param {object} context 本节点上下文
 * @param {string} context.nodeId 本节点标识
 * @param {{alias: string, sessionId: string, mode: string, createCwd?: string, createPreset?: string}[]} context.agents 别名表
 * @param {{name: string, members: string[]}[]} context.groups 组播组
 * @param {boolean} [context.isGroupTopic] 消息是否来自组播主题
 * @param {string} [context.groupName] 组播组名
 * @returns {{ok: true, targets: Target[]} | {ok: false, code: string, message: string, candidates?: string[]}}
 */
export function resolveTargets(env, context) {
  const agents = context.agents || []
  const byAlias = new Map(agents.map((agent) => [agent.alias, agent]))

  const target = env.to
  if (target === null || target === undefined) {
    return { ok: false, code: 'no-target', message: 'envelope has no "to"' }
  }

  if (target.kind === 'session') {
    if (typeof target.sessionId !== 'string' || !target.sessionId) {
      return { ok: false, code: 'bad-target', message: 'session target without sessionId' }
    }
    return {
      ok: true,
      targets: [{ alias: target.sessionId, sessionId: target.sessionId, mode: env.mode || 'queue' }],
    }
  }

  if (target.kind === 'group' || context.isGroupTopic) {
    const groupName = target.kind === 'group' ? target.name : context.groupName
    const group = (context.groups || []).find((item) => item.name === groupName)
    if (!group) {
      return {
        ok: false,
        code: 'unknown-group',
        message: `group "${String(groupName)}" is not configured on ${context.nodeId}`,
        candidates: (context.groups || []).map((item) => `group:${item.name}`),
      }
    }
    const targets = []
    for (const member of group.members) {
      const agent = byAlias.get(member)
      if (!agent) continue
      targets.push(toTarget(agent, env.mode, env))
    }
    if (targets.length === 0) {
      return { ok: false, code: 'empty-group', message: `group "${group.name}" has no local member`, candidates: [] }
    }
    return { ok: true, targets }
  }

  // alias
  if (target.node && target.node !== context.nodeId) {
    return {
      ok: false,
      code: 'wrong-node',
      message: `addressed to node "${target.node}", this is "${context.nodeId}"`,
    }
  }
  const agent = byAlias.get(target.name)
  if (!agent) {
    return {
      ok: false,
      code: 'unknown-alias',
      message: `alias "${String(target.name)}" is not configured on ${context.nodeId}`,
      candidates: agents.map((item) => `${context.nodeId}/${item.alias}`),
    }
  }
  return { ok: true, targets: [toTarget(agent, env.mode, env)] }
}

/**
 * 一个别名变成投递目标：优先用它绑定的模式，信封显式指定则覆盖。
 * @param {object} agent 别名配置
 * @param {string} [envMode] 信封里的模式
 * @param {Record<string, any>} [env] 信封
 * @returns {Target}
 */
function toTarget(agent, envMode, env) {
  const mode = envMode && envMode !== 'queue' ? envMode : agent.mode || 'queue'
  /** @type {Target} */
  const target = { alias: agent.alias, mode }
  if (agent.sessionId) {
    target.sessionId = agent.sessionId
  } else {
    target.create = {
      ...(agent.createCwd ? { cwd: agent.createCwd } : {}),
      ...(agent.createPreset ? { agentPreset: agent.createPreset } : {}),
    }
  }
  // auto 别名没有固定 sessionId，但记住过上次投递的会话；投递层需要它做重启后的兜底。
  if (agent.lastSessionId) target.lastSessionId = agent.lastSessionId
  void env
  return target
}

/**
 * 按主题判断这条消息属于本节点的哪种入口。
 * @param {string} topic 完整主题
 * @param {string} prefix 主题前缀（如 dsh/v1）
 * @param {string} nodeId 本节点
 * @returns {{kind: 'inbox'|'status'|'receipt'|'group'|'events'|'other', address?: string, group?: string, node?: string}}
 */
export function classifyTopic(topic, prefix, nodeId) {
  const parts = String(topic).split('/')
  const base = String(prefix).split('/')
  if (parts.length < base.length || base.some((segment, index) => parts[index] !== segment)) {
    return { kind: 'other' }
  }
  const rest = parts.slice(base.length)
  if (rest[0] === 'group' && rest.length === 2) return { kind: 'group', group: rest[1] }
  if (rest[0] === 'board' && rest.length >= 3) return { kind: 'board', boardKind: rest[1], id: rest.slice(2).join('/') }
  const node = rest[0]
  const tail = rest[1]
  if (tail === 'spawn') return { kind: 'spawn', node }
  if (tail === 'status') return { kind: 'status', node }
  if (tail === 'inbox' && rest.length >= 3) return { kind: 'inbox', node, address: rest.slice(2).join('/') }
  if (tail === 'receipt' && rest.length >= 3) return { kind: 'receipt', node, address: rest.slice(2).join('/') }
  if (tail === 'events') return { kind: 'events', node, address: rest.slice(2).join('/') }
  if (node === nodeId) return { kind: 'other', node }
  return { kind: 'other', node }
}
