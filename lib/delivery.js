/**
 * 投递：把入站信封变成目标会话里的用户输入并唤起。
 *
 * 链路照 dsh-schedule 的做法：
 *   live agent ? agent.followup() : 先恢复会话（resolveAgent / resume）
 *   → ctx.sessions.flush() 落盘 → 才算 accepted
 */
import { resolveTargets } from './router.js'

/**
 * 取一个会话的 live Agent；没有就恢复它。
 * @param {import('./bridge.js').Bridge} bridge
 * @param {string} sessionId
 * @returns {Promise<object>} Agent
 */
export async function activateSession(bridge, sessionId) {
  const { ctx } = bridge
  const live = ctx.agents?.get?.(sessionId)
  if (live) return live

  const fallback = async () => {
    const controller = ctx.get('sessionController')
    if (controller && typeof controller.resolveAgent === 'function') {
      const result = await controller.resolveAgent(sessionId)
      if (result && typeof result === 'object' && 'error' in result) throw result.error
      if (result?.agent) return result.agent
    }
    if (ctx.agents && typeof ctx.agents.resume === 'function') {
      const handle = await ctx.agents.resume({ resumeSessionId: sessionId })
      bridge.resumedAgents.set(sessionId, handle)
      if (handle?.agent) return handle.agent
    }
    throw new Error(`session ${sessionId} cannot be activated in this host`)
  }

  if (typeof ctx.waterfall === 'function') {
    try {
      return await ctx.waterfall('mqtt/resolve-agent', sessionId, fallback)
    } catch (error) {
      // 没有声明该 waterfall 事件的宿主会抛错，退回直接恢复。
      if (String(error?.message || error).includes('waterfall')) return fallback()
      throw error
    }
  }
  return fallback()
}

/**
 * 远端消息在会话里的「发送者」标识：`节点/别名`，没有别名就只写节点。
 * @param {Record<string, any>} env 信封
 * @returns {string}
 */
export function senderLabel(env) {
  const alias = env.from?.alias
  return alias ? `${env.from.node}/${alias}` : String(env.from?.node || 'unknown')
}

/**
 * 造一条「另一个智能体发来的消息」。
 *
 * 关键在 source：DSH 客户端对 `agent-message` + `form: 'relay'` 会渲染成
 * relay 上下文块（带 From 发送者、agent 图标），而不是普通用户气泡——
 * 这正是我们想要的「收到消息」观感。自定义 kind（如 'mqtt'）客户端不认识，
 * 会退化成用户消息，看起来像用户自己打的字。
 *
 * @param {Record<string, any>} env 信封
 * @returns {Record<string, unknown>}
 */
export function buildUserMessage(env) {
  const sender = senderLabel(env)
  const meta = [
    `message_id: ${env.id}`,
    ...(env.from?.session ? [`from_session: ${env.from.session}`] : []),
    ...(env.expectReply === true
      ? [
          ...(env.correlationId ? [`correlation_id: ${env.correlationId}`] : []),
          ...(env.replyTo ? [`reply_to: ${env.replyTo}`] : []),
        ]
      : []),
    `via: mqtt`,
  ].join('  ')
  return {
    id: `msg-${env.id}-${Math.random().toString(36).slice(2, 8)}`,
    role: 'user',
    content: [{
      type: 'text',
      text: `Agent ${sender} sent a message:\n\n${env.body.text}\n\n---\n${meta}`,
    }],
    source: {
      kind: 'agent-message',
      form: 'relay',
      senderSessionId: sender,
    },
  }
}

/**
 * 处理一条入站 inbox 消息：门禁 → 路由 → 投递 → 回执。
 * @param {import('./bridge.js').Bridge} bridge
 * @param {Record<string, any>} env 已通过信封校验
 * @param {{group?: string, address?: string}} meta 主题解析结果
 */
export async function handleInbound(bridge, env, meta) {
  const { config, ctx } = bridge
  const fromNode = env.from.node

  // 1) 来源允许表（全局；别名级覆盖在解析后单独查）
  if (!bridge.isAllowed(fromNode)) {
    bridge.log('warn', `inbound rejected: node ${fromNode} not in allowFrom`)
    bridge.audit({ direction: 'in', id: env.id, topic: meta.address, from: fromNode, result: 'rejected:not-allowed' })
    return
  }

  // 2) 跳数
  if (env.hops > env.maxHops) {
    bridge.log('warn', `inbound dropped: hop limit (${env.hops}/${env.maxHops})`)
    bridge.audit({ direction: 'in', id: env.id, from: fromNode, result: 'dropped:hop-limit' })
    return
  }

  // 3) 去重（先查后记；记账在投递前做，见下）
  if (bridge.ledger.has(env.id)) {
    await bridge.sendReceipt(env, 'accepted', { duplicate: true })
    bridge.audit({ direction: 'in', id: env.id, from: fromNode, result: 'duplicate' })
    return
  }

  // 4) 限速
  if (!bridge.limiter.take(fromNode)) {
    await bridge.sendReceipt(env, 'rejected', { reason: 'rate-limited' })
    bridge.audit({ direction: 'in', id: env.id, from: fromNode, result: 'rejected:rate-limited' })
    return
  }

  // 4.5) 回复：按消息 ID 查持久化出站表 → 回到原始发件会话（重启/换会话都不丢）
  if (env.inReplyTo || env.to?.kind === 'message') {
    const messageId = env.to?.kind === 'message' ? String(env.to.messageId || '') : String(env.inReplyTo || '')
    bridge.ledger.add(env.id)
    await bridge.deliverReplyByMessageId(env, messageId)
    return
  }

  // 5) 路由
  const resolved = resolveTargets(env, {
    nodeId: bridge.nodeId,
    agents: config.agents,
    groups: config.groups,
    isGroupTopic: Boolean(meta.group),
    groupName: meta.group,
  })
  if (!resolved.ok) {
    await bridge.sendReceipt(env, 'rejected', { reason: resolved.code, message: resolved.message, candidates: resolved.candidates })
    bridge.audit({ direction: 'in', id: env.id, from: fromNode, result: `rejected:${resolved.code}` })
    return
  }

  const receipts = []
  for (const target of resolved.targets) {
    receipts.push(await deliverOne(bridge, env, target))
  }
  bridge.audit({
    direction: 'in', id: env.id, from: fromNode, type: env.type,
    targets: resolved.targets.map((target) => target.alias),
    result: receipts.every((item) => item.ok) ? 'accepted' : 'partial',
  })
  void ctx
}

/**
 * 投递到一个目标。
 * @param {import('./bridge.js').Bridge} bridge
 * @param {Record<string, any>} env
 * @param {{alias: string, sessionId?: string, mode: string, create?: object}} target
 * @returns {Promise<{ok: boolean, sessionId?: string, error?: string}>}
 */
async function deliverOne(bridge, env, target) {
  const { ctx, config } = bridge
  const dedupeKey = `${env.id}#${target.alias}`
  if (bridge.ledger.has(dedupeKey)) return { ok: true, sessionId: target.sessionId }

  try {
    let sessionId = target.sessionId === 'auto' ? '' : (target.sessionId || '')
    const isLive = (id) => bridge.sessionStatus(id) === 'live'

    // 归档会话跑不了回合（DSH 的 archived-session gate 会 reject，消息被吞掉）：
    // 不复活它，直接改跟当前可用会话。
    if (sessionId && bridge.sessionStatus(sessionId) === 'archived') {
      bridge.log('info', `alias ${target.alias}: bound session ${sessionId.slice(0, 12)} is archived, following an active session instead`)
      sessionId = ''
    }

    const followAuto = (reason) => {
      // auto 解析优先沿用进程内已选中的会话（还活着的话），否则重新挑一个。
      let pick = bridge.autoResolved.get(target.alias)
      if (!isLive(pick)) pick = bridge.autoSessionId(target.alias)
      if (!pick) return ''
      bridge.autoResolved.set(target.alias, pick)
      bridge.log('info', `alias ${target.alias}: ${reason}, following ${pick.slice(0, 12)}`)
      return pick
    }

    // 绑定的会话没了（归档/删除/别的进程开过）→ 自动跟随当前活跃会话。
    if (sessionId && !isLive(sessionId)) {
      const pick = followAuto(`bound session ${sessionId.slice(0, 12)} is not live`)
      if (pick) sessionId = pick
    }
    // 从未绑定 / 绑定为 auto → 跟随最近用工具或最近活跃的会话（配置里保持 auto，不写死）。
    if (!sessionId) {
      const pick = followAuto('auto-follow')
      if (pick) sessionId = pick
    }

    // 会话索引在进程刚启动时可能还没加载完（sessions.list() 返回空），
    // auto 会解析不到任何会话。这时优先回到「上次投递过的会话」并尝试恢复它，
    // 而不是急着新建——否则每次重启后的第一条消息都会凭空多出一个会话。
    if (!sessionId && target.lastSessionId && bridge.sessionStatus(target.lastSessionId) !== 'archived') {
      try {
        await activateSession(bridge, target.lastSessionId)
        sessionId = target.lastSessionId
        bridge.autoResolved.set(target.alias, sessionId)
        bridge.log('info', `alias ${target.alias}: resumed remembered session ${sessionId.slice(0, 12)}`)
      } catch { /* 记住的会话已不可用，继续走新建 */ }
    }

    if (!sessionId) {
      const controller = ctx.get('sessionController')
      if (!controller || typeof controller.create !== 'function') throw new Error('no Session creation provider')
      const created = await controller.create({
        ...(target.create?.cwd ? { cwd: target.create.cwd } : {}),
        ...(target.create?.agentPreset ? { agentPreset: target.create.agentPreset } : {}),
      })
      sessionId = created?.sessionId
      if (!sessionId) throw new Error('Session creation returned no identity')
      // auto 别名只在进程内记住这次新建的会话，配置里继续保持 auto。
      if (!target.sessionId || target.sessionId === 'auto') {
        bridge.autoResolved.set(target.alias, sessionId)
        bridge.log('info', `alias ${target.alias}: created ${sessionId.slice(0, 12)} (auto, not pinned)`)
      } else {
        bridge.rememberSessionForAlias(target.alias, sessionId)
      }
      const registry = typeof ctx.get === 'function' ? ctx.get('workspaceRegistry') : undefined
      if (registry && target.create?.cwd) {
        try {
          await (await registry.resolveByPath(target.create.cwd))?.attachSession(sessionId)
        } catch { /* 挂工作区失败不影响投递 */ }
      }
    }

    // 目标会话正卡在 remote_wait 上？先打断等待，把这条消息直接作为工具结果交付，
    // 否则整段对话会被一条阻塞等待堵住（消息只能排队，而排队又会被忙时暂存再推迟）。
    if (bridge.interruptWaiterForSession(sessionId, env)) {
      bridge.ledger.add(dedupeKey)
      await bridge.sendReceipt(env, 'accepted', { alias: target.alias, sessionId, consumed: 'interrupted', deliveredTo: { node: bridge.nodeId, sessionId } })
      bridge.routing?.recordInbound({
        messageId: env.id,
        correlationId: env.correlationId || '',
        fromNode: env.from.node,
        fromSession: env.from.session || '',
        fromAlias: env.from.alias || '',
        targetSession: sessionId,
        state: 'interrupted',
      })
      bridge.log('info', `delivered ${env.id} as wait-interruption for ${String(sessionId).slice(0, 12)}`)
      return { ok: true, sessionId, consumed: true }
    }

    // 子智能体不是可寻址的收件人：寿命短、没有稳定身份，投进去只会丢掉。
    if (bridge.isSubagent(sessionId)) {
      await bridge.sendReceipt(env, 'rejected', { reason: 'subagent-not-addressable', sessionId })
      bridge.log('warn', `rejected ${env.id}: target session ${String(sessionId).slice(0, 12)} is a subagent`)
      return { ok: false, sessionId, rejected: 'subagent-not-addressable' }
    }

    const agent = await activateSession(bridge, sessionId)
    const message = buildUserMessage(env)

    const wake = bridge.config.wake || 'always'
    const shouldWake = wake === 'always' || (wake === 'expect-reply' && env.expectReply === true)

    const busy = agent.status === 'running'
    const busyDelivery = bridge.config.busyDelivery || 'steer'

    // 会话正忙时怎么投：
    //   steer（默认）—— 插进当前回合的 next-step，agent 在下一步之前就能读到；
    //   hold         —— 扣在插件里，等 agent 空闲再投（旧行为，避免任何中途打扰）。
    if (shouldWake && busy && target.mode === 'queue' && busyDelivery === 'hold') {
      bridge.ledger.add(dedupeKey)
      bridge.holdForIdle(agent, { env, target, message })
      await bridge.sendReceipt(env, 'queued', { alias: target.alias, sessionId, reason: 'held', held: true })
      bridge.log('info', `held ${env.id} for ${sessionId} (${target.alias}, busy)`)
      return { ok: true, sessionId }
    }

    await ctx.agents.withoutInitiator(async () => {
      // 先记账再投递：崩溃重启后同一指令不会二次执行。
      bridge.ledger.add(dedupeKey)
      if (!shouldWake) {
        // 不唤起：不进会话 inbox（那会让客户端显示成「用户排队消息」），
        // 改为暂存到 bridge，下一轮装配时作为 prompt context 注入。
        bridge.queueContextForSession(agent.id, env)
      } else if ((target.mode === 'steer' || (target.mode === 'queue' && busy)) && busy) {
        // 插入当前回合：agent 在下一步之前就能看到这条消息（DSH 的 next-step inbox）。
        agent.steer(message)
      } else if (target.mode === 'interrupt' && busy) {
        try {
          agent.cancel?.({ kind: 'mqtt-interrupt' })
        } catch { /* 旧版本没有 cancel 签名时按排队处理 */ }
        agent.followup(message)
      } else {
        agent.followup(message)
      }
      if (shouldWake) {
        const flushed = await ctx.sessions.flush(agent.session)
        if (flushed === false) throw new Error('Session persistence did not acknowledge the message')
      }
    })

    if (shouldWake) {
      await bridge.sendReceipt(env, 'accepted', { alias: target.alias, sessionId, deliveredTo: { node: bridge.nodeId, sessionId } })
      bridge.rememberInbound(sessionId, env)
      bridge.routing?.recordInbound({
        messageId: env.id,
        correlationId: env.correlationId || '',
        fromNode: env.from.node,
        fromSession: env.from.session || '',
        fromAlias: env.from.alias || '',
        targetSession: sessionId,
        state: 'delivered',
      })
    } else {
      // 只是进了 bridge 的 context 队列，还没写进对方会话：只能报 queued。
      await bridge.sendReceipt(env, 'queued', { alias: target.alias, sessionId, reason: 'pending-context' })
    }
    if (env.expectReply === true) bridge.trackPendingTurn(sessionId, env)
    bridge.rememberLastSession(target.alias, sessionId)
    bridge.log('info', `delivered ${env.id} to ${sessionId} (${target.alias}, ${target.mode})`)
    return { ok: true, sessionId }
  } catch (error) {
    const message = String(error?.message || error)
    bridge.log('error', `delivery failed for ${env.id}: ${message}`)
    await bridge.sendReceipt(env, 'rejected', { alias: target.alias, reason: 'delivery-failed', message })
    return { ok: false, error: message }
  }
}

/** 默认回信地址：对方节点的同名收件箱。 */
export function defaultReplyTo(env) {
  const alias = env.from.alias || 'inbox'
  return `dsh/v1/${env.from.node}/inbox/${alias}`
}
