/**
 * 智能体工具：remote_send / remote_agents / remote_wait。
 *
 * 工具定义手写（不依赖 @deepseek-ai/dsh-tools），保持插件零依赖。
 */

/**
 * 把回执渲染成给 agent 看的文字。
 * @param {{status: string, body: any}} ack
 * @param {{to?: string, messageId?: string, previousSession?: string}} sent
 */
function formatAck(ack, sent) {
  const target = sent?.to || ack?.body?.deliveredTo?.sessionId || '对方会话'
  const landed = ack?.body?.deliveredTo?.sessionId || ack?.body?.sessionId || ''
  const previous = sent?.previousSession || ''
  const lines = []
  if (ack.status === 'accepted') {
    lines.push('✅ 消息已送达', `接收方：${target}`)
    if (landed) lines.push(`实际会话：${landed}`)
    lines.push('回执：accepted（对方已写入会话上下文并持久化）')
  } else if (ack.status === 'queued') {
    lines.push('📥 消息已接收，等待对方下次进入会话时注入上下文', `接收方：${target}`)
    if (landed) lines.push(`实际会话：${landed}`)
    lines.push('—— 注入成功后会自动补发「已送达」')
  } else if (ack.status === 'rejected') {
    const reason = ack?.body?.reason || 'unknown'
    const hint = ack?.body?.hint || '可以自行开启新会话（remote_spawn_session），或向用户报告并请求决策。'
    lines.push('❌ 消息未送达', `原因：${reason}`, `建议：${hint}`)
  } else {
    lines.push(`⚠️ 未知回执状态：${ack.status}`)
  }
  // 别名这次落到的会话和上次不一样 → 提醒发送方，由它自己决定要不要改发到确定的会话。
  if (landed && previous && landed !== previous) {
    const node = String(target).includes('/') ? String(target).split('/')[0] : ''
    const toAddress = node ? `${node}/session:${previous}` : `session:${previous}`
    lines.push(
      '',
      `⚠️ 注意：这次落到的会话和上次不同（这次 ${landed}，上次 ${previous}）。`,
      `   如果这条内容本来是给上次那个对话的，可以用 to:"${toAddress}" 重发（并提醒对方忽略上一条）。`,
    )
  }
  return lines.join('\n')
}

/** 回执超时的统一文案。 */
function formatAckTimeout(messageId) {
  return [
    '⚠️ 送达状态未确认：未收到对方 accepted 回执。',
    '不要当成已读，也不要自动重发。',
    `（messageId: ${messageId}，可稍后用 remote_status 复查）`,
  ].join('\n')
}

const TEXT_OUTPUT = {
  schema: {
    type: 'object',
    properties: { text: { type: 'string' } },
    required: ['text'],
    additionalProperties: false,
  },
  render: (_args, value) => [{ type: 'text', text: String(value?.text ?? '') }],
}

/**
 * 注册三个工具。
 * @param {import('./bridge.js').Bridge} bridge
 * @returns {() => void} 卸载函数
 */
export function registerTools(bridge) {
  const { ctx } = bridge
  if (!ctx.tools || typeof ctx.tools.register !== 'function') return () => {}
  const disposers = []
  // 子智能体里不暴露跨机工具：它们没有稳定身份，也不该自己决定跟谁通信。
  // `when` 在每步开始时按「即将运行的 agent」求值，false 时该工具对这一步不可见。
  const mainAgentOnly = { when: (context) => !bridge.isSubagent(context?.agent?.id) }

  disposers.push(ctx.tools.register({
    name: 'remote_agents',
    description: [
      '列出跨机器/跨进程的 DSH 节点花名册：在线节点、每个节点的可寻址别名、角色标签、是否忙碌。',
      '跨节点协作用本工具与 remote_send；同一进程内的子智能体用 send_message/list_agents，二者互不相同。',
      '返回 JSON：{ local, nodes[], asOf }。',
    ].join(''),
    parameters: {
      type: 'object',
      properties: {
        includeOffline: { type: 'boolean', description: '连离线节点一起列出（默认只列在线）' },
      },
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args = {}, exec) {
      bridge.noteToolSession(exec?.agent?.id)
      const snapshot = bridge.rosterSnapshot()
      const nodes = args.includeOffline === true
        ? snapshot.nodes
        : snapshot.nodes.filter((node) => node.online && !node.stale)
      return { text: JSON.stringify({ ...snapshot, nodes }, null, 2) }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'remote_send',
    description: [
      '给另一个 DSH 节点上的会话发一条消息，对方会被唤起处理。',
      'to 形如 "节点/别名"（如 lead-pc-akaya/theo）、唯一别名、或 "group:组名"；用 remote_agents() 查可用地址。',
      'expectReply=true 时对方回合结束会把最后一段回答发回；结果由 remote_wait 获取。',
      '⚠️ 如果你是在回复刚收到的那条远端消息，不要用本工具——用 remote_reply({text})。',
      '按别名 remote_send 会投到对方该别名的「当前会话」，可能不是发消息给你的那个会话（会串台）。',
      '必须用本工具回复时，带上 inReplyTo: "<收到的 message_id>"，接收端会按持久化映射回到原发件会话。',
      '要指定对话目标：用 toSession + node，或 to:"节点/session:<会话ID>"（新消息语义，不走别名，最确定）；对方消息里的 from_session 就是它的会话 ID。',
      '本进程内的子智能体请用 send_message，不要用本工具。',
    ].join(''),
    parameters: {
      type: 'object',
      properties: {
        to: { type: 'string', description: '目标地址：节点/别名、节点/session:<会话ID>、别名、group:组名' },
        text: { type: 'string', description: '消息正文（纯文本）' },
        node: { type: 'string', description: '目标节点（与 toSession 或 inReplyTo 搭配）' },
        toSession: { type: 'string', description: '目标会话 ID（指定它表示这是新消息，不是回复）' },
        expectReply: { type: 'boolean', description: '是否要对方把最终回答回发（默认 true）' },
        correlationId: { type: 'string', description: '自定义关联 id，用于 remote_wait；省略则自动生成' },
        mode: { type: 'string', enum: ['queue', 'steer', 'interrupt'], description: '投递模式，默认 queue' },
        inReplyTo: { type: 'string', description: '如果要回复某条收到的消息，填它的 message_id（接收端按持久化映射回到原发件会话）' },
        ack: { type: 'string', enum: ['wait', 'none'], description: '是否等待送达回执：wait（默认）最多等 ackTimeoutMs；none 立即返回' },
        ackTimeoutMs: { type: 'number', description: '等待回执的毫秒数，默认取插件配置（5000）' },
      },
      required: ['to', 'text'],
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args, exec) {
      bridge.noteToolSession(exec?.agent?.id)
      const result = await bridge.sendFromTool(args, exec)
      if (args?.ack === 'none') {
        return { text: `已发送（未等待回执）\nmessageId：${result.messageId}\n目标：${result.to}` }
      }
      try {
        const ack = await bridge.waitForAck(result.messageId, Number(args?.ackTimeoutMs) || undefined)
        return { text: formatAck(ack, result) }
      } catch {
        return { text: formatAckTimeout(result.messageId) }
      }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'remote_spawn_session',
    description: [
      '在远端节点上直接开一个新会话，并把这个任务交给它——消息不会落进对方现有会话。',
      '对方网关收到 spawn 请求后：新建会话 → 绑定一个别名（对方节点/node/别名）→ 把任务投进新会话执行。',
      '返回新会话地址（形如 node-b/task-1），后续远程消息发到该地址即可继续这段工作。',
      '可选 takeoverAlias：把对方某个现有别名的控制权转给新会话。',
    ].join(''),
    parameters: {
      type: 'object',
      properties: {
        to: { type: 'string', description: '目标节点（如 node-b），或 节点/别名 形式，取节点部分' },
        task: { type: 'string', description: '交给新会话的任务描述' },
        alias: { type: 'string', description: '建议的新别名（对方若已存在会报错）' },
        cwd: { type: 'string', description: '新会话工作目录（绝对路径）' },
        preset: { type: 'string', description: 'Agent preset 名称' },
        takeoverAlias: { type: 'string', description: '把对方这个别名的控制权转给新会话' },
        wait: { type: 'boolean', description: '是否等对方返回新地址（默认 true）' },
        timeoutSec: { type: 'number', description: '等待秒数（默认 30，最大 900）' },
      },
      required: ['to', 'task'],
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args, exec) {
      bridge.noteToolSession(exec?.agent?.id)
      try {
        const sent = await bridge.sendSpawn(args, exec?.agent?.id)
        if (args.wait === false) return { text: JSON.stringify(sent, null, 2) }
        const timeoutSec = Math.min(args.timeoutSec || 30, 900)
        const reply = await bridge.waitForReply(sent.correlationId, timeoutSec)
        let spawn = null
        try {
          spawn = JSON.parse(reply?.text || '{}')
        } catch { /* 对方回的如果不是 JSON 就原样返回 */ }
        return { text: JSON.stringify({ ...sent, spawn: spawn ?? reply }, null, 2) }
      } catch (error) {
        return { text: JSON.stringify({ error: String(error?.message || error) }) }
      }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'remote_reply',
    description: [
      '回复远端消息。默认回复本会话最近收到的那条；也可用 messageId 指定具体消息。',
      '路由靠持久化的「消息 ID → 发件进程/发件会话」映射，重启后依然有效。',
      '收到远端消息并处理完时用它——这是回复远端消息的唯一正确方式。',
      '不要用 remote_send 按别名再发一条：别名指向对方的「当前会话」，可能张冠李戴。',
      '返回 JSON：{ correlationId, to, messageId, inReplyTo }。',
    ].join(''),
    parameters: {
      type: 'object',
      properties: {
        text: { type: 'string', description: '回复正文（纯文本）' },
        messageId: { type: 'string', description: '要回复的消息 ID（省略则回复本会话最近一条入站消息）' },
        ackTimeoutMs: { type: 'number', description: '等待送达回执的毫秒数，默认取插件配置（5000）' },
      },
      required: ['text'],
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args, exec) {
      bridge.noteToolSession(exec?.agent?.id)
      try {
        const result = await bridge.replyLastInbound(exec?.agent?.id, String(args?.text || ''), args?.messageId ? String(args.messageId) : '')
        try {
          const ack = await bridge.waitForAck(result.messageId, Number(args?.ackTimeoutMs) || undefined)
          return { text: formatAck(ack, { to: result.to, messageId: result.messageId }) }
        } catch {
          return { text: formatAckTimeout(result.messageId) }
        }
      } catch (error) {
        return { text: JSON.stringify({ ok: false, error: String(error?.message || error) }) }
      }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'remote_status',
    description: [
      '查询一条已发送消息的送达状态。',
      '状态：sent（已发出，未收到回执）/ queued（已接收，等待注入上下文）/ accepted（已送达）/ rejected（未送达）。',
    ].join(''),
    parameters: {
      type: 'object',
      properties: {
        messageId: { type: 'string', description: '发送时返回的 messageId' },
      },
      required: ['messageId'],
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args) {
      const id = String(args?.messageId || '')
      const record = bridge.routing?.findOutbound(id)
      if (!record) return { text: `未找到该消息记录（可能超过保留期 7 天）。messageId: ${id}` }
      const state = record.state || 'sent'
      const label = state === 'accepted'
        ? '✅ 已送达'
        : state === 'queued'
          ? '📥 已接收，等待注入上下文'
          : state === 'rejected'
            ? '❌ 未送达'
            : '⏳ 已发出，等待回执'
      const target = `${record.toNode}${record.toSession ? ` / ${record.toSession}` : record.toAlias ? ` / ${record.toAlias}` : ''}`
      const landed = record.deliveredTo?.sessionId || ''
      const previous = record.previousSession || ''
      return {
        text: [
          label,
          `messageId：${id}`,
          `目标：${target}`,
          `意图：${record.intent || 'send'}`,
          `状态：${state}`,
          landed ? `实际会话：${landed}` : '',
          landed && previous && landed !== previous ? `⚠️ 和上次不同（上次 ${previous}）` : '',
          record.stateAt ? `更新时间：${new Date(record.stateAt).toISOString()}` : '',
        ].filter(Boolean).join('\n'),
      }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'board_list',
    description: [
      '列出跨节点共享板条目（task / notice / policy），可按类型、状态、标签过滤。',
      'policy 是硬性制度（如协作工作流、项目开发规范），需要时用 board_get 读全文。',
    ].join(''),
    parameters: {
      type: 'object',
      properties: {
        kind: { type: 'string', enum: ['task', 'notice', 'policy'] },
        status: { type: 'string', enum: ['todo', 'in_progress', 'blocked', 'done'] },
        tag: { type: 'string' },
      },
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args) {
      const items = bridge.board?.list({
        kind: args?.kind ? String(args.kind) : undefined,
        status: args?.status ? String(args.status) : undefined,
        tag: args?.tag ? String(args.tag) : undefined,
      }) || []
      return {
        text: JSON.stringify(items.map((entry) => ({
          id: entry.id,
          kind: entry.kind,
          title: entry.title,
          ...(entry.status ? { status: entry.status } : {}),
          ...(entry.owner ? { owner: entry.owner } : {}),
          ...(entry.tags ? { tags: entry.tags } : {}),
          rev: entry.rev,
          updatedBy: entry.updatedBy,
          updatedAt: entry.updatedAt,
        })), null, 2),
      }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'board_get',
    description: '读取共享板某条目的完整内容（policy 制度用它看全文）。',
    parameters: {
      type: 'object',
      properties: { id: { type: 'string', description: '条目 id' } },
      required: ['id'],
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args) {
      const entry = bridge.board?.get(String(args?.id || ''))
      if (!entry) return { text: JSON.stringify({ ok: false, error: 'not-found' }) }
      return { text: JSON.stringify(entry, null, 2) }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'board_create',
    description: [
      '在跨节点共享板上新建条目。kind=task/notice 任何节点可建；kind=policy（硬性制度）只有授权节点可建。',
      '正文上限 16KB，更长的内容请写文件并引用路径。',
    ].join(''),
    parameters: {
      type: 'object',
      properties: {
        kind: { type: 'string', enum: ['task', 'notice', 'policy'] },
        title: { type: 'string' },
        body: { type: 'string' },
        status: { type: 'string', enum: ['todo', 'in_progress', 'blocked', 'done'] },
        owner: { type: 'string' },
        tags: { type: 'array', items: { type: 'string' } },
      },
      required: ['kind', 'title'],
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args, exec) {
      bridge.noteToolSession(exec?.agent?.id)
      try {
        const entry = await bridge.boardCreate(args)
        return { text: JSON.stringify({ ok: true, entry }, null, 2) }
      } catch (error) {
        return { text: JSON.stringify({ ok: false, error: String(error?.message || error) }) }
      }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'board_update',
    description: '更新共享板条目（状态、正文、标题、标签）。policy 只有授权节点可改；可传 expectedRev 做并发冲突检测。',
    parameters: {
      type: 'object',
      properties: {
        id: { type: 'string' },
        title: { type: 'string' },
        body: { type: 'string' },
        status: { type: 'string', enum: ['todo', 'in_progress', 'blocked', 'done'] },
        owner: { type: 'string' },
        tags: { type: 'array', items: { type: 'string' } },
        expectedRev: { type: 'number' },
      },
      required: ['id'],
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args) {
      try {
        const entry = await bridge.boardUpdate(String(args.id), args)
        return { text: JSON.stringify({ ok: true, entry }, null, 2) }
      } catch (error) {
        return { text: JSON.stringify({ ok: false, error: String(error?.message || error) }) }
      }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'board_delete',
    description: '删除共享板条目（policy 只有授权节点可删）。',
    parameters: {
      type: 'object',
      properties: { id: { type: 'string' } },
      required: ['id'],
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args) {
      try {
        const entry = await bridge.boardDelete(String(args.id))
        return { text: JSON.stringify({ ok: true, entry }, null, 2) }
      } catch (error) {
        return { text: JSON.stringify({ ok: false, error: String(error?.message || error) }) }
      }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'remote_wait',
    description: '等待 remote_send 发出的消息得到回复或完成。按 correlationId 或 messageId 等待，超时返回错误。',
    parameters: {
      type: 'object',
      properties: {
        correlationId: { type: 'string', description: 'remote_send 返回的 correlationId' },
        timeoutSec: { type: 'number', description: '超时秒数（默认取配置，最大 900）' },
      },
      required: ['correlationId'],
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args, exec) {
      bridge.noteToolSession(exec?.agent?.id)
      const timeoutSec = Math.min(args.timeoutSec || bridge.config.waitTimeoutSec, 900)
      try {
        const result = await bridge.waitForReply(args.correlationId, timeoutSec, exec?.agent?.id || '')
        return { text: JSON.stringify(result, null, 2) }
      } catch (error) {
        const hint = '如果对方是用 remote_send 又发了一条新消息（而不是 remote_reply / answer），它不会自动配到这个 correlationId；让对方在消息里带 inReplyTo=这个 id，或用 remote_reply 工具回复。'
        return { text: JSON.stringify({ error: String(error?.message || error), hint }) }
      }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'wake_arm',
    description: [
      '在当前会话装一个「空闲自动唤醒」扳机：到点且会话空闲时，插件会自动唤起这个会话，提醒你给负责人发消息确认有没有任务安排。',
      '适合长任务收尾后、等下一步指示时用。默认每 30 分钟提醒一次，直到调用 wake_disarm() 关闭。',
      '只在会话空闲（没有正在跑的回合）时触发；正在跑不会打断。',
      '返回 JSON：{ ok, sessionId, intervalMin, to, note, armedAt, firedCount }。',
    ].join(''),
    parameters: {
      type: 'object',
      properties: {
        minutes: { type: 'number', description: '提醒间隔分钟数（默认 30，范围 1–1440）' },
        to: { type: 'string', description: '可选：到点后建议发消息的地址（如 node-a/lead）' },
        note: { type: 'string', description: '可选：补充说明，唤起时会带在提示里' },
      },
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args, exec) {
      bridge.noteToolSession(exec?.agent?.id)
      try {
        const record = bridge.armWake(exec?.agent?.id, args || {})
        return { text: JSON.stringify({ ok: true, ...record }, null, 2) }
      } catch (error) {
        return { text: JSON.stringify({ ok: false, error: String(error?.message || error) }) }
      }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'wake_disarm',
    description: '关闭当前会话的「空闲自动唤醒」扳机：之后不再自动唤起提醒。',
    parameters: {
      type: 'object',
      properties: {},
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(_args, exec) {
      bridge.noteToolSession(exec?.agent?.id)
      const existed = bridge.disarmWake(exec?.agent?.id)
      return { text: JSON.stringify({ ok: true, disarmed: Boolean(existed) }) }
    },
  }, mainAgentOnly))

  disposers.push(ctx.tools.register({
    name: 'wake_status',
    description: '查看当前会话的「空闲自动唤醒」扳机状态：是否开启、间隔多少分钟、下次还有多久。',
    parameters: {
      type: 'object',
      properties: {},
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(_args, exec) {
      bridge.noteToolSession(exec?.agent?.id)
      return { text: JSON.stringify(bridge.wakeStatus(exec?.agent?.id), null, 2) }
    },
  }, mainAgentOnly))

  return () => {
    for (const dispose of disposers) {
      try {
        dispose?.()
      } catch { /* 忽略 */ }
    }
  }
}
