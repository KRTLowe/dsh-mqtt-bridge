/**
 * 智能体工具：remote_send / remote_agents / remote_wait。
 *
 * 工具定义手写（不依赖 @deepseek-ai/dsh-tools），保持插件零依赖。
 */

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
  }))

  disposers.push(ctx.tools.register({
    name: 'remote_send',
    description: [
      '给另一个 DSH 节点上的会话发一条消息，对方会被唤起处理。',
      'to 形如 "节点/别名"（如 lead-pc-web-alt/theo）、唯一别名、或 "group:组名"；用 remote_agents() 查可用地址。',
      'expectReply=true 时对方回合结束会把最后一段回答发回；结果由 remote_wait 获取。',
      '⚠️ 如果你是在回复刚收到的那条远端消息，不要用本工具——用 remote_reply({text})。',
      '按别名 remote_send 会投到对方该别名的「当前会话」，可能不是发消息给你的那个会话（会串台）。',
      '必须用本工具回复时，带上 inReplyTo: "<收到的 message_id>"，接收端会按持久化映射回到原发件会话。',
      '要指定对话目标，用 toSession + node（新消息语义）。',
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
        inReplyTo: { type: 'string', description: '如果要回复某条收到的消息，填它的 correlation_id（这样对方的 remote_wait 能直接把这条当回复）' },
      },
      required: ['to', 'text'],
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args, exec) {
      bridge.noteToolSession(exec?.agent?.id)
      const result = await bridge.sendFromTool(args, exec)
      return { text: JSON.stringify(result, null, 2) }
    },
  }))

  disposers.push(ctx.tools.register({
    name: 'local_spawn_session',
    description: [
      '在本节点派生一个独立会话：新建会话 → 给它一个可寻址别名 → 把任务交进去。',
      '适用场景：远端发来一个需要长期跟进的需求，用一个新会话专门承载它，避免和当前对话搅在一起。',
      'takeover=true 时，把调用方当前别名的消息控制权转给新会话（后续发到该别名的消息会进入新会话）。',
      '返回 JSON：{ sessionId, alias, address, takeover }，address 形如 node/alias，可直接告诉对方后续发到这里。',
    ].join(''),
    parameters: {
      type: 'object',
      properties: {
        task: { type: 'string', description: '交给新会话的任务描述（会作为这个会话的第一条消息）' },
        alias: { type: 'string', description: '新别名；省略则按「当前别名-N」自动生成' },
        cwd: { type: 'string', description: '新会话的工作目录（绝对路径）' },
        preset: { type: 'string', description: 'Agent preset 名称' },
        takeover: { type: 'boolean', description: '是否把调用方别名的消息控制权转给新会话（默认 false）' },
      },
      required: ['task'],
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args, exec) {
      bridge.noteToolSession(exec?.agent?.id)
      try {
        const result = await bridge.spawnSession({ ...args, callerSessionId: exec?.agent?.id })
        return { text: JSON.stringify(result, null, 2) }
      } catch (error) {
        return { text: JSON.stringify({ error: String(error?.message || error) }) }
      }
    },
  }))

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
  }))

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
      },
      required: ['text'],
      additionalProperties: false,
    },
    output: TEXT_OUTPUT,
    async execute(args, exec) {
      bridge.noteToolSession(exec?.agent?.id)
      try {
        const result = await bridge.replyLastInbound(exec?.agent?.id, String(args?.text || ''), args?.messageId ? String(args.messageId) : '')
        return { text: JSON.stringify({ ok: true, ...result }, null, 2) }
      } catch (error) {
        return { text: JSON.stringify({ ok: false, error: String(error?.message || error) }) }
      }
    },
  }))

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
  }))

  return () => {
    for (const dispose of disposers) {
      try {
        dispose?.()
      } catch { /* 忽略 */ }
    }
  }
}
