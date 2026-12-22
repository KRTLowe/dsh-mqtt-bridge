/**
 * 纯逻辑单测：配置、信封、路由、去重账本、地址解析。
 * 用法：node --test test/ 或 node test/unit.mjs
 */
import assert from 'node:assert/strict'
import { mkdtempSync, readFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

process.env.DSH_HOME = mkdtempSync(join(tmpdir(), 'mqtt-bridge-test-'))

const { validateConfig, deriveNodeId, saveConfig, loadConfig, sanitizeNodeId } = await import('../lib/config.js')
const { createEnvelope, validateEnvelope, renderFraming, parseAddress, assistantText } = await import('../lib/envelope.js')
const { resolveTargets, classifyTopic } = await import('../lib/router.js')
const { Ledger, RingLog, RateLimiter } = await import('../lib/store.js')
const { Bridge } = await import('../lib/bridge.js')
const { MqttConnection } = await import('../lib/mqtt.js')
const { RoutingStore } = await import('../lib/routing.js')
const { BoardStore, makeBoardId } = await import('../lib/board.js')
const { WakeupStore } = await import('../lib/wakeup.js')
const { registerTools } = await import('../lib/tools.js')
const { buildUserMessage } = await import('../lib/delivery.js')

const results = []
const tests = []
function check(name, fn) {
  tests.push({ name, fn })
}

check('nodeId 推导与清洗', () => {
  assert.equal(sanitizeNodeId('Node-A/Web!'), 'node-a-web')
  assert.match(deriveNodeId(''), /^[a-z0-9][a-z0-9-]+$/)
  assert.equal(deriveNodeId('My Node'), 'my-node')
})

check('配置：默认值 + 别名冲突拒绝', () => {
  const ok = validateConfig({ agents: [{ alias: 'lead', sessionId: 's1' }, { alias: 'theo', sessionId: 's2' }] })
  assert.equal(ok.ok, true)
  assert.equal(ok.value.agents.length, 2)
  const dupSession = validateConfig({ agents: [{ alias: 'a', sessionId: 's1' }, { alias: 'b', sessionId: 's1' }] })
  assert.equal(dupSession.ok, false)
  const dupAlias = validateConfig({ agents: [{ alias: 'a', sessionId: 's1' }, { alias: 'a', sessionId: 's2' }] })
  assert.equal(dupAlias.ok, false)
  const unknown = validateConfig({ nope: 1 })
  assert.equal(unknown.ok, false)
})

check('配置：保存与读回（0600）', () => {
  const saved = saveConfig({ enabled: true, brokerUrl: 'mqtt://127.0.0.1:1883', allowFrom: ['n1'] })
  assert.equal(saved.ok, true)
  const loaded = loadConfig()
  assert.equal(loaded.value.enabled, true)
  assert.deepEqual(loaded.value.allowFrom, ['n1'])
  const raw = readFileSync(loaded.path, 'utf8')
  assert.match(raw, /"enabled": true/)
})

check('信封：生成/校验/拒绝', () => {
  const env = createEnvelope({
    type: 'prompt',
    from: { node: 'a', alias: 'lead' },
    to: { kind: 'alias', node: 'b', name: 'theo' },
    body: { text: 'hi' },
  })
  assert.equal(validateEnvelope(env).ok, true)
  assert.equal(validateEnvelope({ ...env, v: 3 }).ok, false)
  assert.equal(validateEnvelope({ ...env, v: 1 }).ok, true, '旧版 v1 仍应接受')
  assert.equal(validateEnvelope({ ...env, type: 'nope' }).ok, false)
  assert.equal(validateEnvelope({ ...env, body: {} }).ok, false)
  assert.equal(validateEnvelope({ ...env, from: {} }).ok, false)
})

check('framing 带上来路与回信地址', () => {
  const env = createEnvelope({
    type: 'prompt',
    from: { node: 'a', alias: 'lead', session: 's' },
    to: { kind: 'alias', node: 'b', name: 'theo' },
    replyTo: 'dsh/v1/a/inbox/lead',
    correlationId: 'c1',
    expectReply: true,
    body: { text: '正文' },
  })
  const text = renderFraming(env)
  assert.match(text, /\[REMOTE MESSAGE\]/)
  assert.match(text, /from_node: a/)
  assert.match(text, /reply_to: dsh\/v1\/a\/inbox\/lead/)
  assert.match(text, /expect_reply: true/)
  assert.match(text, /正文$/)
})

check('投递消息文案带上发送方会话（from_session）', () => {
  const env = createEnvelope({
    type: 'prompt',
    from: { node: 'a', alias: 'lead', session: 'session-aaa' },
    to: { kind: 'alias', node: 'b', name: 'theo' },
    body: { text: '正文' },
  })
  const text = buildUserMessage(env).content[0].text
  assert.match(text, /from_session: session-aaa/, '消息文案应显示发送方会话')
  const noSession = buildUserMessage(createEnvelope({
    type: 'prompt',
    from: { node: 'a' },
    to: { kind: 'alias', node: 'b', name: 't' },
    body: { text: 'x' },
  }))
  assert.doesNotMatch(noSession.content[0].text, /from_session:/, '没有 session 时不出现空字段')
})

check('地址解析', () => {
  assert.deepEqual(parseAddress('node-a/theo'), { kind: 'alias', node: 'node-a', name: 'theo', raw: 'node-a/theo' })
  assert.equal(parseAddress('theo').kind, 'alias')
  assert.equal(parseAddress('session:abc').sessionId, 'abc')
  assert.equal(parseAddress('group:kaloslab').name, 'kaloslab')
})

check('路由：alias / session / group / 未知', () => {
  const agents = [
    { alias: 'lead', sessionId: 's1', mode: 'queue' },
    { alias: 'theo', sessionId: 's2', mode: 'steer' },
  ]
  const groups = [{ name: 'kaloslab', members: ['lead', 'theo'] }]
  const ctx = { nodeId: 'n1', agents, groups }
  const aliasTarget = resolveTargets(createEnvelope({ type: 'prompt', from: { node: 'x' }, to: { kind: 'alias', node: 'n1', name: 'theo' }, body: { text: '' } }), ctx)
  assert.equal(aliasTarget.ok, true)
  assert.equal(aliasTarget.targets[0].sessionId, 's2')
  assert.equal(aliasTarget.targets[0].mode, 'steer')

  const group = resolveTargets(createEnvelope({ type: 'prompt', from: { node: 'x' }, to: { kind: 'group', name: 'kaloslab' }, body: { text: '' } }), { ...ctx, isGroupTopic: true })
  assert.equal(group.ok, true)
  assert.equal(group.targets.length, 2)

  const unknown = resolveTargets(createEnvelope({ type: 'prompt', from: { node: 'x' }, to: { kind: 'alias', name: 'ghost' }, body: { text: '' } }), ctx)
  assert.equal(unknown.ok, false)
  assert.equal(unknown.code, 'unknown-alias')
  assert.deepEqual(unknown.candidates, ['n1/lead', 'n1/theo'])

  const wrongNode = resolveTargets(createEnvelope({ type: 'prompt', from: { node: 'x' }, to: { kind: 'alias', node: 'n2', name: 'lead' }, body: { text: '' } }), ctx)
  assert.equal(wrongNode.code, 'wrong-node')
})

check('主题分类', () => {
  assert.equal(classifyTopic('dsh/v1/n1/inbox/lead', 'dsh/v1', 'n1').kind, 'inbox')
  assert.equal(classifyTopic('dsh/v1/n1/status', 'dsh/v1', 'n1').kind, 'status')
  assert.equal(classifyTopic('dsh/v1/n2/receipt/abc', 'dsh/v1', 'n1').address, 'abc')
  assert.equal(classifyTopic('dsh/v1/group/g1', 'dsh/v1', 'n1').group, 'g1')
})

check('去重账本：落盘与恢复', () => {
  const file = join(process.env.DSH_HOME, 'ledger.json')
  const ledger = new Ledger({ file })
  ledger.load()
  ledger.add('m1')
  assert.equal(ledger.has('m1'), true)
  ledger.flush()
  const again = new Ledger({ file })
  again.load()
  assert.equal(again.has('m1'), true)
  assert.equal(again.has('m2'), false)
})

check('限速器', () => {
  const limiter = new RateLimiter(2)
  assert.equal(limiter.take('a'), true)
  assert.equal(limiter.take('a'), true)
  assert.equal(limiter.take('a'), false)
  assert.equal(limiter.take('b'), true)
})

check('环形缓冲与 assistant 文本提取', () => {
  const log = new RingLog(3)
  log.push({ x: 1 })
  log.push({ x: 2 })
  log.push({ x: 3 })
  log.push({ x: 4 })
  assert.equal(log.list(2).length, 2)
  assert.equal(log.list(2)[1].x, 4)
  const text = assistantText({ role: 'assistant', content: [{ type: 'text', text: 'hello' }, { type: 'image' }, { type: 'text', text: 'world' }] })
  assert.equal(text, 'hello\nworld')
})

check('Bridge 纯逻辑：地址解析与状态快照', () => {
  const bridge = new Bridge({ agent: {}, session: {} }, { version: 'test', profile: 'web' })
  bridge.loadConfiguration()
  bridge.config = {
    ...bridge.config,
    nodeId: 'n1',
    enabled: false,
    topicPrefix: 'dsh/v1',
    agents: [{ alias: 'lead', sessionId: 's1', mode: 'queue', tags: [], allowFrom: [], role: '', createCwd: '', createPreset: '' }],
    groups: [{ name: 'kaloslab', members: ['lead'] }],
  }
  bridge.nodeId = 'n1'
  bridge.topicPrefix = 'dsh/v1'
  const direct = bridge.resolveOutboundAddress('node-b/theo')
  assert.equal(direct.topic, 'dsh/v1/node-b/inbox/theo')
  assert.deepEqual(direct.envelopeTarget, { kind: 'alias', node: 'node-b', name: 'theo' })
  const group = bridge.resolveOutboundAddress('group:kaloslab')
  assert.equal(group.topic, 'dsh/v1/group/kaloslab')
  const local = bridge.resolveOutboundAddress('lead')
  assert.equal(local.topic, 'dsh/v1/n1/inbox/lead')
  assert.throws(() => bridge.resolveOutboundAddress('ghost'), /unknown address/)
  assert.equal(bridge.aliasForSession('s1'), 'lead')
  assert.equal(bridge.isAllowed('node-b'), false)
  const snapshot = bridge.statusSnapshot()
  assert.equal(snapshot.enabled, false)
  assert.equal(snapshot.nodeId, 'n1')
  assert.equal(snapshot.aliases[0].alias, 'lead')
})

check('Bridge：状态信封的 to 反解', () => {
  const bridge = new Bridge({}, { version: 'test', profile: 'web' })
  bridge.topicPrefix = 'dsh/v1'
  bridge.nodeId = 'n1'
  assert.deepEqual(bridge.addressToTarget('dsh/v1/n2/inbox/session:abc'), { kind: 'session', sessionId: 'abc', node: 'n2' })
  assert.deepEqual(bridge.addressToTarget('dsh/v1/n2/inbox/theo'), { kind: 'alias', node: 'n2', name: 'theo' })
})

check('MqttConnection：DISCONNECT 后必须进入重连而不是假 connected', () => {
  const conn = new MqttConnection({ url: 'mqtts://example.invalid:8883', clientId: 't', keepaliveSec: 30 })
  conn.on('error', () => {})
  conn.stopped = false // 模拟已 start() 的连接
  conn.state = 'connected'
  conn.socket = null
  // 服务端 DISCONNECT（0x8d = keep alive timeout）
  conn.dispatch(0xe0, Buffer.from([0x8d]))
  assert.equal(conn.state, 'reconnecting', 'DISCONNECT 应触发重连状态')
  assert.match(String(conn.lastError), /server disconnect: 0x8d/)
  conn.stop()
})

check('MqttConnection：socket 丢失时 publish 立即失败并触发重连', async () => {
  const conn = new MqttConnection({ url: 'mqtts://example.invalid:8883', clientId: 't2', keepaliveSec: 30 })
  conn.on('error', () => {})
  conn.stopped = false
  conn.state = 'connected'
  conn.socket = null
  assert.throws(() => conn.publish('a/b', 'x', { qos: 1 }), /socket missing|connection lost/)
  assert.equal(conn.state, 'reconnecting', 'socket 丢失应触发重连状态')
  conn.stop()
})

check('Bridge：remote_reply 后不再自动回信（待答队列摘除）', () => {
  const bridge = new Bridge({}, { version: 'test', profile: 'web' })
  bridge.pendingTurns = new Map()
  const env = { id: 'm1', correlationId: 'c1' }
  bridge.trackPendingTurn('s1', env)
  bridge.trackPendingTurn('s1', { id: 'm2', correlationId: 'c2' })
  assert.equal(bridge.pendingTurns.get('s1').length, 2)
  bridge.dropPendingTurn('s1', 'c1')
  const left = bridge.pendingTurns.get('s1')
  assert.equal(left.length, 1, '只应摘掉已回复的那条')
  assert.equal(left[0].env.correlationId, 'c2')
  bridge.dropPendingTurn('s1', 'c2')
  assert.equal(bridge.pendingTurns.has('s1'), false, '全部摘完应清理空队列')
})

check('Router：auto 别名的 lastSessionId 会带到投递目标', () => {
  const result = resolveTargets(
    { to: { kind: 'alias', node: 'n1', name: 'a' }, mode: 'queue' },
    { nodeId: 'n1', agents: [{ alias: 'a', sessionId: 'auto', lastSessionId: 'session-x', mode: 'queue' }] },
  )
  assert.equal(result.ok, true)
  assert.equal(result.targets[0].lastSessionId, 'session-x')
})

check('MqttConnection：SUBACK 确认后不再重复补订阅', async () => {
  const conn = new MqttConnection({ url: 'mqtts://example.invalid:8883', clientId: 't3', keepaliveSec: 30 })
  conn.on('error', () => {})
  conn.stopped = false
  conn.state = 'connected'
  const writes = []
  conn.socket = { write: (buf) => { writes.push(buf); return true }, destroy: () => {}, on: () => {}, removeAllListeners: () => {} }
  const pending = conn.subscribe({ 'a/#': 1, 'b/#': 1 })
  assert.equal(writes.length, 1, '应发出一次 SUBSCRIBE')
  const [id] = [...conn.pending.keys()]
  conn.dispatch(0x90, Buffer.from([id >> 8, id & 0xff, 0x00, 0x00]))
  await pending
  assert.equal(conn.confirmedSubs.size, 2, 'SUBACK 后两个过滤器都应确认')
  await conn.ensureSubscriptions()
  assert.equal(writes.length, 1, '已确认的订阅不应重发')
  conn.stop()
})

check('RoutingStore：出站/入站映射持久化并可重启恢复', () => {
  const dir = join(mkdtempSync(join(tmpdir(), 'routing-')), 'routing')
  const store = new RoutingStore({ dir })
  store.load()
  store.recordOutbound({ messageId: 'n1/m1', correlationId: 'c1', intent: 'send', fromSession: 's1', toNode: 'n2' })
  store.recordInbound({ messageId: 'n2/m2', correlationId: 'c2', fromNode: 'n2', fromSession: 's2', targetSession: 's1', state: 'delivered' })
  assert.equal(store.findOutbound('n1/m1').fromSession, 's1')
  assert.equal(store.lastInboundFor('s1').messageId, 'n2/m2')
  // 重新加载
  const again = new RoutingStore({ dir })
  again.load()
  assert.equal(again.findOutbound('n1/m1').toNode, 'n2', '重启后出站映射应还在')
  assert.equal(again.lastInboundFor('s1').fromSession, 's2', '重启后入站映射应还在')
  // 不同会话互不串
  assert.equal(again.lastInboundFor('s9'), undefined)
})

check('RoutingStore：过期记录查不到', () => {
  const dir = join(mkdtempSync(join(tmpdir(), 'routing-')), 'routing')
  const store = new RoutingStore({ dir, ttlMs: 1 })
  store.load()
  store.recordOutbound({ messageId: 'n1/old', correlationId: 'c', intent: 'send', fromSession: 's1', toNode: 'n2', expiresAt: Date.now() - 1000 })
  assert.equal(store.findOutbound('n1/old'), undefined)
})

check('RoutingStore：同一目标的上次落点会话可查（偏移提醒用）', () => {
  const dir = join(mkdtempSync(join(tmpdir(), 'routing-')), 'routing')
  const store = new RoutingStore({ dir })
  store.load()
  store.recordOutbound({ messageId: 'm1', correlationId: 'c1', intent: 'send', fromSession: 's1', toNode: 'n2', toAlias: 'peer' })
  store.updateOutbound('m1', { state: 'accepted', stateAt: 100, deliveredTo: { node: 'n2', sessionId: 'session-old' } })
  store.recordOutbound({ messageId: 'm2', correlationId: 'c2', intent: 'send', fromSession: 's1', toNode: 'n2', toAlias: 'peer' })
  store.updateOutbound('m2', { state: 'accepted', stateAt: 200, deliveredTo: { node: 'n2', sessionId: 'session-new' } })
  assert.equal(store.lastDeliveredSession('n2', 'peer', 's1'), 'session-new')
  assert.equal(store.lastDeliveredSession('n2', 'peer', 's9'), '', '别的发件会话不串')
  assert.equal(store.lastDeliveredSession('n3', 'peer', 's1'), '')
})

check('Bridge：inReplyTo 生成 message 目标并写入出站表', async () => {
  const dir = join(mkdtempSync(join(tmpdir(), 'routing-')), 'routing')
  const bridge = new Bridge({}, { version: 'test', profile: 'web' })
  bridge.nodeId = 'n1'
  bridge.topicPrefix = 'dsh/v1'
  bridge.config = { ...bridge.config, enabled: true }
  bridge.conn = { state: 'connected' }
  bridge.routing = new RoutingStore({ dir })
  bridge.routing.load()
  let published = null
  bridge.publishEnvelope = async (topic, env) => { published = { topic, env } }
  const result = await bridge.send({ text: 'ok', inReplyTo: 'n2/m1', node: 'n2', sessionId: 'session-s1' })
  assert.equal(published.topic, 'dsh/v1/n2/inbox/__reply')
  assert.deepEqual(published.env.to, { kind: 'message', node: 'n2', messageId: 'n2/m1' })
  assert.equal(published.env.intent, 'reply')
  assert.equal(published.env.from.session, 'session-s1')
  assert.equal(bridge.routing.findOutbound(result.messageId).fromSession, 'session-s1', '出站表应记录发件会话')
})

check('Bridge：指定 toSession 时生成 session 目标（新消息语义）', async () => {
  const dir = join(mkdtempSync(join(tmpdir(), 'routing-')), 'routing')
  const bridge = new Bridge({}, { version: 'test', profile: 'web' })
  bridge.nodeId = 'n1'
  bridge.topicPrefix = 'dsh/v1'
  bridge.config = { ...bridge.config, enabled: true }
  bridge.conn = { state: 'connected' }
  bridge.routing = new RoutingStore({ dir })
  bridge.routing.load()
  let published = null
  bridge.publishEnvelope = async (topic, env) => { published = { topic, env } }
  await bridge.send({ text: 'hi', node: 'n2', toSession: 'session-abc', sessionId: 'session-s1' })
  assert.deepEqual(published.env.to, { kind: 'session', node: 'n2', sessionId: 'session-abc' })
  assert.equal(published.env.intent, 'send')
  assert.equal(published.topic, 'dsh/v1/n2/inbox/session:session-abc')
})

check('Bridge：按别名发送时带上次落点（供回执做偏移提醒）', async () => {
  const dir = join(mkdtempSync(join(tmpdir(), 'routing-')), 'routing')
  const bridge = new Bridge({}, { version: 'test', profile: 'web' })
  bridge.nodeId = 'n1'
  bridge.topicPrefix = 'dsh/v1'
  bridge.config = { ...bridge.config, enabled: true }
  bridge.conn = { state: 'connected' }
  bridge.routing = new RoutingStore({ dir })
  bridge.routing.load()
  bridge.routing.recordOutbound({ messageId: 'old1', correlationId: 'c0', intent: 'send', fromSession: 's1', toNode: 'n2', toAlias: 'peer' })
  bridge.routing.updateOutbound('old1', { state: 'accepted', stateAt: 10, deliveredTo: { node: 'n2', sessionId: 'session-old' } })
  bridge.publishEnvelope = async () => {}
  const result = await bridge.send({ to: 'n2/peer', text: 'hi', sessionId: 's1' })
  assert.equal(result.previousSession, 'session-old', '返回值应带上次落点')
  assert.equal(bridge.routing.findOutbound(result.messageId).previousSession, 'session-old', '出站记录应存上次落点')
  // 明确指定会话（不走别名）不需要偏移基准
  const direct = await bridge.send({ to: 'n2/session:session-x', text: 'hi', sessionId: 's1' })
  assert.equal(direct.previousSession, undefined)
})

check('Bridge：replyLastInbound 读持久表并可指定 messageId', async () => {
  const dir = join(mkdtempSync(join(tmpdir(), 'routing-')), 'routing')
  const bridge = new Bridge({}, { version: 'test', profile: 'web' })
  bridge.nodeId = 'n1'
  bridge.config = { ...bridge.config, enabled: true }
  bridge.conn = { state: 'connected' }
  bridge.routing = new RoutingStore({ dir })
  bridge.routing.load()
  bridge.routing.recordInbound({ messageId: 'n2/m1', correlationId: 'c1', fromNode: 'n2', fromSession: 's2', targetSession: 's1', state: 'delivered' })
  let captured = null
  bridge.send = async (args) => { captured = args; return { messageId: 'sent-1' } }
  const result = await bridge.replyLastInbound('s1', 'hi')
  assert.equal(captured.inReplyTo, 'n2/m1')
  assert.equal(captured.node, 'n2')
  assert.equal(captured.correlationId, 'c1')
  assert.equal(result.inReplyTo, 'n2/m1')
  // 指定 messageId
  captured = null
  await bridge.replyLastInbound('s1', 'again', 'n2/m1')
  assert.equal(captured.inReplyTo, 'n2/m1')
  // 没有记录时给出可操作提示
  await assert.rejects(() => bridge.replyLastInbound('s9', 'x'), /no-inbound-message.*remote_spawn_session/s)
})

check('MqttConnection：重连后不继承过期的 pongDeadline（防 15 秒抖动循环）', () => {
  const conn = new MqttConnection({ url: 'mqtts://example.invalid:8883', clientId: 't4', keepaliveSec: 30 })
  conn.on('error', () => {})
  conn.stopped = false
  conn.state = 'connected'
  conn.pongDeadline = Date.now() - 60000
  conn.startKeepalive()
  assert.equal(conn.pongDeadline, 0, 'startKeepalive 必须重置 pongDeadline')
  conn.stop()
})

check('Bridge：回执按 messageId 去重并唤醒 waitForAck', async () => {
  const dir = join(mkdtempSync(join(tmpdir(), 'routing-')), 'routing')
  const bridge = new Bridge({}, { version: 'test', profile: 'web' })
  bridge.routing = new RoutingStore({ dir })
  bridge.routing.load()
  bridge.routing.recordOutbound({ messageId: 'n2/m1', correlationId: 'c1', intent: 'send', fromSession: 's1', toNode: 'n2' })
  const pending = bridge.waitForAck('n2/m1', 1000)
  const receipt = (status, extra = {}) => ({
    correlationId: 'n2/m1',
    body: { text: JSON.stringify({ status, msgId: 'n2/m1', ...extra }) },
    from: { node: 'n2' },
  })
  bridge.handleReceipt(receipt('accepted', { deliveredTo: { node: 'n2', sessionId: 's2' } }))
  const ack = await pending
  assert.equal(ack.status, 'accepted')
  assert.equal(bridge.routing.findOutbound('n2/m1').state, 'accepted')
  // 重复回执：同一 status 只处理一次
  const seenBefore = bridge.receiptSeen.get('n2/m1').size
  bridge.handleReceipt(receipt('accepted'))
  assert.equal(bridge.receiptSeen.get('n2/m1').size, seenBefore, '重复回执不应新增状态')
})

check('Bridge：queued 回执也能解除等待', async () => {
  const dir = join(mkdtempSync(join(tmpdir(), 'routing-')), 'routing')
  const bridge = new Bridge({}, { version: 'test', profile: 'web' })
  bridge.routing = new RoutingStore({ dir })
  bridge.routing.load()
  bridge.routing.recordOutbound({ messageId: 'n2/m2', correlationId: 'c2', intent: 'send', fromSession: 's1', toNode: 'n2' })
  const pending = bridge.waitForAck('n2/m2', 1000)
  bridge.handleReceipt({ correlationId: 'n2/m2', body: { text: JSON.stringify({ status: 'queued', msgId: 'n2/m2' }) }, from: { node: 'n2' } })
  const ack = await pending
  assert.equal(ack.status, 'queued')
  assert.equal(bridge.routing.findOutbound('n2/m2').state, 'queued')
})

check('Bridge：关键方法都存在（防止重构时误删）', () => {
  const proto = Bridge.prototype
  for (const name of [
    'resolveAnswer', 'deliverAnswerToSession', 'deliverReplyByMessageId', 'deliverReplyToSession',
    'resolveDeliverableSession', 'handleReceipt', 'waitForAck', 'replyLastInbound', 'send',
    'sendReceipt', 'trackPendingTurn', 'dropPendingTurn', 'rememberInbound',
  ]) {
    assert.equal(typeof proto[name], 'function', `Bridge.prototype.${name} 缺失`)
  }
})

check('Bridge：回复早于 remote_wait 也能立刻取到（缓存）', async () => {
  const dir = join(mkdtempSync(join(tmpdir(), 'routing-')), 'routing')
  const bridge = new Bridge({}, { version: 'test', profile: 'web' })
  bridge.nodeId = 'n1'
  bridge.routing = new RoutingStore({ dir })
  bridge.routing.load()
  bridge.routing.recordOutbound({ messageId: 'n2/m1', correlationId: 'c1', intent: 'send', fromSession: 's1', toNode: 'n2' })
  bridge.answers = new Map()
  bridge.waiters = new Map()
  bridge.sendReceipt = async () => {}
  bridge.audit = () => {}
  bridge.log = () => {}
  bridge.resolveDeliverableSession = async () => ({ ok: true, sessionId: 's1', state: 'live' })
  let delivered = 0
  bridge.deliverReplyToSession = async () => { delivered += 1 }
  const env = {
    id: 'n2/reply1',
    correlationId: 'c1',
    from: { node: 'n2', session: 's2', alias: 'peer' },
    body: { text: 'OK' },
  }
  await bridge.deliverReplyByMessageId(env, 'n2/m1')
  assert.equal(delivered, 1, '没有等待者时应投进会话')
  const cached = await bridge.waitForReply('c1', 200)
  assert.equal(cached.text, 'OK', '之后 remote_wait 应立刻拿到缓存')
})

check('工具：remote_send 会等回执并返回「已送达」文案', async () => {
  const defs = []
  const ctx = { tools: { register: (definition) => { defs.push(definition); return () => {} } } }
  const bridge = {
    ctx,
    config: {},
    noteToolSession() {},
    sendFromTool: async () => ({ messageId: 'm1', to: 'node-b/peer' }),
    waitForAck: async () => ({ status: 'accepted', body: {} }),
  }
  registerTools(bridge)
  const send = defs.find((d) => d.name === 'remote_send')
  assert.ok(send, 'remote_send 应已注册')
  const out = await send.execute({ to: 'node-b/peer', text: 'hi' }, { agent: { id: 's1' } })
  assert.match(out.text, /✅ 消息已送达/)
  // 超时分支
  bridge.waitForAck = async () => { throw new Error('ack-timeout') }
  const timedOut = await send.execute({ to: 'node-b/peer', text: 'hi' }, { agent: { id: 's1' } })
  assert.match(timedOut.text, /送达状态未确认/)
  // ack:none 立即返回
  const noWait = await send.execute({ to: 'node-b/peer', text: 'hi', ack: 'none' }, { agent: { id: 's1' } })
  assert.match(noWait.text, /未等待回执/)
})

check('工具：回执显示实际会话；落点和上次不一样时提醒', async () => {
  const defs = []
  const ctx = { tools: { register: (definition) => { defs.push(definition); return () => {} } } }
  const bridge = {
    ctx,
    config: {},
    noteToolSession() {},
    sendFromTool: async () => ({ messageId: 'm1', to: 'node-b/peer', previousSession: 'session-old' }),
    waitForAck: async () => ({ status: 'accepted', body: { deliveredTo: { node: 'node-b', sessionId: 'session-new' } } }),
  }
  registerTools(bridge)
  const send = defs.find((d) => d.name === 'remote_send')
  const out = await send.execute({ to: 'node-b/peer', text: 'hi' }, { agent: { id: 's1' } })
  assert.match(out.text, /实际会话：session-new/)
  assert.match(out.text, /和上次不同/)
  assert.match(out.text, /to:"node-b\/session:session-old"/)
  // 落点没变就不提醒
  bridge.waitForAck = async () => ({ status: 'accepted', body: { deliveredTo: { node: 'node-b', sessionId: 'session-old' } } })
  const same = await send.execute({ to: 'node-b/peer', text: 'hi' }, { agent: { id: 's1' } })
  assert.match(same.text, /实际会话：session-old/)
  assert.doesNotMatch(same.text, /和上次不同/)
})

check('工具：remote_status 显示实际会话与偏移标记', async () => {
  const defs = []
  const ctx = { tools: { register: (definition) => { defs.push(definition); return () => {} } } }
  const bridge = {
    ctx,
    config: {},
    noteToolSession() {},
    routing: {
      findOutbound: () => ({
        messageId: 'm1', toNode: 'node-b', toAlias: 'peer', state: 'accepted',
        deliveredTo: { node: 'node-b', sessionId: 'session-new' }, previousSession: 'session-old',
      }),
    },
  }
  registerTools(bridge)
  const status = defs.find((d) => d.name === 'remote_status')
  const out = await status.execute({ messageId: 'm1' })
  assert.match(out.text, /实际会话：session-new/)
  assert.match(out.text, /和上次不同（上次 session-old）/)
})

check('Bridge：isSubagent 依据 SessionHeader 判定', () => {
  const bridge = new Bridge({ sessions: { get: (id) => ({ header: id === 'sub1' ? { origin: 'subagent' } : id === 'sub2' ? { parentSession: 'p' } : id === 'sub3' ? { delegationDepth: 1 } : {} }) } }, { version: 't', profile: 'w' })
  assert.equal(bridge.isSubagent('sub1'), true)
  assert.equal(bridge.isSubagent('sub2'), true)
  assert.equal(bridge.isSubagent('sub3'), true)
  assert.equal(bridge.isSubagent('main'), false)
  assert.equal(bridge.isSubagent({ header: { origin: 'subagent' } }), true)
  assert.equal(bridge.isSubagent(''), false)
})

check('工具：子智能体看不到跨机工具（when=false）', () => {
  const defs = []
  const opts = []
  const ctx = { tools: { register: (definition, options) => { defs.push(definition); opts.push(options); return () => {} } } }
  const bridge = {
    ctx,
    config: {},
    isSubagent: (id) => id === 'sub-agent',
    noteToolSession() {},
    sendFromTool: async () => ({ messageId: 'm', to: 'n/x' }),
    waitForAck: async () => ({ status: 'accepted', body: {} }),
  }
  registerTools(bridge)
  const names = defs.map((d) => d.name)
  for (const name of ['remote_agents', 'remote_send', 'remote_reply', 'remote_wait', 'remote_status', 'remote_spawn_session', 'board_list', 'board_get', 'board_create', 'board_update', 'board_delete', 'wake_arm', 'wake_disarm', 'wake_status']) {
    assert.ok(names.includes(name), `缺少工具 ${name}`)
  }
  defs.forEach((definition, index) => {
    const when = opts[index]?.when
    assert.equal(typeof when, 'function', `${definition.name} 应带 when 条件`)
    assert.equal(when({ agent: { id: 'sub-agent' } }), false, `${definition.name} 在子智能体里应不可见`)
    assert.equal(when({ agent: { id: 'main-session' } }), true, `${definition.name} 在主会话应可见`)
  })
})

check('BoardStore：增删改查、rev 冲突与落盘恢复', () => {
  const file = join(mkdtempSync(join(tmpdir(), 'board-')), 'board.json')
  const store = new BoardStore({ file, policyWriters: ['node-a'] })
  store.load()
  const id = makeBoardId('task')
  const base = { id, kind: 'task', title: '做一件事', body: '正文', status: 'todo', rev: 1, updatedBy: 'node-a', updatedAt: new Date().toISOString() }
  assert.equal(store.apply(base).ok, true)
  assert.equal(store.list().length, 1)
  assert.equal(store.get(id).title, '做一件事')
  // 旧 rev 被拒
  assert.equal(store.apply({ ...base, title: '旧版本', rev: 1 }).ok, false)
  // 新 rev 接受
  assert.equal(store.apply({ ...base, title: '新版本', rev: 2 }).ok, true)
  // 落盘恢复
  const again = new BoardStore({ file, policyWriters: ['node-a'] })
  again.load()
  assert.equal(again.get(id).title, '新版本')
  // 删除写墓碑
  assert.equal(again.remove(id, 'node-a').ok, true)
  assert.equal(again.get(id), undefined)
})

check('BoardStore：policy 只有授权节点能写', () => {
  const file = join(mkdtempSync(join(tmpdir(), 'board-')), 'board.json')
  const store = new BoardStore({ file, policyWriters: ['node-a'] })
  store.load()
  const policy = { id: 'policy-x', kind: 'policy', title: '规范', body: '...', rev: 1, updatedBy: 'node-b', updatedAt: new Date().toISOString() }
  const denied = store.apply(policy)
  assert.equal(denied.ok, false)
  assert.match(denied.reason, /policy-write-forbidden/)
  assert.equal(store.apply({ ...policy, updatedBy: 'node-a' }).ok, true)
})

check('WakeupStore：扳机落盘、读回与删除', () => {
  const file = join(mkdtempSync(join(tmpdir(), 'wake-')), 'wakeups.json')
  const store = new WakeupStore({ file })
  store.load()
  store.set({ sessionId: 's1', intervalMin: 30, to: 'node-b/boss', note: '问问', armedAt: 1000 })
  assert.equal(store.get('s1').intervalMin, 30)
  const again = new WakeupStore({ file })
  again.load()
  assert.equal(again.get('s1').to, 'node-b/boss')
  assert.equal(again.list().length, 1)
  assert.equal(again.remove('s1'), true)
  assert.equal(again.get('s1'), undefined)
})

check('Bridge：空闲唤醒扳机 arm / status / disarm', () => {
  const dir = mkdtempSync(join(tmpdir(), 'wake-'))
  const bridge = new Bridge({}, { version: 'test', profile: 'web' })
  bridge.wakeups = new WakeupStore({ file: join(dir, 'wakeups.json') })
  bridge.wakeups.load()
  assert.equal(bridge.wakeStatus('s1').armed, false)
  const record = bridge.armWake('s1', { minutes: 15, to: 'node-b/boss', note: '问问' })
  assert.equal(record.intervalMin, 15)
  assert.equal(record.to, 'node-b/boss')
  assert.equal(bridge.wakeStatus('s1').armed, true)
  assert.equal(bridge.disarmWake('s1'), true)
  assert.equal(bridge.disarmWake('s1'), false)
  assert.equal(bridge.wakeStatus('s1').armed, false)
  assert.throws(() => bridge.armWake('s1', { minutes: 0 }), /minutes/)
})

check('Bridge：到点且会话空闲才自动唤醒（忙时跳过）', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'wake-'))
  const bridge = new Bridge({}, { version: 'test', profile: 'web' })
  bridge.wakeups = new WakeupStore({ file: join(dir, 'wakeups.json') })
  bridge.wakeups.load()
  const calls = []
  const agent = { id: 'session-w', status: 'idle', followup: (message) => { calls.push(message) }, session: { id: 'session-w' } }
  bridge.ctx.agents = { get: (id) => (id === 'session-w' ? agent : undefined) }
  bridge.ctx.sessions = { flush: async () => true, get: () => undefined }
  bridge.armWake('session-w', { minutes: 30, to: 'node-b/boss', note: '问问有没有新任务' })
  const t0 = Date.now()
  await bridge.tickWakeups(t0)
  assert.equal(calls.length, 0, '未到点不应触发')
  await bridge.tickWakeups(t0 + 31 * 60 * 1000)
  assert.equal(calls.length, 1, '到点且空闲应唤起')
  const text = calls[0].content[0].text
  assert.match(text, /空闲自动唤醒/)
  assert.match(text, /node-b\/boss/)
  assert.match(text, /问问有没有新任务/)
  assert.equal(calls[0].source.kind, 'mqtt-bridge-wakeup')
  // 忙时不打断
  agent.status = 'running'
  await bridge.tickWakeups(t0 + 62 * 60 * 1000)
  assert.equal(calls.length, 1, '会话忙时不应唤起')
  // 空闲后补上
  agent.status = 'idle'
  await bridge.tickWakeups(t0 + 63 * 60 * 1000)
  assert.equal(calls.length, 2, '空闲后应补上这次提醒')
  // 关闭后不再提醒
  bridge.disarmWake('session-w')
  await bridge.tickWakeups(t0 + 200 * 60 * 1000)
  assert.equal(calls.length, 2)
})

check('工具：wake_arm / wake_status / wake_disarm', async () => {
  const defs = []
  const ctx = { tools: { register: (d) => { defs.push(d); return () => {} } } }
  let armed = false
  const bridge = {
    ctx,
    config: {},
    isSubagent: () => false,
    noteToolSession() {},
    armWake: () => { armed = true; return { sessionId: 's1', intervalMin: 30 } },
    wakeStatus: () => ({ armed }),
    disarmWake: () => { const was = armed; armed = false; return was },
  }
  registerTools(bridge)
  const arm = defs.find((d) => d.name === 'wake_arm')
  const status = defs.find((d) => d.name === 'wake_status')
  const disarm = defs.find((d) => d.name === 'wake_disarm')
  assert.ok(arm && status && disarm, '三个 wake 工具应已注册')
  await arm.execute({ minutes: 30 }, { agent: { id: 's1' } })
  const s1 = await status.execute({}, { agent: { id: 's1' } })
  assert.match(s1.text, /"armed": true/)
  await disarm.execute({}, { agent: { id: 's1' } })
  const s2 = await status.execute({}, { agent: { id: 's1' } })
  assert.match(s2.text, /"armed": false/)
})

// 顺序执行所有 check（包括 async）：每个都 await 完再跑下一个，失败也能被收集。
for (const { name, fn } of tests) {
  try {
    await fn()
    results.push({ name, ok: true })
    console.log(`PASS  ${name}`)
  } catch (error) {
    results.push({ name, ok: false, detail: String(error?.message || error) })
    console.log(`FAIL  ${name}: ${String(error?.message || error)}`)
  }
}

const failed = results.filter((item) => !item.ok)
console.log(`\n=== ${results.length - failed.length}/${results.length} passed`)
process.exit(failed.length === 0 ? 0 : 1)
