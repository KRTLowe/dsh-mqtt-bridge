/**
 * MQTT 客户端冒烟测试：连 broker、订阅、发布、收到、LWT。
 * 用法：node test/mqtt-smoke.mjs
 */
import { existsSync, readFileSync } from 'node:fs'
import { MqttConnection } from '../lib/mqtt.js'

// 需要 .dev/broker-accounts.json（含 url 与 accounts），仓库里不含该文件，请自行准备。
const CREDS = new URL('./.dev/broker-accounts.json', import.meta.url).pathname
if (!existsSync(CREDS)) {
  console.log('跳过：需要 .dev/broker-accounts.json（{"url": "mqtts://…", "accounts": {"<user>": "<password>"}}）')
  process.exit(0)
}
const creds = JSON.parse(readFileSync(new URL('../.dev/broker-accounts.json', import.meta.url), 'utf8'))
const url = process.env.BROKER_URL || creds.url
const [me, other] = ['node-a', 'node-b']
const nodeId = process.env.NODE_ID || me
const password = creds.accounts[nodeId]

function waitFor(client, event, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timeout waiting ${event}`)), timeoutMs)
    client.once(event, (value) => { clearTimeout(timer); resolve(value) })
  })
}

const results = []
function check(name, ok, detail = '') {
  results.push({ name, ok, detail })
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${detail ? `  (${detail})` : ''}`)
}

const a = new MqttConnection({
  url, clientId: `dsh-${nodeId}-smoke`, username: nodeId, password,
  keepaliveSec: 10, cleanStart: true,
  will: { topic: `dsh/v1/${nodeId}/status`, payload: JSON.stringify({ online: false, smoke: true }), qos: 1, retain: true },
})
a.on('log', ({ level, message }) => { if (level !== 'debug') console.log(`[a:${level}]`, message) })

try {
  const connected = waitFor(a, 'connected')
  a.start()
  const conn = await connected
  check('CONNECT 成功', conn.reason === 'accepted', `sessionPresent=${conn.sessionPresent}`)

  await a.subscribe({ [`dsh/v1/${nodeId}/inbox/#`]: 1 })
  check('SUBSCRIBE 成功', true)

  const got = waitFor(a, 'message')
  const b = new MqttConnection({ url, clientId: `dsh-${other}-smoke`, username: other, password: creds.accounts[other], keepaliveSec: 10, cleanStart: true })
  const bConnected = waitFor(b, 'connected')
  b.start()
  await bConnected
  await b.publish(`dsh/v1/${nodeId}/inbox/lead`, JSON.stringify({ hello: 'from-b' }), { qos: 1 })
  const message = await got
  check('QoS1 收发', message.topic === `dsh/v1/${nodeId}/inbox/lead` && message.payload.toString().includes('from-b'), message.payload.toString())

  // 保留消息：B 往 status 发 retained，A 新订阅应立刻收到
  await b.publish(`dsh/v1/${other}/status`, JSON.stringify({ online: true, node: other }), { qos: 1, retain: true })
  const retained = new Promise((resolve, reject) => {
    const timer = setTimeout(() => { a.off('message', onMessage); reject(new Error('retained timeout')) }, 4000)
    function onMessage(message) {
      if (message.topic !== `dsh/v1/${other}/status`) return
      clearTimeout(timer)
      a.off('message', onMessage)
      resolve(message)
    }
    a.on('message', onMessage)
  })
  await a.subscribe({ 'dsh/v1/+/status': 1 })
  const statusMessage = await retained
  check('retained 状态可见', statusMessage.topic === `dsh/v1/${other}/status` && statusMessage.retain === true, `retain=${statusMessage.retain}`)

  // 越权：有的 broker 在 SUBACK 就拒（EMQX 0x87），有的放行但不下发（mosquitto）。两种都算通过。
  let leaked = false
  let subscribeRejected = false
  const leakListener = (message) => { if (message.topic === `dsh/v1/${other}/inbox/x`) leaked = true }
  a.on('message', leakListener)
  try {
    await a.subscribe({ [`dsh/v1/${other}/inbox/#`]: 1 })
  } catch {
    subscribeRejected = true
  }
  try {
    await b.publish(`dsh/v1/${other}/inbox/secret`, 'should-not-leak', { qos: 1 })
  } catch { /* 发布被拒也算拦截 */ }
  await new Promise((resolve) => setTimeout(resolve, 400))
  a.off('message', leakListener)
  check('ACL 拦截越权订阅', !leaked || subscribeRejected, subscribeRejected ? 'SUBACK denied' : 'no delivery')

  // 遗嘱：直接销毁 socket 模拟崩溃，B 应收到 online:false
  await b.subscribe({ 'dsh/v1/+/status': 1 })
  const willSeen = new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('timeout waiting will')), 6000)
    b.on('message', (message) => {
      if (message.payload.toString().includes('"online":false')) { clearTimeout(timer); resolve(message) }
    })
  })
  a.socket.destroy()
  a.stopped = true
  const will = await willSeen
  check('LWT 送达', will.payload.toString().includes('"online":false'), will.payload.toString().slice(0, 80))

  b.stop()
} catch (error) {
  console.error('EXCEPTION:', error)
  results.push({ name: 'exception', ok: false, detail: String(error?.message || error) })
}

a.stopped = true
a.stop()
const failed = results.filter((r) => !r.ok)
console.log(`\n=== ${results.length - failed.length}/${results.length} passed`)
process.exit(failed.length === 0 ? 0 : 1)
