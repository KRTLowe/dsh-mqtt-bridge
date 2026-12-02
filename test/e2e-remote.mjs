/**
 * 端到端：扮演一个「远端节点」给本机插件投递 prompt，验证
 * 收件 → 唤醒(或新建会话) → 回执 accepted → 回合结束 → done + answer。
 *
 * 用法：node test/e2e-remote.mjs <targetAlias> [text]
 */
import { readFileSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import { MqttConnection } from '../lib/mqtt.js'

const creds = JSON.parse(readFileSync(new URL('../.dev/broker-accounts.json', import.meta.url), 'utf8'))
const url = creds.url
const me = 'node-b'
const targetNode = 'node-a'
const targetAlias = process.argv[2] || 'probe'
const text = process.argv[3] || '这是来自远端节点的 E2E 测试，请回一句「远端测试通过」并说明你收到的消息 id。'
const id = randomUUID()
const correlationId = randomUUID()
const topic = `dsh/v1/${targetNode}/inbox/${targetAlias}`

const client = new MqttConnection({
  url, clientId: `dsh-${me}-e2e-${Date.now()}`, username: me, password: creds.accounts[me],
  keepaliveSec: 30, cleanStart: true,
})
const events = []
let answer = null
let done = null
let accepted = null
const deadline = Date.now() + 170000

function finish(code) {
  console.log(JSON.stringify({ id, correlationId, accepted, done, answer, events }, null, 2))
  client.stop()
  process.exit(code)
}

client.on('connected', async () => {
  await client.subscribe({ [`dsh/v1/${me}/inbox/#`]: 1, [`dsh/v1/${me}/receipt/#`]: 1 })
  const envelope = {
    v: 1, id, ts: new Date().toISOString(), type: 'prompt',
    from: { node: me, alias: 'theo', session: 'remote-session' },
    to: { kind: 'alias', node: targetNode, name: targetAlias },
    mode: 'queue', expectReply: true,
    replyTo: `dsh/v1/${me}/inbox/theo`,
    correlationId, hops: 1, maxHops: 3,
    body: { text },
  }
  await client.publish(topic, JSON.stringify(envelope), { qos: 1 })
  console.log(`sent ${id} → ${topic}`)
})

client.on('message', ({ topic: messageTopic, payload }) => {
  let parsed
  try {
    parsed = JSON.parse(payload.toString('utf8'))
  } catch {
    return
  }
  const body = (() => {
    try {
      return JSON.parse(parsed?.body?.text || '{}')
    } catch {
      return {}
    }
  })()
  if (messageTopic.includes('/receipt/')) {
    events.push({ at: Date.now(), kind: 'receipt', status: body.status })
    if (body.status === 'accepted') accepted = body
    if (body.status === 'rejected') {
      console.log('REJECTED:', JSON.stringify(body))
      finish(1)
    }
    if (body.status === 'done') done = body
  }
  if (parsed?.type === 'answer') {
    answer = { text: parsed.body?.text, from: parsed.from, at: new Date().toISOString() }
    console.log('ANSWER RECEIVED')
  }
})

const poll = setInterval(() => {
  if (answer && done) return finish(0)
  if (Date.now() > deadline) {
    console.log('TIMEOUT')
    finish(2)
  }
}, 500)
poll.unref?.()

client.on('error', (error) => console.log('mqtt error:', String(error?.message || error)))
client.start()
