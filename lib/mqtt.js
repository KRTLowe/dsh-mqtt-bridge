/**
 * 极简 MQTT 5 客户端（零依赖）。
 *
 * 只实现本插件需要的那部分：CONNECT/CONNACK、SUBSCRIBE/SUBACK、PUBLISH/PUBACK、
 * PINGREQ/PINGRESP、DISCONNECT，QoS 0/1，retained，遗嘱（LWT），
 * 以及会话过期、消息过期两个关键属性。
 *
 * 为什么不引 mqtt 包：本插件要装到多台机器上，零依赖意味着「拷一个目录就能跑」，
 * 不需要在每台上 npm install，也不会和宿主的依赖版本打架。
 *
 * 传输只用 node:net / node:tls，TLS 走系统根证书（Let's Encrypt）或指定 CA。
 */
import net from 'node:net'
import tls from 'node:tls'
import { readFileSync } from 'node:fs'
import { EventEmitter } from 'node:events'

/** 包类型。 */
const PACKET = {
  CONNECT: 1,
  CONNACK: 2,
  PUBLISH: 3,
  PUBACK: 4,
  SUBSCRIBE: 8,
  SUBACK: 9,
  PINGREQ: 12,
  PINGRESP: 13,
  DISCONNECT: 14,
}

/** MQTT 5 CONNACK 原因码 → 人话。 */
const CONNACK_REASONS = {
  0x00: 'accepted',
  0x80: 'unspecified-error',
  0x81: 'malformed-packet',
  0x82: 'protocol-error',
  0x83: 'implementation-specific-error',
  0x84: 'unsupported-protocol-version',
  0x85: 'client-id-not-valid',
  0x86: 'bad-username-or-password',
  0x87: 'not-authorized',
  0x88: 'server-unavailable',
  0x89: 'server-busy',
  0x8A: 'banned',
  0x8C: 'bad-authentication-method',
  0x90: 'topic-name-invalid',
  0x95: 'packet-too-large',
  0x97: 'quota-exceeded',
  0x99: 'payload-format-invalid',
  0x9A: 'retain-not-supported',
  0x9B: 'qos-not-supported',
  0x9C: 'use-another-server',
  0x9D: 'server-moved',
  0x9E: 'connection-rate-exceeded',
  0x9F: 'maximum-connect-time',
}

/** 属性标识。 */
const PROP = {
  PAYLOAD_FORMAT: 0x01,
  MESSAGE_EXPIRY: 0x02,
  SESSION_EXPIRY: 0x11,
  RECEIVE_MAXIMUM: 0x21,
  TOPIC_ALIAS_MAXIMUM: 0x22,
  MAXIMUM_PACKET_SIZE: 0x27,
  REASON_STRING: 0x1f,
  USER_PROPERTY: 0x26,
}

/** 编码剩余长度（varint）。 */
function encodeLength(length) {
  const out = []
  let value = length
  do {
    let byte = value % 128
    value = Math.floor(value / 128)
    if (value > 0) byte |= 0x80
    out.push(byte)
  } while (value > 0)
  return Buffer.from(out)
}

/** 编码 MQTT UTF-8 字符串（u16 长度前缀）。 */
function encodeString(value) {
  const body = Buffer.from(String(value), 'utf8')
  const head = Buffer.allocUnsafe(2)
  head.writeUInt16BE(body.length, 0)
  return Buffer.concat([head, body])
}

/** 编码二进制（同样 u16 长度前缀）。 */
function encodeBinary(value) {
  const body = Buffer.isBuffer(value) ? value : Buffer.from(String(value), 'utf8')
  const head = Buffer.allocUnsafe(2)
  head.writeUInt16BE(body.length, 0)
  return Buffer.concat([head, body])
}

/** 编码一个 u32 属性。 */
function propU32(id, value) {
  const buf = Buffer.allocUnsafe(5)
  buf[0] = id
  buf.writeUInt32BE(value >>> 0, 1)
  return buf
}

/** 编码一个 u16 属性。 */
function propU16(id, value) {
  const buf = Buffer.allocUnsafe(3)
  buf[0] = id
  buf.writeUInt16BE(value & 0xffff, 1)
  return buf
}

/** 编码一个字符串属性。 */
function propString(id, value) {
  return Buffer.concat([Buffer.from([id]), encodeString(value)])
}

/** 拼属性块（varint 前缀长度；注意 MQTT5 属性长度是 varint，不是 u16）。 */
function encodeProperties(parts) {
  const body = Buffer.concat(parts)
  return Buffer.concat([encodeLength(body.length), body])
}

/**
 * 从 buffer 的指定位置解一个 UTF-8 字符串。
 * @returns {[string, number]} 值和新的偏移
 */
function readString(buf, offset) {
  const length = buf.readUInt16BE(offset)
  const start = offset + 2
  return [buf.toString('utf8', start, start + length), start + length]
}

/**
 * 跳过属性块，只取我们关心的几个属性。
 * @param {Buffer} buf
 * @param {number} offset
 * @returns {[Record<string, unknown>, number]} 属性与新的偏移
 */
function readProperties(buf, offset) {
  const length = readVarintAt(buf, offset)
  const end = length.offset + length.value
  if (length.value === 0) return [{}, length.offset]
  const props = {}
  let i = length.offset
  while (i < end) {
    const id = buf[i]
    i += 1
    switch (id) {
      case PROP.PAYLOAD_FORMAT:
      case 0x17: // request problem information
        props[id] = buf[i]
        i += 1
        break
      case PROP.MESSAGE_EXPIRY:
      case PROP.SESSION_EXPIRY:
      case PROP.MAXIMUM_PACKET_SIZE:
        props[id] = buf.readUInt32BE(i)
        i += 4
        break
      case PROP.RECEIVE_MAXIMUM:
      case PROP.TOPIC_ALIAS_MAXIMUM:
        props[id] = buf.readUInt16BE(i)
        i += 2
        break
      case PROP.REASON_STRING:
      case 0x15: { // response topic
        const [text, next] = readString(buf, i)
        props[id] = text
        i = next
        break
      }
      case PROP.USER_PROPERTY: {
        const [key, afterKey] = readString(buf, i)
        const [value, afterValue] = readString(buf, afterKey)
        props[PROP.USER_PROPERTY] = props[PROP.USER_PROPERTY] || []
        props[PROP.USER_PROPERTY].push([key, value])
        i = afterValue
        break
      }
      case 0x08: // assigned client identifier
        {
          const [text, next] = readString(buf, i)
          props[id] = text
          i = next
        }
        break
      default:
        // 未知属性：无法安全跳过，只能放弃剩余部分。
        return [props, end]
    }
  }
  return [props, end]
}

/** 读 varint（剩余长度/属性长度）。 */
function readVarintAt(buf, offset) {
  let multiplier = 1
  let value = 0
  let i = offset
  for (;;) {
    if (i >= buf.length) throw new Error('mqtt: truncated varint')
    const byte = buf[i]
    i += 1
    value += (byte & 0x7f) * multiplier
    if ((byte & 0x80) === 0) break
    multiplier *= 128
    if (multiplier > 128 * 128 * 128) throw new Error('mqtt: malformed varint')
  }
  return { value, offset: i }
}

/** 组一个完整包：固定头 + 剩余长度 + 载荷。 */
function frame(firstByte, payload) {
  return Buffer.concat([Buffer.from([firstByte]), encodeLength(payload.length), payload])
}

/**
 * 一个 MQTT 5 连接。负责重连、订阅恢复、keepalive 与消息分发。
 *
 * 事件：
 *   - `connected`  { sessionPresent, reasonCode }  连接成功
 *   - `disconnected` { reason }                    连接断开（含重连等待）
 *   - `message`    { topic, payload, retain }      收到消息
 *   - `error`      Error                           不可恢复或连接期错误（仅日志用）
 *   - `log`        { level, message }              诊断
 */
export class MqttConnection extends EventEmitter {
  /**
   * @param {object} options 连接选项
   * @param {string} options.url 形如 mqtt://host:1883 或 mqtts://host:8883
   * @param {string} options.clientId 客户端标识（本插件用 dsh-<nodeId>，固定不变）
   * @param {string} [options.username]
   * @param {string} [options.password]
   * @param {number} [options.keepaliveSec]
   * @param {boolean} [options.cleanStart]
   * @param {number} [options.sessionExpirySec]
   * @param {{topic:string,payload:string,qos?:number,retain?:boolean,messageExpirySec?:number}} [options.will]
   * @param {{verify?:string,caFile?:string,serverName?:string}} [options.tls]
   * @param {number} [options.reconnectMinMs]
   * @param {number} [options.reconnectMaxMs]
   */
  constructor(options) {
    super()
    this.options = {
      keepaliveSec: 30,
      cleanStart: false,
      sessionExpirySec: 86400,
      reconnectMinMs: 1000,
      reconnectMaxMs: 30000,
      tls: { verify: 'system' },
      ...options,
    }
    this.state = 'idle'
    this.socket = null
    this.buffer = Buffer.alloc(0)
    this.packetId = 0
    this.pending = new Map()
    this.subscriptions = new Map()
    /** 已被 SUBACK 确认的过滤器；用于发现「连着但订阅丢了」。 */
    this.confirmedSubs = new Set()
    /** 上次补订阅的时间与在途标记，避免失败时每拍重试。 */
    this.lastResubscribeAt = 0
    this.resubscribing = false
    this.pingTimer = null
    this.pongDeadline = 0
    this.reconnectTimer = null
    this.reconnectAttempts = 0
    this.stopped = true
    /** 最近一次错误，供 UI 展示。 */
    this.lastError = null
    /** CONNACK 原因码文本。 */
    this.lastReason = null
  }

  /** 诊断日志。 */
  log(level, message) {
    this.emit('log', { level, message })
  }

  /** 建立连接并进入自动重连循环。 */
  start() {
    if (!this.stopped) return
    this.stopped = false
    this.connectOnce()
  }

  /** 断开并停止重连。 */
  stop() {
    this.stopped = true
    this.clearTimers()
    const socket = this.socket
    this.socket = null
    if (socket) {
      try {
        if (this.state === 'connected') {
          socket.write(frame(0xe0, Buffer.from([0x00, 0x00])))
          socket.end()
        } else {
          socket.destroy()
        }
      } catch {
        /* 忽略关闭期错误 */
      }
    }
    this.setState('stopped')
  }

  /** 当前状态快照，供面板显示。 */
  snapshot() {
    return {
      state: this.state,
      url: this.options.url,
      clientId: this.options.clientId,
      lastError: this.lastError,
      lastReason: this.lastReason,
      reconnectAttempts: this.reconnectAttempts,
      subscriptions: [...this.subscriptions.keys()],
    }
  }

  /** 更新状态并广播。 */
  setState(next, detail) {
    if (this.state === next && detail === undefined) return
    this.state = next
    this.emit('state', { state: next, ...(detail ? { detail } : {}) })
  }

  /** 清掉 keepalive 与重连定时器。 */
  clearTimers() {
    if (this.pingTimer) {
      clearInterval(this.pingTimer)
      this.pingTimer = null
    }
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer)
      this.reconnectTimer = null
    }
  }

  /** 解析 URL 里的 host/port/协议。 */
  endpoint() {
    const url = new URL(this.options.url)
    const secure = url.protocol === 'mqtts:' || url.protocol === 'ssl:'
    const port = Number(url.port || (secure ? 8883 : 1883))
    return { secure, host: url.hostname, port }
  }

  /** 发起一次连接尝试。 */
  connectOnce() {
    if (this.stopped) return
    const { secure, host, port } = this.endpoint()
    this.setState('connecting')
    const onConnect = () => {
      this.buffer = Buffer.alloc(0)
      try {
        this.sendConnect()
      } catch (error) {
        this.fail(error)
      }
    }
    let socket
    try {
      if (secure) {
        const options = {
          host,
          port,
          servername: this.options.tls?.serverName || host,
          rejectUnauthorized: (this.options.tls?.verify || 'system') !== 'insecure',
        }
        if (this.options.tls?.caFile) {
          // 延迟读取，避免启动期同步 IO 失败挡住插件加载。
          options.ca = readFileSync(this.options.tls.caFile)
        }
        socket = tls.connect(options, onConnect)
      } else {
        socket = net.connect({ host, port }, onConnect)
      }
    } catch (error) {
      this.fail(error)
      return
    }
    this.socket = socket
    socket.setNoDelay(true)
    socket.on('data', (chunk) => this.onData(chunk))
    socket.on('error', (error) => {
      this.lastError = String(error?.message || error)
      this.emit('error', error)
    })
    socket.on('close', () => {
      if (this.socket !== socket) return
      this.socket = null
      this.clearTimers()
      for (const [, entry] of this.pending) entry.reject(new Error('mqtt: connection closed'))
      this.pending.clear()
      if (this.stopped) return
      this.setState('reconnecting')
      this.emit('disconnected', { reason: this.lastError || 'closed' })
      this.scheduleReconnect()
    })
  }

  /** 指数退避重连。 */
  scheduleReconnect() {
    if (this.stopped || this.reconnectTimer) return
    const base = Math.min(
      this.options.reconnectMaxMs,
      this.options.reconnectMinMs * 2 ** Math.min(this.reconnectAttempts, 5),
    )
    const delay = Math.round(base * (0.75 + Math.random() * 0.5))
    this.reconnectAttempts += 1
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null
      this.connectOnce()
    }, delay)
    this.log('info', `mqtt: reconnect in ${delay}ms (attempt ${this.reconnectAttempts})`)
  }

  /** 把协议错误交给上层并断开。 */
  fail(error) {
    this.lastError = String(error?.message || error)
    this.emit('error', error)
    const socket = this.socket
    this.socket = null
    if (socket) socket.destroy()
    if (!this.stopped) {
      this.setState('reconnecting')
      this.scheduleReconnect()
    }
  }

  /** 组 CONNECT 包。 */
  sendConnect() {
    const flags =
      (this.options.username !== undefined ? 0x80 : 0)
      | (this.options.password !== undefined ? 0x40 : 0)
      | (this.options.will ? 0x04 | ((this.options.will.qos ?? 1) << 3) | (this.options.will.retain ? 0x20 : 0) : 0)
      | (this.options.cleanStart ? 0x02 : 0)
    const parts = [
      encodeString('MQTT'),
      Buffer.from([0x05, flags]),
      (() => {
        const head = Buffer.allocUnsafe(2)
        head.writeUInt16BE(this.options.keepaliveSec, 0)
        return head
      })(),
    ]
    const props = []
    if (this.options.sessionExpirySec > 0) props.push(propU32(PROP.SESSION_EXPIRY, this.options.sessionExpirySec))
    props.push(propU16(PROP.RECEIVE_MAXIMUM, 32))
    parts.push(encodeProperties(props))
    parts.push(encodeString(this.options.clientId))
    if (this.options.will) {
      const willProps = []
      if (this.options.will.messageExpirySec) {
        willProps.push(propU32(PROP.MESSAGE_EXPIRY, this.options.will.messageExpirySec))
      }
      parts.push(encodeProperties(willProps))
      parts.push(encodeString(this.options.will.topic))
      parts.push(encodeBinary(this.options.will.payload))
    }
    if (this.options.username !== undefined) parts.push(encodeString(this.options.username))
    if (this.options.password !== undefined) parts.push(encodeBinary(this.options.password))
    this.socket.write(frame(PACKET.CONNECT << 4, Buffer.concat(parts)))
  }

  /**
   * 取可用 socket；state 声称已连接但 socket 已空时判定为断线并进入重连。
   * @returns {import('node:net').Socket}
   */
  requireSocket() {
    if (this.state !== 'connected') throw new Error(`mqtt: not connected (${this.state})`)
    if (!this.socket) {
      const error = new Error('mqtt: connection lost (socket missing)')
      this.fail(error)
      throw error
    }
    return this.socket
  }

  /** 订阅，连接断开后自动恢复。 */
  subscribe(filters) {
    for (const [topic, qos] of Object.entries(filters)) this.subscriptions.set(topic, qos ?? 1)
    if (this.state !== 'connected') return Promise.resolve()
    return this.sendSubscribe(Object.entries(filters))
  }

  /** 发 SUBSCRIBE 并等 SUBACK。 */
  sendSubscribe(entries) {
    const id = this.nextPacketId()
    const parts = [Buffer.from([id >> 8, id & 0xff]), encodeProperties([])]
    for (const [topic, qos] of entries) {
      parts.push(encodeString(topic))
      parts.push(Buffer.from([qos ?? 1]))
    }
    const payload = Buffer.concat(parts)
    const filters = entries.map(([topic]) => topic)
    const promise = new Promise((resolve, reject) => {
      // SUBACK 可能永远不来（broker 刚重启、包被吞掉）。没有超时的话这个 promise
      // 会永久挂起，调用方的 catch 永远不触发——实测出现过「连着但订阅数为 0」。
      const timer = setTimeout(() => {
        if (!this.pending.has(id)) return
        this.pending.delete(id)
        reject(new Error('mqtt: suback timeout'))
      }, 10000)
      if (typeof timer.unref === 'function') timer.unref()
      this.pending.set(id, { kind: 'suback', filters, timer, resolve, reject })
    })
    this.requireSocket().write(frame(PACKET.SUBSCRIBE << 4 | 0x02, payload))
    return promise
  }

  /**
   * 补齐还没被 SUBACK 确认的订阅。
   * @returns {Promise<void>}
   */
  async ensureSubscriptions() {
    if (this.state !== 'connected') return
    const missing = [...this.subscriptions.entries()].filter(([topic]) => !this.confirmedSubs.has(topic))
    if (missing.length === 0) return
    await this.sendSubscribe(missing)
  }

  /**
   * 发布一条消息。
   * @param {string} topic 主题
   * @param {string|Buffer} payload 载荷
   * @param {{qos?:number,retain?:boolean,messageExpirySec?:number}} [options]
   * @returns {Promise<void>} QoS1 时在 PUBACK 后完成
   */
  publish(topic, payload, options = {}) {
    const qos = options.qos ?? 1
    const body = Buffer.isBuffer(payload) ? payload : Buffer.from(String(payload), 'utf8')
    if (this.state !== 'connected') {
      return Promise.reject(new Error(`mqtt: not connected (${this.state})`))
    }
    const firstByte = (PACKET.PUBLISH << 4)
      | (options.retain ? 0x01 : 0)
      | ((qos & 0x03) << 1)
    const parts = [encodeString(topic)]
    let id
    if (qos > 0) {
      id = this.nextPacketId()
      const idBuf = Buffer.allocUnsafe(2)
      idBuf.writeUInt16BE(id, 0)
      parts.push(idBuf)
    }
    const props = []
    if (options.messageExpirySec) props.push(propU32(PROP.MESSAGE_EXPIRY, options.messageExpirySec))
    parts.push(encodeProperties(props))
    parts.push(body)
    const packet = frame(firstByte, Buffer.concat(parts))
    const socket = this.requireSocket()
    if (qos === 0) {
      socket.write(packet)
      return Promise.resolve()
    }
    const promise = new Promise((resolve, reject) => {
      this.pending.set(id, { kind: 'puback', resolve, reject })
    })
    socket.write(packet)
    return promise
  }

  /** 下一个包标识（1..65535 循环）。 */
  nextPacketId() {
    this.packetId = (this.packetId % 65535) + 1
    return this.packetId
  }

  /** 数据到达：攒够一个完整包就分发。 */
  onData(chunk) {
    this.buffer = this.buffer.length === 0 ? chunk : Buffer.concat([this.buffer, chunk])
    for (;;) {
      if (this.buffer.length < 2) return
      const { value: remaining, offset } = readVarintAt(this.buffer, 1)
      const total = offset + remaining
      if (this.buffer.length < total) return
      const firstByte = this.buffer[0]
      const packet = this.buffer.subarray(offset, total)
      this.buffer = this.buffer.subarray(total)
      try {
        this.dispatch(firstByte, packet)
      } catch (error) {
        this.log('error', `mqtt: dispatch failed: ${String(error?.message || error)}`)
      }
    }
  }

  /** 按类型分发一个已完整的包。 */
  dispatch(firstByte, slice) {
    const type = firstByte >> 4
    switch (type) {
      case PACKET.CONNACK: {
        const sessionPresent = (slice[0] & 0x01) === 1
        const code = slice[1]
        this.lastReason = CONNACK_REASONS[code] || `0x${code.toString(16)}`
        if (code !== 0) {
          this.lastError = `connection refused: ${this.lastReason}`
          this.fail(new Error(this.lastError))
          return
        }
        this.reconnectAttempts = 0
        this.lastError = null
        this.setState('connected', { sessionPresent })
        this.confirmedSubs.clear()
        this.startKeepalive()
        // 恢复订阅（持久会话下 broker 已保留，重复订阅无害）。
        if (this.subscriptions.size > 0) {
          this.sendSubscribe([...this.subscriptions.entries()]).catch((error) => {
            this.log('error', `mqtt: resubscribe failed: ${String(error?.message || error)}`)
          })
        }
        this.emit('connected', { sessionPresent, reason: this.lastReason })
        return
      }
      case PACKET.PUBLISH: {
        const flags = firstByte & 0x0f
        const qos = (flags >> 1) & 0x03
        const retain = (flags & 0x01) === 1
        const [topic, afterTopic] = readString(slice, 0)
        let offset = afterTopic
        let packetId
        if (qos > 0) {
          packetId = slice.readUInt16BE(offset)
          offset += 2
        }
        const [, afterProps] = readProperties(slice, offset)
        const payload = slice.subarray(afterProps)
        if (qos === 1 && packetId !== undefined) {
          const ack = Buffer.allocUnsafe(2)
          ack.writeUInt16BE(packetId, 0)
          this.socket.write(frame(PACKET.PUBACK << 4, Buffer.concat([ack, Buffer.from([0x00, 0x00])])))
        }
        this.emit('message', { topic, payload, retain })
        return
      }
      case PACKET.PUBACK: {
        const id = slice.readUInt16BE(0)
        const entry = this.pending.get(id)
        if (entry?.kind === 'puback') {
          this.pending.delete(id)
          entry.resolve()
        }
        return
      }
      case PACKET.SUBACK: {
        const id = slice.readUInt16BE(0)
        const [props, afterProps] = readProperties(slice, 2)
        const codes = [...slice.subarray(afterProps)]
        const entry = this.pending.get(id)
        if (entry?.kind === 'suback') {
          this.pending.delete(id)
          if (entry.timer) clearTimeout(entry.timer)
          if (!codes.some((code) => code >= 0x80)) {
            for (const filter of entry.filters || []) this.confirmedSubs.add(filter)
          }
          if (codes.some((code) => code >= 0x80)) {
            entry.reject(new Error(`subscription rejected: ${codes.map((c) => `0x${c.toString(16)}`).join(',')}`))
          } else {
            entry.resolve()
          }
        }
        void props
        return
      }
      case PACKET.PINGRESP:
        this.pongDeadline = 0
        return
      case PACKET.DISCONNECT: {
        const code = slice.length > 0 ? slice[0] : 0
        const reason = `server disconnect: 0x${code.toString(16)}`
        this.log('warn', reason)
        // 关键：必须走 fail() 进入重连。早期只把 socket 置空，state 仍留在 'connected'，
        // 于是 publish 一直对着 null 写、keepalive 一直跳过，连接永久假死（实测卡了 69 分钟）。
        this.fail(new Error(reason))
        return
      }
      default:
        this.log('debug', `mqtt: ignored packet type ${type}`)
    }
  }

  /** 启动 keepalive 心跳：半个周期发 PINGREQ，超一个周期没 PINGRESP 就当断线。 */
  startKeepalive() {
    this.clearTimers()
    // 重连后必须清掉上一次连接遗留的 pongDeadline：
    // 否则第一个心跳拍子就会判定「keepalive timeout」，失败→重连→再失败，形成 15 秒一次的抖动循环。
    this.pongDeadline = 0
    const interval = Math.max(5000, Math.floor((this.options.keepaliveSec * 1000) / 2))
    this.pingTimer = setInterval(() => {
      if (this.state !== 'connected') return
      if (!this.socket) {
        this.fail(new Error('mqtt: connection lost (socket missing)'))
        return
      }
      const now = Date.now()
      // 订阅自愈：连着但 broker 上没有订阅（例如 broker 重启后 SUBACK 丢了）时补发。
      if (this.subscriptions.size > this.confirmedSubs.size
        && !this.resubscribing
        && now - this.lastResubscribeAt > 60_000) {
        this.lastResubscribeAt = now
        this.resubscribing = true
        this.ensureSubscriptions()
          .catch((error) => {
            this.log('warn', `resubscribe failed: ${String(error?.message || error)}`)
          })
          .finally(() => { this.resubscribing = false })
      }
      if (this.pongDeadline !== 0 && now > this.pongDeadline) {
        this.lastError = 'keepalive timeout'
        this.fail(new Error('mqtt: keepalive timeout'))
        return
      }
      this.pongDeadline = now + this.options.keepaliveSec * 1000
      try {
        this.socket.write(frame(PACKET.PINGREQ << 4, Buffer.alloc(0)))
      } catch (error) {
        this.fail(error)
      }
    }, interval)
    if (typeof this.pingTimer.unref === 'function') this.pingTimer.unref()
  }
}
