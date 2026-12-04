/**
 * Host HTTP 接口：给配置面板与排障用。
 *
 * 全部 owner-only：非 owner 一律 403。密码永不回显。
 */
import { CONFIG_SPEC, DEFAULTS, configPath, saveConfig } from './config.js'

/** 写一个 JSON 响应。 */
function sendJson(res, status, body) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' })
  res.end(JSON.stringify(body))
}

/** 读请求体 JSON。 */
async function readJsonBody(req, limit = 1 << 20) {
  const chunks = []
  let size = 0
  for await (const chunk of req) {
    size += chunk.length
    if (size > limit) throw new Error('request body too large')
    chunks.push(chunk)
  }
  if (chunks.length === 0) return {}
  return JSON.parse(Buffer.concat(chunks).toString('utf8'))
}

/** 掩掉密码。 */
function maskConfig(value) {
  const { password, ...rest } = value
  return { ...rest, hasPassword: Boolean(password) }
}

/**
 * 注册面板用的路由。
 * @param {import('./bridge.js').Bridge} bridge
 * @returns {() => void} 卸载函数
 */
export function registerHttp(bridge) {
  const { ctx } = bridge
  if (!ctx.webServer || typeof ctx.webServer.register !== 'function') return () => {}
  const disposers = []
  const base = '/plugin/mqtt-bridge'

  /** 包一层 owner 校验。 */
  const route = (path, handler) => {
    disposers.push(ctx.webServer.register({
      kind: 'exact',
      auth: 'required',
      path,
      handler: async (req, res, peer) => {
        if (peer?.principal?.kind !== 'owner') {
          sendJson(res, 403, { ok: false, error: 'owner only' })
          return
        }
        try {
          await handler(req, res)
        } catch (error) {
          sendJson(res, 500, { ok: false, error: String(error?.message || error) })
        }
      },
    }))
  }

  route(`${base}/status`, async (req, res) => {
    sendJson(res, 200, { ok: true, ...bridge.statusSnapshot() })
  })

  route(`${base}/peers`, async (req, res) => {
    sendJson(res, 200, { ok: true, ...bridge.rosterSnapshot() })
  })

  route(`${base}/log`, async (req, res) => {
    const url = new URL(String(req.url || '/'), 'http://localhost')
    const limit = Math.min(Number(url.searchParams.get('limit') || 30), 200)
    sendJson(res, 200, { ok: true, items: bridge.ringLog.list(limit) })
  })

  route(`${base}/config`, async (req, res) => {
    if (req.method === 'GET') {
      sendJson(res, 200, {
        ok: true,
        path: configPath(),
        value: { ...maskConfig(bridge.config), hasPassword: bridge.hasPassword() },
        defaults: DEFAULTS,
        spec: CONFIG_SPEC,
        issues: bridge.configIssues,
      })
      return
    }
    if (req.method !== 'POST') {
      sendJson(res, 405, { ok: false, error: 'method not allowed' })
      return
    }
    let body
    try {
      body = await readJsonBody(req)
    } catch (error) {
      sendJson(res, 400, { ok: false, error: `bad json: ${String(error?.message || error)}` })
      return
    }
    const patch = body?.patch
    if (typeof patch !== 'object' || patch === null) {
      sendJson(res, 400, { ok: false, error: 'patch must be an object' })
      return
    }
    // 密码只走 /secret（凭据库），永不写进配置文件。
    const cleanPatch = { ...patch }
    delete cleanPatch.password
    // 展示字段，不是配置项（老版本面板会把它一起回传）。
    delete cleanPatch.hasPassword
    const saved = saveConfig(cleanPatch)
    if (!saved.ok) {
      sendJson(res, 400, { ok: false, error: saved.issues.join('; '), issues: saved.issues })
      return
    }
    bridge.reload('config saved from panel')
    sendJson(res, 200, { ok: true, value: maskConfig(saved.value), status: bridge.statusSnapshot() })
  })

  // 可绑定的会话列表（自动跟随的候选，面板下拉用）
  route(`${base}/sessions`, async (_req, res) => {
    sendJson(res, 200, { ok: true, value: bridge.listSessions(), auto: bridge.autoSessionId() })
  })

  route(`${base}/secret`, async (req, res) => {
    if (req.method === 'POST') {
      let body
      try {
        body = await readJsonBody(req)
      } catch (error) {
        sendJson(res, 400, { ok: false, error: `bad json: ${String(error?.message || error)}` })
        return
      }
      const password = String(body?.password || '')
      if (!password) {
        sendJson(res, 400, { ok: false, error: 'password is required' })
        return
      }
      try {
        await bridge.writeCredential(password)
        bridge.reload('password updated from panel')
        sendJson(res, 200, { ok: true, hasPassword: bridge.hasPassword(), status: bridge.statusSnapshot() })
      } catch (error) {
        sendJson(res, 500, { ok: false, error: String(error?.message || error) })
      }
      return
    }
    if (req.method === 'DELETE') {
      try {
        await bridge.clearCredential()
        bridge.reload('password cleared from panel')
        sendJson(res, 200, { ok: true, hasPassword: false, status: bridge.statusSnapshot() })
      } catch (error) {
        sendJson(res, 500, { ok: false, error: String(error?.message || error) })
      }
      return
    }
    sendJson(res, 405, { ok: false, error: 'method not allowed' })
  })

  // 共享板：任务 / 通知 / 制度
  route(`${base}/board`, async (req, res) => {
    if (req.method === 'GET') {
      sendJson(res, 200, {
        ok: true,
        stats: bridge.board?.stats() || null,
        entries: bridge.board?.list() || [],
      })
      return
    }
    if (req.method !== 'POST') {
      sendJson(res, 405, { ok: false, error: 'method not allowed' })
      return
    }
    let body
    try {
      body = await readJsonBody(req)
    } catch (error) {
      sendJson(res, 400, { ok: false, error: `bad json: ${String(error?.message || error)}` })
      return
    }
    try {
      const action = String(body?.action || '')
      if (action === 'create') {
        sendJson(res, 200, { ok: true, entry: await bridge.boardCreate(body?.entry || body) })
        return
      }
      if (action === 'update') {
        const id = String(body?.id || '')
        sendJson(res, 200, { ok: true, entry: await bridge.boardUpdate(id, body?.patch || {}) })
        return
      }
      if (action === 'delete') {
        sendJson(res, 200, { ok: true, entry: await bridge.boardDelete(String(body?.id || '')) })
        return
      }
      sendJson(res, 400, { ok: false, error: `unknown action "${action}"` })
    } catch (error) {
      sendJson(res, 400, { ok: false, error: String(error?.message || error) })
    }
  })

  route(`${base}/action`, async (req, res) => {
    if (req.method !== 'POST') {
      sendJson(res, 405, { ok: false, error: 'method not allowed' })
      return
    }
    let body
    try {
      body = await readJsonBody(req)
    } catch (error) {
      sendJson(res, 400, { ok: false, error: `bad json: ${String(error?.message || error)}` })
      return
    }
    const action = String(body?.action || '')
    switch (action) {
      case 'reconnect':
        bridge.reconnect('panel request')
        sendJson(res, 200, { ok: true, status: bridge.statusSnapshot() })
        return
      case 'publish-status':
        await bridge.publishStatusNow()
        sendJson(res, 200, { ok: true, status: bridge.statusSnapshot() })
        return
      case 'clear-stale':
        bridge.clearRoster()
        sendJson(res, 200, { ok: true, peers: bridge.rosterSnapshot() })
        return
      case 'send-test': {
        const to = String(body?.to || '')
        const text = String(body?.text || 'ping')
        if (!to) {
          sendJson(res, 400, { ok: false, error: 'to is required' })
          return
        }
        try {
          const result = await bridge.sendFromHttp({
            to,
            text,
            expectReply: body?.expectReply !== false,
            ...(body?.mode ? { mode: String(body.mode) } : {}),
            ...(body?.sessionId ? { sessionId: String(body.sessionId) } : {}),
            ...(body?.inReplyTo ? { inReplyTo: String(body.inReplyTo) } : {}),
          })
          let ack = null
          if (body?.waitForAck !== false) {
            try {
              ack = await bridge.waitForAck(result.messageId, Number(body?.ackTimeoutMs) || undefined)
            } catch {
              ack = { status: 'timeout' }
            }
          }
          sendJson(res, 200, { ok: true, result, ack })
        } catch (error) {
          sendJson(res, 400, { ok: false, error: String(error?.message || error) })
        }
        return
      }
      case 'wait-test': {
        // 调试用：模拟 remote_wait 挂一个等待器，便于验证 inReplyTo / remote_reply 的配对。
        const correlationId = String(body?.correlationId || '')
        const timeoutSec = Math.min(Number(body?.timeoutSec) || 20, 300)
        if (!correlationId) {
          sendJson(res, 400, { ok: false, error: 'correlationId is required' })
          return
        }
        try {
          const result = await bridge.waitForReply(correlationId, timeoutSec, String(body?.sessionId || ''))
          sendJson(res, 200, { ok: true, result })
        } catch (error) {
          sendJson(res, 200, { ok: false, error: String(error?.message || error) })
        }
        return
      }
      default:
        sendJson(res, 400, { ok: false, error: `unknown action "${action}"` })
    }
  })

  return () => {
    for (const dispose of disposers) {
      try {
        dispose?.()
      } catch { /* 忽略 */ }
    }
  }
}
