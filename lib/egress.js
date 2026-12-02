/**
 * 出站：订阅会话事件，把「对方要的回答」和可选的镜像发回 MQTT。
 *
 * 判定 done/answer 用 turn 边界，不用 whenIdle()——多输入可能共享一个运行期。
 */
import { assistantText } from './envelope.js'

/**
 * 挂上会话事件监听。
 * @param {import('./bridge.js').Bridge} bridge
 * @returns {() => void} 卸载函数
 */
export function wireEgress(bridge) {
  const { ctx } = bridge
  if (typeof ctx.on !== 'function') return () => {}

  const dispose = ctx.on('session/event', (session, event) => {
    const sessionId = session?.id
    if (!sessionId || !event) return

    if (event.type === 'turn/start') {
      const list = bridge.pendingTurns.get(sessionId) || []
      for (const item of list) {
        if (item.turn === null) item.turn = event.data?.turn ?? null
      }
      return
    }

    if (event.type === 'assistant/message') {
      const text = assistantText(event.data?.message)
      if (!text) return
      const list = bridge.pendingTurns.get(sessionId) || []
      // turn/start 可能早于登记（投递是异步的），此时先用 assistant 事件认领这一轮。
      for (const item of list) {
        if (item.turn === null) item.turn = event.data?.turn ?? null
        if (item.turn === null || item.turn === event.data?.turn) {
          item.lastText = text
          item.lastTurn = event.data?.turn ?? null
        }
      }
      if (bridge.config.mirror) {
        bridge.publishEvent(sessionId, 'assistant/message', {
          turn: event.data?.turn,
          text: text.slice(0, bridge.config.autoReplyMaxChars),
        })
      }
      return
    }

    if (event.type === 'turn/end') {
      const list = bridge.pendingTurns.get(sessionId) || []
      // 空 turn 也接受：说明 turn/start 早于登记，当前结束的轮次就是我们的。
      const matched = list.filter((item) => item.turn === null || item.turn === event.data?.turn)
      if (matched.length > 0) {
        bridge.pendingTurns.delete(sessionId)
        // 一个回合可能同时答了多条待答消息：各回各的 correlationId，互不覆盖。
        for (const item of matched) {
          void finishReply(bridge, sessionId, item, event.data)
        }
      } else if (bridge.config.mirror) {
        bridge.publishEvent(sessionId, 'turn/end', { turn: event.data?.turn, reason: event.data?.reason })
      }
    }
  })

  return () => {
    try {
      dispose?.()
    } catch {
      /* 忽略卸载期错误 */
    }
  }
}

/**
 * 一个回合结束：发 done 回执；需要回答时把最后一段 assistant 文本回给来源。
 * @param {import('./bridge.js').Bridge} bridge
 * @param {string} sessionId
 * @param {{env: Record<string, any>, lastText?: string}} pending
 * @param {{turn?: number, reason?: string}} end
 */
async function finishReply(bridge, sessionId, pending, end) {
  const { env } = pending
  await bridge.sendReceipt(env, 'done', { sessionId, turn: end?.turn, reason: end?.reason })
  if (env.expectReply !== true) return
  if (!bridge.config.autoReply) return
  const raw = (pending.lastText || '').trim()
  if (!raw) return
  const text = raw.length > bridge.config.autoReplyMaxChars
    ? `${raw.slice(0, bridge.config.autoReplyMaxChars)}…`
    : raw
  try {
    await bridge.publishAnswer(env, text)
    bridge.log('info', `answer sent for ${env.id} (${text.length} chars)`)
  } catch (error) {
    bridge.log('warn', `answer publish failed for ${env.id}: ${String(error?.message || error)}`)
  }
}
