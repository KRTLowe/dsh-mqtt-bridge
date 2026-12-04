/**
 * dsh-mqtt-bridge — 跨进程/跨机器的 DSH 消息投递（MQTT）。
 *
 * Host 半：连接 broker、收消息、唤起目标会话、发回执与回答、发布花名册、
 * 注册 remote_send / remote_agents / remote_wait 三个工具、暴露面板接口。
 * Client 半见 ../client.js（配置面板）。
 *
 * 零依赖：MQTT 5 客户端在本包的 lib/mqtt.js 里自带实现。
 */
import { Bridge } from './bridge.js'

export const name = 'dsh-mqtt-bridge'

/** 版本号，随 package.json 手工同步。 */
export const version = '0.4.1' // 与 package.json 保持一致

/**
 * 依赖的 Host 服务。
 *
 * Cordis 里没写进 inject 的服务，访问属性会直接抛 "cannot get property X without inject"，
 * 所以这里必须把真正会碰的服务全列上：面板用 webServer、工具用 tools、
 * 花名册注入用 systemPrompt、唤起会话用 agents + sessions、密码存 credentials。
 */
export const inject = ['webServer', 'tools', 'systemPrompt', 'agents', 'sessions', 'credentials']

/**
 * 行配置：本插件只用它做一次性引导，真实配置在
 * `$DSH_HOME/mqtt-bridge/config.json`（面板维护）。
 *
 * 用 Standard Schema v1 的 `~standard` 契约做校验，避免依赖 schemastery。
 */
export const Config = {
  '~standard': {
    version: 1,
    vendor: 'lead',
    validate(value) {
      if (value === undefined || value === null) return { value: {} }
      if (typeof value !== 'object' || Array.isArray(value)) {
        return { issues: [{ message: 'config must be an object', path: [] }] }
      }
      const issues = []
      for (const key of Object.keys(value)) {
        if (key !== 'configFile') issues.push({ message: `unknown key "${key}"`, path: [key] })
      }
      return issues.length > 0 ? { issues } : { value: { ...value } }
    },
  },
}

/**
 * Host 半入口。
 * @param {import('@deepseek-ai/cordis').Context} ctx 插件上下文
 */
export function apply(ctx) {
  const bridge = new Bridge(ctx, {
    version,
    profile: process.env.DSH_PROFILE || 'unknown',
  })
  ctx.effect(() => {
    bridge.start().catch((error) => {
      ctx.logger?.error?.(`[mqtt-bridge] start failed: ${String(error?.message || error)}`)
    })
    return () => bridge.stop()
  }, 'mqtt-bridge: lifecycle')
}
