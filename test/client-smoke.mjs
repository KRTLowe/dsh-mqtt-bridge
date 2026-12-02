/**
 * 客户端半的冒烟测试：不依赖浏览器，验证
 *   - 文件能被 __ModuleLoader__ 解析
 *   - apply() 注册了 locale 与两个槽位（settings.section / plugins.bundle.config）
 *   - 面板组件在给定 draft/status 下能构造出元素树（浅渲染，假 hooks）
 */
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

const source = readFileSync(new URL('../client.js', import.meta.url), 'utf8')

/** 极简 React 替身：只提供面板用到的几个 API。 */
const React = {
  createElement(type, props, ...children) {
    return { type, props: { ...(props || {}), children: children.length === 1 ? children[0] : children } }
  },
  useState(initial) {
    const value = typeof initial === 'function' ? initial() : initial
    return [value, () => {}]
  },
  useEffect() {},
  useCallback(fn) { return fn },
}

let loaded = null
const styleNodes = []
globalThis.window = {
  __ModuleLoader__: {
    load(definition) {
      loaded = definition
    },
  },
}
globalThis.document = {
  getElementById: (id) => styleNodes.find((node) => node.id === id) || null,
  createElement: (tag) => ({ tag, id: '', textContent: '', appendChild() {} }),
  head: { appendChild: (node) => styleNodes.push(node) },
}

// 执行 client.js（它会调用 window.__ModuleLoader__.load）
// eslint-disable-next-line no-new-func
new Function('window', 'document', source)(globalThis.window, globalThis.document)

assert.ok(loaded, 'client.js 必须调用 __ModuleLoader__.load')
assert.equal(loaded.id, 'dsh-mqtt-bridge')
assert.equal(typeof loaded.factory, 'function')

const moduleLike = loaded.factory((name) => {
  if (name === 'react') return React
  throw new Error(`unexpected require: ${name}`)
})
assert.equal(typeof moduleLike.apply, 'function')

const effects = []
const slots = []
const locales = []
const ctx = {
  effect: (fn) => { effects.push(fn); const dispose = fn(); return () => { dispose?.() } },
  locale: {
    bind: (ns) => (key) => `${ns}.${key}`,
    register: (ns, dicts) => { locales.push({ ns, dicts }) },
  },
  slots: {
    inject: (key, callback) => { slots.push({ key, entries: callback() }) },
    register: (spec, component) => ({ spec, component }),
  },
}
moduleLike.apply(ctx)

// locale 注册
assert.equal(locales.length, 1, '应注册一组字典')
assert.equal(locales[0].ns, 'settings.mqttBridge')
assert.ok(locales[0].dicts.zh && locales[0].dicts.en, '中英文字典都要有')

// 槽位注册
assert.equal(slots.length, 2, '应注册两个槽位入口')
const settingsEntry = slots.find((item) => item.key === 'settings.section')
const bundleEntry = slots.find((item) => item.key === 'plugins.bundle.config')
assert.ok(settingsEntry && settingsEntry.entries.spec.id === 'mqtt-bridge')
assert.ok(bundleEntry && bundleEntry.entries.spec.key === 'dsh-mqtt-bridge')

// 样式只挂一次
moduleLike.apply(ctx)
assert.equal(styleNodes.length, 1, '样式节点不应重复插入')

// 面板组件可构造（假 hooks，不真正渲染）
const Panel = settingsEntry.entries.component
let element = Panel({ t: (key) => key, view: 'page' })
for (let depth = 0; depth < 6 && typeof element?.type === 'function'; depth += 1) {
  element = element.type(element.props)
}
assert.ok(element?.props?.className === 'mb-page', '应渲染出面板根节点')
assert.ok(styleNodes[0].textContent.includes('.mb-switch'), '样式表应包含开关样式')

console.log('PASS  client bundle loads and registers two slot entries')
console.log('PASS  locale dictionaries registered (zh/en)')
console.log('PASS  panel renders a root element with fake hooks')
console.log('\n=== client smoke ok')
