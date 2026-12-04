/**
 * dsh-mqtt-bridge — browser half.
 *
 * 两处入口，同一个面板：
 *   - Settings → 远程桥（settings.section）
 *   - Plugin Manager → 本 bundle 的配置区（plugins.bundle.config）
 *
 * 面板只管三件事：
 *   1. 看状态（连接、在线节点、最近消息）；
 *   2. 改配置（写 $DSH_HOME/mqtt-bridge/config.json，保存即热重载）；
 *   3. 一键开关（断/连传输，不卸载插件）。
 *
 * 不 import 任何 Harness Client 包：控件自己写，样式只用主题 token。
 */
window.__ModuleLoader__.load({
  id: '@lead/dsh-mqtt-bridge',
  factory: (require) => {
    const React = require('react')
    const h = React.createElement

    const NS = 'settings.mqttBridge'

    /** 面板文案。 */
    const en = {
      nav: 'Remote bridge',
      title: 'Remote bridge (MQTT)',
      intro: 'Deliver messages between DSH instances across processes and machines. Saving applies immediately (the transport reconnects); the switch only disconnects, the plugin stays loaded.',
      status: 'Status',
      disabled: 'disabled',
      connected: 'connected',
      connecting: 'connecting',
      reconnecting: 'reconnecting',
      stopped: 'stopped',
      enable: 'Enable bridge',
      broker: 'Broker',
      node: 'Node',
      uptime: 'Uptime',
      reconnect: 'Reconnect',
      publishStatus: 'Publish status',
      tabsConnection: 'Connection',
      tabsRouting: 'Routing',
      tabsObserve: 'Activity',
      tabsBoard: 'Shared board',
      boardEmpty: 'No entries yet',
      boardNew: 'New entry',
      boardTitle: 'Title',
      boardBody: 'Body (markdown)',
      boardKind: 'Kind',
      boardStatus: 'Status',
      boardSave: 'Save',
      boardDelete: 'Delete',
      boardPolicyHint: 'Policies are writable only by authorized nodes',
      boardSelect: 'Select an entry',
      url: 'Broker URL',
      nodeId: 'Node id',
      username: 'Username',
      password: 'Password',
      passwordSet: 'set — type to replace',
      saveSecret: 'Save password',
      clearSecret: 'Clear',
      passwordUnset: 'not set',
      tlsVerify: 'TLS verify',
      caFile: 'CA file',
      keepalive: 'Keepalive (s)',
      cleanStart: 'Clean session each connect',
      sessionExpiry: 'Session expiry (s)',
      allowFrom: 'Allow from nodes',
      allowFromHint: 'comma separated; empty denies everyone',
      aliases: 'Addressable aliases',
      alias: 'Alias',
      sessionId: 'Session id',
      autoFollow: 'Follow current session (auto)',
      role: 'Role',
      mode: 'Mode',
      createCwd: 'Create cwd (when no session)',
      addAlias: 'Add alias',
      remove: 'Remove',
      groups: 'Groups',
      groupName: 'Group',
      members: 'Members',
      addGroup: 'Add group',
      rosterPrompt: 'Roster in system prompt',
      busyDelivery: 'Busy delivery',
      busySteer: 'Insert into the running turn (next step)',
      busyHold: 'Hold until the session is idle',
      wake: 'Wake policy',
      wakeAlways: 'Always — start a new turn',
      wakeExpect: 'Only when a reply is expected',
      wakeNever: 'Never — context only',
      autoReply: 'Auto-reply with the turn result',
      mirror: 'Mirror assistant messages out',
      tools: 'Register agent tools',
      save: 'Save and apply',
      saving: 'Saving…',
      saved: 'Saved',
      failed: 'Failed',
      peers: 'Online nodes',
      peersEmpty: 'No other node is online yet.',
      unknownNode: 'unknown',
      busy: 'busy',
      logs: 'Recent messages',
      logsEmpty: 'No messages yet.',
      testTo: 'Send test to',
      testText: 'Text',
      testSend: 'Send test',
      clearStale: 'Clear offline nodes',
      configPath: 'Config file',
      issues: 'Config problems',
      localNode: 'local',
      directionIn: 'in',
      directionOut: 'out',
      result: 'result',
    }
    const zh = {
      nav: '远程桥',
      title: '远程桥（MQTT）',
      intro: '跨进程、跨机器在 DSH 实例之间投递消息。保存后立即生效（传输会重连）；开关只断开连接，插件仍加载。',
      status: '状态',
      disabled: '未启用',
      connected: '已连接',
      connecting: '连接中',
      reconnecting: '重连中',
      stopped: '已停止',
      enable: '启用桥接',
      broker: 'Broker',
      node: '节点',
      uptime: '在线时长',
      reconnect: '重连',
      publishStatus: '发布状态',
      tabsConnection: '连接',
      tabsRouting: '寻址',
      tabsObserve: '观测',
      tabsBoard: '共享板',
      boardEmpty: '还没有条目',
      boardNew: '新建条目',
      boardTitle: '标题',
      boardBody: '正文（markdown）',
      boardKind: '类型',
      boardStatus: '状态',
      boardSave: '保存',
      boardDelete: '删除',
      boardPolicyHint: '制度只有授权节点可写',
      boardSelect: '选择条目',
      url: 'Broker 地址',
      nodeId: '节点标识',
      username: '用户名',
      password: '密码',
      passwordSet: '已设置 —— 输入即替换',
      saveSecret: '保存密码',
      clearSecret: '清除',
      passwordUnset: '未设置',
      tlsVerify: 'TLS 校验',
      caFile: 'CA 文件',
      keepalive: 'Keepalive（秒）',
      cleanStart: '每次连接清空会话',
      sessionExpiry: '会话过期（秒）',
      allowFrom: '允许来源节点',
      allowFromHint: '逗号分隔；留空表示拒绝所有',
      aliases: '可寻址别名',
      alias: '别名',
      sessionId: '会话 id',
      autoFollow: '自动跟随当前会话',
      role: '角色',
      mode: '模式',
      createCwd: '新建会话目录（未绑定时）',
      addAlias: '加一个别名',
      remove: '删除',
      groups: '组播组',
      groupName: '组名',
      members: '成员',
      addGroup: '加一个组',
      rosterPrompt: '系统提示里的花名册',
      busyDelivery: '忙时投递',
      busySteer: '插入当前回合（下一步前可见）',
      busyHold: '扣住，等会话空闲',
      wake: '唤醒策略',
      wakeAlways: '总是 —— 开新回合',
      wakeExpect: '仅当需要回信时',
      wakeNever: '从不 —— 只注入上下文',
      autoReply: '自动回信本轮结果',
      mirror: '出站镜像 assistant 消息',
      tools: '注册智能体工具',
      save: '保存并应用',
      saving: '保存中…',
      saved: '已保存',
      failed: '失败',
      peers: '在线节点',
      peersEmpty: '还没有其它节点上线。',
      unknownNode: '未知',
      busy: '忙',
      logs: '最近消息',
      logsEmpty: '还没有消息。',
      testTo: '测试发送到',
      testText: '正文',
      testSend: '发送测试',
      clearStale: '清理离线节点',
      configPath: '配置文件',
      issues: '配置问题',
      localNode: '本机',
      directionIn: '收',
      directionOut: '发',
      result: '结果',
    }

    const CSS = `
.mb-page{display:flex;flex-direction:column;gap:14px;width:100%;color:var(--dsw-alias-label-primary);font-size:13px}
.mb-title{margin:0;font-size:18px;font-weight:600}
.mb-intro{margin:4px 0 0;font-size:12.5px;line-height:19px;color:var(--dsw-alias-label-tertiary);max-width:560px}
.mb-card{border:.5px solid var(--dsw-alias-border-l2);border-radius:10px;background:var(--dsw-alias-bg-layer-1);padding:10px 12px;display:flex;flex-direction:column;gap:9px}
.mb-row{display:flex;align-items:center;gap:10px;flex-wrap:wrap}
.mb-label{font-size:12px;font-weight:600;color:var(--dsw-alias-label-secondary);min-width:96px}
.mb-dot{width:8px;height:8px;border-radius:50%;background:#9aa1ab;flex:none}
.mb-dot.on{background:#1f9d55}
.mb-dot.warn{background:#c98a00}
.mb-dot.err{background:#c0392b}
.mb-mono{font-family:var(--ds-font-family-code,ui-monospace,monospace);font-size:11.5px;color:var(--dsw-alias-label-tertiary);word-break:break-all}
.mb-input{font:inherit;font-size:12.5px;color:var(--dsw-alias-label-primary);background:var(--dsw-alias-bg-layer-2);border:.5px solid var(--dsw-alias-border-l1);border-radius:6px;padding:5px 8px;min-width:180px;flex:1}
.mb-input.small{min-width:80px;flex:0 1 120px}
.mb-btn{font:inherit;font-size:12px;cursor:pointer;color:var(--dsw-alias-label-primary);background:transparent;border:.5px solid var(--dsw-alias-border-l1);border-radius:6px;padding:4px 10px;white-space:nowrap}
.mb-btn:hover{background:var(--dsw-alias-interactive-bg-hover)}
.mb-btn:disabled{opacity:.5;cursor:default}
.mb-btn.primary{background:var(--dsw-alias-state-business-primary);border-color:transparent;color:#fff}
.mb-btn.danger{color:var(--dsw-alias-state-error-primary)}
.mb-switch{position:relative;width:38px;height:22px;border-radius:11px;border:none;cursor:pointer;background:var(--dsw-alias-border-l1);transition:background .15s;flex:none}
.mb-switch[aria-checked="true"]{background:var(--dsw-alias-state-business-primary)}
.mb-switch i{position:absolute;top:2px;left:2px;width:18px;height:18px;border-radius:50%;background:#fff;transition:left .15s}
.mb-switch[aria-checked="true"] i{left:18px}
.mb-tabs{display:flex;gap:6px}
.mb-tab{font:inherit;font-size:12px;padding:4px 10px;border-radius:6px;border:.5px solid transparent;background:transparent;color:var(--dsw-alias-label-secondary);cursor:pointer}
.mb-tab[aria-selected="true"]{background:var(--dsw-alias-bg-layer-2);border-color:var(--dsw-alias-border-l1);color:var(--dsw-alias-label-primary)}
.mb-table{width:100%;border-collapse:collapse;font-size:11.5px}
.mb-table th{text-align:left;color:var(--dsw-alias-label-tertiary);font-weight:600;padding:3px 6px;border-bottom:.5px solid var(--dsw-alias-border-l2)}
.mb-table td{padding:3px 6px;border-bottom:.5px solid var(--dsw-alias-border-l2);vertical-align:top}
.mb-alias-row{display:flex;gap:6px;align-items:center;flex-wrap:wrap;padding:4px 0;border-bottom:.5px dashed var(--dsw-alias-border-l2)}
.mb-msg{font-size:11.5px;color:var(--dsw-alias-label-tertiary)}
.mb-msg.bad{color:var(--dsw-alias-state-error-primary)}
.mb-msg.good{color:var(--dsw-alias-state-success-primary)}
`

    function installStyle() {
      if (document.getElementById('mqtt-bridge-style')) return
      const el = document.createElement('style')
      el.id = 'mqtt-bridge-style'
      el.textContent = CSS
      document.head.appendChild(el)
    }

    async function api(path, method, body) {
      const res = await fetch(path, {
        method: method || 'GET',
        credentials: 'same-origin',
        cache: 'no-store',
        headers: body ? { 'Content-Type': 'application/json' } : undefined,
        body: body ? JSON.stringify(body) : undefined,
      })
      const json = await res.json().catch(() => ({}))
      if (!res.ok || json?.ok === false) throw new Error(json?.error || `HTTP ${res.status}`)
      return json
    }

    /** 逗号串 ↔ 数组。 */
    const toList = (text) => String(text || '').split(',').map((item) => item.trim()).filter(Boolean)
    const toText = (list) => (Array.isArray(list) ? list.join(', ') : '')

    function Field(props) {
      return h('div', { className: 'mb-row' },
        h('span', { className: 'mb-label' }, props.label),
        props.children)
    }

    function TextInput(props) {
      return h('input', {
        className: 'mb-input' + (props.small ? ' small' : ''),
        value: props.value ?? '',
        placeholder: props.placeholder,
        type: props.type || 'text',
        onChange: (event) => props.onChange(event.target.value),
      })
    }

    function ConfigPanel(props) {
      const t = props.t
      const [server, setServer] = React.useState(null)
      const [draft, setDraft] = React.useState(null)
      const [status, setStatus] = React.useState(null)
      const [peers, setPeers] = React.useState(null)
      const [logs, setLogs] = React.useState([])
      const [tab, setTab] = React.useState('connection')
      const [busy, setBusy] = React.useState('')
      const [note, setNote] = React.useState(null)
      const [test, setTest] = React.useState({ to: '', text: '来自配置面板的连通性测试' })
      const [secretInput, setSecretInput] = React.useState('')
      const [sessions, setSessions] = React.useState([])
      const [board, setBoard] = React.useState([])
      const [boardSel, setBoardSel] = React.useState('')
      const [boardDraft, setBoardDraft] = React.useState({ kind: 'notice', title: '', body: '', status: 'todo' })

      const loadConfig = React.useCallback(async () => {
        const json = await api('/plugin/mqtt-bridge/config')
        setServer(json)
        setDraft({ ...json.value })
      }, [])

      const loadLive = React.useCallback(async () => {
        const [st, pr, lg, ss, bd] = await Promise.all([
          api('/plugin/mqtt-bridge/status'),
          api('/plugin/mqtt-bridge/peers').catch(() => null),
          api('/plugin/mqtt-bridge/log?limit=20').catch(() => ({ items: [] })),
          api('/plugin/mqtt-bridge/sessions').catch(() => null),
          api('/plugin/mqtt-bridge/board').catch(() => null),
        ])
        setStatus(st)
        if (pr) setPeers(pr)
        setLogs(lg.items || [])
        if (ss) setSessions(ss.value || [])
        if (bd) setBoard(bd.entries || [])
      }, [])

      React.useEffect(() => {
        let alive = true
        const boot = async () => {
          try {
            await Promise.all([loadConfig(), loadLive()])
          } catch (error) {
            if (alive) setNote({ kind: 'bad', text: `${t('failed')}: ${String(error?.message || error)}` })
          }
        }
        void boot()
        const timer = setInterval(() => { void loadLive().catch(() => {}) }, 2500)
        return () => { alive = false; clearInterval(timer) }
      }, [loadConfig, loadLive])

      const patch = (key, value) => setDraft((current) => ({ ...(current || {}), [key]: value }))
      const patchAgent = (index, key, value) => setDraft((current) => {
        const agents = [...(current.agents || [])]
        agents[index] = { ...agents[index], [key]: value }
        return { ...current, agents }
      })
      const addAgent = () => setDraft((current) => ({ ...current, agents: [...(current.agents || []), { alias: '', sessionId: '', role: '', mode: 'queue', tags: [] }] }))
      const removeAgent = (index) => setDraft((current) => ({ ...current, agents: (current.agents || []).filter((_, i) => i !== index) }))
      const patchGroup = (index, key, value) => setDraft((current) => {
        const groups = [...(current.groups || [])]
        groups[index] = { ...groups[index], [key]: value }
        return { ...current, groups }
      })
      const addGroup = () => setDraft((current) => ({ ...current, groups: [...(current.groups || []), { name: '', members: [] }] }))
      const removeGroup = (index) => setDraft((current) => ({ ...current, groups: (current.groups || []).filter((_, i) => i !== index) }))

      const save = async () => {
        setBusy('save')
        setNote(null)
        try {
          const payload = { ...draft }
          // 这两个是面板从 /config 读回来的展示字段，不属于配置项，保存时必须剔除。
          delete payload.password
          delete payload.hasPassword
          if (Array.isArray(payload.agents)) payload.agents = payload.agents.filter((agent) => String(agent.alias || '').trim() !== '')
          if (Array.isArray(payload.groups)) payload.groups = payload.groups.filter((group) => String(group.name || '').trim() !== '')
          const json = await api('/plugin/mqtt-bridge/config', 'POST', { patch: payload })
          setNote({ kind: 'good', text: t('saved') })
          await loadConfig()
          await loadLive()
          void json
        } catch (error) {
          setNote({ kind: 'bad', text: `${t('failed')}: ${String(error?.message || error)}` })
        } finally {
          setBusy('')
        }
      }

      const toggleEnabled = async (next) => {
        setBusy('toggle')
        setNote(null)
        try {
          await api('/plugin/mqtt-bridge/config', 'POST', { patch: { enabled: next } })
          await loadConfig()
          setTimeout(() => { void loadLive().catch(() => {}) }, 800)
        } catch (error) {
          setNote({ kind: 'bad', text: `${t('failed')}: ${String(error?.message || error)}` })
        } finally {
          setBusy('')
        }
      }

      const act = async (action, body) => {
        setBusy(action)
        setNote(null)
        try {
          await api('/plugin/mqtt-bridge/action', 'POST', { action, ...(body || {}) })
          await loadLive()
        } catch (error) {
          setNote({ kind: 'bad', text: `${t('failed')}: ${String(error?.message || error)}` })
        } finally {
          setBusy('')
        }
      }

      const saveSecret = async () => {
        if (!secretInput) return
        setBusy('secret')
        setNote(null)
        try {
          await api('/plugin/mqtt-bridge/secret', 'POST', { password: secretInput })
          setSecretInput('')
          setNote({ kind: 'good', text: t('saved') })
          await loadConfig()
          setTimeout(() => { void loadLive().catch(() => {}) }, 800)
        } catch (error) {
          setNote({ kind: 'bad', text: `${t('failed')}: ${String(error?.message || error)}` })
        } finally {
          setBusy('')
        }
      }

      const clearSecret = async () => {
        setBusy('secret')
        setNote(null)
        try {
          await api('/plugin/mqtt-bridge/secret', 'DELETE')
          setNote({ kind: 'good', text: t('saved') })
          await loadConfig()
          setTimeout(() => { void loadLive().catch(() => {}) }, 800)
        } catch (error) {
          setNote({ kind: 'bad', text: `${t('failed')}: ${String(error?.message || error)}` })
        } finally {
          setBusy('')
        }
      }

      if (!draft || !status) {
        return h('div', { className: 'mb-page' }, h('h2', { className: 'mb-title' }, t('title')),
          h('p', { className: 'mb-intro' }, `${t('status')}: ${t('connecting')}`))
      }

      const stateLabel = {
        connected: t('connected'), connecting: t('connecting'), reconnecting: t('reconnecting'),
        stopped: t('stopped'), disabled: t('disabled'),
      }[status.state] || status.state
      const dotClass = status.connected ? 'mb-dot on' : status.state === 'disabled' ? 'mb-dot' : 'mb-dot warn'

      const connectionTab = h('div', { className: 'mb-card' },
        h(Field, { label: t('url') }, h(TextInput, { value: draft.brokerUrl, onChange: (v) => patch('brokerUrl', v) })),
        h(Field, { label: t('nodeId') }, h(TextInput, { value: draft.nodeId, onChange: (v) => patch('nodeId', v), placeholder: 'host-profile' })),
        h(Field, { label: t('username') }, h(TextInput, { value: draft.username, onChange: (v) => patch('username', v), placeholder: 'default: node id' })),
        h(Field, { label: t('password') },
          h(TextInput, {
            value: secretInput, type: 'password',
            placeholder: server?.value?.hasPassword ? t('passwordSet') : t('passwordUnset'),
            onChange: setSecretInput,
          }),
          h('button', {
            className: 'mb-btn', disabled: busy !== '' || !secretInput,
            onClick: () => void saveSecret(),
          }, t('saveSecret')),
          server?.value?.hasPassword
            ? h('button', { className: 'mb-btn danger', disabled: busy !== '', onClick: () => void clearSecret() }, t('clearSecret'))
            : null),
        h(Field, { label: t('tlsVerify') }, h('select', {
          className: 'mb-input small', value: draft.tlsVerify,
          onChange: (event) => patch('tlsVerify', event.target.value),
        }, ['system', 'ca-file', 'insecure'].map((item) => h('option', { key: item, value: item }, item)))),
        draft.tlsVerify === 'ca-file'
          ? h(Field, { label: t('caFile') }, h(TextInput, { value: draft.caFile, onChange: (v) => patch('caFile', v) }))
          : null,
        h(Field, { label: t('keepalive') }, h(TextInput, { small: true, value: String(draft.keepaliveSec), onChange: (v) => patch('keepaliveSec', Number(v) || 30) })),
        h(Field, { label: t('sessionExpiry') }, h(TextInput, { small: true, value: String(draft.sessionExpirySec), onChange: (v) => patch('sessionExpirySec', Number(v) || 86400) })),
        h(Field, { label: t('cleanStart') }, h('input', {
          type: 'checkbox', checked: Boolean(draft.cleanStart),
          onChange: (event) => patch('cleanStart', event.target.checked),
        })),
        h(Field, { label: t('allowFrom') },
          h(TextInput, { value: toText(draft.allowFrom), onChange: (v) => patch('allowFrom', toList(v)) })),
        h('div', { className: 'mb-row' }, h('span', { className: 'mb-label' }), h('span', { className: 'mb-msg' }, t('allowFromHint'))))

      const routingTab = h('div', { className: 'mb-card' },
        h('div', { className: 'mb-row' }, h('span', { className: 'mb-label' }, t('aliases')),
          h('button', { className: 'mb-btn', onClick: addAgent }, t('addAlias'))),
        ...(draft.agents || []).map((agent, index) => h('div', { className: 'mb-alias-row', key: `agent-${index}` },
          h(TextInput, { small: true, value: agent.alias, placeholder: t('alias'), onChange: (v) => patchAgent(index, 'alias', v) }),
          h(TextInput, { small: true, value: agent.role, placeholder: t('role'), onChange: (v) => patchAgent(index, 'role', v) }),
          h('select', {
            className: 'mb-input', value: agent.sessionId || 'auto',
            onChange: (event) => patchAgent(index, 'sessionId', event.target.value),
          }, [
            h('option', { key: 'auto', value: 'auto' }, t('autoFollow')),
            ...sessions.map((item) => h('option', { key: item.id, value: item.id },
              `${item.id.slice(0, 18)}  ${item.isToolSession ? '· 最近使用' : ''} ${item.cwd ? `· ${item.cwd}` : ''}`)),
            ...(agent.sessionId && agent.sessionId !== 'auto' && !sessions.some((item) => item.id === agent.sessionId)
              ? [h('option', { key: agent.sessionId, value: agent.sessionId }, `${agent.sessionId.slice(0, 18)}  · 当前不在线`)]
              : []),
          ]),
          h('select', {
            className: 'mb-input small', value: agent.mode || 'queue',
            onChange: (event) => patchAgent(index, 'mode', event.target.value),
          }, ['queue', 'steer', 'interrupt'].map((item) => h('option', { key: item, value: item }, item))),
          (!agent.sessionId || agent.sessionId === 'auto')
            ? h(TextInput, { small: true, value: agent.createCwd, placeholder: t('createCwd'), onChange: (v) => patchAgent(index, 'createCwd', v) })
            : null,
          h('button', { className: 'mb-btn danger', onClick: () => removeAgent(index) }, t('remove')))),
        h('div', { className: 'mb-row' }, h('span', { className: 'mb-label' }, t('groups')),
          h('button', { className: 'mb-btn', onClick: addGroup }, t('addGroup'))),
        ...(draft.groups || []).map((group, index) => h('div', { className: 'mb-alias-row', key: `group-${index}` },
          h(TextInput, { small: true, value: group.name, placeholder: t('groupName'), onChange: (v) => patchGroup(index, 'name', v) }),
          h(TextInput, { value: toText(group.members), placeholder: t('members'), onChange: (v) => patchGroup(index, 'members', toList(v)) }),
          h('button', { className: 'mb-btn danger', onClick: () => removeGroup(index) }, t('remove')))),
        h(Field, { label: t('busyDelivery') }, h('select', {
          className: 'mb-input', value: draft.busyDelivery || 'steer',
          onChange: (event) => patch('busyDelivery', event.target.value),
        }, [
          ['steer', t('busySteer')],
          ['hold', t('busyHold')],
        ].map(([value, label]) => h('option', { key: value, value }, label)))),
        h(Field, { label: t('wake') }, h('select', {
          className: 'mb-input', value: draft.wake || 'always',
          onChange: (event) => patch('wake', event.target.value),
        }, [
          ['always', t('wakeAlways')],
          ['expect-reply', t('wakeExpect')],
          ['never', t('wakeNever')],
        ].map(([value, label]) => h('option', { key: value, value }, label)))),
        h(Field, { label: t('rosterPrompt') }, h('select', {
          className: 'mb-input small', value: draft.rosterPrompt,
          onChange: (event) => patch('rosterPrompt', event.target.value),
        }, ['summary', 'full', 'off'].map((item) => h('option', { key: item, value: item }, item)))),
        h(Field, { label: t('autoReply') }, h('input', {
          type: 'checkbox', checked: Boolean(draft.autoReply),
          onChange: (event) => patch('autoReply', event.target.checked),
        })),
        h(Field, { label: t('mirror') }, h('input', {
          type: 'checkbox', checked: Boolean(draft.mirror),
          onChange: (event) => patch('mirror', event.target.checked),
        })),
        h(Field, { label: t('tools') }, h('input', {
          type: 'checkbox', checked: Boolean(draft.toolsEnabled),
          onChange: (event) => patch('toolsEnabled', event.target.checked),
        })))

      const peerRows = (peers?.nodes || []).map((node) => h('tr', { key: node.node },
        h('td', {}, h('span', { className: node.online && !node.stale ? 'mb-dot on' : 'mb-dot' }), ' ', node.node),
        h('td', {}, node.profile || ''),
        h('td', {}, (node.agents || []).map((agent) => `${agent.alias}${agent.busy ? `(${t('busy')})` : ''}`).join(' ')),
        h('td', {}, node.stale ? `${node.ageSec}s` : '')))

      const logRows = logs.slice().reverse().map((item, index) => h('tr', { key: `${item.at}-${index}` },
        h('td', {}, new Date(item.at).toLocaleTimeString('zh-CN', { hour12: false })),
        h('td', {}, item.direction === 'in' ? t('directionIn') : t('directionOut')),
        h('td', {}, item.kind || item.type || 'prompt'),
        h('td', {}, (item.to || item.from || '')),
        h('td', {}, item.result || item.chars || '')))

      const boardSave = async () => {
        setBusy('board')
        setNote(null)
        try {
          if (boardSel) {
            await api('/plugin/mqtt-bridge/board', 'POST', {
              action: 'update', id: boardSel,
              patch: { title: boardDraft.title, body: boardDraft.body, status: boardDraft.status },
            })
          } else {
            await api('/plugin/mqtt-bridge/board', 'POST', {
              action: 'create',
              entry: { ...boardDraft },
            })
          }
          await loadLive()
          setNote({ kind: 'good', text: t('saved') })
        } catch (error) {
          setNote({ kind: 'bad', text: `${t('failed')}: ${String(error?.message || error)}` })
        } finally {
          setBusy('')
        }
      }
      const boardRemove = async () => {
        if (!boardSel) return
        setBusy('board')
        try {
          await api('/plugin/mqtt-bridge/board', 'POST', { action: 'delete', id: boardSel })
          setBoardSel('')
          setBoardDraft({ kind: 'notice', title: '', body: '', status: 'todo' })
          await loadLive()
        } catch (error) {
          setNote({ kind: 'bad', text: `${t('failed')}: ${String(error?.message || error)}` })
        } finally {
          setBusy('')
        }
      }
      const boardTab = h('div', { className: 'mb-card' },
        h('div', { className: 'mb-row' },
          h('span', { className: 'mb-label' }, t('tabsBoard')),
          h('button', {
            className: 'mb-btn', disabled: busy !== '',
            onClick: () => { setBoardSel(''); setBoardDraft({ kind: 'notice', title: '', body: '', status: 'todo' }) },
          }, t('boardNew'))),
        board.length === 0
          ? h('span', { className: 'mb-msg' }, t('boardEmpty'))
          : h('table', { className: 'mb-table' }, h('thead', {}, h('tr', {},
            h('th', {}, t('boardKind')), h('th', {}, t('boardTitle')), h('th', {}, t('boardStatus')), h('th', {}, 'rev'))),
          h('tbody', {}, board.map((entry) => h('tr', {
            key: entry.id, style: { cursor: 'pointer' },
            onClick: () => {
              setBoardSel(entry.id)
              setBoardDraft({ kind: entry.kind, title: entry.title, body: entry.body || '', status: entry.status || 'todo' })
            },
          },
          h('td', {}, entry.kind), h('td', {}, entry.title), h('td', {}, entry.status || ''), h('td', {}, String(entry.rev)))))),
        h('div', { className: 'mb-row' },
          h('span', { className: 'mb-label' }, boardSel ? boardSel : t('boardNew'))),
        h('div', { className: 'mb-row' },
          h(TextInput, { value: boardDraft.title, placeholder: t('boardTitle'), onChange: (v) => setBoardDraft((d) => ({ ...d, title: v })) }),
          h(TextInput, { small: true, value: boardDraft.status, placeholder: t('boardStatus'), onChange: (v) => setBoardDraft((d) => ({ ...d, status: v })) })),
        h('div', { className: 'mb-row' },
          h('textarea', {
            className: 'mb-input', rows: 6, value: boardDraft.body, placeholder: t('boardBody'),
            style: { width: '100%', fontFamily: 'inherit' },
            onChange: (event) => setBoardDraft((d) => ({ ...d, body: event.target.value })),
          })),
        h('div', { className: 'mb-row' },
          h('button', { className: 'mb-btn primary', disabled: busy !== '' || !boardDraft.title, onClick: () => void boardSave() }, t('boardSave')),
          boardSel ? h('button', { className: 'mb-btn', disabled: busy !== '', onClick: () => void boardRemove() }, t('boardDelete')) : null,
          h('span', { className: 'mb-msg' }, t('boardPolicyHint'))))

      const observeTab = h('div', { className: 'mb-card' },
        h('div', { className: 'mb-row' }, h('span', { className: 'mb-label' }, t('peers')),
          status.rosterSize === 0 ? h('span', { className: 'mb-msg' }, t('peersEmpty')) : null),
        (peers?.nodes || []).length > 0
          ? h('table', { className: 'mb-table' }, h('thead', {}, h('tr', {},
            h('th', {}, t('node')), h('th', {}, 'profile'), h('th', {}, t('aliases')), h('th', {}, t('uptime')))),
          h('tbody', {}, peerRows))
          : null,
        h('div', { className: 'mb-row' },
          h(TextInput, { small: true, value: test.to, placeholder: 'node/alias', onChange: (v) => setTest((current) => ({ ...current, to: v })) }),
          h(TextInput, { value: test.text, onChange: (v) => setTest((current) => ({ ...current, text: v })) }),
          h('button', {
            className: 'mb-btn primary', disabled: busy !== '' || !test.to,
            onClick: () => act('send-test', { to: test.to, text: test.text }),
          }, t('testSend'))),
        h('div', { className: 'mb-row' }, h('span', { className: 'mb-label' }, t('logs'))),
        logs.length === 0
          ? h('span', { className: 'mb-msg' }, t('logsEmpty'))
          : h('table', { className: 'mb-table' }, h('thead', {}, h('tr', {},
            h('th', {}, 'time'), h('th', {}, 'dir'), h('th', {}, 'kind'), h('th', {}, 'peer'), h('th', {}, t('result')))),
          h('tbody', {}, logRows)),
        h('div', { className: 'mb-row' },
          h('button', { className: 'mb-btn', disabled: busy !== '', onClick: () => act('clear-stale') }, t('clearStale'))))

      return h('div', { className: 'mb-page' },
        h('h2', { className: 'mb-title' }, t('title')),
        h('p', { className: 'mb-intro' }, t('intro')),
        h('div', { className: 'mb-card' },
          h('div', { className: 'mb-row' },
            h('span', { className: 'mb-label' }, t('status')),
            h('span', { className: 'mb-row' }, h('i', { className: dotClass }), ' ', stateLabel),
            h('span', { className: 'mb-mono' }, status.nodeId),
            h('span', { className: 'mb-mono' }, status.brokerUrl),
            status.connected ? h('span', { className: 'mb-mono' }, `${t('uptime')} ${status.uptimeSec}s`) : null,
            h('button', { className: 'mb-btn', disabled: busy !== '', onClick: () => act('reconnect') }, t('reconnect')),
            h('button', { className: 'mb-btn', disabled: busy !== '', onClick: () => act('publish-status') }, t('publishStatus'))),
          h('div', { className: 'mb-row' },
            h('span', { className: 'mb-label' }, t('enable')),
            h('button', {
              className: 'mb-switch', role: 'switch', 'aria-checked': String(Boolean(draft.enabled)),
              'aria-label': t('enable'), disabled: busy !== '',
              onClick: () => void toggleEnabled(!draft.enabled),
            }, h('i', {})),
            status.lastError ? h('span', { className: 'mb-msg bad' }, status.lastError) : null),
          h('div', { className: 'mb-row' },
            h('span', { className: 'mb-label' }, t('configPath')),
            h('span', { className: 'mb-mono' }, server?.path || '')),
          (status.configIssues || []).length > 0
            ? h('div', { className: 'mb-msg bad' }, `${t('issues')}: ${status.configIssues.join('; ')}`)
            : null),
        h('div', { className: 'mb-tabs' },
          h('button', { className: 'mb-tab', role: 'tab', 'aria-selected': String(tab === 'connection'), onClick: () => setTab('connection') }, t('tabsConnection')),
          h('button', { className: 'mb-tab', role: 'tab', 'aria-selected': String(tab === 'routing'), onClick: () => setTab('routing') }, t('tabsRouting')),
          h('button', { className: 'mb-tab', role: 'tab', 'aria-selected': String(tab === 'observe'), onClick: () => setTab('observe') }, t('tabsObserve')),
          h('button', { className: 'mb-tab', role: 'tab', 'aria-selected': String(tab === 'board'), onClick: () => setTab('board') }, t('tabsBoard'))),
        tab === 'connection' ? connectionTab : tab === 'routing' ? routingTab : tab === 'board' ? boardTab : observeTab,
        h('div', { className: 'mb-row' },
          h('button', { className: 'mb-btn primary', disabled: busy !== '', onClick: () => void save() },
            busy === 'save' ? t('saving') : t('save')),
          note ? h('span', { className: `mb-msg ${note.kind === 'bad' ? 'bad' : 'good'}` }, note.text) : null))
    }

    function PanelWithI18n(props) {
      const t = props.t
      return h(ConfigPanel, { ...props, t })
    }

    function apply(ctx) {
      installStyle()
      const t = ctx.locale.bind(NS)
      ctx.effect(() => ctx.locale.register(NS, { zh, en }), 'mqtt-bridge: dictionaries')
      // 设置页入口
      ctx.effect(() => ctx.slots.inject('settings.section', () => ctx.slots.register({
        name: 'settings.section', id: 'mqtt-bridge', order: 55, label: () => t('nav'), locale: NS,
      }, (props) => h(PanelWithI18n, { ...props, t }))), 'mqtt-bridge: settings entry')
      // Plugin Manager 里本 bundle 页面上的配置区
      ctx.effect(() => ctx.slots.inject('plugins.bundle.config', () => ctx.slots.register({
        name: 'plugins.bundle.config', key: '@lead/dsh-mqtt-bridge',
      }, (props) => h(PanelWithI18n, { ...props, t }))), 'mqtt-bridge: bundle config entry')
    }

    return {
      apply,
      inject: ['slots', 'locale'],
    }
  },
})
