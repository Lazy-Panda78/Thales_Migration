/* Thales Enterprise DB Migration Control Plane — Live FastAPI + SSE Frontend */
const $ = s => document.querySelector(s)
const fmt = n => Number(n || 0).toLocaleString('en-US')
const esc = x => String(x ?? '').replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;').replaceAll("'", '&#39;')
const pages = ['Overview', 'Connections', 'Schema & DDL', 'Bulk migration', 'CDC replication', 'Data validation', 'Cutover & rollback', 'Logs & audit']
const pageIcons = ['overview', 'link', 'schema', 'bulk', 'pulse', 'shield', 'branch', 'logs']

const btn = (a, label, icon = '', cls = '', tip = '') =>
  `<button type="button" data-do="${esc(a)}" class="${cls} ${!label ? 'icon' : ''}" ${tip ? 'title="' + esc(tip) + '" aria-label="' + esc(tip) + '"' : ''}>${icon ? ic(icon, 19) : ''}${label}</button>`
const opt = (arr, current) => arr.map(v => `<option ${v === current ? 'selected' : ''}>${esc(v)}</option>`).join('')
const badge = s => {
  const raw = String(s || 'Pending')
  const key = raw.toLowerCase().replaceAll('_', '-').replaceAll(' ', '-')
  const ok = ['completed', 'approved', 'ready', 'passed', 'pass', 'ok', 'done', 'caught-up', 'healthy'].includes(key)
  return `<span class="badge ${esc(key)}">${ok ? ic('check', 13) : '<i></i>'}${esc(raw.replaceAll('_', ' '))}</span>`
}
const field = (label, name, value, type = 'text', attrs = '') =>
  `<label>${label}<input type="${type}" name="${name}" value="${esc(value ?? '')}" required ${attrs}></label>`
const duration = n => {
  if (n == null || !isFinite(n) || n < 0) return '—'
  if (n < 1) return '0s'
  if (n >= 3600) return Math.floor(n / 3600) + 'h ' + Math.floor((n % 3600) / 60) + 'm'
  if (n > 60) return Math.floor(n / 60) + 'm ' + Math.floor(n % 60) + 's'
  return Math.ceil(n) + 's'
}
const bar = (percent, cls = '') => `<div class="bar ${esc(cls)}"><div style="width:${Math.min(100, Math.max(0, Number(percent) || 0))}%"></div></div>`
const metric = (icon, label, value) => `<div><small>${ic(icon, 16)}${label}</small><strong>${value}</strong></div>`
const summary = items => `<dl>${items.map(([k, v]) => `<div><dt>${k}</dt><dd>${v}</dd></div>`).join('')}</dl>`
const grid = (cols, data) => `<div class="scroll"><table><thead><tr>${cols.map(x => '<th>' + x + '</th>').join('')}</tr></thead><tbody>${data.map(r => '<tr>' + r.map(x => '<td>' + x + '</td>').join('') + '</tr>').join('')}</tbody></table></div>`
const panel = (title, contents, action = '') => `<section class="tablebox"><div class="flex sectiontitle"><h2>${title}</h2>${action}</div>${contents}</section>`

function fmtTime(iso) {
  if (!iso) return '—'
  try {
    const s = String(iso).replace('T', ' ').replace(/\.\d+/, '').replace(/\+00:00$/, 'Z')
    return s.slice(0, 19)
  } catch {
    return String(iso)
  }
}

/* ------------------------------------------------------------------ Reactive Live State */
const appState = {
  connInfo: null,
  migrations: [],
  activeId: null,
  snapshot: null,
  bulkStatus: null,
  schemaInv: null,
  compatibility: null,
  ddl: null,
  deployment: null,
  cdc: null,
  cdcReadiness: null,
  cdcPipeline: null,
  validationStatus: null,
  validationReport: null,
  cutoverReadiness: null,
  cutoverReports: null,
  logs: [],
  audit: [],
  metrics: [],
  sseConnected: false,
  realtimeMode: 'polling', // 'neon' | 'sse' | 'polling'
  realtimeUrl: null,
  lastSync: null,
  draftAuthMode: null,
  draftSourceEngine: null,
  draftSource: null,
  draftSourcePassword: '',
  draftTarget: null,
  formsDirty: false,
  lastSrcTest: null,
  lastTgtTest: null,
  deferIndexes: false,
  cdcFromCurrent: false,
  cdcDryRun: false,
  freezeSource: false,
  logLevel: 'ALL',
  valChecks: new Set(['schema', 'counts', 'aggregates', 'hashes', 'samples', 'fk_orphans']),
  bulkParams: { batch_size: 2000, fetch_size: 5000, workers: 6, partitions_per_table: 8 },
}

let page = 0
let filter = 'All tables'
let expanded = new Set()
let range = 5
let noticeTimer
let unread = false
let overlay = ''
let schemaFilter = 'All findings'
let schemaTab = 0
let renderedPage = -1
let sseSource = null
let rtClient = null
let rtCleanups = []
let pollTimer = null
let deferredRender = false

const pane = $('#content')
const view = $('#view')
const smallScreen = matchMedia('(max-width:990px)')
window.pane = pane

/* ------------------------------------------------------------------ HTTP API helper */
async function api(path, options = {}) {
  const headers = { 'X-Operator': 'dashboard-operator', ...(options.headers || {}) }
  if (options.body !== undefined && typeof options.body !== 'string') {
    headers['Content-Type'] = 'application/json'
    options.body = JSON.stringify(options.body)
  }
  const resp = await fetch(path, { ...options, headers })
  const ct = resp.headers.get('content-type') || ''
  const data = ct.includes('application/json') ? await resp.json() : await resp.text()
  if (!resp.ok) {
    const detail = (data && typeof data === 'object' && (data.detail || data.error)) || (typeof data === 'string' ? data : resp.statusText)
    throw new Error(typeof detail === 'string' ? detail : JSON.stringify(detail))
  }
  return data
}

function toast(msg) {
  clearTimeout(noticeTimer)
  $('#toast').textContent = msg
  $('#toast').classList.add('show')
  noticeTimer = setTimeout(() => $('#toast').classList.remove('show'), 3800)
}

function currentBulk() {
  return appState.bulkStatus || appState.snapshot?.bulk || {
    tables_total: 0, tables_completed: 0, total_rows: 0, rows_copied: 0, percent_complete: 0, total_retries: 0, total_rejected: 0, tables: [],
  }
}

function bulkTableRows() {
  const tables = appState.bulkStatus?.tables || appState.snapshot?.bulk?.tables || []
  return tables.map((t, i) => ({
    i,
    name: t.table,
    count: Number(t.rows_copied || 0),
    size: Number(t.total_rows || 0),
    pct: Number(t.pct || 0),
    state: prettyTableStatus(t.status),
    rawStatus: t.status,
    rate: Number(t.rows_per_sec || 0),
    eta: t.eta_seconds,
    retries: Number(t.retries || 0),
    rejected: Number(t.rejected_rows ?? t.rejected ?? 0),
    checkpoints: t.checkpoints || [],
    lastError: t.last_error || null,
  }))
}

function prettyTableStatus(s) {
  const m = { completed: 'Completed', running: 'Running', paused: 'Paused', pending: 'Pending', failed: 'Failed' }
  return m[String(s || '').toLowerCase()] || (s || 'Pending')
}

/* ------------------------------------------------------------------ Shell & Menu */
function updateMenu() {
  const mobile = smallScreen.matches
  const open = mobile ? document.body.classList.contains('open') : !document.body.classList.contains('collapse')
  const menuBtn = $('#top [data-do="menu"]')
  if (menuBtn) menuBtn.setAttribute('aria-expanded', String(open))
  $('aside').inert = !open
  pane.inert = mobile && open
}

function closeDrawer() {
  if (document.body.classList.contains('open')) {
    document.body.classList.remove('open')
    updateMenu()
  }
}

function shell() {
  const inst = appState.connInfo?.target?.instance || 'Cloud Spanner'
  $('#top').innerHTML = `<div class="brand">${btn('menu', '', 'menu', '', 'Toggle navigation')}<button type="button" class="logo" data-do="page0"><img src="/static/thales.webp" alt="Thales"></button></div>
    ${btn('project', esc(inst) + ic('down', 16), 'project', 'project')}
    <button aria-label="Search migrations" class="search" data-do="search">${ic('search', 21)}<span>Search migrations, tables, and actions</span><kbd>/</kbd></button>
    <div class="actions">${btn('docs', '<span>API docs</span>', 'book', 'ghost docs')}${btn('alerts', '', 'bell', unread ? 'dot' : '', 'Notifications')}${btn('profile', 'OP', '', 'avatar', 'Operator & system status')}</div>`
  $('aside').innerHTML = `<div class="eyebrow">Migration</div>${pages.map((p, i) => (i === 7 ? '<hr>' : '') + btn('page' + i, p, pageIcons[i], page === i ? 'active' : '')).join('')}
    <div class="bottom">${btn('benchmark', 'Benchmarks & TCO', 'tune')}${btn('settings', 'Load settings', 'gear')}${btn('help', 'Help & docs', 'help')}<hr>${btn('stream', appState.realtimeMode === 'neon' ? 'Neon Realtime' : (appState.sseConnected ? 'SSE · Live' : 'Live backend'), 'info', 'preview')}</div>`
  $('#top [data-do="menu"]').setAttribute('aria-controls', 'navigation')
  updateMenu()
}

/* ------------------------------------------------------------------ Route Banner */
function route() {
  const mig = appState.snapshot
  const srcDb = mig?.source_database || appState.connInfo?.source?.database || 'Not configured'
  const tgtDb = mig?.target_database || appState.connInfo?.target?.database || 'Not configured'
  const st = mig?.state || 'CREATED'
  const ix = stageIndexFromState(st, mig?.paused_from_state)
  // Map 11-stage index to 7-step route bar: Discovery(0), Assessment(1), Schema(2), Bulk(3), CDC(4), Validation(5), Cutover(6)
  let active = 0
  if (st === 'COMPLETED') active = 7
  else if (ix >= 9) active = 6
  else if (ix === 8) active = 5
  else if (ix === 7) active = 4
  else if (ix >= 5) active = 3
  else if (ix >= 3) active = 2
  else if (ix === 2) active = 1
  else active = 0

  return `<section class="route">
    <div class="flow">
      <button data-do="connections">${mysql}<span><small>${esc(appState.connInfo?.source?.engine_label || 'Universal SQL')}</small><b>${esc(srcDb)}</b></span></button>
      <div class="line">${ic('arrow', 20)}</div>
      <button data-do="connections">${spanner}<span><small>Google Cloud Spanner</small><b>${esc(tgtDb)}</b></span></button>
      ${btn('switch', '', 'down', '', 'Select migration')}
    </div>
    <div class="steps">${['Discovery', 'Assessment', 'Schema', 'Bulk load', 'CDC', 'Validation', 'Cutover'].map((s, i) =>
      `<button data-do="${['page2', 'page2', 'ddl', 'page3', 'page4', 'page5', 'page6'][i]}" class="${i < active ? 'finished' : i === active ? 'now' : ''}"><i>${i < active ? ic('check', 15) : i + 1}</i>${s}</button>`
    ).join('<span></span>')}</div>
  </section>`
}

/* ------------------------------------------------------------------ Bulk Metrics + Chart + Table */
function metrics() {
  const tables = bulkTableRows()
  const bulk = currentBulk()
  const total = bulk.total_rows || 0
  const copied = bulk.rows_copied || 0
  const pc = Number(bulk.percent_complete || 0).toFixed(2)
  const completedCnt = tables.filter(t => t.rawStatus === 'completed').length
  const runningTable = tables.find(t => t.rawStatus === 'running')
  const rate = runningTable?.rate || (tables.length ? Math.round(tables.reduce((s, t) => s + t.rate, 0) / Math.max(1, tables.filter(t => t.rate > 0).length)) : 0)
  const etaSum = tables.reduce((acc, t) => acc + (t.rawStatus === 'completed' ? 0 : (t.eta || 0)), 0)
  const isAllDone = tables.length > 0 && completedCnt === tables.length

  return `<div class="pair metrics">
    <section>
      <h2>Overall progress ${btn('progressInfo', '', 'info', '', 'About bulk progress')}</h2>
      <div class="numbers"><strong>${pc}%</strong><span>${fmt(copied)} <em>/ ${fmt(total)} rows</em></span></div>
      ${bar(pc, isAllDone ? 'Completed' : (appState.snapshot?.state === 'PAUSED' ? 'Paused' : 'Running'))}
      <div class="stats">
        ${metric('table', 'Tables complete', `${completedCnt} / ${tables.length}`)}
        ${metric('time', 'Time remaining', isAllDone ? '0s' : (etaSum > 0 ? duration(etaSum) : '—'))}
        ${metric('reset', 'Retries / Rejected', `${fmt(bulk.total_retries || 0)} / ${fmt(bulk.total_rejected || 0)}`)}
      </div>
    </section>
    <section class="chart">
      <div class="flex"><h2>Throughput</h2><select aria-label="Chart period" id="range">${opt(['Last 1 min', 'Last 5 min', 'Last 15 min'], 'Last ' + range + ' min')}</select></div>
      <div class="numbers"><strong>${fmt(Math.round(rate))}</strong><em>rows/s</em></div>
      ${graph(rate)}
    </section>
  </div>`
}

function graph(currentRate) {
  const samples = (appState.metrics || [])
    .filter(m => m.name === 'bulk_rows_per_sec')
    .map(m => Math.round(Number(m.value || 0)))
  const limit = range === 1 ? 20 : range === 5 ? 60 : 140
  let values = samples.slice(-limit)
  if (values.length < 2) {
    const r = Math.round(currentRate || 0)
    values = [r, r]
  }
  const maxVal = Math.max(100, ...values)
  const ceiling = maxVal > 2400 ? Math.ceil(maxVal / 1000) * 1000 : (maxVal > 1200 ? 2400 : 1200)
  const point = (v, i) => [i * 500 / (values.length - 1), 90 - 90 * Math.min(ceiling, v) / ceiling]
  const pts = values.map(point)
  const path = 'M' + pts.map(p => p[0].toFixed(1) + ',' + p[1].toFixed(1)).join(' L')
  const latest = values[values.length - 1] || 0

  return `<div class="plot">
    <div class="axis"><span>${ceiling >= 1000 ? (ceiling / 1000).toFixed(1) + 'k' : ceiling}</span><span>${Math.round(ceiling / 2)}</span><span>0</span></div>
    <div class="graph" data-values="${values.join(',')}">
      <svg width="100%" height="100%" viewBox="0 0 500 90" preserveAspectRatio="none">
        <defs><linearGradient id="area" x2="0" y2="1"><stop stop-color="#3384ff" stop-opacity=".29"/><stop offset="1" stop-color="#3384ff" stop-opacity=".025"/></linearGradient></defs>
        <path d="M0 0H500M0 45H500M0 90H500" stroke="#d5dfef" stroke-dasharray="4 4" fill="none"/>
        <path d="${path} V90 H0 Z" fill="url(#area)"/>
        <path d="${path}" fill="none" stroke="#1a73ef" stroke-width="2.5" vector-effect="non-scaling-stroke" stroke-linejoin="round" stroke-linecap="round"/>
      </svg>
      <i style="top:${(100 - Math.min(ceiling, latest) / ceiling * 100).toFixed(1)}%"></i>
      <output></output>
      <div class="ticks">${[5, 4, 3, 2, 1, 0].map(i => '<span>' + (i === 0 ? 'Latest' : range === 1 ? i * 12 + 's' : i * range / 5 + 'm') + '</span>').join('')}</div>
    </div>
  </div>`
}

function detail(t) {
  const cps = t.checkpoints || []
  const cpHtml = cps.length
    ? cps.map(cp => `<div><b>P${esc(cp.partition_id)}</b> · ${esc(prettyTableStatus(cp.status))}<small>Last PK: ${esc(cp.last_pk ?? '—')} · ${fmt(cp.rows_copied || 0)} rows</small></div>`).join('')
    : '<div><b>No partitions yet</b><small>Checkpoints appear once bulk load starts.</small></div>'
  return `<tr class="expanded" id="details-${t.i}" ${expanded.has(t.i) ? '' : 'inert'}>
    <td colspan="7"><div class="reveal"><div class="clip"><div class="partitionBody">
      <div class="flex">
        <b>Partition checkpoints</b>
        <span>${cps.length} partition${cps.length === 1 ? '' : 's'} · ${fmt(t.retries)} retries · ${fmt(t.rejected)} rejected · ETA ${t.eta != null ? duration(t.eta) : '—'}${t.lastError ? ' · Error: ' + esc(t.lastError) : ''}</span>
      </div>
      <div class="partitions">${cpHtml}</div>
    </div></div></div></td>
  </tr>`
}

function table() {
  const allRows = bulkTableRows()
  const data = allRows.filter(t => filter === 'All tables' || t.state === filter)
  return `<section class="tablebox">
    <div class="flex sectiontitle">
      <h2>Table progress <span class="count">${data.length}</span></h2>
      <div class="actions">
        <label class="filter">${ic('filter', 18)}<select aria-label="Filter tables" id="filter">${opt(['All tables', 'Running', 'Completed', 'Paused', 'Pending', 'Failed'], filter)}</select></label>
        ${btn('settings', '<span>Load settings</span>', 'tune', 'outline', 'Load settings')}
        ${btn('csv', '', 'download', '', 'Export CSV')}
      </div>
    </div>
    <div class="scroll"><table class="progress">
      <thead><tr><th>Table name</th><th>Status</th><th>Progress</th><th>Rows migrated</th><th>Rows/s</th><th>ETA</th><th></th></tr></thead>
      <tbody>
        ${data.map(t => {
          const open = expanded.has(t.i)
          return `<tr data-do="expand${t.i}">
            <td><span class="name">${ic('table', 17)}${esc(t.name)}</span></td>
            <td>${badge(t.state)}</td>
            <td><div class="percent">${bar(t.pct, t.state)}${t.pct === 100 || !t.pct ? t.pct : t.pct.toFixed(2)}%</div></td>
            <td>${fmt(t.count)} <em>/ ${fmt(t.size)}</em></td>
            <td>${t.rate ? fmt(Math.round(t.rate)) : '—'}</td>
            <td>${t.rawStatus === 'completed' ? '0s' : duration(t.eta)}</td>
            <td><button type="button" class="icon checkpointToggle" data-do="expand${t.i}" aria-label="Toggle ${esc(t.name)} checkpoints" aria-expanded="${open}" aria-controls="details-${t.i}">${ic('chevron', 19)}</button></td>
          </tr>${detail(t)}`
        }).join('') || '<tr><td colspan="7" style="text-align:center;color:var(--sub);padding:24px">No tables in bulk progress yet. Deploy schema and click Start / Resume Bulk Load.</td></tr>'}
      </tbody>
    </table></div>
  </section>`
}

/* ------------------------------------------------------------------ Render + Safe Form Preservation */
function isUserEditing() {
  if ($('#modal')?.open) return true
  if (appState.formsDirty && (page === 0 || page === 1)) return true
  const ae = document.activeElement
  if (!ae) return false
  return Boolean(ae.closest('#srcForm, #dstForm') || ['INPUT', 'TEXTAREA', 'SELECT'].includes(ae.tagName))
}

function render(force = false) {
  if (!force && isUserEditing() && renderedPage === page) {
    deferredRender = true
    return
  }
  deferredRender = false
  const changed = renderedPage !== page
  const top = changed ? 0 : pane.scrollTop
  if (changed) {
    document.querySelectorAll('aside button.active, aside [aria-current="page"]').forEach(el => {
      el.removeAttribute('aria-current')
      el.classList.remove('active')
    })
    const next = $('aside [data-do="page' + page + '"]')
    if (next) {
      next.classList.add('active')
      next.setAttribute('aria-current', 'page')
    }
    renderedPage = page
  }

  const mig = appState.snapshot
  const rawState = mig?.state || 'CREATED'
  const headerBadge = (page === 0 || page === 3) && mig ? badge(prettyState(rawState)) : ''
  const store = appState.connInfo?.state_store || {}
  const syncLabel = appState.lastSync ? `Synced at ${new Date(appState.lastSync).toLocaleTimeString('en-GB')}` : 'Connecting…'

  const pageBodies = [
    overview,
    connections,
    schema,
    () => metrics() + table() + bulkTools(),
    cdcPage,
    validationPage,
    cutoverPage,
    logsPage,
  ]

  view.innerHTML = `<div class="wrap">
    <div class="flex heading">
      <h1>${pages[page]}${headerBadge}</h1>
      <div class="actions">
        ${btn('refresh', '', 'refresh', '', 'Refresh from backend')}
        ${mig && rawState !== 'COMPLETED' ? btn(rawState === 'PAUSED' || rawState === 'FAILED' ? 'resume' : 'pause', rawState === 'PAUSED' || rawState === 'FAILED' ? 'Resume' : 'Pause', rawState === 'PAUSED' || rawState === 'FAILED' ? 'play' : 'pause', 'outline') : ''}
        ${btn('new', 'New migration', 'plus', 'primary')}
      </div>
    </div>
    ${route()}
    ${controlPlane()}
    ${pageBodies[page]()}
    <footer>
      ${ic('time', 16)}
      <span>${esc(syncLabel)} · ${appState.realtimeMode === 'neon' ? 'Neon Realtime WebSocket' : (appState.sseConnected ? 'SSE Live' : 'Polling')} · ${esc(store.backend || 'sqlite')} (${esc(store.execution_mode || 'worker')})</span>
      ${btn('benchmark', 'Benchmarks & TCO', 'tune')}
    </footer>
  </div>`

  pane.scrollTo({ top, behavior: 'instant' })
  document.title = pages[page] + ' · Thales Migration Control Plane'
}

/* ------------------------------------------------------------------ Modals */
function modal(title, html, confirm = '', a = '') {
  const d = $('#modal')
  overlay = a
  const wasOpen = d.open
  d.innerHTML = `<form><div class="flex"><h2 id="modalTitle">${title}</h2>${btn('close', '', 'close', '', 'Close')}</div>${html}${confirm ? `<div class="actions end">${btn('close', 'Cancel')}<button class="primary" type="submit">${confirm}</button></div>` : ''}</form>`
  if (!d.open) d.showModal()
  if (wasOpen) enterContent(d.firstElementChild)
  d.scrollTop = 0
}
const closeModal = () => $('#modal')?.close()

function go(i) {
  const drawer = document.body.classList.contains('open')
  if (i !== page) {
    appState.formsDirty = false
    appState.draftSource = null
    appState.draftSourcePassword = ''
    appState.draftTarget = null
  }
  page = i
  closeModal()
  closeDrawer()
  render(true)
  loadPageData(i)
  if (drawer) pane.focus({ preventScroll: true })
}

function download(name, content, type = 'text/plain') {
  const a = document.createElement('a')
  a.href = URL.createObjectURL(new Blob([content], { type }))
  a.download = name
  a.click()
  setTimeout(() => URL.revokeObjectURL(a.href), 5000)
}

function search(q = '') {
  const tbls = bulkTableRows().map((t, i) => ['table' + i, 'Table: ' + t.name, 'table'])
  const migs = appState.migrations.map((x, i) => ['job' + i, x.name + ' (' + x.state + ')', 'db'])
  const list = [
    ...pages.map((x, i) => ['page' + i, x, pageIcons[i]]),
    ...tbls,
    ...migs,
    ['settings', 'Load settings', 'tune'],
    ['ddl', 'GoogleSQL DDL', 'code'],
    ['benchmark', 'Benchmarks & TCO', 'pulse'],
  ]
  $('#results').innerHTML = list
    .filter(x => x[1].toLowerCase().includes(q.toLowerCase()))
    .map(([a, t, i]) => btn(a, esc(t), i))
    .join('') || '<p>No matches found.</p>'
}

/* ------------------------------------------------------------------ Live Data Loaders & SSE */
async function loadConnections() {
  appState.connInfo = await api('/api/connections/info')
  if (!appState.draftAuthMode) appState.draftAuthMode = appState.connInfo?.target?.auth_mode || 'oauth_manual'
  shell()
}

async function loadMigrations(selectId = null) {
  appState.migrations = await api('/api/migrations')
  const want = selectId || appState.activeId || appState.migrations[0]?.id || null
  appState.activeId = want
  if (want) {
    connectSSE(want)
    await refreshActiveMigration(true)
  } else {
    appState.snapshot = null
    render(true)
  }
}

async function loadPageData(targetPage = page) {
  const id = appState.activeId
  if (!id) return
  try {
    if (targetPage === 2) {
      const arts = appState.snapshot?.artifacts || {}
      const [inv, comp, ddl, dep] = await Promise.allSettled([
        arts.schema_inventory ? api(`/api/migrations/${id}/schema`) : Promise.resolve(null),
        arts.compatibility_report ? api(`/api/migrations/${id}/compatibility`) : Promise.resolve(null),
        arts.ddl ? api(`/api/migrations/${id}/ddl`) : Promise.resolve(null),
        arts.schema_deployment ? api(`/api/migrations/${id}/deployment`) : Promise.resolve(null),
      ])
      appState.schemaInv = inv.status === 'fulfilled' ? inv.value : null
      appState.compatibility = comp.status === 'fulfilled' ? comp.value : null
      appState.ddl = ddl.status === 'fulfilled' ? ddl.value : null
      appState.deployment = dep.status === 'fulfilled' ? dep.value : null
    } else if (targetPage === 3) {
      const [bs, met] = await Promise.allSettled([
        api(`/api/migrations/${id}/bulk/status`),
        api(`/api/migrations/${id}/metrics?name=bulk_rows_per_sec&limit=200`),
      ])
      if (bs.status === 'fulfilled') appState.bulkStatus = bs.value
      if (met.status === 'fulfilled') appState.metrics = met.value
    } else if (targetPage === 4) {
      const [cs, cp] = await Promise.allSettled([
        api(`/api/migrations/${id}/cdc/status?history_limit=40`),
        api(`/api/migrations/${id}/cdc/pipeline`),
      ])
      if (cs.status === 'fulfilled') appState.cdc = cs.value
      appState.cdcPipeline = cp.status === 'fulfilled' ? cp.value : null
    } else if (targetPage === 5) {
      const vs = await api(`/api/migrations/${id}/validation/status`)
      appState.validationStatus = vs
      if (vs?.has_report) {
        try { appState.validationReport = await api(`/api/migrations/${id}/validation/latest`) } catch { appState.validationReport = null }
      } else {
        appState.validationReport = null
      }
    } else if (targetPage === 6) {
      const [rd, rp] = await Promise.allSettled([
        api(`/api/migrations/${id}/cutover/readiness`),
        api(`/api/migrations/${id}/cutover/reports`),
      ])
      if (rd.status === 'fulfilled') appState.cutoverReadiness = rd.value
      if (rp.status === 'fulfilled') appState.cutoverReports = rp.value
    } else if (targetPage === 7) {
      const [lg, au] = await Promise.allSettled([
        api(`/api/migrations/${id}/logs?limit=150`),
        api(`/api/migrations/${id}/audit`),
      ])
      if (lg.status === 'fulfilled') appState.logs = lg.value
      if (au.status === 'fulfilled') appState.audit = au.value
    }
    render()
  } catch (err) {
    console.warn('loadPageData error:', err)
  }
}

async function refreshActiveMigration(force = false) {
  const id = appState.activeId
  if (!id) return
  try {
    const snap = await api(`/api/migrations/${id}`)
    appState.snapshot = snap
    appState.cdc = snap.cdc
    appState.lastSync = Date.now()
    await loadPageData(page)
    render(force)
  } catch (err) {
    toast('Refresh failed: ' + err.message)
  }
}

function closeRealtime() {
  for (const fn of rtCleanups) {
    try { fn() } catch {}
  }
  rtCleanups = []
  if (rtClient) {
    try { rtClient.close() } catch {}
    rtClient = null
  }
  if (sseSource) {
    sseSource.close()
    sseSource = null
  }
  appState.sseConnected = false
  appState.realtimeMode = 'polling'
}

function renewSealedBeforeExpiry(sub, initialSealed, fetchNext) {
  let timer = null
  let stopped = false
  function schedule(ms) {
    clearTimeout(timer)
    if (!stopped) timer = setTimeout(tick, ms)
  }
  function scheduleFor(expMs) {
    schedule(Math.max(1000, expMs - Date.now() - 10000))
  }
  async function tick() {
    let next
    try { next = await fetchNext() } catch { schedule(2000); return }
    scheduleFor(next.expiresAt)
    sub.renew(next).catch(() => { stopped = true; clearTimeout(timer) })
  }
  scheduleFor(initialSealed.expiresAt)
  return () => { stopped = true; clearTimeout(timer) }
}

function applyNeonBulkRows(rows) {
  if (!Array.isArray(rows) || !appState.snapshot) return
  const mapped = rows.map(r => {
    const total = Number(r.total_rows || 0)
    const copied = Number(r.rows_copied || 0)
    const pct = total > 0 ? Math.round((copied / total) * 10000) / 100 : (r.status === 'completed' ? 100 : 0)
    return {
      table: r.table_name,
      load_order: Number(r.load_order || 0),
      status: r.status,
      total_rows: total,
      rows_copied: copied,
      pct,
      batches: Number(r.batches_committed || 0),
      batches_committed: Number(r.batches_committed || 0),
      retries: Number(r.retries || 0),
      rejected: Number(r.rejected_rows || 0),
      rejected_rows: Number(r.rejected_rows || 0),
      rows_per_sec: Number(r.rows_per_sec || 0),
      eta_seconds: r.eta_seconds != null ? Number(r.eta_seconds) : null,
      last_error: r.last_error || null,
      checkpoints: appState.bulkStatus?.tables?.find(t => t.table === r.table_name)?.checkpoints || [],
    }
  })
  const totalRows = mapped.reduce((s, t) => s + t.total_rows, 0)
  const copiedRows = mapped.reduce((s, t) => s + t.rows_copied, 0)
  const pct = totalRows > 0 ? Math.round((copiedRows / totalRows) * 10000) / 100 : 0
  const summaryObj = {
    tables_total: mapped.length,
    tables_completed: mapped.filter(t => t.status === 'completed').length,
    total_rows: totalRows,
    rows_copied: copiedRows,
    percent_complete: pct,
    total_retries: mapped.reduce((s, t) => s + t.retries, 0),
    total_rejected: mapped.reduce((s, t) => s + t.rejected, 0),
    tables: mapped,
  }
  appState.snapshot.bulk = summaryObj
  if (appState.bulkStatus) appState.bulkStatus = { ...appState.bulkStatus, ...summaryObj }
}

async function connectNeonRealtime(migrationId) {
  if (!window.NeonRealtime?.createRealtimeClient) return false
  let cfg
  try {
    cfg = await api(`/api/migrations/${migrationId}/realtime/config`)
  } catch {
    return false
  }
  if (!cfg?.enabled || !cfg.url) return false

  appState.realtimeUrl = cfg.url
  const client = window.NeonRealtime.createRealtimeClient({ url: cfg.url })
  rtClient = client

  const sealStream = stream => api(`/api/migrations/${migrationId}/realtime/seal`, { method: 'POST', body: { stream } })
  const streams = ['migration', 'bulk', 'jobs', 'logs', 'state_history']
  const sealedMap = {}
  try {
    const sealedList = await Promise.all(streams.map(s => sealStream(s)))
    streams.forEach((s, idx) => { sealedMap[s] = sealedList[idx] })
  } catch {
    closeRealtime()
    return false
  }

  let gotLive = false
  const fallbackTimer = setTimeout(() => {
    if (!gotLive && rtClient === client) {
      closeRealtime()
      openSSEStream(migrationId)
    }
  }, 5000)
  rtCleanups.push(() => clearTimeout(fallbackTimer))

  for (const s of streams) {
    const sub = client.subscribe(sealedMap[s])
    const stopRenew = renewSealedBeforeExpiry(sub, sealedMap[s], () => sealStream(s))
    rtCleanups.push(stopRenew, () => sub.unsubscribe())

    sub.onChange(snap => {
      if (snap.status === 'live') {
        gotLive = true
        clearTimeout(fallbackTimer)
        appState.realtimeMode = 'neon'
        appState.sseConnected = true
        appState.lastSync = Date.now()
        const p = $('aside .preview')
        if (p) p.innerHTML = ic('info', 17) + 'Neon Realtime'
      } else if (snap.status === 'error') {
        if (!gotLive && rtClient === client) {
          closeRealtime()
          openSSEStream(migrationId)
        }
        return
      }
      if (!Array.isArray(snap.data) || !appState.snapshot) return

      if (s === 'migration' && snap.data[0]) {
        const row = snap.data[0]
        const prevState = appState.snapshot.state
        appState.snapshot.state = row.state
        appState.snapshot.paused_from_state = row.paused_from_state
        appState.snapshot.updated_at = row.updated_at instanceof Date ? row.updated_at.toISOString() : row.updated_at
        if (prevState !== row.state) refreshActiveMigration(false)
      } else if (s === 'bulk') {
        applyNeonBulkRows(snap.data)
      } else if (s === 'jobs') {
        appState.snapshot.jobs = snap.data.map(j => ({
          ...j,
          created_at: j.created_at instanceof Date ? j.created_at.toISOString() : j.created_at,
          started_at: j.started_at instanceof Date ? j.started_at.toISOString() : j.started_at,
          finished_at: j.finished_at instanceof Date ? j.finished_at.toISOString() : j.finished_at,
        }))
      } else if (s === 'logs') {
        appState.logs = [...snap.data].reverse().map(l => ({
          id: Number(l.id),
          level: l.level,
          source: l.source,
          message: l.message,
          at: l.created_at instanceof Date ? l.created_at.toISOString() : l.created_at,
        }))
      } else if (s === 'state_history') {
        appState.snapshot.state_history = [...snap.data].reverse().map(h => ({
          from: h.from_state,
          to: h.to_state,
          actor: h.actor,
          reason: h.reason,
          at: h.created_at instanceof Date ? h.created_at.toISOString() : h.created_at,
        }))
      }
      render()
    })
  }
  return true
}

function openSSEStream(migrationId) {
  if (!migrationId) return
  if (sseSource) { try { sseSource.close() } catch {} sseSource = null }
  try {
    sseSource = new EventSource(`/api/migrations/${migrationId}/stream?interval=2`)
    sseSource.onopen = () => {
      appState.sseConnected = true
      appState.realtimeMode = 'sse'
      const p = $('aside .preview')
      if (p) p.innerHTML = ic('info', 17) + 'SSE · Live'
    }
    sseSource.addEventListener('update', ev => {
      try {
        const msg = JSON.parse(ev.data)
        if (msg.snapshot) {
          appState.snapshot = msg.snapshot
          appState.cdc = msg.snapshot.cdc
          appState.lastSync = Date.now()
          appState.sseConnected = true
          appState.realtimeMode = 'sse'
        }
        if (Array.isArray(msg.new_logs) && msg.new_logs.length) {
          const seen = new Set(appState.logs.map(l => l.id))
          for (const item of msg.new_logs) {
            if (!seen.has(item.id)) appState.logs.push(item)
          }
          if (appState.logs.length > 300) appState.logs = appState.logs.slice(-300)
        }
        render()
      } catch (e) {
        console.warn('SSE parse error', e)
      }
    })
    sseSource.onerror = () => {
      appState.sseConnected = false
    }
  } catch {
    appState.sseConnected = false
  }
}

function connectSSE(migrationId) {
  closeRealtime()
  if (!migrationId) return
  connectNeonRealtime(migrationId).then(usingNeon => {
    if (!usingNeon) openSSEStream(migrationId)
  })
}

function startAuxPoller() {
  if (pollTimer) clearInterval(pollTimer)
  pollTimer = setInterval(async () => {
    const id = appState.activeId
    if (!id || document.hidden) return
    if (page === 3) {
      try {
        appState.bulkStatus = await api(`/api/migrations/${id}/bulk/status`)
        appState.metrics = await api(`/api/migrations/${id}/metrics?name=bulk_rows_per_sec&limit=200`)
        render()
      } catch {}
    } else if (page === 5) {
      try {
        const prevActive = appState.validationStatus?.active
        appState.validationStatus = await api(`/api/migrations/${id}/validation/status`)
        if (appState.validationStatus?.has_report && ((prevActive && !appState.validationStatus?.active) || !appState.validationReport)) {
          try { appState.validationReport = await api(`/api/migrations/${id}/validation/latest`) } catch {}
        }
        render()
      } catch {}
    } else if (page === 4) {
      try {
        appState.cdc = await api(`/api/migrations/${id}/cdc/status?history_limit=40`)
        render()
      } catch {}
    }
  }, 2500)
}

/* ------------------------------------------------------------------ Form Helpers */
function readSourceForm() {
  const f = $('#srcForm')
  if (!f) return null
  const fd = new FormData(f)
  const engine = String(fd.get('engine') || appState.draftSourceEngine || 'mysql').trim()
  const payload = {
    engine,
    host: engine === 'sqlite' ? 'local' : String(fd.get('host') || '').trim(),
    port: engine === 'sqlite' ? 0 : Number(fd.get('port') || 3306),
    user: engine === 'sqlite' ? '' : String(fd.get('user') || '').trim(),
    database: String(fd.get('database') || '').trim(),
    schema_name: String(fd.get('schema_name') || '').trim() || undefined,
    ssl_enabled: engine === 'sqlite' ? false : Boolean(f.elements.ssl_enabled?.checked),
    ssl_ca: engine === 'sqlite' ? null : (String(fd.get('ssl_ca') || '').trim() || null),
  }
  const pwd = String(fd.get('password') || '')
  if (pwd) payload.password = pwd
  return payload
}

function readTargetForm() {
  const f = $('#dstForm')
  if (!f) return null
  const fd = new FormData(f)
  const mode = String(fd.get('auth_mode') || 'oauth_manual')
  const payload = {
    project: String(fd.get('project') || '').trim(),
    instance: String(fd.get('instance') || '').trim(),
    database: String(fd.get('database') || '').trim(),
    auth_mode: mode,
  }
  if (mode === 'oauth_manual') {
    const cid = String(fd.get('oauth_client_id') || '').trim()
    const csec = String(fd.get('oauth_client_secret') || '').trim()
    const rtok = String(fd.get('oauth_refresh_token') || '').trim()
    if (cid) payload.oauth_client_id = cid
    if (csec) payload.oauth_client_secret = csec
    if (rtok) payload.oauth_refresh_token = rtok
  } else if (mode === 'service_account_json') {
    const raw = String(fd.get('credentials_json') || '').trim()
    if (raw) payload.credentials_json = raw
  } else if (mode === 'credentials_file') {
    payload.credentials_path = String(fd.get('credentials_path') || '').trim() || null
  } else if (mode === 'emulator') {
    payload.emulator_host = String(fd.get('emulator_host') || '').trim() || null
  }
  return payload
}

/* ------------------------------------------------------------------ Action Dispatcher */
async function setAction(a, el = null) {
  if (a.startsWith('page')) {
    if (a === 'page2') schemaTab = 0
    return go(Number(a.slice(4)))
  }
  if (a.startsWith('expand')) return toggleCheckpoints(Number(a.slice(6)))
  if (/^table\d+$/.test(a)) {
    filter = 'All tables'
    expanded = new Set([+a.slice(5)])
    go(3)
    setTimeout(() => scrollPaneTo(view.querySelector('.expanded:not([inert])'), true), 80)
    return
  }
  if (/^job\d+$/.test(a)) {
    const targetMig = appState.migrations[+a.slice(3)]
    if (targetMig) {
      appState.activeId = targetMig.id
      expanded.clear()
      appState.bulkStatus = null
      appState.validationReport = null
      appState.validationStatus = null
      appState.cdcReadiness = null
      closeModal()
      await refreshActiveMigration(true)
      connectSSE(targetMig.id)
      toast('Switched to ' + targetMig.name)
    }
    return
  }

  const id = appState.activeId
  try {
    switch (a) {
      case 'menu':
        document.body.classList.toggle(smallScreen.matches ? 'open' : 'collapse')
        updateMenu()
        break
      case 'close':
        closeModal()
        break
      case 'fold':
        foldPlane()
        break
      case 'connections':
        go(1)
        break
      case 'ddl':
        schemaTab = 1
        go(2)
        break
      case 'findings':
        schemaTab = 0
        go(2)
        break
      case 'checkpoints':
        toggleCheckpoints()
        break
      case 'refresh':
        await loadConnections()
        await refreshActiveMigration(true)
        toast('Synced with FastAPI control plane')
        break
      case 'stream':
        modal(
          appState.realtimeMode === 'neon' ? 'Neon Realtime Live SQL Stream' : 'Live SSE Event Stream',
          appState.realtimeMode === 'neon'
            ? `<p>Status: <b>Connected — Neon Realtime WebSocket (Live SQL)</b></p><p class="sub">Subscribed directly to 5 server-sealed live Postgres queries (<code>migration</code>, <code>bulk</code>, <code>jobs</code>, <code>logs</code>, <code>state_history</code>) over <code>${esc(appState.realtimeUrl || '')}</code> with automatic 60s JWE capability renewal.</p>`
            : `<p>Status: <b>${appState.sseConnected ? 'Connected (SSE Live)' : 'Polling fallback (2s)'}</b></p><p class="sub">Streaming live migration snapshots and structured logs from <code>/api/migrations/${esc(id || '{id}')}/stream</code>.</p>`
        )
        break
      case 'project': {
        const t = appState.connInfo?.target || {}
        const s = appState.connInfo?.source || {}
        modal('Active Environment', summary([
          ['GCP Project ID', esc(t.project || '—')],
          ['Spanner Instance', esc(t.instance || '—')],
          ['Spanner Database', esc(t.database || '—')],
          ['Auth Mode', esc(t.auth_mode || '—')],
          ['MySQL Source', esc(s.dsn || '—')],
        ]) + btn('switch', 'Select migration', 'bulk', 'outline'))
        break
      }
      case 'switch':
        modal(
          'Select Migration',
          '<div class="resultlist">' + (appState.migrations.length
            ? appState.migrations.map((x, i) => btn('job' + i, `${esc(x.name)} · ${esc(x.state)}`, x.id === id ? 'check' : 'db')).join('')
            : '<p class="sub">No migrations yet.</p>') + '</div>' + btn('new', 'New migration', 'plus', 'primary')
        )
        break
      case 'new': {
        const s = appState.connInfo?.source || {}
        const t = appState.connInfo?.target || {}
        const defName = `${s.database || 'mysql'}-to-${t.database || 'spanner'}`
        modal(
          'New Migration',
          `<p class="sub">Creates a new tracked migration in the control plane using the active source & target connections.</p>
          ${field('Migration Name', 'name', defName, 'text', 'maxlength="200"')}
          <div class="pair">
            ${field('Source MySQL Database', 'source_database', s.database || '', 'text')}
            ${field('Target Spanner Database', 'target_database', t.database || '', 'text')}
          </div>
          ${field('Target Spanner Instance', 'target_instance', t.instance || '', 'text')}`,
          'Create Migration',
          'new'
        )
        break
      }
      case 'search':
        modal('Search Thales', '<input id="query" aria-label="Search" autocomplete="off" placeholder="Search migrations, tables, pages, actions..."><div id="results" class="resultlist"></div>')
        search()
        $('#query').focus()
        break
      case 'docs':
        modal(
          'API Documentation',
          `<p>Interactive FastAPI OpenAPI docs and live control-plane endpoints.</p>
          <div class="resultlist">
            <a href="/docs" target="_blank" rel="noopener">Swagger UI (/docs)</a>
            <a href="/redoc" target="_blank" rel="noopener">ReDoc (/redoc)</a>
            <a href="/health" target="_blank" rel="noopener">System Health (/health)</a>
            <a href="https://cloud.google.com/spanner/docs/reference/standard-sql/data-definition-language" target="_blank" rel="noopener">Cloud Spanner GoogleSQL DDL Reference</a>
          </div>`
        )
        break
      case 'alerts': {
        unread = false
        $('.dot')?.classList.remove('dot')
        const jobs = (appState.snapshot?.jobs || []).slice(0, 5)
        modal(
          'Recent Activity & Alerts',
          jobs.length
            ? jobs.map(j => `<p><b>${esc(j.type)}</b> · ${badge(j.status)} <small>${esc(fmtTime(j.finished_at || j.created_at))}</small>${j.error ? '<br><small style="color:#b42318">' + esc(j.error) + '</small>' : ''}</p>`).join('')
            : '<p>No recent job alerts.</p>'
        )
        break
      }
      case 'profile':
        modal('Control Plane Operator', `<p>Actor: <b>dashboard-operator</b></p><p class="sub">All mutating API actions are recorded in the immutable audit trail.</p>` + btn('page7', 'Open Logs & Audit', 'logs', 'outline'))
        break
      case 'help':
        modal('Help & Shortcuts', `<p>Press <b>/</b> anywhere to search migrations, tables, or pages. Click any table row in Bulk Migration to inspect real partition checkpoints.</p>` + btn('docs', 'Open API Docs', 'book', 'outline') + btn('page7', 'View Logs & Audit', 'logs', 'outline'))
        break
      case 'progressInfo':
        modal('Bulk Migration Architecture', '<p>Keyset-paginated parallel partitions in topological FK order with bounded 1-chunk producer–consumer MySQL prefetch, dynamic 80k Spanner mutation budget, idempotent <code>insert_or_update</code>, binary-split poison-row isolation, and durable checkpoints for Pause → Resume.</p>')
        break

      /* ---------------- Connections ---------------- */
      case 'parseUri': {
        const rawUri = $('#srcUriInput')?.value?.trim()
        if (!rawUri) { toast('Paste a SQL connection URL first'); break }
        const res = await api('/api/connections/source/parse-uri', { method: 'POST', body: { uri: rawUri } })
        const c = res.config || {}
        appState.draftSourceEngine = c.engine || 'mysql'
        appState.draftSource = { ...c }
        appState.draftSourcePassword = c.password || ''
        appState.formsDirty = true
        render(true)
        toast(`Parsed ${c.engine} connection URL — click Test Connection or Save Source`)
        break
      }
      case 'loadDB': {
        const payload = readSourceForm()
        toast('Listing source databases…')
        const res = await api('/api/connections/source/databases', { method: 'POST', body: payload })
        if (!res.ok) throw new Error(res.error || 'Could not list databases')
        modal(
          'Source Databases',
          res.databases.length
            ? '<div class="resultlist">' + res.databases.map(d => `<button type="button" data-do="chooseDB" data-db="${esc(d)}">${ic('db', 18)}${esc(d)}</button>`).join('') + '</div>'
            : '<p>No user databases found.</p>'
        )
        break
      }
      case 'chooseDB': {
        const dbName = el?.dataset?.db
        const inp = $('#srcForm')?.elements?.database
        if (inp && dbName) inp.value = dbName
        if (appState.draftSource) appState.draftSource.database = dbName
        appState.formsDirty = true
        closeModal()
        toast('Selected database: ' + dbName)
        break
      }
      case 'testSrc': {
        const payload = readSourceForm()
        appState.draftSource = { ...(appState.draftSource || {}), ...payload }
        if (payload?.password) appState.draftSourcePassword = payload.password
        appState.formsDirty = true
        toast(`Testing ${payload?.engine || 'SQL'} connection…`)
        appState.lastSrcTest = await api('/api/connections/source/test', { method: 'POST', body: payload })
        render(true)
        toast(appState.lastSrcTest.ok ? 'Source database connected!' : 'Source connection test failed')
        break
      }
      case 'saveSrc': {
        const payload = readSourceForm()
        await api('/api/connections/source', { method: 'PUT', body: payload })
        appState.draftSourceEngine = null
        appState.draftSource = null
        appState.draftSourcePassword = ''
        appState.formsDirty = false
        await loadConnections()
        render(true)
        toast('Source SQL connection saved')
        break
      }
      case 'testDst': {
        const payload = readTargetForm()
        appState.draftTarget = { ...(appState.draftTarget || {}), ...payload }
        appState.formsDirty = true
        toast('Testing Cloud Spanner connection…')
        appState.lastTgtTest = await api('/api/connections/target/test', { method: 'POST', body: payload })
        render(true)
        toast(appState.lastTgtTest.ok ? 'Cloud Spanner connected!' : 'Spanner test failed')
        break
      }
      case 'saveDst': {
        const payload = readTargetForm()
        await api('/api/connections/target', { method: 'PUT', body: payload })
        appState.draftTarget = null
        appState.draftAuthMode = null
        appState.formsDirty = false
        await loadConnections()
        render(true)
        toast('Target Cloud Spanner connection saved')
        break
      }
      case 'signin': {
        const payload = readTargetForm()
        const res = await api('/api/connections/target/oauth/start', { method: 'POST', body: payload })
        window.open(res.auth_url, 'spanner_oauth', 'width=560,height=680')
        toast('Complete Google Sign-In in the popup window…')
        break
      }
      case 'initEmulator': {
        await api('/api/connections/emulator/init', { method: 'POST' })
        toast('Spanner emulator database initialized')
        break
      }
      case 'both': {
        const sPayload = readSourceForm()
        const tPayload = readTargetForm()
        if (sPayload) await api('/api/connections/source', { method: 'PUT', body: sPayload })
        if (tPayload) await api('/api/connections/target', { method: 'PUT', body: tPayload })
        await loadConnections()
        const name = `${appState.connInfo.source.database}-to-${appState.connInfo.target.database}`
        const created = await api('/api/migrations', {
          method: 'POST',
          body: {
            name,
            source_database: appState.connInfo.source.database,
            target_instance: appState.connInfo.target.instance,
            target_database: appState.connInfo.target.database,
          },
        })
        await loadMigrations(created.id)
        go(2)
        toast('Connections saved & migration created')
        break
      }
      case 'defaults':
        modal('Reset Connections to .env Defaults?', '<p>Removes UI-saved connection overrides and falls back to server <code>.env</code> defaults.</p>', 'Reset Connections', 'defaults')
        break

      /* ---------------- Schema & DDL ---------------- */
      case 'discover':
        if (!id) throw new Error('Select a migration first')
        toast('Discovering schema from source SQL database…')
        await api(`/api/migrations/${id}/discover-schema`, { method: 'POST', body: { sync: true } })
        await refreshActiveMigration(true)
        toast('Schema discovered & compatibility assessed')
        break
      case 'import':
        modal(
          'Import SQL DDL Offline (Universal Dialect)',
          '<p class="sub">Upload a <code>.sql</code> file or paste DDL from <b>MySQL, MariaDB, PostgreSQL, SQLite, SQL Server (T-SQL), Oracle, BigQuery, or Snowflake</b>.</p>'
          + '<label>Source SQL Dialect<select name="dialect">'
          + '<option value="mysql">MySQL / MariaDB</option>'
          + '<option value="postgres">PostgreSQL</option>'
          + '<option value="sqlite">SQLite</option>'
          + '<option value="tsql">Microsoft SQL Server (T-SQL)</option>'
          + '<option value="oracle">Oracle SQL</option>'
          + '<option value="bigquery">Google BigQuery</option>'
          + '<option value="snowflake">Snowflake</option>'
          + '<option value="auto">Auto-detect (ANSI SQL)</option>'
          + '</select></label>'
          + '<input type="file" id="importFile" accept=".sql,.txt">'
          + '<textarea name="sqlDraft" aria-label="SQL DDL" placeholder="CREATE TABLE ..." rows="8" required></textarea>',
          'Run Offline Discovery',
          'import'
        )
        break
      case 'review':
        if (!id) throw new Error('Select a migration first')
        await api(`/api/migrations/${id}/compatibility/approve`, { method: 'POST', body: {} })
        await refreshActiveMigration(true)
        toast('All pending compatibility findings approved')
        break
      case 'approveOne': {
        const fid = el?.dataset?.fid
        if (!id || !fid) break
        await api(`/api/migrations/${id}/compatibility/approve`, { method: 'POST', body: { finding_ids: [fid] } })
        await refreshActiveMigration(true)
        toast(`Approved finding ${fid}`)
        break
      }
      case 'generate':
        if (!id) throw new Error('Select a migration first')
        toast('Generating GoogleSQL DDL…')
        await api(`/api/migrations/${id}/generate-ddl`, { method: 'POST', body: { sync: true } })
        schemaTab = 1
        await refreshActiveMigration(true)
        toast('GoogleSQL DDL generated')
        break
      case 'approve':
        if (!id) throw new Error('Select a migration first')
        await api(`/api/migrations/${id}/ddl/approve`, { method: 'POST' })
        await refreshActiveMigration(true)
        toast('DDL approved')
        break
      case 'dry':
      case 'deploy': {
        if (!id) throw new Error('Select a migration first')
        const dryRun = a === 'dry'
        toast(dryRun ? 'Running Spanner DDL dry-run…' : 'Deploying schema to Cloud Spanner…')
        const res = await api(`/api/migrations/${id}/deploy-schema`, {
          method: 'POST',
          body: { dry_run: dryRun, auto_approve: false, defer_indexes: appState.deferIndexes, sync: true },
        })
        await refreshActiveMigration(true)
        const r = res.result || {}
        modal(
          dryRun ? 'DDL Dry-Run Result' : 'Schema Deployed to Cloud Spanner',
          summary([
            ['Applied statements', fmt(r.applied_count || 0)],
            ['Already present', fmt(r.already_present_count || 0)],
            ['Deferred indexes', fmt(r.deferred_indexes_count || 0)],
            ['Verified', r.verified ? 'YES' : 'NO'],
          ])
        )
        break
      }
      case 'copy': {
        const sql = appState.ddl?.ddl?.full_sql || ''
        if (!sql) { toast('No DDL generated yet'); break }
        await navigator.clipboard.writeText(sql)
        toast('GoogleSQL DDL copied to clipboard')
        break
      }
      case 'sql': {
        const sql = appState.ddl?.ddl?.full_sql || ''
        if (!sql) { toast('No DDL generated yet'); break }
        download(`${appState.snapshot?.target_database || 'spanner'}-schema.sql`, sql)
        break
      }

      /* ---------------- Bulk Migration ---------------- */
      case 'settings': {
        const p = appState.bulkParams
        modal(
          'Bulk Load Settings',
          `<p class="sub">Applied when starting or resuming a parallel bulk migration job.</p>
          <div class="pair">
            ${field('Commit Batch Size', 'batch_size', p.batch_size, 'number', 'min="1" max="50000"')}
            ${field('MySQL Fetch Size', 'fetch_size', p.fetch_size, 'number', 'min="10" max="100000"')}
          </div>
          <div class="pair">
            ${field('Parallel Workers', 'workers', p.workers, 'number', 'min="1" max="32"')}
            ${field('Partitions / Table', 'partitions_per_table', p.partitions_per_table, 'number', 'min="1" max="64"')}
          </div>`,
          'Save Settings',
          'settings'
        )
        break
      }
      case 'startLoad':
        if (!id) throw new Error('Select a migration first')
        await api(`/api/migrations/${id}/bulk/start`, { method: 'POST', body: { ...appState.bulkParams, reset_checkpoints: false } })
        await refreshActiveMigration(true)
        toast('Bulk migration enqueued')
        break
      case 'reset':
        modal('Reset Checkpoints & Restart Bulk Load?', '<p>Clears saved partition checkpoints for this migration and re-runs bulk load with idempotent upserts.</p>', 'Reset & Restart', 'reset')
        break
      case 'pause':
        if (!id) throw new Error('Select a migration first')
        await api(`/api/migrations/${id}/pause`, { method: 'POST', body: { reason: 'Operator paused from dashboard' } })
        await refreshActiveMigration(true)
        toast('Migration pause requested')
        break
      case 'resume':
        if (!id) throw new Error('Select a migration first')
        await api(`/api/migrations/${id}/resume`, { method: 'POST', body: { reason: 'Operator resumed from dashboard' } })
        await refreshActiveMigration(true)
        toast('Migration resumed')
        break
      case 'csv': {
        const rows = bulkTableRows().filter(t => filter === 'All tables' || t.state === filter)
        download(
          'thales-bulk-progress.csv',
          ['table,status,rows_migrated,total_rows,rows_per_second,retries,rejected', ...rows.map(t => [t.name, t.state, t.count, t.size, t.rate, t.retries, t.rejected].join(','))].join('\n'),
          'text/csv'
        )
        break
      }

      /* ---------------- CDC ---------------- */
      case 'cdcStart':
        if (!id) throw new Error('Select a migration first')
        await api(`/api/migrations/${id}/cdc/start`, { method: 'POST', body: { from_current: appState.cdcFromCurrent, dry_run: appState.cdcDryRun } })
        await refreshActiveMigration(true)
        toast('CDC replication job enqueued')
        break
      case 'cdcStop':
        if (!id) throw new Error('Select a migration first')
        await api(`/api/migrations/${id}/cdc/stop`, { method: 'POST' })
        await refreshActiveMigration(true)
        toast('CDC stop requested')
        break
      case 'cdcStreamPause':
      case 'cdcStreamResume': {
        if (!id) throw new Error('Select a migration first')
        const verb = a === 'cdcStreamPause' ? 'pause' : 'resume'
        toast(`Asking Datastream to ${verb}…`)
        appState.cdcPipeline = await api(`/api/migrations/${id}/cdc/stream/${verb}`, { method: 'POST' })
        render(true)
        toast(`Change stream ${verb === 'pause' ? 'paused' : 'resumed'}`)
        break
      }
      case 'cdcCheck':
        if (!id) throw new Error('Select a migration first')
        toast('Checking MySQL binlog readiness…')
        try {
          appState.cdcReadiness = await api(`/api/migrations/${id}/cdc/readiness`)
        } catch (err) {
          appState.cdcReadiness = { error: err.message }
        }
        render(true)
        break
      case 'cdcSampleHb':
        if (!id) throw new Error('Select a migration first')
        await api(`/api/migrations/${id}/cdc/heartbeat`, {
          method: 'POST',
          body: { connector: 'dashboard-probe', status: 'running', lag_seconds: 0.4, events_applied: 10, events_per_sec: 12.5, errors: 0, dlq_count: 0 },
        })
        await refreshActiveMigration(true)
        toast('Sample CDC heartbeat recorded')
        break

      /* ---------------- Validation ---------------- */
      case 'runValidation': {
        if (!id) throw new Error('Select a migration first')
        const checks = [...appState.valChecks]
        if (!checks.length) throw new Error('Select at least one validation check')
        await api(`/api/migrations/${id}/validation/run`, { method: 'POST', body: { checks } })
        await refreshActiveMigration(true)
        toast('Validation job enqueued')
        break
      }

      /* ---------------- Cutover & Rollback ---------------- */
      case 'prepareCutover':
        modal('Drain Changes & Verify?', `<p>Waits until every source change is applied, pauses the Datastream stream and compares all rows.${appState.freezeSource ? ' MySQL is set to <code>read_only=ON</code> first.' : ''} If a step fails, replication continues.</p>${appState.freezeSource ? '' : '<label class="checks-row"><input type="checkbox" name="stopped" required>All applications have stopped writing to the source</label>'}<label class="checks-row"><input type="checkbox" name="quick">Quick check: counts and sums only, no row comparison</label>`, 'Drain & Verify', 'prepareCutover')
        break
      case 'evalCutover':
        await loadPageData(6)
        toast('Cutover readiness re-evaluated')
        break
      case 'toggleCheck': {
        const key = el?.dataset?.key
        const nextStatus = el?.dataset?.next || 'done'
        if (!id || !key) break
        await api(`/api/migrations/${id}/cutover/checklist/${encodeURIComponent(key)}`, { method: 'PATCH', body: { status: nextStatus } })
        await loadPageData(6)
        toast(`Checklist "${key}" marked ${nextStatus}`)
        break
      }
      case 'execCutover':
        modal('Execute Cutover to Cloud Spanner?', `<p>Runs pre-cutover readiness gates, final consistency validation${appState.freezeSource ? ', freezes MySQL (read_only=ON)' : ''}, and transitions to <code>CUTOVER_IN_PROGRESS</code>.</p><label class="checks-row"><input type="checkbox" name="force">Force cutover (bypass optional blockers)</label>`, 'Execute Cutover', 'execCutover')
        break
      case 'completeCutover':
        modal('Mark Migration Completed?', '<p>Finalizes the observation window and transitions migration state to <b>COMPLETED</b>.</p><label>Notes (optional)<input type="text" name="notes" placeholder="Observation window passed cleanly"></label>', 'Mark Completed', 'completeCutover')
        break
      case 'execRollback':
        modal('Execute Controlled Rollback?', '<p>Unfreezes source MySQL (if read-only) and computes a target Spanner drift reconciliation report.</p><label>Rollback Reason<input type="text" name="reason" required minlength="3" placeholder="Explain why rollback is triggered"></label>', 'Execute Rollback', 'execRollback')
        break

      /* ---------------- Logs & Benchmark ---------------- */
      case 'logExport': {
        const text = (appState.logs || []).map(l => `[${fmtTime(l.at)}] [${l.level}] [${l.source}] ${l.message}`).join('\n')
        download('thales-migration-logs.txt', text || 'No logs')
        break
      }
      case 'benchmark': {
        if (!id) throw new Error('Select a migration first')
        toast('Loading performance & TCO report…')
        const rep = await api(`/api/migrations/${id}/benchmark/report`)
        const kpi = rep.migration_kpis?.summary || {}
        const prod = rep.economics?.production_estimate || {}
        const monthly = prod.spanner_monthly_usd?.total
        const avoided = prod.downtime_economics?.downtime_avoided_usd
        modal(
          'Performance, Scalability & Cost (TCO)',
          summary([
            ['Total Rows Copied', fmt(kpi.total_rows_copied || 0)],
            ['Avg / Peak Throughput', `${fmt(Math.round(kpi.avg_rows_per_sec || 0))} / ${fmt(Math.round(kpi.peak_rows_per_sec || 0))} rows/s`],
            ['Est. Monthly Spanner (1000 PU)', monthly != null ? '$' + fmt(Math.round(monthly)) : '—'],
            ['Dev / Free Trial (100 PU)', '$0 / month'],
            ['Downtime Cost Avoided', avoided != null ? '$' + fmt(Math.round(avoided)) : '—'],
          ]) + `<div class="actions">${btn('runBenchmark', 'Run OLTP Benchmark', 'play', 'outline')}</div>`
            + `<details class="json-details"><summary>Full Benchmark & Scalability JSON</summary><pre>${esc(JSON.stringify(rep, null, 2))}</pre></details>`,
          '',
          ''
        )
        break
      }
      case 'runBenchmark': {
        if (!id) throw new Error('Select a migration first')
        toast('Running Read/Write/Mixed OLTP workload benchmark…')
        await api(`/api/migrations/${id}/benchmark/run`, { method: 'POST', body: { mode: 'synthetic', operations: 120 } })
        toast('Benchmark completed!')
        await setAction('benchmark')
        break
      }
    }
  } catch (err) {
    toast('Error: ' + err.message)
  }
}

/* ------------------------------------------------------------------ Global Events */
document.addEventListener('click', e => {
  const el = e.target.closest('[data-do]')
  if (el) runClick(el)
  else if (e.target === $('#modal') && !e.target.querySelector('form')?.contains(e.target)) closeModal()
})

document.addEventListener('change', async e => {
  const el = e.target
  if (el.id === 'filter') {
    filter = el.value
    morph(() => { const b = $('.tablebox'); if (b) b.outerHTML = table(); $('#filter')?.focus({ preventScroll: true }) }, '.tablebox')
  } else if (el.id === 'range') {
    range = parseInt(el.value.split(' ')[1], 10) || 5
    morph(() => { const m = $('.metrics'); if (m) m.outerHTML = metrics(); $('#range')?.focus({ preventScroll: true }) }, '.metrics')
  } else if (el.id === 'findFilter') {
    schemaFilter = el.value
    morph(() => { render(true); $('#findFilter')?.focus({ preventScroll: true }) })
  } else if (el.id === 'srcEngine') {
    const cur = readSourceForm() || {}
    appState.draftSourceEngine = el.value
    appState.draftSource = { ...cur, engine: el.value, port: undefined, schema_name: undefined }
    appState.formsDirty = true
    appState.lastSrcTest = null
    render(true)
  } else if (el.closest('#srcForm')) {
    const cur = readSourceForm() || {}
    appState.draftSource = cur
    if (cur.password) appState.draftSourcePassword = cur.password
    appState.formsDirty = true
  } else if (el.id === 'authMode') {
    appState.draftAuthMode = el.value
    appState.draftTarget = { ...(readTargetForm() || {}), auth_mode: el.value }
    appState.formsDirty = true
    const m = el.value
    const o = $('#authOauthFields'), j = $('#authJsonFields'), fi = $('#authFileFields'), em = $('#authEmulatorFields')
    if (o) o.hidden = m !== 'oauth_manual'
    if (j) j.hidden = m !== 'service_account_json'
    if (fi) fi.hidden = m !== 'credentials_file'
    if (em) em.hidden = m !== 'emulator'
  } else if (el.closest('#dstForm')) {
    appState.draftTarget = readTargetForm()
    appState.formsDirty = true
  } else if (el.id === 'deferIndexesChk') {
    appState.deferIndexes = el.checked
  } else if (el.id === 'cdcFromCurrent') {
    appState.cdcFromCurrent = el.checked
  } else if (el.id === 'cdcDryRun') {
    appState.cdcDryRun = el.checked
  } else if (el.id === 'freezeMysqlChk') {
    appState.freezeSource = el.checked
  } else if (el.id === 'logLevelFilter') {
    appState.logLevel = el.value
    render(true)
  } else if (el.classList.contains('val-chk')) {
    if (el.checked) appState.valChecks.add(el.value)
    else appState.valChecks.delete(el.value)
  } else if (el.id === 'importFile') {
    const file = el.files?.[0]
    const area = $('textarea[name="sqlDraft"]')
    if (file && area) area.value = await file.text()
  }
})

document.addEventListener('focusout', () => {
  setTimeout(() => {
    if (deferredRender && !isUserEditing()) render(true)
  }, 180)
})

document.addEventListener('submit', e => {
  if (e.target.id === 'srcForm') { e.preventDefault(); setAction('saveSrc') }
  else if (e.target.id === 'dstForm') { e.preventDefault(); setAction('saveDst') }
})

document.addEventListener('input', e => {
  if (e.target.id === 'query') search(e.target.value)
  else if (e.target.closest('#srcForm')) {
    appState.formsDirty = true
    const cur = readSourceForm()
    if (cur) {
      appState.draftSource = cur
      if (e.target.name === 'password') appState.draftSourcePassword = e.target.value
    }
  } else if (e.target.closest('#dstForm')) {
    appState.formsDirty = true
    appState.draftTarget = readTargetForm()
  }
})

document.addEventListener('keydown', e => {
  const inInput = ['INPUT', 'TEXTAREA', 'SELECT'].includes(document.activeElement?.tagName)
  if (e.key === '/' && !$('#modal').open && !inInput) {
    e.preventDefault()
    setAction('search')
  }
  if (e.key === 'Escape' && !$('#modal').open && document.body.classList.contains('open')) {
    closeDrawer()
    $('#top [data-do="menu"]')?.focus({ preventScroll: true })
  }
  if (e.key === 'Enter' && e.target.id === 'query') {
    e.preventDefault()
    $('#results button')?.click()
  }
})

document.addEventListener('pointermove', e => {
  const el = e.target.closest('.graph')
  if (!el) return
  const list = el.dataset.values.split(',')
  const i = Math.round(Math.min(1, Math.max(0, (e.clientX - el.getBoundingClientRect().left) / el.clientWidth)) * (list.length - 1))
  const out = el.querySelector('output')
  if (!out) return
  out.style.left = Math.min(83, Math.max(17, i * 100 / Math.max(1, list.length - 1))) + '%'
  out.textContent = fmt(Number(list[i])) + ' rows/s'
})

window.addEventListener('beforeunload', () => {
  closeRealtime()
})

window.addEventListener('message', async ev => {
  if (ev.data?.type === 'spanner-oauth-done') {
    await loadConnections()
    render(true)
    toast('Google Cloud Spanner authorized & refresh token saved!')
  }
})

$('#modal').addEventListener('submit', async e => {
  e.preventDefault()
  const fd = new FormData(e.target)
  const data = Object.fromEntries(fd)
  const id = appState.activeId
  try {
    switch (overlay) {
      case 'new': {
        const created = await api('/api/migrations', {
          method: 'POST',
          body: {
            name: String(data.name || '').trim(),
            source_database: String(data.source_database || '').trim() || null,
            target_instance: String(data.target_instance || '').trim() || null,
            target_database: String(data.target_database || '').trim() || null,
          },
        })
        closeModal()
        await loadMigrations(created.id)
        toast('Migration created: ' + created.name)
        return
      }
      case 'defaults':
        await api('/api/connections/reset', { method: 'POST' })
        appState.draftSourceEngine = null
        appState.draftSource = null
        appState.draftSourcePassword = ''
        appState.draftTarget = null
        appState.formsDirty = false
        appState.draftAuthMode = null
        appState.lastSrcTest = null
        appState.lastTgtTest = null
        await loadConnections()
        closeModal()
        render(true)
        toast('Connections reset to .env defaults')
        return
      case 'import':
        if (!id) throw new Error('Select a migration first')
        toast(`Running offline SQLGlot discovery (${data.dialect || 'mysql'})…`)
        await api(`/api/migrations/${id}/discover-schema`, { method: 'POST', body: { ddl_text: data.sqlDraft, dialect: data.dialect || 'mysql', sync: true } })
        closeModal()
        await refreshActiveMigration(true)
        toast('Offline DDL discovered & assessed')
        return
      case 'settings':
        appState.bulkParams = {
          batch_size: Number(data.batch_size || 2000),
          fetch_size: Number(data.fetch_size || 5000),
          workers: Number(data.workers || 6),
          partitions_per_table: Number(data.partitions_per_table || 8),
        }
        closeModal()
        render(true)
        toast('Bulk load settings updated')
        return
      case 'reset':
        if (!id) throw new Error('Select a migration first')
        await api(`/api/migrations/${id}/bulk/start`, { method: 'POST', body: { ...appState.bulkParams, reset_checkpoints: true } })
        closeModal()
        await refreshActiveMigration(true)
        toast('Bulk checkpoints reset & load restarted')
        return
      case 'prepareCutover':
        if (!id) throw new Error('Select a migration first')
        await api(`/api/migrations/${id}/cutover/prepare`, {
          method: 'POST',
          body: {
            freeze_source: appState.freezeSource,
            writes_stopped: Boolean(e.target.elements.stopped?.checked),
            quick: Boolean(e.target.elements.quick?.checked),
          },
        })
        closeModal()
        await loadPageData(6)
        toast('Cutover preparation started. Progress is in the logs.')
        return
      case 'execCutover':
        if (!id) throw new Error('Select a migration first')
        toast('Executing cutover…')
        await api(`/api/migrations/${id}/cutover/approve`, {
          method: 'POST',
          body: { freeze_source: appState.freezeSource, run_final_validation: true, force: Boolean(e.target.elements.force?.checked) },
        })
        closeModal()
        await refreshActiveMigration(true)
        toast('Cutover in progress!')
        return
      case 'completeCutover':
        if (!id) throw new Error('Select a migration first')
        await api(`/api/migrations/${id}/cutover/complete`, { method: 'POST', body: { notes: data.notes || null } })
        closeModal()
        await refreshActiveMigration(true)
        toast('Migration marked COMPLETED!')
        return
      case 'execRollback':
        if (!id) throw new Error('Select a migration first')
        await api(`/api/migrations/${id}/cutover/rollback`, { method: 'POST', body: { reason: data.reason, unfreeze_source: true } })
        closeModal()
        await refreshActiveMigration(true)
        toast('Rollback executed — reconciliation report generated')
        return
    }
  } catch (err) {
    toast('Error: ' + err.message)
  }
})

/* ------------------------------------------------------------------ Boot */
smallScreen.addEventListener('change', () => {
  document.body.classList.remove('open')
  updateMenu()
})

async function boot() {
  // Support ?tab=overview|connections|schema|bulk|cdc|validation|cutover|logs deep links
  const tabParam = new URLSearchParams(location.search).get('tab')
  const tabMap = { overview: 0, connections: 1, schema: 2, bulk: 3, cdc: 4, validation: 5, cutover: 6, logs: 7 }
  if (tabParam && tabMap[tabParam.toLowerCase()] !== undefined) page = tabMap[tabParam.toLowerCase()]

  shell()
  render(true)
  try {
    await loadConnections()
    await loadMigrations()
    startAuxPoller()
  } catch (err) {
    toast('Backend connection error: ' + err.message)
  }
}

boot()
