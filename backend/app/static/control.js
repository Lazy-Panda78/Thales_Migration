/* Live Control Plane, Connections, Schema & DDL, Bulk Tools, CDC, Validation, Cutover & Logs Views */
const stages = [
  'CREATED',
  'SCHEMA_DISCOVERED',
  'COMPATIBILITY_ASSESSED',
  'DDL_REVIEWED',
  'TARGET_SCHEMA_READY',
  'BULK_MIGRATION_RUNNING',
  'BULK_MIGRATION_COMPLETE',
  'CDC_RUNNING',
  'VALIDATION_RUNNING',
  'CUTOVER_READY',
  'COMPLETED',
]

const stepNames = [
  ['Created', ''],
  ['Schema', 'discovered'],
  ['Compatibility', 'assessed'],
  ['DDL', 'reviewed'],
  ['Target schema', 'ready'],
  ['Bulk load', 'running'],
  ['Bulk load', 'complete'],
  ['CDC', 'running'],
  ['Validation', 'running'],
  ['Cutover', 'ready'],
  ['Cutover', 'complete'],
]

const stageLinks = ['page0', 'page2', 'page2', 'ddl', 'ddl', 'page3', 'page3', 'page4', 'page5', 'page6', 'page6']
const openPlanes = new Map([[0, true], [3, true]])

function stageIndexFromState(stateStr, pausedFrom) {
  const s = (stateStr || 'CREATED').toUpperCase()
  if (s === 'COMPLETED') return 10
  if (s === 'CUTOVER_IN_PROGRESS') return 9
  const direct = stages.indexOf(s)
  if (direct >= 0) return direct
  if (pausedFrom) {
    const pf = stages.indexOf(String(pausedFrom).toUpperCase())
    if (pf >= 0) return pf
  }
  const bulk = currentBulk()
  if (bulk.tables_total > 0 && bulk.tables_completed === bulk.tables_total) return 6
  if (bulk.rows_copied > 0) return 5
  return 0
}

function prettyState(s) {
  if (!s) return 'Ready'
  const map = {
    CREATED: 'Created',
    SOURCE_CONNECTED: 'Source connected',
    SCHEMA_DISCOVERED: 'Schema discovered',
    COMPATIBILITY_ASSESSED: 'Assessed',
    DDL_REVIEWED: 'DDL reviewed',
    TARGET_SCHEMA_READY: 'Schema ready',
    BULK_MIGRATION_RUNNING: 'Running',
    BULK_MIGRATION_COMPLETE: 'Bulk complete',
    CDC_RUNNING: 'CDC running',
    VALIDATION_RUNNING: 'Validating',
    CUTOVER_READY: 'Cutover ready',
    CUTOVER_IN_PROGRESS: 'Cutting over',
    COMPLETED: 'Completed',
    PAUSED: 'Paused',
    FAILED: 'Failed',
    NEEDS_ATTENTION: 'Needs attention',
  }
  return map[s] || s.replaceAll('_', ' ')
}

function controlPlane() {
  const mig = appState.snapshot
  const open = openPlanes.get(page) === true
  const rawState = mig?.state || 'CREATED'
  const isPaused = rawState === 'PAUSED'
  const isFailed = rawState === 'FAILED' || rawState === 'NEEDS_ATTENTION'
  const isDone = rawState === 'COMPLETED'
  const ix = stageIndexFromState(rawState, mig?.paused_from_state)

  const bulk = currentBulk()
  const pc = Number(bulk.percent_complete || 0).toFixed(2)
  const cdc = appState.cdc || mig?.cdc || {}
  const cdcLabel = cdc.connected
    ? (cdc.lag_seconds != null ? `${Number(cdc.lag_seconds).toFixed(1)}s lag` : 'Running')
    : (cdc.status && cdc.status !== 'no_data' ? cdc.status.replaceAll('_', ' ') : 'No heartbeat')
  const cdcSub = cdc.connected
    ? `${fmt(cdc.events_applied || 0)} events · DLQ ${cdc.dlq_count || 0}`
    : (cdc.active_job ? `Worker job: ${cdc.active_job.status}` : 'Waiting for CDC heartbeat')

  const val = mig?.validation
  const valStatus = appState.validationStatus
  let valLabel = 'Pending'
  let valSub = 'Run validation after bulk load'
  if (valStatus?.active) {
    valLabel = 'Running'
    const vp = valStatus.progress || {}
    valSub = `${vp.phase || 'validating'} · ${vp.current_table || ''} (${Number(vp.percent_complete || 0).toFixed(0)}%)`
  } else if (val) {
    valLabel = val.passed ? 'Passed' : 'Failed'
    valSub = `${val.summary?.tables_passed ?? 0}/${val.summary?.tables_checked ?? 0} tables · ${val.total_discrepancies ?? 0} discrepancies`
  }

  const progress = stages.map((v, i) => {
    const passed = i < ix || isDone
    const now = i === ix && !isDone
    const cls = passed
      ? 'passedStep'
      : now
        ? (isPaused ? 'pausedStep' : isFailed ? 'failedStep' : 'activeStep')
        : 'nextStep'
    const label = stepNames[i]
    const glyph = passed ? ic('check', 15) : (now && isPaused ? ic('pause', 13) : i + 1)
    return `<li class="${cls}"><button type="button" data-do="${stageLinks[i]}" title="${esc(v)}" aria-label="${esc(v)}" ${now ? 'aria-current="step"' : ''}><span class="node">${glyph}</span><span class="nodeText">${label[0]}<span>${label[1]}</span></span></button></li>`
  }).join('')

  const stat = (icon, label, value, note, code = '') =>
    `<div class="reading"><dt>${ic(icon, 16)}${label}</dt><dd ${code ? 'title="' + esc(code) + '"' : ''}>${value}</dd><dd>${note}</dd></div>`

  const jobLabel = mig ? esc(mig.name) : 'No migration selected'
  const subLabel = mig
    ? `${esc(mig.source_database)} → ${esc(mig.target_instance)}/${esc(mig.target_database)}`
    : 'Configure connections and start a migration'

  const rtMode = appState.realtimeMode
  const sseCls = (rtMode === 'neon' || appState.sseConnected) ? 'stream live' : 'stream warn'
  const sseText = rtMode === 'neon' ? 'Neon Realtime · Live' : (appState.sseConnected ? 'SSE · Live' : 'Polling · 2s')
  const canPause = Boolean(mig && !isPaused && !isDone)
  const canResume = Boolean(mig && (isPaused || isFailed))

  return `<section class="control" aria-label="Migration control plane" data-expanded="${open}">
  <div class="controlHead">
    <button class="fold" type="button" data-do="fold" aria-expanded="${open}" aria-controls="planeContent" aria-label="${open ? 'Collapse' : 'Expand'} control plane">
      <span class="symbol">${ic('pulse', 21)}</span>
      <span class="planeTitle"><strong>Control plane</strong></span>
      <span class="brief"><span>${esc(prettyState(rawState))}</span><span>Bulk · ${pc}%</span><span>Validation · ${esc(valLabel)}</span></span>
      <span class="caret">${ic('down', 18)}</span>
    </button>
  </div>
  <div id="planeContent" class="reveal" ${open ? '' : 'inert'}>
    <div class="clip"><div class="planeInside">
      <div class="planeIntro">
        <div><h2>Thales Enterprise DB Migration Control Plane</h2><p class="sub">${esc(appState.connInfo?.source?.engine_label || 'Universal SQL')} → Google Cloud Spanner · Deterministic rule-based orchestrator</p></div>
        ${btn('stream', sseText, 'pulse', sseCls, 'Live Server-Sent Events connection status')}
      </div>
      <ol class="workflow" aria-label="Migration stages">${progress}</ol>
      <dl class="readings">
        ${stat('bulk', 'Current stage', esc(prettyState(rawState)), `Step ${ix + 1} of 11 · ${esc(rawState)}`, rawState)}
        ${stat('table', 'Bulk progress', `${pc}%${bar(pc, Number(pc) >= 100 ? 'Completed' : isPaused ? 'Paused' : isFailed ? 'Failed' : 'Running')}`, `${fmt(bulk.rows_copied || 0)} / ${fmt(bulk.total_rows || 0)} rows <span>· ${fmt(bulk.total_retries || 0)} retries</span>`)}
        ${stat('pulse', 'CDC status & lag', esc(cdcLabel), esc(cdcSub))}
        ${stat('shield', 'Validation', esc(valLabel), esc(valSub))}
      </dl>
      <div class="planeFoot">
        <button class="runName" data-do="switch" type="button" aria-label="Select migration" title="${jobLabel}">
          <span>${ic('db', 16)}${jobLabel}${ic('down', 14)}</span>
          <small>${subLabel}</small>
        </button>
        <div class="runActions">
          <button class="outline" data-do="pause" ${canPause ? '' : 'disabled'}>${ic('pause', 16)}Pause</button>
          <button class="outline" data-do="resume" ${canResume ? '' : 'disabled'}>${ic('play', 16)}Resume</button>
          ${btn('refresh', 'Refresh', 'refresh', 'outline')}
        </div>
      </div>
    </div></div>
  </div>
</section>`
}

function foldPlane() {
  const panel = $('.control'), trigger = panel?.querySelector('.fold')
  if (!panel || !trigger) return
  const open = trigger.getAttribute('aria-expanded') !== 'true'
  openPlanes.set(page, open)
  panel.dataset.expanded = String(open)
  trigger.setAttribute('aria-expanded', String(open))
  trigger.setAttribute('aria-label', (open ? 'Collapse' : 'Expand') + ' control plane')
  panel.querySelector('#planeContent').inert = !open
}

function connections() {
  const info = appState.connInfo || {}
  const baseSrc = info.source || {}
  const src = appState.draftSource ? { ...baseSrc, ...appState.draftSource } : baseSrc
  const baseTgt = info.target || {}
  const tgt = appState.draftTarget ? { ...baseTgt, ...appState.draftTarget } : baseTgt
  const store = info.state_store || {}
  const authMode = appState.draftAuthMode || tgt.auth_mode || 'oauth_manual'
  const srcEngine = appState.draftSourceEngine || src.engine || 'mysql'
  const srcTest = appState.lastSrcTest
  const tgtTest = appState.lastTgtTest

  const engineOptions = [
    ['mysql', 'MySQL 8.0 (Workbench / Cloud / OCI / RDS / Azure)'],
    ['mariadb', 'MariaDB'],
    ['postgresql', 'PostgreSQL (Local / Neon / Supabase / RDS / Cloud SQL / Azure)'],
    ['sqlite', 'SQLite (.db / .sqlite3 local file)'],
    ['mssql', 'Microsoft SQL Server / Azure SQL (MSSQL)'],
    ['oracle', 'Oracle Database'],
  ]
  const engineDefaults = {
    mysql: { port: 3306, user: 'root', schema: '', dbPlaceholder: 'b2b_software_migration', hint: 'Supports local MySQL Workbench, Oracle Cloud, Azure, AWS RDS, GCP Cloud SQL, and MariaDB with real-time binlog CDC.' },
    mariadb: { port: 3306, user: 'root', schema: '', dbPlaceholder: 'app_db', hint: 'Supports MariaDB 10.x/11.x with MySQL-compatible schema discovery, bulk load, validation, and binlog CDC.' },
    postgresql: { port: 5432, user: 'postgres', schema: 'public', dbPlaceholder: 'neondb', hint: 'Supports PostgreSQL (Neon, Supabase, RDS, Cloud SQL, Azure, CockroachDB, local). Uses psycopg3 with SSL & WAL logical check.' },
    sqlite: { port: 0, user: '', schema: 'main', dbPlaceholder: './state.db', hint: 'Point directly to any local SQLite .db / .sqlite / .sqlite3 file — zero external drivers required.' },
    mssql: { port: 1433, user: 'sa', schema: 'dbo', dbPlaceholder: 'SalesDB', hint: 'Supports SQL Server & Azure SQL (requires pymssql for live connections, or use Offline T-SQL DDL Import).' },
    oracle: { port: 1521, user: 'system', schema: '', dbPlaceholder: 'FREE', hint: 'Enter Oracle Service Name in Database (requires oracledb for live connections, or use Offline Oracle DDL Import).' },
  }
  const ed = engineDefaults[srcEngine] || engineDefaults.mysql
  const isSqlite = srcEngine === 'sqlite'
  const showSchema = srcEngine === 'postgresql' || srcEngine === 'mssql' || srcEngine === 'oracle'
  const engineTitle = (engineOptions.find(([k]) => k === srcEngine)?.[1] || 'SQL').split(' (')[0]
  const portVal = (src.engine === srcEngine && src.port != null) ? src.port : ed.port
  const schemaVal = (src.engine === srcEngine && src.schema_name) ? src.schema_name : ed.schema

  const authOptions = [
    ['oauth_manual', 'Manual OAuth fields (Client ID, Secret & Refresh Token)'],
    ['adc', 'Application Default Credentials (ADC)'],
    ['service_account_json', 'Service Account / OAuth JSON'],
    ['credentials_file', 'Credentials File Path'],
    ['emulator', 'Local Spanner Emulator'],
  ]

  const srcBadge = src.origin === 'ui_saved' ? '<span class="tag">Saved in UI</span>' : '<span class="tag">.env default</span>'
  const tgtBadge = tgt.origin === 'ui_saved' ? '<span class="tag">Saved in UI</span>' : '<span class="tag">.env default</span>'

  const srcStatusHtml = srcTest
    ? (srcTest.ok
        ? `<div class="snapshot"><b>Connected · ${esc(srcTest.flavor || engineTitle)} ${esc(srcTest.version || '')}</b><span>Database: ${esc(srcTest.database || src.database || '—')} · Tables: ${srcTest.tables ?? '—'} · Read-only: ${srcTest.read_only ? 'ON' : 'OFF'}</span><small>CDC ready: ${srcTest.cdc_ready ? 'YES' : 'NO'}${srcTest.cdc_errors?.length ? ' · ' + esc(srcTest.cdc_errors.join('; ')) : ''}</small></div>`
        : `<div class="banner-err"><b>Source connection failed:</b> ${esc(srcTest.error || 'Unknown error')}</div>`)
    : `<div class="snapshot"><b>Configured source · ${esc(src.engine_label || engineTitle)}</b><span>${esc(src.dsn || 'Not configured')}</span><small>TLS: ${src.tls ? 'ON' : 'OFF'} · Password: ${src.has_password ? 'saved (leave blank to keep)' : 'not set'}</small></div>`

  const tgtStatusHtml = tgtTest
    ? (tgtTest.ok
        ? `<div class="snapshot"><b>Connected · Cloud Spanner</b><span>${esc(tgt.instance || '')}/${esc(tgt.database || '')}</span><small>Existing tables: ${tgtTest.tables != null ? tgtTest.tables : 'verified'} · Auth: ${esc(tgt.auth_mode || authMode)}</small></div>`
        : `<div class="banner-err"><b>Spanner test failed:</b> ${esc(tgtTest.error || 'Unknown error')}</div>`)
    : `<div class="snapshot"><b>Configured target · Cloud Spanner</b><span>${esc(tgt.path || 'Not configured')}</span><small>Auth mode: ${esc(tgt.auth_mode || authMode)}${tgt.service_account_email ? ' · ' + esc(tgt.service_account_email) : ''}</small></div>`

  return `<div class="flex"><h2>Overview & connections</h2><small>Universal SQL source store · MySQL · MariaDB · PostgreSQL · SQLite · SQL Server · Oracle</small></div>
<div class="pair systems">
  <section class="stack">
    <div class="flex"><h2>${mysql} Source SQL Database</h2>${srcBadge}</div>
    <form id="srcForm" autocomplete="off">
      <label>SQL Engine
        <select name="engine" id="srcEngine">
          ${engineOptions.map(([val, lbl]) => `<option value="${val}" ${srcEngine === val ? 'selected' : ''}>${esc(lbl)}</option>`).join('')}
        </select>
      </label>
      <div class="flex aligned">
        <label>Quick Paste Connection URL (optional)<input type="text" id="srcUriInput" placeholder="postgresql://user:pass@host:5432/db?sslmode=require or mysql://... or sqlite:///app.db"></label>
        ${btn('parseUri', 'Auto-Fill', 'link', 'outline')}
      </div>
      <div ${isSqlite ? 'hidden' : ''}>
        <div class="split">
          <label>Hostname / IP<input type="text" name="host" value="${esc(src.host && src.host !== 'local' ? src.host : '')}" placeholder="127.0.0.1" ${isSqlite ? '' : 'required'}></label>
          <label>Port<input type="number" name="port" value="${esc(portVal)}" min="0" max="65535" ${isSqlite ? '' : 'required'}></label>
        </div>
        <div class="pair">
          <label>Username<input type="text" name="user" value="${esc(appState.draftSource?.user ?? (baseSrc.engine === srcEngine ? (baseSrc.user || '') : ed.user))}" placeholder="${esc(ed.user)}" ${isSqlite ? '' : 'required'}></label>
          <label>Password<input type="password" name="password" value="${esc(appState.draftSourcePassword || '')}" placeholder="${baseSrc.has_password ? '•••••• (saved — leave blank to keep)' : 'Enter password'}"></label>
        </div>
      </div>
      <div class="flex aligned">
        <label>${isSqlite ? 'SQLite Database File Path' : 'Database / Service Name'}<input type="text" name="database" value="${esc(src.database || '')}" placeholder="${esc(ed.dbPlaceholder)}" required></label>
        ${isSqlite ? '' : btn('loadDB', 'Load DBs', 'db', 'outline')}
      </div>
      <div ${showSchema ? '' : 'hidden'}>
        <label>Schema Name<input type="text" name="schema_name" value="${esc(schemaVal)}" placeholder="${esc(ed.schema || 'public')}"></label>
      </div>
      <div ${isSqlite ? 'hidden' : ''}>
        <label class="check"><input name="ssl_enabled" type="checkbox" ${src.ssl_enabled ? 'checked' : ''}>Enable SSL / TLS (required for Neon, Supabase, Azure, RDS, Cloud SQL)</label>
        <label>Optional SSL CA path<input type="text" name="ssl_ca" value="${esc(src.ssl_ca || '')}" placeholder="Optional path to CA certificate"></label>
      </div>
      <p class="sub">${esc(ed.hint)}</p>
      <div class="actions">
        ${btn('testSrc', 'Test Connection', '', 'outline')}
        ${btn('saveSrc', 'Save Source', '', 'primary')}
      </div>
    </form>
    ${srcStatusHtml}
  </section>

  <section class="stack">
    <div class="flex"><h2>${spanner} Target: Google Cloud Spanner</h2>${tgtBadge}</div>
    <form id="dstForm" autocomplete="off">
      <label>GCP Project ID<input type="text" name="project" value="${esc(tgt.project || '')}" placeholder="my-gcp-project-id" required></label>
      <div class="pair">
        <label>Spanner Instance ID<input type="text" name="instance" value="${esc(tgt.instance || '')}" placeholder="thales-migration-dev" required></label>
        <label>Spanner Database ID<input type="text" name="database" value="${esc(tgt.database || '')}" placeholder="thales_tool_demo" required></label>
      </div>
      <label>Authentication Mode
        <select name="auth_mode" id="authMode">
          ${authOptions.map(([val, lbl]) => `<option value="${val}" ${authMode === val ? 'selected' : ''}>${esc(lbl)}</option>`).join('')}
        </select>
      </label>

      <div id="authOauthFields" ${authMode === 'oauth_manual' ? '' : 'hidden'}>
        <label>OAuth Client ID<input type="text" name="oauth_client_id" value="${esc(tgt.oauth_client_id || '')}" placeholder="xxxx.apps.googleusercontent.com"></label>
        <div class="pair">
          <label>OAuth Client Secret<input type="password" name="oauth_client_secret" value="${esc(appState.draftTarget?.oauth_client_secret || '')}" placeholder="${baseTgt.has_oauth_secret ? '•••••• (saved — leave blank to keep)' : 'Enter OAuth client secret'}"></label>
          <label>OAuth Refresh Token<input type="password" name="oauth_refresh_token" value="${esc(appState.draftTarget?.oauth_refresh_token || '')}" placeholder="${baseTgt.has_oauth_refresh_token ? '•••••• (saved — leave blank to keep)' : 'Or click Sign in with Google'}"></label>
        </div>
        <div class="actions">${btn('signin', 'Sign in with Google (Auto-Fill Token)', 'link', 'outline')}</div>
      </div>

      <div id="authJsonFields" ${authMode === 'service_account_json' ? '' : 'hidden'}>
        <label>Service Account / OAuth JSON<textarea name="credentials_json" placeholder="${tgt.has_credentials_json ? 'Saved on server — paste new JSON only to replace' : 'Paste Google service_account or authorized_user JSON'}"></textarea></label>
      </div>

      <div id="authFileFields" ${authMode === 'credentials_file' ? '' : 'hidden'}>
        <label>Credentials File Path<input type="text" name="credentials_path" value="${esc(tgt.credentials_path || '')}" placeholder="/path/to/gcp-adc.json"></label>
      </div>

      <div id="authEmulatorFields" ${authMode === 'emulator' ? '' : 'hidden'}>
        <label>Emulator Host<input type="text" name="emulator_host" value="${esc(tgt.emulator_host || 'localhost:9010')}" placeholder="localhost:9010"></label>
        <div class="actions">${btn('initEmulator', 'Init Emulator Database', 'db', 'outline')}</div>
      </div>

      <div class="actions">
        ${btn('testDst', 'Test Spanner Connection', '', 'outline')}
        ${btn('saveDst', 'Save Target', '', 'primary')}
      </div>
    </form>
    ${tgtStatusHtml}
  </section>
</div>

<section class="flex activeconfig">
  <div>
    <b>Active Source</b> · ${esc(src.dsn || '—')} (TLS: ${src.tls ? 'ON' : 'OFF'})<br>
    <b>Active Target</b> · ${esc(tgt.path || '—')} (Auth: ${esc(tgt.auth_mode || '—')})<br>
    <b>State Store</b> · ${esc(store.backend || 'sqlite')} &nbsp;·&nbsp; <b>Execution Mode</b> · ${esc(store.execution_mode || 'worker')}
  </div>
  <div class="actions">
    ${btn('both', 'Save Both & Start Migration', 'plus', 'primary')}
    ${btn('defaults', 'Reset to .env Defaults', 'reset', 'outline')}
  </div>
</section>`
}

function recent() {
  const jobsList = appState.snapshot?.jobs || []
  const rowsData = jobsList.map(j => [
    `<code>${esc(j.type)}</code>`,
    badge(j.status || 'unknown'),
    esc(j.worker_id || 'inline'),
    esc(fmtTime(j.finished_at || j.started_at || j.created_at)),
    j.error ? `<span title="${esc(j.error)}" style="color:#b42318">${esc(String(j.error).slice(0, 90))}</span>` : '—',
  ])
  return panel(
    `Recent jobs <span class="count">${jobsList.length}</span>`,
    rowsData.length
      ? grid(['Type', 'Status', 'Worker', 'Finished / Updated', 'Error'], rowsData)
      : '<div class="empty-state"><p>No jobs recorded for this migration yet.</p></div>'
  )
}

function stateHistoryPanel() {
  const hist = [...(appState.snapshot?.state_history || [])].reverse()
  const rowsData = hist.map(h => [
    esc(fmtTime(h.at)),
    `<code>${esc(h.from || '—')}</code>`,
    `<code>${esc(h.to || '—')}</code>`,
    esc(h.actor || '—'),
    esc(h.reason || '—'),
  ])
  return `<div id="audit">${panel(
    `State machine history <span class="count">${hist.length}</span>`,
    rowsData.length
      ? grid(['Time', 'From', 'To', 'Actor', 'Reason'], rowsData)
      : '<div class="empty-state"><p>No state transitions yet.</p></div>',
    btn('logExport', 'Export log', 'download', 'outline')
  )}</div>`
}

function overview() {
  return connections() + recent() + stateHistoryPanel()
}

function bulkTools() {
  const opts = appState.bulkParams
  const rowsList = bulkTableRows()
  const allExpanded = rowsList.length > 0 && expanded.size === rowsList.length
  return `<section class="bulkTools">
  <div class="flex">
    <div>
      <h2>Bulk data migration</h2>
      <p class="sub">Pipelined prefetch + parallel keyset checkpoints · Commit ${fmt(opts.batch_size)} · Fetch ${fmt(opts.fetch_size)} · ${opts.workers} workers · ${opts.partitions_per_table} partitions</p>
    </div>
    <div class="actions">
      ${btn('checkpoints', allExpanded ? 'Collapse checkpoints' : 'Show checkpoints', 'table', 'outline')}
      ${btn('settings', 'Load settings', 'tune', 'outline')}
      ${btn('startLoad', 'Start / Resume Bulk Load', 'play', 'primary')}
      ${btn('reset', 'Reset & Restart', 'reset', 'outline')}
    </div>
  </div>
</section>`
}

function schema() {
  if (!appState.snapshot) {
    return `<section class="empty-state"><h2>No migration selected</h2><p>Create or select a migration first to discover schema, review 35 compatibility rules, and deploy GoogleSQL DDL.</p>${btn('new', 'New migration', 'plus', 'primary')}</section>`
  }
  const compWrap = appState.compatibility
  const comp = compWrap?.report
  const findingsList = comp?.findings || []
  const summaryMeta = comp?.summary || {}
  const ddlWrap = appState.ddl
  const ddl = ddlWrap?.ddl
  const depWrap = appState.deployment

  const filteredFindings = findingsList.filter(f => {
    if (schemaFilter === 'All findings') return true
    return String(f.classification || '').toUpperCase() === schemaFilter.toUpperCase()
  })

  const findingRows = filteredFindings.map(f => {
    const cls = String(f.classification || 'supported').toUpperCase()
    const obj = esc(f.object || f.object_name || f.table || '—').replaceAll('.', '.<wbr>').replaceAll('_', '_<wbr>').replaceAll('(', '<wbr>(')
    const rule = esc(f.rule_id || '—').replaceAll('_', '_<wbr>')
    const detailHtml = `${esc(f.details || f.message || '')}${f.recommendation ? `<p class="sub">${esc(f.recommendation)}</p>` : ''}`
    const apprHtml = f.requires_approval
      ? (f.approved
          ? badge('Approved')
          : `<button type="button" class="outline pill-btn" data-do="approveOne" data-fid="${esc(f.id)}">Approve</button>`)
      : badge('OK')
    return [esc(f.id || '—'), badge(cls), obj, rule, detailHtml, apprHtml]
  })

  const tabs = `<div class="tabs">${btn('findings', 'Assessment', 'shield', schemaTab ? '' : 'active')}${btn('ddl', 'GoogleSQL DDL', 'code', schemaTab ? 'active' : '')}</div>`

  const reportHtml = `<div class="findings"><section class="tablebox">
    <div class="stack intro">
      <h2>Schema discovery & compatibility assessment</h2>
      <div class="actions">
        ${btn('discover', 'Discover from Source DB', 'db', 'primary')}
        ${btn('import', 'Import SQL DDL Offline', 'code', 'outline')}
        ${btn('review', 'Approve Pending Findings', 'check', 'outline')}
      </div>
      <div class="flex">
        <span class="sub">
          Tables: <b>${summaryMeta.tables ?? appState.schemaInv?.inventory?.tables?.length ?? 0}</b>
          &nbsp;·&nbsp; Overall: ${badge(comp?.overall_classification || 'Pending')}
          &nbsp;·&nbsp; Pending approvals: <b>${summaryMeta.pending_approvals ?? 0}</b>
        </span>
        <select id="findFilter" aria-label="Filter findings">
          ${opt(['All findings', 'WARNING', 'CONVERTIBLE', 'SUPPORTED', 'UNSUPPORTED'], schemaFilter)}
        </select>
      </div>
    </div>
    ${findingRows.length
      ? grid(['ID', 'Class', 'Object', 'Rule', 'Details & Recommendation', 'Approval'], findingRows)
      : '<div class="empty-state"><p>Click <b>Discover from Source DB</b> or <b>Import SQL DDL Offline</b> to run the 35 deterministic compatibility rules.</p></div>'}
  </section></div>`

  const ddlSql = ddl?.full_sql || ''
  const dep = depWrap?.deployment
  const ddlMeta = ddl
    ? `<b>Version v${ddlWrap.version}</b> · Status: ${esc(ddlWrap.status)} · Checksum: <code>${esc((ddlWrap.checksum || '').slice(0, 16))}</code> · Statements: <b>${ddl.statements?.length ?? 0}</b>`
      + (dep ? `<br><b>Last Deploy v${depWrap.version}</b> · Applied: ${dep.applied_count} · Already present: ${dep.already_present_count} · Verified: ${dep.verified ? 'YES' : 'NO'}${dep.deferred_indexes_count ? ` · Deferred indexes: ${dep.deferred_indexes_count}` : ''}` : '')
    : 'Generate GoogleSQL DDL after discovering your source SQL schema.'

  const ddlHtml = `<section class="stack sqlbox">
    <div class="flex">
      <h2>Cloud Spanner DDL (GoogleSQL) ${ddlWrap ? badge(ddlWrap.status === 'approved' ? 'Approved' : 'Pending') : ''}</h2>
      <div class="actions">
        ${btn('copy', 'Copy', 'copy', 'outline')}
        ${btn('sql', 'Download .sql', 'download', 'outline')}
      </div>
    </div>
    <div class="actions">
      ${btn('generate', 'Generate DDL', 'code', 'primary')}
      ${btn('approve', 'Approve DDL', 'check', 'outline')}
      <label class="checks-row" style="margin:0 4px"><input type="checkbox" id="deferIndexesChk" ${appState.deferIndexes ? 'checked' : ''}>Fast Bulk (Defer Indexes)</label>
      ${btn('dry', 'Dry-Run Deploy', 'play', 'outline')}
      ${btn('deploy', 'Deploy to Spanner', 'db', 'outline')}
    </div>
    <div class="sub">${ddlMeta}</div>
    ${ddlSql ? `<pre>${esc(ddlSql)}</pre>` : '<div class="empty-state"><p>No DDL generated yet.</p></div>'}
  </section>`

  return tabs + (schemaTab ? ddlHtml : reportHtml + ddlHtml)
}

function renderLagSparkline(history) {
  const pts = (history || []).filter(h => h.lag_seconds != null).map(h => Number(h.lag_seconds))
  if (pts.length < 2) return '<div class="sparkbox"><small>Not enough CDC lag samples yet.</small></div>'
  const max = Math.max(1, ...pts)
  const coords = pts.map((v, i) => `${(i * 500 / (pts.length - 1)).toFixed(1)},${(70 - (v / max) * 60).toFixed(1)}`).join(' ')
  return `<div class="sparkbox">
    <div class="flex" style="margin-bottom:6px"><small><b>CDC Lag Trend (seconds)</b></small><small>Peak ${max.toFixed(2)}s · Latest ${pts[pts.length - 1].toFixed(2)}s</small></div>
    <svg viewBox="0 0 500 76" preserveAspectRatio="none">
      <polyline fill="none" stroke="#0b61d8" stroke-width="2.5" points="${coords}" vector-effect="non-scaling-stroke"/>
    </svg>
  </div>`
}

function managedCdcPanel() {
  const p = appState.cdcPipeline
  if (!p?.managed) return ''
  const st = p.stream
  const issues = p.issues.map(i => `<div class="banner-err">
    <b>${esc(i.table === '*' ? 'All tables' : i.table)}: ${esc(i.kind.replaceAll('_', ' '))}</b>${i.pauses_table ? ' · table paused' : ''}<br>
    ${esc(i.detail)}<br>
    <b>Next step:</b> ${esc({
      approve_ddl: 'Discover the schema again, approve and deploy the DDL, then restart CDC.',
      reload: 'Reload this table with reset_checkpoints (see docs/MANAGED_CDC.md).',
      investigate: 'Read the stream log, reload the affected tables, then resolve the issue.',
    }[i.action] || i.action)}
  </div>`).join('')
  return `<section class="stack">
    <div class="flex">
      <div>
        <h2>Datastream Change Stream ${badge(st.state)}</h2>
        <p class="sub"><code>${esc(st.name.split('/').pop())}</code> · from ${esc(st.start.file)}:${esc(st.start.position)}</p>
      </div>
      <div class="actions">
        ${st.state === 'RUNNING' ? btn('cdcStreamPause', 'Pause Stream', 'pause', 'outline') : btn('cdcStreamResume', 'Resume Stream', 'refresh', 'outline')}
      </div>
    </div>
    <div class="kv-grid">
      <div class="kv-card"><small>Files Applied</small><strong>${fmt(p.files.applied)}</strong><span>Change files from the bucket</span></div>
      <div class="kv-card"><small>Files Waiting</small><strong>${fmt(p.files.waiting)}</strong><span>${fmt(p.files.waiting_bytes)} bytes</span></div>
      <div class="kv-card"><small>Parked Keys</small><strong>${fmt(p.parked_keys)}</strong><span>Waiting for a related change</span></div>
      <div class="kv-card"><small>Stream Freshness</small><strong>${st.freshness_seconds != null ? Number(st.freshness_seconds).toFixed(0) + 's' : '—'}</strong><span>${st.unsupported_events ? `${fmt(st.unsupported_events)} events discarded` : 'Reported by Datastream'}</span></div>
    </div>
    ${st.errors.map(e => `<div class="banner-err"><b>${esc(e.reason)}</b> ${esc(e.message)}</div>`).join('')}
    ${issues}
  </section>`
}

function cdcPage() {
  if (!appState.snapshot) {
    return `<section class="empty-state"><h2>No migration selected</h2><p>Select or create a migration to monitor automated real-time CDC replication.</p></section>`
  }
  const cdc = appState.cdc || appState.snapshot.cdc || {}
  const activeJob = cdc.active_job
  const readyCheck = appState.cdcReadiness
  const perTable = cdc.tables || {}
  const tableRows = Object.entries(perTable).map(([tbl, c]) => [
    esc(tbl),
    fmt(c.ins ?? c.inserts ?? c.INSERT ?? 0),
    fmt(c.upd ?? c.updates ?? c.UPDATE ?? 0),
    fmt(c.del ?? c.deletes ?? c.DELETE ?? 0),
  ])
  const srcLabel = appState.connInfo?.source?.engine_label || 'Source SQL'

  const readinessHtml = readyCheck
    ? (readyCheck.error
        ? `<div class="banner-err">${esc(readyCheck.error)}</div>`
        : `<div class="${readyCheck.ready ? 'banner-ok' : 'banner-err'}">
            <b>CDC Readiness (${esc(readyCheck.engine || srcLabel)}): ${readyCheck.ready ? 'READY' : 'NOT READY'}</b>
            ${readyCheck.errors?.length ? '<br>' + readyCheck.errors.map(esc).join('<br>') : ''}
          </div>
          <pre style="margin-top:10px;max-height:220px;overflow:auto">${esc(JSON.stringify(readyCheck, null, 2))}</pre>`)
    : '<p class="sub">Click <b>Check CDC Readiness</b> to inspect source binlog / WAL LSN replication status.</p>'

  return `<section class="stack">
    <div class="flex">
      <div>
        <h2>Automated Real-Time CDC (${esc(srcLabel)} → Cloud Spanner)</h2>
        <p class="sub">
          Lifecycle: <b>Auto-starts when Bulk Load completes & auto-stops on Cutover</b> ·
          Worker: ${badge(activeJob ? activeJob.status : (cdc.status || 'Standby'))}${activeJob ? ` · Job <code>${esc(activeJob.id)}</code>` : ''}
        </p>
      </div>
      <div class="actions">
        ${activeJob ? btn('cdcStop', 'Stop CDC', 'pause', 'danger') : ''}
        ${btn('cdcCheck', 'Check CDC Readiness', 'db', 'outline')}
      </div>
    </div>

    <div class="kv-grid">
      <div class="kv-card"><small>Status</small><strong>${badge(cdc.status || 'no_data')}</strong><span>Mode: Automated CDC</span></div>
      <div class="kv-card"><small>Replication Lag</small><strong>${cdc.lag_seconds != null ? Number(cdc.lag_seconds).toFixed(2) + 's' : '—'}</strong><span>Threshold ≤ ${cdc.max_lag_threshold_seconds ?? 5}s</span></div>
      <div class="kv-card"><small>Throughput</small><strong>${cdc.events_per_sec != null ? Number(cdc.events_per_sec).toFixed(2) + ' ev/s' : '—'}</strong><span>Applied: ${fmt(cdc.events_applied || 0)}</span></div>
      <div class="kv-card"><small>Errors / DLQ</small><strong>${fmt(cdc.errors || 0)} / ${fmt(cdc.dlq_count || 0)}</strong><span>${cdc.heartbeat_age_seconds != null ? `Heartbeat ${cdc.heartbeat_age_seconds}s ago` : 'Waiting for bulk completion'}</span></div>
    </div>

    ${renderLagSparkline(cdc.history)}
  </section>

  ${managedCdcPanel()}

  <div class="pair">
    <section class="stack">
      <h2>WAL / Binlog Checkpoint</h2>
      <pre style="max-height:240px;overflow:auto">${esc(JSON.stringify({
        binlog_file: cdc.binlog_file ?? null,
        binlog_pos: cdc.binlog_pos ?? null,
        gtid_set: cdc.gtid_set ?? null,
        checkpoint: cdc.checkpoint ?? null,
      }, null, 2))}</pre>
    </section>
    <section class="tablebox">
      <div class="flex sectiontitle"><h2>Per-Table CDC Counters</h2></div>
      ${tableRows.length
        ? grid(['Table', 'INS', 'UPD', 'DEL'], tableRows)
        : '<div class="empty-state"><p>No per-table CDC events applied yet.</p></div>'}
    </section>
  </div>

  <section class="stack">
    <div class="flex"><h2>Source CDC Readiness Check</h2>${btn('cdcCheck', 'Re-Check', 'refresh', 'outline')}</div>
    ${readinessHtml}
  </section>`
}

function validationPage() {
  if (!appState.snapshot) {
    return `<section class="empty-state"><h2>No migration selected</h2><p>Select or create a migration to run 6-level data validation.</p></section>`
  }
  const vs = appState.validationStatus
  const prog = vs?.progress
  const repWrap = appState.validationReport
  const rep = repWrap?.report
  const checks = appState.valChecks

  let liveProgHtml = ''
  if (prog) {
    const tRows = (prog.tables || []).map(t => [
      `<b>${esc(t.table)}</b>`,
      badge(t.status || 'pending'),
      `<div class="percent">${bar(t.pct || 0, t.status === 'passed' ? 'Completed' : t.status === 'failed' ? 'Failed' : 'Running')}${Number(t.pct || 0).toFixed(0)}%</div>`,
      esc(t.current_check || '—'),
      t.total_rows != null ? `${fmt(t.rows_hashed || 0)} / ${fmt(t.total_rows)}` : fmt(t.rows_hashed || 0),
      t.rows_per_sec ? `${fmt(t.rows_per_sec)} r/s` : '—',
    ])
    liveProgHtml = `<section class="tablebox">
      <div class="stack intro">
        <div class="flex">
          <h2>Live Validation Progress ${badge(vs.status || 'idle')}</h2>
          <small>Phase: <b>${esc(prog.phase || '—')}</b> · Table: <b>${esc(prog.current_table || '—')}</b> · ${prog.tables_completed ?? 0}/${prog.tables_total ?? 0} tables · ${prog.elapsed_seconds ?? 0}s</small>
        </div>
        <div class="percent" style="width:100%">${bar(prog.percent_complete || 0, vs.status === 'failed' ? 'Failed' : prog.percent_complete >= 100 ? 'Completed' : 'Running')}<b>${Number(prog.percent_complete || 0).toFixed(1)}%</b></div>
        ${vs.job?.error ? `<div class="banner-err"><b>Validation error:</b> ${esc(vs.job.error)}</div>` : ''}
      </div>
      ${tRows.length ? grid(['Table', 'Status', 'Progress', 'Active Check', 'Rows Hashed', 'Speed'], tRows) : ''}
    </section>`
  }

  let reportHtml = ''
  if (rep) {
    const tblRows = (rep.tables || []).map(t => {
      const c = t.checks || {}
      const cntTxt = c.counts ? `${fmt(c.counts.source_count)} / ${fmt(c.counts.target_count)} (${c.counts.passed ? 'OK' : 'diff ' + c.counts.diff})` : '—'
      const aggTxt = c.aggregates ? `${c.aggregates.metrics_checked} metrics (${c.aggregates.passed ? 'PASS' : c.aggregates.mismatches.length + ' diff'})` : '—'
      const hashTxt = c.hashes ? (c.hashes.skipped ? 'Skipped' : `${fmt(c.hashes.rows_hashed || 0)} rows · ${c.hashes.passed ? 'MATCH' : c.hashes.discrepancy_count + ' diff'}`) : '—'
      const sampTxt = c.samples ? `${c.samples.samples_checked ?? 0} rows (${c.samples.passed ? 'PASS' : c.samples.mismatches.length + ' diff'})` : '—'
      const fkTxt = c.fk_orphans ? `${c.fk_orphans.total_orphans ?? 0} orphans (${c.fk_orphans.passed ? 'PASS' : 'FAIL'})` : '—'
      return [
        `<b>${esc(t.table)}</b>`,
        badge(t.passed ? 'Passed' : 'Failed'),
        esc(cntTxt),
        esc(aggTxt),
        esc(hashTxt),
        esc(sampTxt),
        esc(fkTxt),
      ]
    })

    reportHtml = `<section class="tablebox">
      <div class="flex sectiontitle">
        <h2>Latest Validation Report v${repWrap.version} ${badge(rep.passed ? 'Passed' : 'Failed')}</h2>
        <small>Validated ${esc(fmtTime(rep.validated_at))} · ${rep.elapsed_seconds}s · Discrepancies: <b>${rep.total_discrepancies}</b></small>
      </div>
      ${grid(['Table', 'Overall', 'Row Counts', 'Aggregates', 'Hash Checksum', 'Samples', 'FK Orphans'], tblRows)}
      <div style="padding:14px 23px">
        <details class="json-details"><summary>Full Validation JSON Report (Aggregates, Checksums & Discrepancies)</summary><pre>${esc(JSON.stringify(rep, null, 2))}</pre></details>
      </div>
    </section>`
  } else {
    reportHtml = `<section class="empty-state"><h3>No completed validation report yet</h3><p>Select the checks above and click <b>Run Validation</b> to verify schema parity, row counts, aggregates, 6-worker SHA-256 hashes, samples, and FK orphans.</p></section>`
  }

  return `<section class="stack">
    <div class="flex">
      <div><h2>Multi-Level Data Validation</h2><p class="sub">Parallel 6-worker SHA-256 + XOR/SUM64 hasher · 2-second HASH_JOIN FK orphan check · auto-reconnect</p></div>
      <div class="actions">${btn('runValidation', vs?.active ? 'Validation Running…' : 'Run Validation', 'shield', 'primary')}</div>
    </div>
    <div class="checks-row">
      ${['schema', 'counts', 'aggregates', 'hashes', 'samples', 'fk_orphans'].map(k =>
        `<label><input type="checkbox" class="val-chk" value="${k}" ${checks.has(k) ? 'checked' : ''}>${esc(k.replace('_', ' '))}</label>`
      ).join('')}
    </div>
  </section>
  ${liveProgHtml}
  ${reportHtml}`
}

function cutoverPage() {
  if (!appState.snapshot) {
    return `<section class="empty-state"><h2>No migration selected</h2><p>Select or create a migration to evaluate cutover readiness and execute switchover.</p></section>`
  }
  const rd = appState.cutoverReadiness
  const reps = appState.cutoverReports || {}
  const st = appState.snapshot.state

  const gatesHtml = (rd?.automated_checks || []).map(g => `
    <div class="gate-row">
      <div><strong>${esc(g.title)}</strong><small>${esc(g.details || '')}</small></div>
      ${badge(g.passed ? 'Pass' : 'Blocked')}
    </div>
  `).join('') || '<p class="sub">Click Re-Evaluate to inspect readiness gates.</p>'

  const manualHtml = (rd?.manual_checks || []).map(c => `
    <div class="checklist-item">
      <div><strong>${esc(c.title)}</strong><small>${esc(c.description || '')}</small>${c.updated_by ? `<small>Updated by ${esc(c.updated_by)}</small>` : ''}</div>
      <button type="button" class="${c.done ? 'outline' : 'primary'} pill-btn" data-do="toggleCheck" data-key="${esc(c.key)}" data-next="${c.done ? 'pending' : 'done'}">${c.done ? 'Done ✓' : 'Mark Done'}</button>
    </div>
  `).join('') || '<p class="sub">No manual checklist items loaded.</p>'

  return `<div class="pair">
    <section class="stack">
      <div class="flex">
        <h2>Automated Readiness Gates ${rd ? badge(rd.ready ? 'Ready' : 'Blocked') : ''}</h2>
        ${btn('evalCutover', 'Re-Evaluate', 'refresh', 'outline')}
      </div>
      ${gatesHtml}
    </section>

    <section class="stack">
      <h2>Operator Cutover Checklist</h2>
      ${manualHtml}
    </section>
  </div>

  <section class="stack">
    <div class="flex">
      <div>
        <h2>Cutover & Rollback Actions</h2>
        <p class="sub">${esc(rd?.rollback_policy?.description || 'MySQL stays retained in read-only mode during observation; rollback re-enables writes and emits a target delta reconciliation report.')}</p>
      </div>
      <div class="actions">
        <label class="checks-row" style="margin:0 4px"><input type="checkbox" id="freezeMysqlChk" ${appState.freezeSource ? 'checked' : ''}>Freeze Source DB (read_only=ON)</label>
        ${(rd?.automated_checks || []).some(g => g.key === 'cdc_drained') ? btn('prepareCutover', 'Prepare: Drain & Verify', 'shield', 'outline') : ''}
        ${btn('execCutover', 'Execute Cutover', 'branch', 'primary')}
        ${btn('completeCutover', 'Mark Completed', 'check', 'outline')}
        ${btn('execRollback', 'Execute Rollback', 'reset', 'danger')}
      </div>
    </div>
    ${st === 'COMPLETED' ? '<div class="banner-ok"><b>Migration COMPLETED!</b> Target Cloud Spanner cutover finalized cleanly.</div>' : ''}
    <details class="json-details" open><summary>Cutover Plan, Completion & Rollback Reports</summary><pre>${esc(JSON.stringify(reps, null, 2))}</pre></details>
  </section>`
}

function logsPage() {
  const logLines = appState.logs || []
  const filteredLogs = appState.logLevel === 'ALL'
    ? logLines
    : logLines.filter(l => String(l.level || '').toUpperCase() === appState.logLevel)

  const streamHtml = filteredLogs.length
    ? filteredLogs.slice(-150).map(l =>
        `<span class="ts">[${esc(fmtTime(l.at))}]</span> <span class="lvl-${esc(l.level)}">[${esc(l.level)}]</span> [${esc(l.source)}] ${esc(l.message)}`
      ).join('\n')
    : 'No structured logs yet.'

  const auditRows = [...(appState.audit || [])].reverse().map(a => [
    esc(fmtTime(a.at)),
    esc(a.actor || '—'),
    `<code>${esc(a.action || '')}</code>`,
    esc(JSON.stringify(a.details || {})),
  ])

  return recent()
    + `<section class="stack">
        <div class="flex">
          <h2>Live Structured Logs <span class="count">${filteredLogs.length}</span></h2>
          <div class="actions">
            <select id="logLevelFilter" aria-label="Filter log level">${opt(['ALL', 'INFO', 'WARNING', 'ERROR'], appState.logLevel)}</select>
            ${btn('logExport', 'Export log', 'download', 'outline')}
          </div>
        </div>
        <div class="logstream" id="logStreamBox">${streamHtml}</div>
      </section>`
    + stateHistoryPanel()
    + panel(
        `Immutable Operator Audit Trail <span class="count">${auditRows.length}</span>`,
        auditRows.length
          ? grid(['Time', 'Actor', 'Action', 'Details'], auditRows)
          : '<div class="empty-state"><p>No audit events recorded yet.</p></div>'
      )
}
