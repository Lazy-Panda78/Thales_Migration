const stages=['CREATED','SCHEMA_DISCOVERED','COMPATIBILITY_ASSESSED','DDL_REVIEWED','TARGET_SCHEMA_READY','BULK_MIGRATION_RUNNING','BULK_MIGRATION_COMPLETE','CDC_RUNNING','VALIDATION_RUNNING','CUTOVER_READY','CUTOVER_COMPLETE']
const activeStage=()=>m.cut?10:m.valid?9:m.cdc?7:done()?6:5
const openPlanes=new Map([[0,true],[3,true]])
const stepNames=[
 ['Created',''],['Schema','discovered'],['Compatibility','assessed'],['DDL','reviewed'],
 ['Target schema','ready'],['Bulk load','running'],['Bulk load','complete'],
 ['CDC','running'],['Validation','running'],['Cutover','ready'],['Cutover','complete']
]
const links=['page0','page2','page2','ddl','ddl','page3','page3','page4','page5','page6','page6']
function controlPlane(){
 const ix=activeStage(),open=openPlanes.get(page)===true
 const current=m.paused?'BULK_MIGRATION_PAUSED':stages[ix]
 const currentTitle=m.paused?'Bulk migration paused':['','','','','','Bulk migration running','Bulk migration complete','CDC running','Validating data','Cutover ready','Cutover complete'][ix]
 const pc=(m.rows*100/total).toFixed(2)
 const lag=m.cdc?'0s lag':'No heartbeat',validation=m.valid?'Passed':'Pending'
 const job=esc(m.src)+'-to-'+esc(m.target)
 const progress=stages.map((v,i)=>{
   const passed=i<ix||m.cut,now=i===ix&&!m.cut
   const state=passed?'passedStep':now?(m.paused?'pausedStep':'activeStep'):'nextStep'
   const label=i===ix&&m.paused?['Bulk load','paused']:stepNames[i]
   const stageName=i===ix?current:v
   const glyph=passed?ic('check',15):now&&m.paused?ic('pause',13):i+1
   return `<li class="${state}"><button type="button" data-do="${links[i]}" title="${stageName}" aria-label="${stageName} · ${passed?'Completed':now?'Current stage':'Pending'}" ${now?'aria-current="step"':''}><span class="node">${glyph}</span><span class="nodeText">${label[0]}<span>${label[1]}</span></span></button></li>`
 }).join('')
 const stat=(icon,label,value,note,code='')=>`<div class="reading"><dt>${ic(icon,16)}${label}</dt><dd ${code?'title="'+code+'"':''}>${value}</dd><dd>${note}</dd></div>`
 return `<section class="control" aria-label="Migration control plane" data-expanded="${open}">
 <div class="controlHead">
 <button class="fold" type="button" data-do="fold" aria-expanded="${open}" aria-controls="planeContent" aria-label="${open?'Collapse':'Expand'} control plane">
 <span class="symbol">${ic('pulse',21)}</span>
 <span class="planeTitle"><strong>Control plane</strong></span>
 <span class="brief"><span>${currentTitle}</span><span>CDC · ${lag}</span><span>Validation · ${validation}</span></span>
 <span class="caret">${ic('down',18)}</span></button>
 </div>
 <div id="planeContent" class="reveal" ${open?'':'inert'}>
 <div class="clip"><div class="planeInside">
 <div class="planeIntro"><div><h2>Thales Enterprise DB Migration Control Plane</h2><p class="sub">MySQL → Google Cloud Spanner · Rule-based agent orchestrator</p></div>
 ${btn('stream','SSE snapshot','pulse','stream','SSE was live at capture. View event stream details.')}</div>
 <ol class="workflow" aria-label="Migration stages">${progress}</ol>
 <dl class="readings">
 ${stat('bulk','Current stage',ix===5?'Bulk migration':currentTitle,`Step ${ix+1} of 11 &nbsp;·&nbsp; ${ix===5?status():m.cut?'Completed':ix===7?'Running':'Ready'}`,current)}
 ${stat('table','Bulk progress',pc+'%'+bar(pc,m.paused?'Paused':done()?'Completed':''),`${fmt(m.rows)} / ${fmt(total)} rows <span>· 0 retries</span>`)}
 ${stat('pulse','CDC status & lag',lag,m.cdc?'Replication active':'Waiting for CDC heartbeat')}
 ${stat('shield','Validation',validation,m.valid?'4 tables validated':m.cdc?'Ready for validation':done()?'Start CDC to validate':'Run after bulk load')}
 </dl>
 <div class="planeFoot">
 <button class="runName" data-do="switch" type="button" aria-label="Select migration" title="${job}"><span>${ic('db',16)}${job}${ic('down',14)}</span><small>${m===jobs[0]?'Created':'Preview'} · ${esc(m.instance||instance)}/${esc(m.target)}</small></button>
 <div class="runActions">
 <button class="outline" data-do="pause" ${m.paused||done()?'disabled':''}>${ic('pause',16)}Pause</button>
 <button class="outline" data-do="pause" ${!m.paused||done()?'disabled':''}>${ic('play',16)}Resume</button>
 ${btn('refresh','Refresh','refresh','outline')}
 </div></div>
 </div></div></div></section>`
}
function foldPlane(){
 const panel=$('.control'), trigger=panel.querySelector('.fold')
 const open=trigger.getAttribute('aria-expanded')!=='true'
 openPlanes.set(page,open)
 panel.dataset.expanded=String(open)
 trigger.setAttribute('aria-expanded',String(open))
 trigger.setAttribute('aria-label',(open?'Collapse':'Expand')+' control plane')
 panel.querySelector('#planeContent').inert=!open
}
const sampleSource={host:'192.0.2.10',port:3306,user:'demo_user',src:'b2b_software_migration',tls:false,ca:''}
const sampleTarget={project:'thales-demo-project',instance:'thales-demo-instance',target:'thales_tool_demo',auth:'Manual OAuth fields'}
function connections(){
const saved=m===jobs[0]&&m.host===sampleSource.host&&m.src===sampleSource.src&&m.target===sampleTarget.target&&m.instance===sampleTarget.instance&&m.project===sampleTarget.project
const input=(key,label,value,type='text',attrs='')=>field(label,key,value,type,attrs)
const locked=(label,value='••••••  (saved)')=>`<label>${label}<input readonly disabled placeholder="${value}" autocomplete="off"></label>`
return `<div class="flex"><h2>Overview & connections</h2><small>Snapshot · Credentials are disabled in this preview</small></div>
<div class="pair systems">
<section class="stack"><div class="flex"><h2>${mysql} MySQL Workbench</h2><span class="tag">Source</span></div>
<form id="srcForm" autocomplete="off"><div class="split">${input('host','Hostname / IP',m.host,'text','maxlength="125"')}${input('port','Port',m.port,'number','min="1" max="65535"')}</div>
<div class="pair">${input('user','Username',m.user||'','text','maxlength="64"')}${locked('Password')}</div>
<div class="flex aligned">${input('src','Database / schema',m.src,'text','pattern="[a-zA-Z0-9_]+" maxlength="64"')}${btn('loadDB','Load DBs','db','outline')}</div>
<label class="check"><input name="tls" type="checkbox" ${m.tls?'checked':''}>Enable SSL / TLS for shared or cloud MySQL</label>
<label>SSL CA path<input name="ca" placeholder="Optional SSL CA path" value="${esc(m.ca||'')}" maxlength="256"></label>
<p class="sub">In MySQL Workbench, right-click the connection tile and select <b>Edit Connection</b> to view the hostname, port, username and SSL settings.</p>
<div class="actions">${btn('testSrc','Test MySQL connection','','outline')}${btn('saveSrc','Save source','','primary')}</div></form>
<div class="snapshot"><b>${saved?'Connected in snapshot':'Simulation'} · MySQL 8.0.42</b><span>${m.cdc?'CDC running':'CDC not ready'} · ${esc(m.src)}</span><small>4 tables · customers, features, orders, products</small><small>${saved?'Saved in UI · ':''}Live MySQL connection unverified</small></div></section>
<section class="stack"><div class="flex"><h2>${spanner} Google Cloud Spanner</h2><span class="tag">Target</span></div>
<form id="dstForm" autocomplete="off">${input('project','GCP project ID',m.project||project,'text','maxlength="64"')}
<div class="pair">${input('instance','Spanner instance ID',m.instance||instance,'text','maxlength="64"')}${input('target','Spanner database ID',m.target,'text','maxlength="64"')}</div>
<label>Authentication mode<select name="auth" id="authMode">${opt(['Manual OAuth fields','Google sign-in'],m.auth||'Manual OAuth fields')}</select></label>
<div id="authFields" ${m.auth==='Google sign-in'?'hidden':''}><small>Client ID, secret and refresh token · no JSON</small>${locked('OAuth client ID','demo-••••.apps.googleusercontent.com')}<div class="pair">${locked('OAuth client secret')}${locked('OAuth refresh token')}</div></div>
<div class="actions">${btn('signin','Sign in with Google · Auto-fill token','','outline')}</div>
<div class="actions">${btn('testDst','Test Spanner connection','','outline')}${btn('saveDst','Save target','','primary')}</div></form>
<div class="snapshot"><b>${saved?'Connected in snapshot':'Simulation'} · Cloud Spanner</b><span>${esc(m.instance||instance)}/${esc(m.target)}</span><small>${saved?'Saved in UI · Existing tables at setup: 0':'Sample target'}</small><small>Captured schema · 4 tables · 17 statements · GoogleSQL</small></div></section></div>
<section class="flex activeconfig"><div><b>Active source</b> · mysql://${esc(m.user||'user')}@${esc(m.host||'host')}:${esc(m.port)}/${esc(m.src)} (TLS: ${m.tls?'ON':'OFF'})<br><b>Active target</b> · projects/${esc(m.project||project)}/instances/${esc(m.instance||instance)}/databases/${esc(m.target)} (Auth: ${m.auth==='Google sign-in'?'google':'oauth_manual'})<br><b>State store</b> · sqlite &nbsp; <b>Mode</b> · worker</div><div class="actions">${btn('both','Save both & start migration','','primary')}${btn('defaults','Reset to .env defaults','','outline')}</div></section>`
}
