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
const historical=[
['16:43:13',4,5,'Bulk migration started'],
['16:42:52',4,4,'Applied 0 · existing 16'],
['16:42:00',4,4,'Applied 0 · existing 16'],
['16:41:24',4,4,'Applied 16 · existing 0'],
['16:41:21',3,4,'Applied 0 · existing 16'],
['16:40:59',2,3,'v1 generated'],
['16:40:48',1,2,'overall=warning'],
['16:40:48',0,1,'4 tables discovered']]
function recent(){
const captured=m===jobs[0],list=[['bulk_migration',status(),captured?'demo-worker-01':m.workers+' workers',captured?'2026-12-27 16:43:13':'Preview']]
if(captured)for(let i of [1,2,3,4,5,7])list.push([i===7?'discover_schema':i===5?'generate_ddl':'deploy_schema','Completed','inline','2026-12-27 '+historical[i][0]])
return panel('Recent jobs',grid(['Type','Status','Worker','Finished / last update'],list.map(([job,state,worker,time])=>[job,badge(state),worker,time])))
}
function logs(){
const data=m.logs.map(([time,reason,from,to])=>[time,from||'Preview',to||'Preview','dashboard-operator',esc(reason)])
if(m===jobs[0])for(let [time,from,to,reason] of historical)data.push(['2026-12-27 '+time,stages[from],stages[to],'dashboard-operator',reason])
return `<div id="audit">${panel('State machine history',grid(['Time','From','To','Actor','Reason'],data),btn('logExport','Export log','download','outline'))}</div>`
}
function overview(){return connections()+recent()+logs()}
function bulkTools(){
return `<section class="bulkTools"><div class="flex"><div><h2>Bulk data migration</h2><p class="sub">Parallel keyset + checkpoints · Batch size ${fmt(m.batch)} · ${m.workers} workers</p></div><div class="actions">${btn('checkpoints',expanded.size===4?'Collapse checkpoints':'Show checkpoints','table','outline')}${btn('startLoad','Start / resume bulk load','play','primary')}${btn('reset','Reset & restart','reset','outline')}</div></div></section>`
}
const indexNames={3:'customers.uq_customers_code(customer_code)',4:'customers.uq_customers_email(contact_email)',7:'features.uq_features_code(feature_code)',12:'orders.uq_orders_number_line(order_number)',15:'products.uq_products_sku(sku)'}
const ruleNames=['SEQUENTIAL_PK_HOTSPOT','DATETIME_TIMEZONE','CASE_INSENSITIVE_KEY','LARGE_TABLE']
function schema(){
const list=findings.flatMap(([name,id],i)=>{
const type=findingTypes[id][0]
if(schemaFilter!=='All findings'&&type!==schemaFilter)return []
const [note,advice]=[
[`Leading PK column '${name.split('.')[1]}' (bigint) is sequential/monotonic.`,'After cutover avoid sequential key generation. Consider bit-reversed sequences, UUIDs or a hash prefix.'],
['DATETIME has no time zone. Values are interpreted as UTC.','Confirm the application stores UTC.'],
["Unique index column uses case-insensitive collation 'utf8mb4_0900_ai_ci'.","MySQL _ci collations treat ‘A’ and ‘a’ as equal. Spanner compares binary values. Check for case-variant duplicates."],
['About 2,810,038 rows at assessment. Parallel keyset partitioning recommended.','Bulk loader uses parallel primary-key partitions and checkpoints.']][id]
return [['F-'+String(i+1).padStart(4,'0'),badge(type),(indexNames[i]||name).replaceAll('.','.<wbr>').replaceAll('_','_<wbr>').replaceAll('(','<wbr>('),ruleNames[id].replaceAll('_','_<wbr>'),`${note}<p class="sub">${advice}</p>`,badge(m.pending&&id===0||m.pending&&id===2?'Pending':'Approved')]]
})
const tabs=`<div class="tabs">${btn('findings','Assessment','shield',schemaTab?'':'active')}${btn('ddl','GoogleSQL DDL','code',schemaTab?'active':'')}</div>`
const report=`<div class="findings"><section class="tablebox"><div class="stack intro"><h2>Schema discovery & assessment</h2><div class="actions">${btn('discover','Discover from MySQL','db','primary')}${btn('import','Import DDL offline','code','outline')}${btn('review','Approve pending findings','check','outline')}</div><div class="flex"><span class="sub">Tables: 4 &nbsp;·&nbsp; Overall ${badge('Warning')} &nbsp;·&nbsp; Pending approvals: ${m.pending?7:0}</span><select id="findFilter" aria-label="Filter findings">${opt(['All findings','Warning','Convertible','Supported'],schemaFilter)}</select></div></div>${grid(['ID','Class','Object','Rule','Details & recommendation','Approval'],list)}</section></div>`
const ddl=`<section class="stack sqlbox"><div class="flex"><h2>Cloud Spanner DDL (GoogleSQL) ${badge(m.approved?'Approved':'Pending')}</h2><div class="actions">${btn('copy','Copy','copy','outline')}${btn('sql','Download .sql','download','outline')}</div></div>
<div class="actions">${btn('generate','Generate DDL','code','primary')}${btn('approve','Approve DDL','check','outline')}${btn('dry','Dry-run deploy','play','outline')}${btn('deploy','Deploy to Spanner','db','outline')}</div>
<div class="sub"><b>Control plane snapshot</b> · Version v1 · Approved · Checksum: 6affc14eef3326c0 · Statements: 16<br><b>${m.imported?'Imported draft':'Captured Spanner schema'}</b> · v${m.version} · ${m.imported?esc(m.imported):'17 statements · 4 tables · 12 indexes · 1 additional constraint'}</div>
<pre>${esc(m.ddl)}</pre></section>`
return tabs+(schemaTab?ddl:report+ddl)
}
function captureForms(which){
const forms=which==='src'?[$('#srcForm')]:which==='dst'?[$('#dstForm')]:[$('#srcForm'),$('#dstForm')]
if(!forms.every(f=>f.reportValidity()))return null
return Object.assign({},...forms.map(f=>({...Object.fromEntries(new FormData(f)),...(f.id==='srcForm'?{tls:f.elements.tls.checked}:{})})))
}
let draft
function setupActions(a){
switch(a){
case 'fold':foldPlane();break
case 'stream':modal('Server-sent events','<p>SSE was live in the supplied snapshot. This UI uses local sample updates and has no live event stream.</p>');break
case 'discover':m.pending=true;schemaFilter='All findings';log('Replayed MySQL discovery · 4 tables and 16 findings');render();toast('Sample discovery complete · 7 warnings to review');break
case 'review':if(m.pending)modal('Approve seven warnings?','<p>Mark the seven flagged findings as reviewed in this preview. Original recommendations remain available.</p>','Approve findings','review');else toast('All findings are approved');break
case 'import':modal('Import DDL offline','<p class="sub">Inspect a local SQL file or paste a DDL draft. This replaces only the preview editor. The assessment remains tied to the original snapshot. No SQL is executed.</p><input type="file" id="importFile" accept=".sql,.txt"><textarea name="sqlDraft" aria-label="DDL draft" placeholder="CREATE TABLE …" rows="8" required maxlength="500000"></textarea>','Open draft','import');break
case 'deploy':if(!m.approved||m.pending){toast('Approve pending findings and DDL first');break}modal('Simulate deployment?',`<p>Preview deployment of v${m.version} to ${esc(m.target)}. Only local history will change. No SQL will run.</p>`,'Simulate deployment','deploy');break
case 'loadDB':modal('Source databases',`<p>Available in the MySQL snapshot</p>${btn('chooseDB','b2b_software_migration','db','outline')}`);break
case 'chooseDB':$('#srcForm').elements.src.value=base.src;closeModal();break
case 'testSrc':case 'testDst':{
let source=a==='testSrc',v=captureForms(source?'src':'dst');if(!v)break
let matches=source?v.host===sampleSource.host&&+v.port===3306&&v.src===base.src:v.instance===instance&&v.target===base.target&&v.project===project
modal(source?'Test MySQL connection':'Test Spanner connection',`<p>${matches?'Endpoint matches the captured '+(source?'MySQL configuration.':'Spanner database. The database reported READY.'):'The endpoint differs from the captured configuration.'}</p><p class="sub">Configuration check only. No credentials were used and no live connection was attempted.</p>`);break}
case 'saveSrc':case 'saveDst':{
let src=a==='saveSrc',v=captureForms(src?'src':'dst');if(!v)break
Object.assign(m,v);log((src?'Source':'Target')+' saved in preview')
let other=captureUnvalidated(src?'dst':'src');render();restoreForm(src?'dst':'src',other);toast('Preview configuration saved');break}
case 'both':draft=captureForms();if(draft)modal('Start preview migration?',`<p>Use ${esc(draft.src)} and ${esc(draft.target)} in a new simulation with the four sample tables. The current run will remain in the migration selector.</p>`,'Start preview','both');break
case 'defaults':modal('Reset connection fields?','<p>This restores the captured UI values. The server’s .env file is unavailable in this preview.</p>','Restore snapshot','defaults');break
case 'signin':modal('Google sign-in','<p>The original control plane uses Google OAuth to fill the refresh token. Authentication and token collection are disabled in this local simulation.</p>');break
case 'checkpoints':toggleCheckpoints();break
case 'startLoad':if(done())toast('Bulk load complete. Use Reset & restart to run again.');else if(m.paused||!m.rows)setAction('pause');else toast('Bulk load is already running in preview');break
}}
function captureUnvalidated(id){const f=$('#'+id+'Form');return {...Object.fromEntries(new FormData(f)),...(id==='src'?{tls:f.elements.tls.checked}:{})}}
function restoreForm(id,data){const f=$('#'+id+'Form');for(const [k,v] of Object.entries(data)){const input=f.elements[k];if(input)input[k==='tls'?'checked':'value']=v}$('#authFields').hidden=$('#authMode').value==='Google sign-in'}
document.addEventListener('change',async e=>{
if(e.target.id==='authMode')$('#authFields').hidden=e.target.value==='Google sign-in'
if(e.target.id==='importFile'){
const file=e.target.files[0],area=$('textarea[name="sqlDraft"]')
if(!file)return
if(file.size>500000){e.target.value='';area.setCustomValidity('Choose a file under 500 KB.');area.reportValidity();area.oninput=()=>area.setCustomValidity('');return}
area.value=await file.text();area.setCustomValidity('')
}})
document.addEventListener('submit',e=>{if(['srcForm','dstForm'].includes(e.target.id)){e.preventDefault();setAction(e.target.id==='srcForm'?'saveSrc':'saveDst')}})
