const $=s=>document.querySelector(s), fmt=n=>n.toLocaleString('en-US'), esc=x=>String(x).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;').replaceAll("'","&#39;")
const pages=['Overview','Connections','Schema & DDL','Bulk migration','CDC replication','Data validation','Cutover & rollback','Logs & audit'],icons=['overview','link','schema','bulk','pulse','shield','branch','logs']
const btn=(a,label,icon='',cls='',tip='')=>`<button type="button" data-do="${esc(a)}" class="${cls} ${!label?'icon':''}" ${tip?'title="'+esc(tip)+'" aria-label="'+esc(tip)+'"':''}>${icon?ic(icon,19):''}${label}</button>`
const opt=(arr,current)=>arr.map(v=>`<option ${v===current?'selected':''}>${esc(v)}</option>`).join('')
const badge=s=>`<span class="badge ${s.toLowerCase().replaceAll(' ','-')}">${s==='Completed'||s==='Approved'||s==='Ready'?ic('check',13):'<i></i>'}${esc(s)}</span>`
const field=(label,name,value,type='text',attrs='')=>`<label>${label}<input type="${type}" name="${name}" value="${esc(value)}" required ${attrs}></label>`
const about='This local preview uses the supplied migration snapshot and the Spanner schema captured on 27 Dec 2026. Chart history is illustrative. Actions only change this tab. No cloud writes or live replication.'
const project='thales-demo-project', instance='thales-demo-instance'
const base={src:'b2b_software_migration',target:'thales_tool_demo',port:3306,host:'',tls:false,batch:1000,workers:4,rows:445024,paused:false,cdc:false,valid:false,cut:false,approved:true,ddl:statements.join(';\n\n')+';',version:1,logs:[]}
const jobs=[{...base,logs:[],snapshot:true}]; let m=jobs[0],page=3,filter='All tables',expanded=new Set(),range=5,noticeTimer,unread=true,clock=0,overlay='',schemaFilter='All findings',schemaTab=0
const names=['customers','features','products','orders'],sizes=[150000,24,15000,2900000],rates=[1855.08,17.66,922.17,935.04],total=3065024
const done=()=>m.rows===total,status=()=>done()?'Completed':m.paused?'Paused':m.rows?'Running':'Ready'
function log(message){const state=m.paused?'BULK_MIGRATION_PAUSED':stages[activeStage()];m.logs.unshift([new Date().toLocaleTimeString('en-GB'),message,m.lastState||(m===jobs[0]?stages[5]:'CREATED'),state]);m.lastState=state}
function toast(msg){clearTimeout(noticeTimer);$('#toast').textContent=msg;$('#toast').classList.add('show');noticeTimer=setTimeout(()=>$('#toast').classList.remove('show'),3500)}
const pane=$('#content'),view=$('#view'),smallScreen=matchMedia('(max-width:990px)')
let renderedPage=-1
function updateMenu(){
 const mobile=smallScreen.matches
 const open=mobile?document.body.classList.contains('open'):!document.body.classList.contains('collapse')
 $('#top [data-do="menu"]').setAttribute('aria-expanded',String(open))
 $('aside').inert=!open
 pane.inert=mobile&&open
}
function closeDrawer(){
 if(document.body.classList.contains('open')){
   document.body.classList.remove('open')
   updateMenu()
 }
}
function shell(){
$('#top').innerHTML=`<div class="brand">${btn('menu','','menu','','Toggle navigation')}<button type="button" class="logo" data-do="page0"><img src="thales.webp" alt="Thales"></button></div>
${btn('project','Thales Migration Dev'+ic('down',16),'project','project')}
<button aria-label="Search migrations" class="search" data-do="search">${ic('search',21)}<span>Search migrations, tables, and more</span><kbd>/</kbd></button>
<div class="actions">${btn('docs','<span>API docs</span>','book','ghost docs')}${btn('alerts','','bell',unread?'dot':'','Notifications')}${btn('profile','OP','','avatar','Profile')}</div>`
$('aside').innerHTML=`<div class="eyebrow">Migration</div>${pages.map((p,i)=>(i===7?'<hr>':'')+btn('page'+i,p,icons[i],page===i?'active':'')).join('')}
<div class="bottom">${btn('settings','Settings','gear')}${btn('help','Help & support','help')}<hr>${btn('preview','Preview mode','info','preview')}</div>`
 $('#top [data-do="menu"]').setAttribute('aria-controls','navigation')
 smallScreen.addEventListener('change',()=>{document.body.classList.remove('open');updateMenu()})
 updateMenu()
}
function route(){
let active=m.cut?7:m.valid?6:m.cdc?5:done()?4:3
return `<section class="route"><div class="flow"><button data-do="connections">${mysql}<span><small>MySQL</small><b>${esc(m.src)}</b></span></button>
<div class="line">${ic('arrow',20)}</div>
<button data-do="connections">${spanner}<span><small>Google Cloud Spanner</small><b>${esc(m.target)}</b></span></button>
${btn('switch','','down','','Select migration')}</div>
<div class="steps">${['Discovery','Assessment','Schema','Bulk load','CDC','Validation','Cutover'].map((s,i)=>`<button data-do="${['page2','page2','ddl','page3','page4','page5','page6'][i]}" class="${i<active?'finished':i===active?'now':''}"><i>${i<active?ic('check',15):i+1}</i>${s}</button>`).join('<span></span>')}</div></section>`
}
function rows(){
let n=m.rows-(m.snapshot?2000:0)
return sizes.map((size,i)=>{const count=Math.min(n,size);n-=count
const state=count===size?'Completed':count||i===0||m.rows===sizes.slice(0,i).reduce((a,b)=>a+b,0)?status():'Pending'
return {name:names[i],count,size,state,rate:['Running','Completed'].includes(state)?rates[i]:0,i}})
}
const duration=n=>n<1?'0s':n>=3600?Math.floor(n/3600)+'h '+Math.floor(n%3600/60)+'m':n>60?Math.floor(n/60)+'m '+Math.floor(n%60)+'s':Math.ceil(n)+'s'
const bar=(percent,cls='')=>`<div class="bar ${cls}"><div style="width:${percent}%"></div></div>`
const metric=(icon,label,value)=>`<div><small>${ic(icon,16)}${label}</small><strong>${value}</strong></div>`
function metrics(){
const tables=rows(),pc=(m.rows*100/total).toFixed(2),rate=tables.find(t=>t.state==='Running')?.rate||0
let remaining=tables.reduce((res,t)=>res+(t.size-t.count)/rates[t.i],0)
return `<div class="pair metrics"><section><h2>Overall progress ${btn('progressInfo','','info','','About progress')}</h2>
<div class="numbers"><strong>${pc}%</strong><span>${fmt(m.rows)} <em>/ ${fmt(total)} rows</em></span></div>${bar(pc)}
<div class="stats">${metric('table','Tables complete',tables.filter(t=>t.state==='Completed').length+' / 4')}${metric('time','Time remaining',rate||done()?duration(remaining):'—')}${metric('reset','Retries','0')}</div></section>
<section class="chart"><div class="flex"><h2>Throughput</h2><select aria-label="Chart period" id="range">${opt(['Last 1 min','Last 5 min','Last 15 min'],'Last '+range+' min')}</select></div>
<div class="numbers"><strong>${fmt(rate)}</strong><em>rows/s</em></div>${graph(rate)}</section></div>`
}
function graph(rate){
let data=[.38,.42,.49,.46,.41,.55,.58,.49,.52,.63,.59,.62,.68,.63,.67,.76,.71,.65,.61,.67,.63,.69,.75,.74,.86,.83,.88,.91,.83,.77,.81,.74,.72,.75,.86,.9,.83,.89,.97,.93,1,.96,.91,.86,.81,.87,.94,.92,1.03,1.07,1.01,1.03,1.09,1.06,1.02]
if(range===1)data=data.slice(-20);if(range===15)data=[.15,.18,.26,.22,.33,.28,.32,.42,.36,.45,.37,.4,.39,.41,.28,.32,...data]
let values=data.map(v=>Math.round(v*(rate||935)));values.push(rate)
if(!m.rows)values.fill(0)
let max=rate>1200?2400:1200
const point=(v,i)=>[i*500/(values.length-1),90-90*v/max]
const pts=values.map(point),path='M'+pts.join(' L')
return `<div class="plot"><div class="axis"><span>${max===1200?'1.2k':'2.4k'}</span><span>${max/2}</span><span>0</span></div>
<div class="graph" data-values="${values.join(',')}"><svg width="100%" height="100%" viewBox="0 0 500 90" preserveAspectRatio="none"><defs><linearGradient id="area" x2="0" y2="1"><stop stop-color="#3384ff" stop-opacity=".29"/><stop offset="1" stop-color="#3384ff" stop-opacity=".025"/></linearGradient></defs>
<path d="M0 0H500M0 45H500M0 90H500" stroke="#d5dfef" stroke-dasharray="4 4" fill="none"/>
<path d="${path}V90H0Z" fill="url(#area)"/><path d="${path}" fill="none" stroke="#1a73ef" stroke-width="2.5" vector-effect="non-scaling-stroke" stroke-linejoin="round" stroke-linecap="round"/></svg><i style="top:${100-rate/max*100}%"></i><output></output>
<div class="ticks">${[5,4,3,2,1,0].map(i=>'<span>'+(i===0?'Now':range===1?i*12+'s':i*range/5+'m')+'</span>').join('')}</div></div></div>`
}
function detail(t){
let workers=Math.min(m.workers,t.size<100?1:m.workers)
let checkpoints=Array.from({length:workers},(_,i)=>{
const first=Math.floor(t.size*i/workers),last=Math.floor(t.size*(i+1)/workers),progress=t.count===t.size?last-first:Math.min(last-first,Math.floor((t.count+workers-1-i)/workers))
return `<div><b>P${i}</b> · ${progress===last-first?'Completed':t.state}<small>Last PK &nbsp; ${progress?fmt(m.snapshot&&t.i===3&&workers===4?[73000,793000,1517000,2245000][i]:first+progress):'—'}</small></div>`
}).join('')
return `<tr class="expanded" id="details-${t.i}" ${expanded.has(t.i)?"":"inert"}><td colspan="7"><div class="reveal"><div class="clip"><div class="partitionBody"><div class="flex"><b>Partition checkpoints</b><span>${workers} partition${workers>1?'s':''} · 0 retries · 0 rejected · ETA ${t.rate?(t.count===t.size?'0':m.snapshot?'2804.2':((t.size-t.count)/t.rate).toFixed(1))+'s':'—'}</span></div><div class="partitions">${checkpoints}</div></div></div></div></td></tr>`
}
function table(){
const data=rows().filter(t=>filter==='All tables'||t.state===filter)
return `<section class="tablebox"><div class="flex sectiontitle"><h2>Table progress <span class="count">${data.length}</span></h2><div class="actions">
<label class="filter">${ic('filter',18)}<select aria-label="Filter tables" id="filter">${opt(['All tables','Running','Completed','Paused','Pending','Ready'],filter)}</select></label>
${btn('settings','<span>Load settings</span>','tune','outline','Load settings')}${btn('csv','','download','','Export CSV')}</div></div>
<div class="scroll"><table class="progress"><thead><tr><th>Table name</th><th>Status</th><th>Progress</th><th>Rows migrated</th><th>Rows/s</th><th>ETA</th><th></th></tr></thead><tbody>
${data.map(t=>{let p=t.count/t.size*100,open=expanded.has(t.i);return `<tr data-do="expand${t.i}"><td><span class="name">${ic('table',17)}${t.name}</span></td><td>${badge(t.state)}</td><td><div class="percent">${bar(p,t.state)}${p===100||!p?p:p.toFixed(2)}%</div></td><td>${fmt(t.count)} <em>/ ${fmt(t.size)}</em></td><td>${t.rate?fmt(t.rate):'—'}</td><td>${t.rate?duration((t.size-t.count)/t.rate):'—'}</td><td><button type="button" class="icon checkpointToggle" data-do="expand${t.i}" aria-label="Toggle ${t.name} checkpoints" aria-expanded="${open}" aria-controls="details-${t.i}">${ic('chevron',19)}</button></td></tr>${detail(t)}`}).join('')||'<tr><td colspan="7">No tables match this status.</td></tr>'}</tbody></table></div></section>`
}
const summary=(items)=>`<dl>${items.map(([k,v])=>`<div><dt>${k}</dt><dd>${v}</dd></div>`).join('')}</dl>`
const grid=(cols,data)=>`<div class="scroll"><table><thead><tr>${cols.map(x=>'<th>'+x+'</th>').join('')}</tr></thead><tbody>${data.map(r=>'<tr>'+r.map(x=>'<td>'+x+'</td>').join('')+'</tr>').join('')}</tbody></table></div>`
const panel=(title,contents,action='')=>`<section class="tablebox"><div class="flex sectiontitle"><h2>${title}</h2>${action}</div>${contents}</section>`
const findingTypes=[
['Warning','Sequential primary key','Sequential keys can concentrate writes. Review key distribution before cutover.'],
['Convertible','Datetime conversion','Confirm these MySQL values use UTC before converting to TIMESTAMP.'],
['Warning','Case-insensitive key','Check for case variants before switching to binary string comparison.'],
['Supported','Large table','Use parallel primary key partitions and checkpoints.']]
const findings=[['customers.customer_id',0],['customers.created_at',1],['customers.updated_at',1],['customers.customer_code',2],['customers.contact_email',2],['features.created_at',1],['features.updated_at',1],['features.feature_code',2],['orders',3],['orders.order_id',0],['orders.order_date',1],['orders.updated_at',1],['orders.order_number',2],['products.created_at',1],['products.updated_at',1],['products.sku',2]]
function stage(){
const list=[['Bulk load',done()],['CDC replication',m.cdc],['Data validation',m.valid],['Cutover',m.cut]]
const title=['Change data capture','Row count validation','Traffic destination'][page-4]
const active=list[page-3][1],ok=list[page-4][1]
const content=[m.cdc?'Heartbeat received · replication lag 0s':'No heartbeat. Start replication after the bulk load finishes.',m.valid?'Source and target counts match across all four tables.':'Compare source and target row counts after replication starts.',m.cut?'The preview now routes traffic to Spanner. Roll back to return to MySQL.':'MySQL is serving traffic. Complete validation before switching to Spanner.'][page-4]
const action=[m.cdc?'Stop CDC':'Start CDC','Run validation',m.cut?'Roll back':'Simulate cutover'][page-4]
return `<div class="pair"><section class="stack"><h2>${title} ${badge(active?page===4?'Running':'Completed':ok?'Ready':'Pending')}</h2><p>${content}</p>${!ok?btn('page'+(page-1),'View '+list[page-4][0].toLowerCase(),icons[page-1],'outline'):m.cut&&page!==6?btn('page6','View cutover','branch','outline'):btn('stage',action,'','primary')}</section><section><h2>Readiness</h2>${summary(list.map(([label,value])=>[label,badge(value?'Completed':'Pending')]))}</section></div>${page===5?panel('Row counts',grid(['Table','Source','Target','Difference'],rows().map(t=>[t.name,fmt(t.size),fmt(t.count),fmt(t.size-t.count)]))):''}`
}
function render(){
 const changed=renderedPage!==page
 const top=changed?0:pane.scrollTop
 if(changed){
   const previous=$('aside [aria-current="page"]')
   previous?.removeAttribute('aria-current')
   previous?.classList.remove('active')
   const next=$('aside [data-do="page'+page+'"]')
   next.classList.add('active')
   next.setAttribute('aria-current','page')
   renderedPage=page
 }
const action=done()?btn('settings','Load settings','tune','outline'):btn('pause',m.paused?'Resume':m.rows?'Pause':'Start',m.paused||!m.rows?'play':'pause','outline')
view.innerHTML=`<div class="wrap"><div class="flex heading"><h1>${pages[page]}${page===3||page===0?badge(status()):''}</h1><div class="actions">${btn('refresh','','refresh','','Refresh preview')}${!done()||page===3?action:''}${btn('new','New migration','plus','primary')}</div></div>${route()}${controlPlane()}${[overview,connections,schema,()=>metrics()+table()+bulkTools(),stage,stage,stage,()=>recent()+logs()][page]()}<footer>${ic('time',16)}${clock?'Preview updated at '+new Date(clock).toLocaleTimeString('en-GB'):'Snapshot · 27 Dec 2026'}${m.snapshot&&[0,3].includes(page)?btn('progressInfo','2,000-row snapshot difference','info'):btn('preview','About this preview','info')}</footer></div>`
pane.scrollTo({top,behavior:'instant'})
 document.title=pages[page]+' · Thales'
}
Object.assign(m,sampleSource,sampleTarget)
shell()
render()
function modal(title,html,confirm='',a=''){
const d=$('#modal');overlay=a;const wasOpen=d.open
d.innerHTML=`<form><div class="flex"><h2 id="modalTitle">${title}</h2>${btn('close','','close','','Close')}</div>${html}${confirm?`<div class="actions end">${btn('close','Cancel')}<button class="primary">${confirm}</button></div>`:''}</form>`
if(!d.open)d.showModal()
if(wasOpen)enterContent(d.firstElementChild)
d.scrollTop=0
}
const closeModal=()=>$('#modal').close()
function go(i){
 const drawer=document.body.classList.contains('open')
 page=i;closeModal();closeDrawer();render()
 if(drawer)pane.focus({preventScroll:true})
}
function download(name,content,type='text/plain'){
let a=document.createElement('a');a.href=URL.createObjectURL(new Blob([content],{type}));a.download=name;a.click();setTimeout(()=>URL.revokeObjectURL(a.href),5000)
}
function search(q=''){
let list=[...pages.map((x,i)=>['page'+i,x,icons[i]]),...names.map((x,i)=>['table'+i,x,'table']),...jobs.map((x,i)=>['job'+i,x.src+' → '+x.target,'db']),['settings','Load settings','tune'],['ddl','GoogleSQL DDL','code']]
$('#results').innerHTML=list.filter(x=>x[1].toLowerCase().includes(q.toLowerCase())).map(([a,t,i])=>btn(a,esc(t),i)).join('')||'<p>No matches found.</p>'
}
function resetView(){filter='All tables';expanded.clear();clock=0;schemaTab=0;schemaFilter='All findings'}
function advance(complete=false){
if(done()||m.paused&&!complete)return
m.snapshot=false;let current=rows().find(t=>t.count<t.size)
m.rows=complete?total:Math.min(total,m.rows+Math.min(current.size-current.count,Math.round(rates[current.i]*5)))
if(done()){m.paused=false;log('Bulk migration completed')}
}
function setAction(a){
if(a.startsWith('page')){if(a==='page2')schemaTab=0;return go(Number(a.slice(4)))}
if(a.startsWith('expand'))return toggleCheckpoints(Number(a.slice(6)))
if(/^table\d/.test(a)){filter='All tables';expanded=new Set([+a.slice(5)]);go(3);scrollPaneTo(view.querySelector('.expanded:not([inert])'),true);return}
if(/^job\d/.test(a)){m=jobs[+a.slice(3)];resetView();go(3);return}
switch(a){
default:setupActions(a);break
case 'menu':document.body.classList.toggle(smallScreen.matches?'open':'collapse');updateMenu();break
case 'close':closeModal();break
case 'project':modal('Thales Migration Dev',summary([['Project ID',project],['Spanner instance',instance],['Region','asia-south1'],['Edition','Enterprise'],['Databases','b2b_software_migration, thales_tool_demo']])+btn('switch','Select migration','bulk','outline'));break
case 'connections':go(1);break
case 'switch':modal('Select migration','<div class="resultlist">'+jobs.map((x,i)=>btn('job'+i,esc(x.src)+' → '+esc(x.target)+' · '+(i===0?'Snapshot':'Preview '+i),m===x?'check':'db')).join('')+'</div>'+btn('new','New migration','plus','primary'));break
case 'new':case 'edit':{
const fresh=a==='new'
modal(fresh?'New migration':'Edit preview connection',`<p class="sub">${fresh?'Create a local simulation with the four sample tables.':'Edit the local source and target labels.'} Credentials are never requested.</p>
${field('MySQL database','src',fresh?'':m.src,'text','maxlength="64" pattern="[A-Za-z0-9_]+"')}<div class="pair">${field('Host (optional)','host',fresh?'':m.host,'text','maxlength="120"').replace(' required','')}${field('Port','port',fresh?3306:m.port,'number','min="1" max="65535"')}</div>
<label class="check"><input type="checkbox" name="tls" ${fresh||m.tls?'checked':''}>Enable SSL / TLS</label>
${field('Spanner database','target',fresh?'':m.target,'text','maxlength="30" pattern="[a-z][a-z0-9_\\-]*"')}<p class="sub">Instance · ${instance}</p>`,fresh?'Start preview':'Save changes',a);break}
case 'pause':{
const prev=status()
if(!m.rows&&!m.paused)advance();else m.paused=!m.paused
let msg=prev==='Running'?'Bulk migration paused':prev==='Ready'?'Bulk migration started':'Bulk migration resumed'
log(msg);render();toast(msg+' in preview');break}
case 'refresh':if(status()==='Running')advance();clock=Date.now();render();toast('Preview refreshed'+(status()==='Running'?' · advanced 5 seconds':''));break
case 'settings':modal('Load settings',`<p class="sub">Parallel keyset migration · changes stay in this preview.</p><div class="pair">${field('Batch size','batch',m.batch,'number','min="1" max="100000"')}${field('Parallel workers','workers',m.workers,'number','min="1" max="16"')}</div><div class="actions">${btn('reset','Reset & restart','reset','outline')}${!done()?btn('finish','Skip to completion','check','outline'):''}</div>`,'Save settings','settings');break
case 'reset':modal('Restart bulk load?','<p>Clear the simulated checkpoints and later stages for this migration. The cloud database will stay unchanged.</p>','Restart preview','reset');break
case 'finish':modal('Complete the sample bulk load?','<p>Set all four sample tables to 100% to explore replication, validation and cutover.</p>','Complete preview','finish');break
case 'search':modal('Search Thales','<input id="query" aria-label="Search" autocomplete="off" placeholder="Search migrations, tables, and more"><div id="results" class="resultlist"></div>');search();$('#query').focus();break
case 'preview':modal('Preview mode',`<p>${about}</p><p>Refresh advances a running sample by five seconds. Under Load settings, choose Skip to completion to explore CDC, validation and cutover.</p>`+btn('settings','Load settings','tune','outline'));break
case 'progressInfo':modal('Overall progress','<p>The reference shows 445,024 rows overall, while the four table counters add up to 443,024. The preview preserves both readings. Refresh synchronizes them and advances a running simulation by five seconds. Remaining time uses each table’s sample rate.</p><p>Expand a row to view the last primary key for each partition, retries and rejected rows.</p>');break
case 'help':modal('Help & support',`<p>${about}</p><p>Press / to search. Select a table to view its checkpoints. Use Load settings to restart the sample or skip to the next stage.</p>${btn('docs','API documentation','book','outline')}${btn('page7','Logs & audit','logs','outline')}`);break
case 'docs':modal('API documentation','<p>Google Cloud API references for the source and target services.</p><div class="resultlist"><a href="https://cloud.google.com/spanner/docs/reference/rest" target="_blank" rel="noopener">Cloud Spanner REST API</a><a href="https://cloud.google.com/spanner/docs/reference/standard-sql/data-definition-language" target="_blank" rel="noopener">GoogleSQL data definition language</a><a href="https://cloud.google.com/sql/docs/mysql/admin-api/rest" target="_blank" rel="noopener">Cloud SQL Admin API for MySQL</a></div>');break
case 'alerts':unread=false;$('.dot')?.classList.remove('dot');modal('Notifications',`<h3>${rows().filter(t=>t.count===t.size).length} of 4 tables complete</h3><p>${fmt(m.rows)} rows migrated in the preview.</p><h3>${m.cdc?'Heartbeat received':'CDC awaiting heartbeat'}</h3><p>${m.cdc?'Replication is active.':'Replication can start after the bulk load.'}</p>${btn('page7','View audit history','logs','outline')}`);break
case 'profile':modal('Dashboard operator','<p>Local preview</p>'+btn('project','Project details','project','outline')+btn('preview','About preview mode','info','outline'));break
case 'csv':download('thales-progress.csv',['table,status,rows_migrated,total_rows,rows_per_second,retries,rejected',...rows().filter(t=>filter==='All tables'||t.state===filter).map(t=>[t.name,t.state,t.count,t.size,t.rate,0,0].join(','))].join('\n'),'text/csv');break
case 'logExport':download('thales-history.txt',$('#audit table').innerText);break
case 'ddl':schemaTab=1;go(2);break
case 'findings':schemaTab=0;go(2);break
case 'sql':download('thales-schema.sql',m.ddl);break
case 'copy':navigator.clipboard.writeText(m.ddl).then(()=>toast('DDL copied')).catch(()=>toast('Use Download .sql to save the schema'));break
case 'generate':m.imported='';m.ddl=base.ddl;m.version++;m.approved=false;log('Generated preview DDL v'+m.version);render();toast('New version generated from the sample schema');break
case 'approve':if(m.pending){toast('Review the pending schema findings first');break}if(m.approved){toast('This version is already approved');break}m.approved=true;log('Approved DDL v'+m.version);render();toast('Preview DDL approved');break
case 'dry':if(m.imported){modal('Offline DDL review','<p>Imported text is available for manual review. This preview cannot validate or apply an external SQL file.</p>');break}modal('Deployment dry run','<p>The example DDL matches the captured schema. No database changes are proposed.</p>'+summary([['Captured statements',statements.length],['New statements',0],['Destination',esc(m.target)]])+'<p class="sub">Local comparison against the example DDL only.</p>');break
case 'stage':{const act=[m.cdc?'Stop replication':'Start replication','Validate row counts',m.cut?'Roll back to MySQL':'Cut over to Spanner'][page-4];modal(act+'?',`<p>This updates the local simulation only.${page===4&&m.cdc?' Stopping replication invalidates previous validation results.':''}</p>`,act,'stage');break}
}}
document.addEventListener('click',e=>{let el=e.target.closest('[data-do]');if(el)runClick(el);else if(e.target===$('#modal')&&!e.target.querySelector('form').contains(e.target))closeModal()})
document.addEventListener('change',e=>{
const el=e.target
if(el.id==='filter'){filter=el.value;morph(()=>{$('.tablebox').outerHTML=table();$('#filter').focus({preventScroll:true})},'.tablebox')}
if(el.id==='range'){range=parseInt(el.value.split(' ')[1]);morph(()=>{$('.metrics').outerHTML=metrics();$('#range').focus({preventScroll:true})},'.metrics')}
if(el.id==='findFilter'){schemaFilter=el.value;morph(()=>{render();$('#findFilter').focus({preventScroll:true})})}
})
document.addEventListener('input',e=>{if(e.target.id==='query')search(e.target.value)})
document.addEventListener('keydown',e=>{
if(e.key==='/'&&!$('#modal').open){e.preventDefault();setAction('search')}
if(e.key==='Escape'&&!$('#modal').open&&document.body.classList.contains('open')){closeDrawer();$('#top [data-do=menu]').focus({preventScroll:true})}
if(e.key==='Enter'&&e.target.id==='query'){e.preventDefault();$('#results button')?.click()}
})
document.addEventListener('pointermove',e=>{
const el=e.target.closest('.graph')
if(!el)return
const list=el.dataset.values.split(','),i=Math.round(Math.min(1,Math.max(0,(e.clientX-el.getBoundingClientRect().left)/el.clientWidth))*(list.length-1)),out=el.querySelector('output')
out.style.left=Math.min(83,Math.max(17,i*100/(list.length-1)))+'%';out.textContent=fmt(Number(list[i]))+' rows/s'
})
$('#modal').addEventListener('submit',e=>{
e.preventDefault()
const data=Object.fromEntries(new FormData(e.target))
let msg=''
switch(overlay){
case 'new':case 'edit':{
if(jobs.some(j=>(overlay==='new'||j!==m)&&j.src===data.src&&j.target===data.target)){e.target.elements.target.setCustomValidity('This migration already exists'); e.target.elements.target.reportValidity();e.target.elements.target.oninput=()=>e.target.elements.target.setCustomValidity('');e.target.elements.src.oninput=()=>e.target.elements.target.setCustomValidity('');return}
if(overlay==='new'){m={...base,rows:0,logs:[]};jobs.push(m);resetView();page=3}
Object.assign(m,data,{tls:!!data.tls});if(overlay==='new')advance()
msg=overlay==='new'?'Started migration preview':'Preview connection saved';break}
case 'review':m.pending=false;msg='Approved seven warnings';break
case 'deploy':msg='Simulated deployment of DDL v'+m.version;break
case 'defaults':Object.assign(m,sampleSource,sampleTarget);msg='Restored captured connection fields';break
case 'import':if(!data.sqlDraft.trim()){e.target.elements.sqlDraft.value='';e.target.reportValidity();return}m.ddl=data.sqlDraft;m.imported='Local DDL · no SQL executed';m.approved=false;m.version++;schemaTab=1;msg='Imported local draft';break
case 'both':m={...base,...draft,rows:0,logs:[]};jobs.push(m);resetView();page=3;advance();msg='Saved both connections and started preview';break
case 'settings':m.workers=+data.workers;m.batch=+data.batch;msg='Load settings updated';break
case 'reset':Object.assign(m,{rows:0,snapshot:false,paused:false,cdc:false,valid:false,cut:false});resetView();page=3;advance();msg='Sample migration restarted';break
case 'finish':advance(true);page=3;filter='All tables';break
case 'stage':if(page===4){m.cdc=!m.cdc;m.valid=false;msg=m.cdc?'CDC replication started':'CDC replication stopped'}else if(page===5){m.valid=rows().every(t=>t.count===t.size);msg='Validation passed'}else{m.cut=!m.cut;msg=m.cut?'Cutover to Spanner complete':'Rolled back to MySQL'}break
}
if(msg)log(msg)
closeModal();closeDrawer();render();toast(msg||'Sample bulk load completed')
})
