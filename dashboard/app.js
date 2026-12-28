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
