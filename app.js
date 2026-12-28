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
