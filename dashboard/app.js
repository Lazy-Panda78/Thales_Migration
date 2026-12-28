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
