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
