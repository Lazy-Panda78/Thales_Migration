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
