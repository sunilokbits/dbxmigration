/* FinOps — tabs (Migration Costs | Cost Optimisation) and the six read-only cost agents:
   Cost Monitor, Resource Optimizer, Forecast, RCA, Recommendation, Reporting. */
(function(){
  'use strict';
  var $=function(id){return document.getElementById(id);};
  var esc=function(s){return String(s==null?'':s).replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});};
  var TKEY='fo.tab',MKEY='co.aiModel';
  var state={data:null,loading:false,fresh:0,report:'',rcaDim:'Workload',optSev:'all'};
  var AGENTS=[
    {id:'monitor',n:1,name:'Cost Monitor',role:'Detect spending anomalies',sec:'coSecMonitor'},
    {id:'optimizer',n:2,name:'Resource Optimizer',role:'Idle and oversized compute',sec:'coSecOptimizer'},
    {id:'forecast',n:3,name:'Forecast Agent',role:'Predict monthly DBU spend',sec:'coSecForecast'},
    {id:'rca',n:4,name:'RCA Agent',role:'Explain cost increases',sec:'coSecRca'},
    {id:'recommend',n:5,name:'Recommendation Agent',role:'Prioritise savings',sec:'coSecRecommend'},
    {id:'report',n:6,name:'Reporting Agent',role:'Executive cost reports',sec:'coSecReport'}
  ];

  function price(){try{var o=JSON.parse(localStorage.getItem('ms_finops_opts')||'{}');var p=Number(o.dbu_price);return p>0?p:0.45;}catch(e){return 0.45;}}
  function money(v,dp){if(v==null)return '—';var n=Number(v)||0,d=dp!=null?dp:(Math.abs(n)<100?2:0);
    return (n<0?'-':'')+'$'+Math.abs(n).toLocaleString(undefined,{minimumFractionDigits:d,maximumFractionDigits:d});}
  function pct(v){return v==null?'—':(v>0?'+':'')+Math.round(v*10)/10+'%';}
  function md(t){return typeof window.jdMd==='function'?window.jdMd(t):'<pre class="fo-pre">'+esc(t)+'</pre>';}
  function sevChip(s){return '<span class="co-sev '+esc(s)+'">'+esc(s)+'</span>';}
  function st(x){return 'is-'+esc(x||'info');}
  function dot(x){return '<i class="co-dot '+st(x)+'"></i>';}
  function empty(t){return '<div class="fo-empty">'+esc(t)+'</div>';}

  /* ── tabs ─────────────────────────────────────────────────────────── */
  window.foTab=function(t){
    t=t==='opt'?'opt':'mig';
    try{localStorage.setItem(TKEY,t);}catch(e){}
    $('foPaneMig').style.display=t==='mig'?'':'none';
    $('foPaneOpt').style.display=t==='opt'?'':'none';
    if($('foMigTools'))[].forEach.call($('foMigTools').querySelectorAll('[data-mig-only]'),function(el){el.style.display=t==='mig'?'':'none';});
    if($('foMigTools'))[].forEach.call($('foMigTools').querySelectorAll('[data-opt-only]'),function(el){el.style.display=t==='opt'?'':'none';});
    $('foTabMig').classList.toggle('on',t==='mig');$('foTabOpt').classList.toggle('on',t==='opt');
    $('foTabMig').setAttribute('aria-selected',t==='mig');$('foTabOpt').setAttribute('aria-selected',t==='opt');
    if($('foCrumb'))$('foCrumb').textContent=t==='opt'?'Cost Optimisation':'Migration Costs';
    hookRange('foRangeChanged');hookRange('foCustomChanged');
    if(t==='opt'&&!state.loading&&(!state.data||state.perKey!==JSON.stringify(period())))window.coLoad();
  };

  /* ── Excel ────────────────────────────────────────────────────────── */
  window.coExportExcel=function(){
    var per=period();
    if(!per){banner('warn','Pick both dates for the custom range.');return;}
    var q=new URLSearchParams(Object.assign({dbu_price:price()},per,state.fresh?{fresh:state.fresh}:{})).toString();
    var a=document.createElement('a');a.href='/api/v1/finops/optimisation/export.xlsx?'+q;a.rel='noopener';
    document.body.appendChild(a);a.click();a.remove();
  };

  /* ── load ─────────────────────────────────────────────────────────── */
  window.coLoad=function(refresh){
    if(state.loading){state.again=true;if(refresh)state.fresh=Date.now()/1000;return;}
    state.loading=true;state.again=false;
    if(refresh)state.fresh=Date.now()/1000;
    $('coKpis').innerHTML='<div class="fo-empty" style="grid-column:1/-1;">Six agents are analysing your workspace…</div>';
    $('coRoster').innerHTML=AGENTS.map(function(a){return tile(a,{status:'run',headline:'Working…'});}).join('');
    var per=period();
    if(!per){state.loading=false;banner('warn','Pick both dates for the custom range.');return;}
    var q='?'+new URLSearchParams(Object.assign({dbu_price:price()},per,state.fresh?{fresh:state.fresh}:{})).toString();
    fetch('/api/v1/finops/optimisation'+q,{cache:'no-store'}).then(function(r){return r.json();}).then(function(d){
      if(!d.success){$('coKpis').innerHTML='';banner('err',esc(d.error||'The agents could not run.'));$('coRoster').innerHTML='';return;}
      if(JSON.stringify(period())!==JSON.stringify(per))return;   // stale: a newer period is selected
      state.data=d;state.perKey=JSON.stringify(per);render();
    }).catch(function(e){banner('err',esc(e.message||e));}).then(function(){
      state.loading=false;
      // The period changed while the agents were running: load the one now selected.
      if(state.again||JSON.stringify(period())!==JSON.stringify(per))window.coLoad();
    });
    loadModels();
  };

  /* Period: the same dropdown as Migration Costs (shared selection). */
  function period(){
    var v=$('foDays')?$('foDays').value:'30';
    if(v==='custom'){var f=$('foFrom').value,t=$('foTo').value;return f&&t?{start:f,end:t}:null;}
    return {days:v};
  }
  function curTab(){try{return localStorage.getItem(TKEY)==='opt'?'opt':'mig';}catch(e){return 'mig';}}
  window.foRefreshActive=function(){if(curTab()==='opt')window.coLoad(true);else window.foLoad(true);};
  function hookRange(name){
    var orig=window[name];if(typeof orig!=='function'||orig.__co)return;
    var w=function(){var r=orig.apply(this,arguments);if(curTab()==='opt'&&period()){state.data=null;window.coLoad();}return r;};
    w.__co=true;window[name]=w;
  }
  function banner(kind,html){var b=$('coBanner');if(!html){b.style.display='none';return;}b.className='fo-banner '+(kind||'');b.innerHTML=html;b.style.display='';}

  function render(){
    var d=state.data,a=d.agents,t=d.totals||{};
    $('coSource').innerHTML='Data: <b>'+esc(d.source)+'</b> · '+esc(new Date(d.generated_at).toLocaleString());
    banner((d.notes||[]).length?'warn':'',(d.notes||[]).map(esc).join('<br>'));
    $('coGrant').style.display=(d.notes||[]).length?'':'none';$('coGrantSql').textContent=d.grant_sql||'';
    var k=function(l,v,s,cls){return '<div class="kpi-card '+cls+'"><div class="kpi-label">'+l+'</div><div class="kpi-value">'+v+'</div><div class="kpi-sub">'+(s||'')+'</div></div>';};
    var f=a.forecast||{};
    $('coKpis').innerHTML=
      k('Spend · '+esc(cap((d.period||{}).label||'last 30 days')),money(t.period_cost!=null?t.period_cost:t.cost_30d),
        d.period?esc(d.period.start+' → '+d.period.end)+' · '+Number(d.period.dbus||0).toLocaleString()+' DBUs'+(d.period.includes_today?' · today so far':''):'','kpi-green')
      +k('Month-end forecast',money(f.month_end_cost),f.low!=null?'80%: '+money(f.low)+' – '+money(f.high):'','kpi-purple')
      +k('Week over week',pct(t.wow_pct),a.rca.delta!=null?money(a.rca.delta)+' vs prior 7 days':'',t.wow_pct>10?'kpi-red':'kpi-blue')
      +k('Anomalies (14 days)',t.anomalies||0,a.monitor.typical_daily!=null?'typical day '+money(a.monitor.typical_daily):'',t.anomalies?'kpi-red':'kpi-teal')
      +k('Potential savings',money(t.savings_month)+'<span class="co-per">/mo</span>',(a.recommend.recommendations||[]).length+' actions · '+(a.recommend.quick_wins||0)+' quick wins','kpi-amber')
      +k('Compute scanned',(a.optimizer.scanned.clusters||0)+' / '+(a.optimizer.scanned.warehouses||0),'clusters / SQL warehouses'+(a.optimizer.scanned.utilisation?' · with CPU data':''),'kpi-indigo');
    $('coRoster').innerHTML=AGENTS.map(function(x){
      var ag=x.id==='report'?{status:state.report?'ok':'info',headline:state.report?'Report ready':'Generates the executive report on demand'}:a[x.id];
      return tile(x,ag);
    }).join('');
    renderSpend(d.period);renderMonitor(a.monitor);renderForecast(a.forecast);renderOptimizer(a.optimizer);renderRca(a.rca);renderRecs(a.recommend);
  }
  function tile(x,ag){
    return '<button class="co-agent '+st(ag&&ag.status)+'" onclick="coGo(\''+x.sec+'\')" title="Go to '+esc(x.name)+'">'
      +'<div class="co-agent-h"><span class="co-ic">'+x.n+'</span><b>'+esc(x.name)+'</b>'+dot(ag&&ag.status)+'</div>'
      +'<div class="co-agent-r">'+esc(x.role)+'</div><div class="co-agent-s">'+esc((ag&&ag.headline)||'')+'</div></button>';
  }
  window.coGo=function(id){var e=$(id);if(e){e.scrollIntoView({behavior:'smooth',block:'start'});e.classList.add('co-flash');setTimeout(function(){e.classList.remove('co-flash');},1200);}};

  /* ── charts (inline SVG) ──────────────────────────────────────────── */
  function bars(points,opts){
    if(!points.length)return '';
    var W=560,H=150,n=points.length,bw=W/n,mx=0;
    points.forEach(function(p){mx=Math.max(mx,p.v||0,p.u||0,p.e||0);});mx=mx||1;
    var y=function(v){return H-(v/mx)*(H-12);};
    var out=points.map(function(p,i){
      var h=H-y(p.v||0);
      return '<rect x="'+(i*bw+1).toFixed(1)+'" y="'+y(p.v||0).toFixed(1)+'" width="'+Math.max(1,bw-2).toFixed(1)+'" height="'+h.toFixed(1)+'" class="'+(p.cls||'co-b')+'"><title>'+esc(p.t)+'</title></rect>';
    }).join('');
    if(opts&&opts.line){
      var pts=points.map(function(p,i){return p.u==null?null:(i*bw+bw/2).toFixed(1)+','+y(p.u).toFixed(1);}).filter(Boolean);
      if(pts.length>1)out+='<polyline points="'+pts.join(' ')+'" class="co-band"/>';
      var ep=points.map(function(p,i){return p.e==null?null:(i*bw+bw/2).toFixed(1)+','+y(p.e).toFixed(1);}).filter(Boolean);
      if(ep.length>1)out+='<polyline points="'+ep.join(' ')+'" class="co-exp"/>';
    }
    return '<svg class="co-chart" viewBox="0 0 '+W+' '+H+'" preserveAspectRatio="none" role="img">'+out+'</svg>'
      +'<div class="co-axis"><span>'+esc(points[0].d)+'</span><span>max '+money(mx)+'</span><span>'+esc(points[n-1].d)+'</span></div>';
  }

  /* ── 1. Cost Monitor ─────────────────────────────────────────────── */
  function renderMonitor(m){
    var pts=(m.series||[]).slice(-30).map(function(p){return {d:p.date,v:p.cost,u:p.upper,e:p.expected,cls:p.anomaly?'co-b-bad':'co-b',
      t:p.date+': '+money(p.cost)+(p.expected!=null?' (expected ~'+money(p.expected)+')':'')};});
    var h='<div class="co-head '+st(m.status)+'">'+dot(m.status)+esc(m.headline)+'</div>'+bars(pts,{line:true})
      +'<div class="co-legend"><i class="co-b"></i>daily cost <i class="co-b-bad"></i>anomaly <i class="co-l-exp"></i>expected <i class="co-l-band"></i>alert limit</div>';
    if((m.anomalies||[]).length)h+='<div class="co-mini-h">Anomalous days</div><ul class="fo-recs">'+m.anomalies.map(function(a){
      return '<li><b>'+esc(a.date)+'</b>: '+money(a.cost)+' vs ~'+money(a.expected)+' on a normal day ('+(a.pct!=null?'+'+a.pct+'%, ':'')+money(a.excess)+' extra)</li>';}).join('')+'</ul>';
    if((m.workload_spikes||[]).length)h+='<div class="co-mini-h">Workload spikes (last 3 days)</div><ul class="fo-recs">'+m.workload_spikes.map(function(s){
      return '<li>'+esc(s.name)+' — '+money(s.recent_daily)+'/day vs '+money(s.baseline_daily)+' (<b>'+s.ratio+'×</b>)</li>';}).join('')+'</ul>';
    if((m.new_spend||[]).length)h+='<div class="co-mini-h">New spenders</div><ul class="fo-recs">'+m.new_spend.map(function(s){
      return '<li>'+esc(s.name)+' — '+money(s.cost_3d)+' in 3 days</li>';}).join('')+'</ul>';
    $('coMonitor').innerHTML=h;
  }

  /* ── 3. Forecast ─────────────────────────────────────────────────── */
  function renderForecast(f){
    if(!f.series||!f.series.length){$('coForecast').innerHTML='<div class="co-head is-info">'+dot('info')+esc(f.headline)+'</div>';return;}
    var pts=f.series.map(function(p){var fc=p.forecast!=null;return {d:p.date,v:fc?p.forecast:p.actual,cls:fc?'co-b-fc':'co-b',t:p.date+': '+money(fc?p.forecast:p.actual)+(fc?' forecast':' actual')};});
    var tiles=[['Month to date',money(f.mtd_cost),f.month],['Month-end',money(f.month_end_cost),money(f.low)+' – '+money(f.high)],
      [f.next_month,money(f.next_month_cost),'projected'],['Trend',pct(f.trend_pct_week)+'/wk',(f.month_end_dbus!=null?Number(f.month_end_dbus).toLocaleString()+' DBUs this month':'')]];
    var h='<div class="co-head '+st(f.status)+'">'+dot(f.status)+esc(f.headline)+'</div>'
      +'<div class="co-tiles">'+tiles.map(function(x){return '<div><span>'+esc(x[0])+'</span><b>'+x[1]+'</b><em>'+esc(x[2])+'</em></div>';}).join('')+'</div>'
      +bars(pts)+'<div class="co-legend"><i class="co-b"></i>actual <i class="co-b-fc"></i>forecast'+(f.last_month_cost?' · last month '+money(f.last_month_cost):'')+'</div>';
    if((f.by_product||[]).length)h+='<div class="co-mini-h">Month-end by product</div><table class="co-t"><tbody>'+f.by_product.map(function(p){
      return '<tr><td>'+esc(p.name)+'</td><td class="co-num">'+money(p.month_end)+'</td><td class="co-num co-dim">'+p.share+'%</td></tr>';}).join('')+'</tbody></table>';
    h+='<div class="co-foot">'+esc(f.method||'')+'</div>';
    $('coForecast').innerHTML=h;
  }

  /* ── 2. Resource Optimizer ───────────────────────────────────────── */
  window.coOptSev=function(s){state.optSev=s;renderOptimizer(state.data.agents.optimizer);};
  function renderOptimizer(o){
    var all=o.findings||[],rows=all.filter(function(f){return state.optSev==='all'||f.severity===state.optSev;});
    var seg=['all','high','medium','low'].map(function(s){var c=s==='all'?all.length:all.filter(function(f){return f.severity===s;}).length;
      return '<button class="'+(state.optSev===s?'on':'')+'" onclick="coOptSev(\''+s+'\')">'+s[0].toUpperCase()+s.slice(1)+' ('+c+')</button>';}).join('');
    var h='<div class="co-head '+st(o.status)+'">'+dot(o.status)+esc(o.headline)+'</div>';
    if(!all.length){$('coOptimizer').innerHTML=h+empty('Every scanned cluster and warehouse has sensible auto-stop and sizing.');return;}
    h+='<div class="co-seg">'+seg+'</div><div class="fo-table-wrap" style="max-height:360px;"><table class="co-t"><thead><tr><th>Resource</th><th>Issue</th><th>Recommended fix</th><th>Severity</th><th class="co-num">30-day cost</th><th class="co-num">Saving / mo</th></tr></thead><tbody>'
      +rows.map(function(f){return '<tr><td><div class="co-res">'+esc(f.resource)+'</div><div class="co-dim">'+esc(f.resource_type)+'</div></td><td>'+esc(f.issue)+(f.evidence?'<div class="co-dim">'+esc(f.evidence)+'</div>':'')+'</td><td>'+esc(f.fix)+'</td><td>'+sevChip(f.severity)+'</td><td class="co-num">'+money(f.cost_30d)+'</td><td class="co-num co-save">'+money(f.savings_month)+'</td></tr>';}).join('')
      +'</tbody></table></div><div class="co-foot">Savings = 30-day cost × typical reduction for that fix; several fixes on one resource are combined, not added. Recommendations only — apply them in Databricks.</div>';
    $('coOptimizer').innerHTML=h;
  }

  /* ── 4. RCA ──────────────────────────────────────────────────────── */
  window.coRcaDim=function(d){state.rcaDim=d;renderRca(state.data.agents.rca);};
  function renderRca(r){
    var h='<div class="co-head '+st(r.status)+'">'+dot(r.status)+esc(r.headline)+'</div>';
    h+='<div class="co-rca"><div><ul class="fo-recs">'+(r.explanation||[]).slice(1).map(function(x){return '<li>'+esc(x)+'</li>';}).join('')+'</ul>';
    if(r.prior!=null){
      var vol=Number(r.volume_effect)||0,pr=Number(r.price_effect)||0,tot=Math.abs(vol)+Math.abs(pr)||1;
      h+='<div class="co-mini-h">Usage vs price</div><div class="co-split"><span class="co-vol" style="width:'+(100*Math.abs(vol)/tot)+'%">Usage '+money(vol)+'</span><span class="co-price" style="width:'+(100*Math.abs(pr)/tot)+'%">Price '+money(pr)+'</span></div>'
        +'<div class="co-dim" style="margin-top:4px;">'+esc((r.period||{}).current?r.period.current.join(' → '):'')+' vs '+esc((r.period||{}).prior?r.period.prior.join(' → '):'')+'</div>';
    }
    h+='</div><div>';
    var dims=['Workload','Product','SKU'];
    h+='<div class="co-seg">'+dims.map(function(d){return '<button class="'+(state.rcaDim===d?'on':'')+'" onclick="coRcaDim(\''+d+'\')">'+d+'</button>';}).join('')+'</div>';
    var ups=(r.increases||[]).filter(function(x){return x.dimension===state.rcaDim;}),downs=(r.decreases||[]).filter(function(x){return x.dimension===state.rcaDim;});
    var row=function(x){var w=Math.min(100,Math.abs(x.share||0));return '<tr><td>'+esc(x.name)+(x['new']?' <span class="co-sev medium">new</span>':'')+'</td><td class="co-num co-dim">'+money(x.prior)+'</td><td class="co-num">'+money(x.current)+'</td><td class="co-num '+(x.delta>0?'co-up':'co-down')+'">'+(x.delta>0?'+':'')+money(x.delta)+'</td><td style="width:90px;"><div class="co-share"><span class="'+(x.delta>0?'up':'down')+'" style="width:'+w+'%"></span></div></td></tr>';};
    h+=(ups.length||downs.length)?'<table class="co-t"><thead><tr><th>'+state.rcaDim+'</th><th class="co-num">Prior 7d</th><th class="co-num">Last 7d</th><th class="co-num">Change</th><th>Share</th></tr></thead><tbody>'+ups.map(row).join('')+downs.map(row).join('')+'</tbody></table>':empty('No change in this dimension.');
    h+='</div></div>';
    $('coRca').innerHTML=h;
  }

  function cap(x){x=String(x||'');return x.charAt(0).toUpperCase()+x.slice(1);}
  window.coSpendDim=function(x){state.spendDim=x;renderSpend(state.data&&state.data.period);};
  function renderSpend(p){
    if(!p){$('coSpend').innerHTML=empty('No spend data.');return;}
    var dim=state.spendDim||'Product',key={Product:'by_product',Workload:'by_workload',SKU:'by_sku'}[dim];
    var h='<div class="co-head is-info">'+dot('info')+money(p.cost)+' over '+p.days+' day'+(p.days===1?'':'s')+' ('+esc(p.start)+' → '+esc(p.end)+') · ~'+money(p.per_day)+'/day · '+Number(p.dbus||0).toLocaleString()+' DBUs</div>';
    var ds=p.daily||[],mx=Math.max.apply(null,ds.map(function(x){return x.cost||0;}).concat([0.01])),W=Math.max(ds.length,1);
    h+='<div class="co-rca"><div><div class="co-mini-h">Daily cost</div><svg viewBox="0 0 '+(W*10)+' 120" preserveAspectRatio="none" style="width:100%;height:140px;">'
      +ds.map(function(x,i){var bh=Math.max(0.5,110*(x.cost||0)/mx);return '<rect x="'+(i*10+1)+'" y="'+(115-bh)+'" width="8" height="'+bh+'" fill="var(--purple,#8b5cf6)" opacity=".75"><title>'+esc(x.date)+': '+money(x.cost)+'</title></rect>';}).join('')
      +'</svg><div class="co-dim" style="display:flex;justify-content:space-between;"><span>'+esc(p.start)+'</span><span>max '+money(mx)+'</span><span>'+esc(p.end)+'</span></div></div><div>';
    h+='<div class="co-seg">'+['Product','Workload','SKU'].map(function(x){return '<button class="'+(dim===x?'on':'')+'" onclick="coSpendDim(\''+x+'\')">'+x+'</button>';}).join('')+'</div>';
    var rows=p[key]||[];
    h+=rows.length?'<table class="co-t"><thead><tr><th>'+dim+'</th><th class="co-num">DBUs</th><th class="co-num">Cost</th><th>Share</th></tr></thead><tbody>'
      +rows.map(function(x){return '<tr><td>'+esc(x.name)+'</td><td class="co-num co-dim">'+Number(x.dbus||0).toLocaleString()+'</td><td class="co-num">'+money(x.cost)+'</td><td style="width:110px;"><div class="co-share"><span class="up" style="width:'+Math.min(100,x.share||0)+'%"></span></div><span class="co-dim">'+(x.share!=null?x.share+'%':'')+'</span></td></tr>';}).join('')
      +'</tbody></table>':empty('No spend in this period.');
    h+='</div></div>';
    $('coSpend').innerHTML=h;
  }

  /* ── 5. Recommendations ──────────────────────────────────────────── */
  function renderRecs(r){
    var recs=r.recommendations||[];
    var h='<div class="co-head '+st(r.status)+'">'+dot(r.status)+esc(r.headline)+'</div>';
    if(!recs.length){$('coRecommend').innerHTML=h+empty('Nothing to do — keep monitoring.');return;}
    h+='<ol class="co-recs">'+recs.map(function(x,i){
      return '<li><div class="co-rec-h"><span class="co-rank">'+(i+1)+'</span><b>'+esc(x.title)+'</b>'
        +'<span class="co-rec-m">'+(x.savings_month?'<span class="co-save">'+money(x.savings_month)+'/mo</span>':'')+'<span class="co-sev '+x.impact+'">'+x.impact+' impact</span><span class="co-eff">'+x.effort+' effort</span><span class="co-from">'+esc(x.agent)+'</span></span></div>'
        +'<div class="co-rec-d">'+esc(x.detail)+'</div>'
        +((x.steps||[]).length?'<ul class="co-steps">'+x.steps.map(function(s){return '<li>'+esc(s)+'</li>';}).join('')+'</ul>':'')+'</li>';
    }).join('')+'</ol>';
    $('coRecommend').innerHTML=h;
  }

  /* ── 6. Reporting ────────────────────────────────────────────────── */
  var models=[];
  function loadModels(){
    if(models.length||loadModels.busy)return;loadModels.busy=true;
    fetch('/api/v1/healer/ai-models',{cache:'no-store'}).then(function(r){return r.json();}).then(function(d){
      models=(d&&d.models)||[];var sel=$('coModel');if(!sel)return;
      var saved='';try{saved=localStorage.getItem(MKEY)||'';}catch(e){}
      sel.innerHTML=models.map(function(m){return '<option value="'+esc(m.name)+'"'+(m.name===saved?' selected':'')+'>'+esc(m.display_name||m.name)+'</option>';}).join('')||'<option value="">Rule-based (no model)</option>';
    }).catch(function(){}).then(function(){loadModels.busy=false;});
  }
  window.coReport=function(question){
    question=(question||'').trim();
    var sel=$('coModel'),model=sel?sel.value:'',btn=$('coReportBtn');
    try{if(model)localStorage.setItem(MKEY,model);}catch(e){}
    if(btn){btn.disabled=true;btn.textContent='Reporting Agent writing…';}
    var box=$('coReport');if(!question)box.innerHTML='<div class="fo-empty">Reading the five agents’ findings and writing the report…</div>';
    fetch('/api/v1/finops/optimisation/report',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(Object.assign({model:model,question:question,fresh:state.fresh||0,dbu_price:price()},period()||{}))})
      .then(function(r){return r.json();}).then(function(d){
        if(!d.success){box.innerHTML='<div class="fo-empty">'+esc(d.error||'Could not write the report')+'</div>';return;}
        state.report=d.report;
        var html='<div class="co-report">'+(question?'<div class="jd-ai-q">'+esc(question)+'</div>':'')+md(d.report)+'</div>'
          +'<div class="co-foot">'+(d.ai?'Written by '+esc(d.model_display||d.model)+(d.tokens?' · '+d.tokens+' tokens':''):'Rule-based report')+(d.note?' · '+esc(d.note):'')+'</div>';
        if(question){var div=document.createElement('div');div.innerHTML=html;box.appendChild(div);}else box.innerHTML=html;
        $('coReportTools').style.display='flex';if($('coAsk'))$('coAsk').value='';
        if(state.data)render();
      }).catch(function(e){box.innerHTML='<div class="fo-empty">'+esc(e.message||e)+'</div>';})
      .then(function(){if(btn){btn.disabled=false;btn.textContent='Regenerate report';}});
  };
  window.coCopyReport=function(){
    if(!state.report)return;
    (navigator.clipboard?navigator.clipboard.writeText(state.report):Promise.reject()).then(function(){if(window.toast)toast('Report copied','tok');},function(){});
  };
  window.coDownloadReport=function(){
    if(!state.report)return;
    var a=document.createElement('a');a.href=URL.createObjectURL(new Blob([state.report],{type:'text/markdown'}));
    a.download='cost-optimisation-report-'+new Date().toISOString().slice(0,10)+'.md';document.body.appendChild(a);a.click();
    setTimeout(function(){URL.revokeObjectURL(a.href);a.remove();},500);
  };

  /* restore the last tab when FinOps opens */
  var orig=window.switchTab;
  if(typeof orig==='function'){
    window.switchTab=function(id){var r=orig.apply(this,arguments);
      if(id==='wf-finops'){var t='mig';try{t=localStorage.getItem(TKEY)||'mig';}catch(e){}if(t==='opt')window.foTab('opt');}
      return r;};
  }
  var boot=function(){if(location.hash==='#wf-finops'){var t='mig';try{t=localStorage.getItem(TKEY)||'mig';}catch(e){}if(t==='opt')setTimeout(function(){window.foTab('opt');},400);}};
  if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',boot);else boot();
})();
