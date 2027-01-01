/* Failure Forecast — System Health Check page.
   Predicted failure risk per job (statistical anomaly detection on run history),
   workspace control chart / hotspots / contention, and an AI reliability agent. */
(function(){
  'use strict';
  var $=function(id){return document.getElementById(id);};
  var esc=function(s){return String(s==null?'':s).replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});};
  var state={level:'all',data:null,seq:0,open:{}};
  window.ffExportData=function(){return state.data;};
  var MKEY='ff.aiModel';
  var LV={high:'High risk',medium:'Watch',low:'Healthy'};
  var SIG={failure_rate:'Failure trend',streak:'Failure streak',flapping:'Flapping',duration_anomaly:'Duration outlier',
    overrun:'Overrunning now',drift:'Slowing down',recurring_error:'Recurring error',stale:'No recent success',contention:'Contention'};

  function dur(s){
    if(s==null)return '—';s=Math.round(s);if(s<60)return s+'s';
    var m=Math.floor(s/60),h=Math.floor(m/60);return h?h+'h '+(m%60)+'m':m+'m '+(s%60)+'s';
  }
  function pct(x){return x==null?'—':Math.round(x*1000)/10+'%';}
  function tz(){return -new Date().getTimezoneOffset();}
  function md(t){return typeof window.jdMd==='function'?window.jdMd(t):'<pre class="jd-code">'+esc(t)+'</pre>';}

  window.ffSetLevel=function(lv){
    state.level=lv;
    [].forEach.call(document.querySelectorAll('#ffLevelSeg button'),function(b){b.classList.toggle('on',b.dataset.lv===lv);});
    renderJobs();
  };

  function iso(d){return d.getFullYear()+'-'+('0'+(d.getMonth()+1)).slice(-2)+'-'+('0'+d.getDate()).slice(-2);}
  window.ffRangeChanged=function(){
    var custom=($('ffDays')||{}).value==='custom';
    if($('ffCustom'))$('ffCustom').style.display=custom?'inline-flex':'none';
    if(custom&&$('ffFrom')&&!$('ffFrom').value){
      var t=new Date();$('ffTo').value=iso(t);t.setDate(t.getDate()-29);$('ffFrom').value=iso(t);
    }
    window.ffLoad();
  };
  /* Window params for the API: {days} or {start_ms,end_ms} (browser-local day bounds); a string = error. */
  function ffWindow(){
    var v=($('ffDays')||{}).value||'30';
    if(v!=='custom')return {days:v};
    var f=($('ffFrom')||{}).value,t=($('ffTo')||{}).value;
    if(!f||!t)return 'Pick both a start and an end date.';
    var a=new Date(f+'T00:00:00').getTime(),b=new Date(t+'T23:59:59.999').getTime();
    if(isNaN(a)||isNaN(b))return 'Pick both a start and an end date.';
    if(b<a)return 'The end date is before the start date.';
    return {days:'30',start_ms:String(a),end_ms:String(b)};
  }

  window.ffLoad=function(fresh){
    if(!$('ffJobs'))return;
    var my=++state.seq;
    var w=ffWindow();
    if(typeof w==='string'){$('ffJobs').innerHTML='<div class="jd-empty">'+esc(w)+'</div>';$('ffKpis').innerHTML='';$('ffSide').innerHTML='';return;}
    var q=new URLSearchParams(Object.assign({migration_only:($('ffMigOnly')||{}).checked?'1':'0',tz:String(tz())},w));
    if(fresh)q.set('fresh','1');
    $('ffJobs').innerHTML='<div class="jd-empty">Learning from run history…</div>';
    fetch('/api/v1/healer/forecast?'+q.toString(),{cache:'no-store'}).then(function(r){return r.json();}).then(function(d){
      if(my!==state.seq)return;
      if(!d.success){$('ffJobs').innerHTML='<div class="jd-empty">'+esc(d.error||'Could not compute the forecast')+'</div>';$('ffKpis').innerHTML='';$('ffSide').innerHTML='';return;}
      state.data=d;renderKpis();renderJobs();renderSide();
    }).catch(function(e){if(my===state.seq)$('ffJobs').innerHTML='<div class="jd-empty">'+esc(e.message||e)+'</div>';});
    loadModels();
  };

  function renderKpis(){
    var s=state.data.summary||{};
    var set=function(id,v){var e=$(id);if(e)e.textContent=v?'('+v+')':'';};
    set('ffCntHigh',s.high);set('ffCntMed',s.medium);set('ffCntLow',s.low);
    var k=function(l,v,cls,t){return '<div class="jd-kpi" title="'+esc(t||'')+'"><div class="l">'+l+'</div><div class="v '+(cls||'')+'">'+v+'</div></div>';};
    $('ffKpis').innerHTML=
      k('High risk',s.high||0,s.high?'bad':'good','Jobs with ≥ 60% predicted chance of failing on the next run')
      +k('Watch list',s.medium||0,s.medium?'warn':'','Jobs with 30–60% predicted chance of failing')
      +k('Expected failures next',s.expected_failures_next!=null?s.expected_failures_next:'—','','Sum of every job\'s failure probability — how many failures to expect if each job runs once more')
      +k('Workspace failure rate',pct(s.workspace_fail_rate),s.workspace_fail_rate>0.2?'bad':s.workspace_fail_rate<0.05?'good':'','Failed ÷ finished runs in the learning window')
      +k('Anomalous days',s.anomaly_days||0,s.anomaly_days?'warn':'','Days whose failure rate broke the 3σ control limit')
      +k('Jobs learned',s.jobs||0,'',(s.runs||0)+' runs analysed');
  }

  function spark(arr){
    return '<span class="ff-spark" title="Last runs, oldest → newest">'+(arr||[]).map(function(s){return '<i class="'+esc(s)+'"></i>';}).join('')+'</span>';
  }
  function bar(j){
    return '<div class="ff-risk '+j.level+'" title="'+j.risk+'% predicted chance the next run fails"><div class="ff-risk-bar"><span style="width:'+Math.max(3,j.risk)+'%"></span></div><b>'+j.risk+'%</b></div>';
  }

  function renderJobs(){
    var d=state.data;if(!d)return;
    var jobs=(d.jobs||[]).filter(function(j){return state.level==='all'||j.level===state.level;});
    if(!jobs.length){$('ffJobs').innerHTML='<div class="jd-empty">'+(d.jobs&&d.jobs.length?'No jobs at this risk level.':'No job runs in this window.')+'</div>';return;}
    var rows=jobs.map(function(j,i){
      var top=(j.reasons||[])[0];
      var id='ffr'+i;
      var detail=state.open[j.job]?renderDetail(j):'';
      return '<tr class="ff-row'+(state.open[j.job]?' open':'')+'" data-job="'+esc(j.job)+'" onclick="ffToggle(this)">'
        +'<td><div class="ff-name">'+esc(j.name)+'</div><div class="jd-kv">'+esc(j.finished)+' finished · '+esc(j.failures)+' failed · confidence '+esc(j.confidence)+'</div></td>'
        +'<td>'+bar(j)+'<span class="ff-lv '+j.level+'">'+LV[j.level]+'</span></td>'
        +'<td>'+spark(j.spark)+'</td>'
        +'<td class="ff-why">'+(top?'<span class="ff-sig">'+esc(SIG[top.signal]||top.signal)+'</span> '+esc(top.text):'<span class="jd-kv">No warning signals</span>')
        +((j.reasons||[]).length>1?' <span class="jd-kv">+'+(j.reasons.length-1)+' more</span>':'')+'</td>'
        +'<td class="jd-kv">'+(j.projected_s?dur(j.projected_s):'—')+(j.growth_pct>=8?' <span class="ff-up">▲'+Math.round(j.growth_pct)+'%</span>':'')+'</td>'
        +'</tr>'+(detail?'<tr class="ff-detail"><td colspan="5">'+detail+'</td></tr>':'');
    }).join('');
    $('ffJobs').innerHTML='<table class="jd-table ff-table"><thead><tr><th>Job</th><th>Next-run failure risk</th><th>Recent runs</th><th>Why (strongest signal)</th><th>Next duration</th></tr></thead><tbody>'+rows+'</tbody></table>';
  }

  function renderDetail(j){
    var rs=(j.reasons||[]).map(function(r){
      return '<li><span class="ff-sig">'+esc(SIG[r.signal]||r.signal)+'</span> '+esc(r.text)+' <span class="jd-kv">(+'+r.weight+')</span></li>';
    }).join('')||'<li>No warning signals — history looks stable.</li>';
    var facts=[
      ['Failure rate (weighted)',pct(j.fail_rate)],['Streak',j.streak],['Duration z-score',j.duration_z],
      ['Typical duration',dur(j.median_s)],['Projected next',dur(j.projected_s)],['Top error',j.top_error?j.top_error.replace(/_/g,' '):'—']
    ].map(function(f){return '<div><span class="jd-kv">'+esc(f[0])+'</span><b>'+esc(f[1])+'</b></div>';}).join('');
    var acts='<button class="btn btn-ghost btn-xs" onclick="event.stopPropagation();ffShowRuns(\''+esc(j.name).replace(/'/g,"\\'")+'\')">Show runs in Job Diagnostics</button>';
    if(j.last_failed_run_id)acts+=' <button class="btn btn-ghost btn-xs" onclick="event.stopPropagation();ffDiagnose('+Number(j.last_failed_run_id)+')">Diagnose last failure</button>';
    if(j.last_url)acts+=' <a class="btn btn-ghost btn-xs" target="_blank" rel="noopener" onclick="event.stopPropagation();" href="'+esc(j.last_url)+'">Open in Databricks ↗</a>';
    return '<div class="ff-dt"><div><div class="jd-md-h">Risk drivers</div><ul class="ff-reasons">'+rs+'</ul></div>'
      +'<div class="ff-facts">'+facts+'</div></div><div class="ff-acts">'+acts+'</div>';
  }

  window.ffToggle=function(tr){var k=tr.getAttribute('data-job');state.open[k]=!state.open[k];renderJobs();};
  window.ffShowRuns=function(name){
    var s=$('jdSearch');if(s){s.value=name;}
    if(typeof window.jdSetStatus==='function')window.jdSetStatus('all');else if(typeof window.jdLoad==='function')window.jdLoad();
    var c=$('jdCard');if(c)c.scrollIntoView({behavior:'smooth',block:'start'});
  };
  window.ffDiagnose=function(runId){
    if(typeof window.jdDiagnose==='function'){window.jdDiagnose(runId);var c=$('jdDiag')||$('jdCard');if(c)setTimeout(function(){c.scrollIntoView({behavior:'smooth',block:'start'});},200);}
  };

  function renderSide(){
    var d=state.data,cc=d.control_chart||{},pts=(cc.points||[]).slice(-30);
    var h='<div class="ff-panel"><div class="jd-md-h">Daily failure rate · control chart</div>';
    if(pts.length){
      var W=280,H=90,n=pts.length,bw=W/n,mx=Math.max(0.05,Math.max.apply(null,pts.map(function(p){return Math.max(p.rate,p.ucl);})));
      var y=function(v){return H-(v/mx)*(H-6);};
      var bars=pts.map(function(p,i){
        return '<rect x="'+(i*bw+1).toFixed(1)+'" y="'+y(p.rate).toFixed(1)+'" width="'+Math.max(1,bw-2).toFixed(1)+'" height="'+(H-y(p.rate)).toFixed(1)+'" class="'+(p.anomaly?'ff-b-anom':'ff-b')+'"><title>'+esc(p.day)+': '+p.failed+'/'+p.runs+' failed ('+pct(p.rate)+'), limit '+pct(p.ucl)+'</title></rect>';
      }).join('');
      var line=pts.map(function(p,i){return (i?'L':'M')+(i*bw+bw/2).toFixed(1)+' '+y(p.ucl).toFixed(1);}).join(' ');
      h+='<svg class="ff-chart" viewBox="0 0 '+W+' '+H+'" preserveAspectRatio="none" role="img" aria-label="Daily failure rate with control limit">'+bars+'<path d="'+line+'" class="ff-ucl"/></svg>'
        +'<div class="jd-kv">Bars: daily failure rate · dashed: 3σ limit · red bars broke the limit</div>';
    }else h+='<div class="jd-kv">Not enough finished runs yet.</div>';
    h+='</div>';
    var an=cc.anomalies||[];
    h+='<div class="ff-panel"><div class="jd-md-h">Detected patterns</div><ul class="ff-reasons">';
    var any=false;
    an.slice(-3).forEach(function(p){any=true;h+='<li><span class="ff-sig">Anomalous day</span> '+esc(p.day)+': '+p.failed+' of '+p.runs+' runs failed ('+pct(p.rate)+' vs limit '+pct(p.ucl)+')</li>';});
    (d.hotspots||[]).slice(0,3).forEach(function(x){any=true;var hh=('0'+x.hour).slice(-2);h+='<li><span class="ff-sig">Hour hotspot</span> Runs starting '+hh+':00–'+hh+':59 fail '+pct(x.rate)+' of the time ('+x.failed+'/'+x.runs+')</li>';});
    var c=d.contention||{};
    if(c.detected){any=true;h+='<li><span class="ff-sig">Contention</span> With ≥ '+c.threshold+' jobs running at once, '+pct(c.high_rate)+' fail vs '+pct(c.low_rate)+' otherwise — stagger schedules or raise concurrency limits</li>';}
    var slow=(d.jobs||[]).filter(function(j){return j.growth_pct>=8;}).length;
    if(slow){any=true;h+='<li><span class="ff-sig">Slowing down</span> '+slow+' job'+(slow>1?'s are':' is')+' getting slower run over run</li>';}
    if(!any)h+='<li>No workspace-level anomalies in this window.</li>';
    h+='</ul></div>';
    $('ffSide').innerHTML=h;
  }

  /* ── AI agent ─────────────────────────────────────────────────────── */
  var models=[];
  function loadModels(){
    if(models.length||loadModels.busy)return;loadModels.busy=true;
    fetch('/api/v1/healer/ai-models',{cache:'no-store'}).then(function(r){return r.json();}).then(function(d){
      models=(d&&d.models)||[];var sel=$('ffModel');if(!sel)return;
      var saved='';try{saved=localStorage.getItem(MKEY)||'';}catch(e){}
      sel.innerHTML=models.map(function(m){return '<option value="'+esc(m.name)+'"'+(m.name===saved?' selected':'')+'>'+esc(m.display_name||m.name)+'</option>';}).join('')||'<option value="">No models available</option>';
    }).catch(function(){}).then(function(){loadModels.busy=false;});
  }

  window.ffRunAgent=function(question){
    var sel=$('ffModel'),model=sel?sel.value:'',btn=$('ffAgentBtn');
    try{if(model)localStorage.setItem(MKEY,model);}catch(e){}
    if(btn){btn.disabled=true;btn.textContent='Agent working…';}
    $('ffSteps').innerHTML='<div class="ff-step run">Planning which jobs to investigate…</div>';
    if(!question)$('ffBrief').innerHTML='';
    fetch('/api/v1/healer/forecast/ai-agent',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify(Object.assign({model:model,migration_only:($('ffMigOnly')||{}).checked?'1':'0',tz:String(tz()),question:question||''},
        typeof ffWindow()==='string'?{days:'30'}:ffWindow()))})
      .then(function(r){return r.json();}).then(function(d){
        $('ffSteps').innerHTML=(d.steps||[]).map(function(s){return '<div class="ff-step done">✓ '+esc(s.text)+'</div>';}).join('');
        if(!d.success){$('ffSteps').innerHTML+='<div class="ff-step err">'+esc(d.error||'The agent could not finish')+'</div>';return;}
        var card=document.createElement('div');card.className='jd-ai-ans';
        card.innerHTML=(question?'<div class="jd-ai-q">'+esc(question)+'</div>':'')+md(d.brief)
          +'<div class="jd-kv" style="margin-top:6px;">Model: '+esc(d.model_display||d.model)+(d.tokens?' · '+d.tokens+' tokens':'')+'</div>'
          +(d.note?'<div class="jd-kv" style="color:#b45309;">&#8618; '+esc(d.note)+'</div>':'');
        $('ffBrief').appendChild(card);
        if(!$('ffFollow')){
          var f=document.createElement('div');f.className='jd-ai-follow';
          f.innerHTML='<input id="ffFollow" class="form-inp" placeholder="Ask the agent, e.g. “which job should I fix first and how?”"><button class="btn btn-ghost btn-xs" id="ffFollowBtn">Ask</button>';
          $('ffBrief').parentNode.appendChild(f);
          var go=function(){var i=$('ffFollow');if(i&&i.value.trim()){var v=i.value.trim();i.value='';window.ffRunAgent(v);}};
          $('ffFollowBtn').onclick=go;$('ffFollow').onkeydown=function(e){if(e.key==='Enter')go();};
        }
      }).catch(function(e){$('ffSteps').innerHTML+='<div class="ff-step err">'+esc(e.message||e)+'</div>';})
      .then(function(){if(btn){btn.disabled=false;btn.textContent='Run AI agent';}});
  };

  /* load when the Health Check page opens */
  var orig=window.switchTab;
  if(typeof orig==='function'){
    window.switchTab=function(id){var r=orig.apply(this,arguments);if(id==='healer')window.ffLoad();return r;};
  }
  var boot=function(){if(location.hash==='#healer')setTimeout(window.ffLoad,500);};
  if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',boot);else boot();
})();
