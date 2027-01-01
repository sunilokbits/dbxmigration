/* Job Diagnostics — System Health Check page.
   Status-filtered run list, per-run root cause / failed task / fix steps,
   task timeline, job history pattern and one-click repair / cancel / monitor. */
(function(){
  'use strict';
  var $=function(id){return document.getElementById(id);};
  var esc=function(s){return String(s==null?'':s).replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});};
  var state={status:'all',runs:[],summary:null,sel:null,timer:null,seq:0,searchT:null};
  window.jdExportData=function(){return {runs:state.runs||[],summary:state.summary||{},status:state.status};};
  var LABEL={failed:'Failed',success:'Succeeded',running:'Running',canceled:'Canceled',skipped:'Skipped',pending:'Pending'};

  function note(msg,kind){if(typeof window.toast==='function')window.toast(msg,kind||'tinfo',4000);}
  function dur(ms){
    ms=Number(ms)||0;var s=Math.round(ms/1000);if(s<60)return s+'s';
    var m=Math.floor(s/60),h=Math.floor(m/60);
    return h?h+'h '+(m%60)+'m':m+'m '+(s%60)+'s';
  }
  function ago(ts){
    if(!ts)return '—';var d=(Date.now()-ts)/1000;
    if(d<60)return 'just now';if(d<3600)return Math.floor(d/60)+' min ago';
    if(d<86400)return Math.floor(d/3600)+' h ago';return Math.floor(d/86400)+' d ago';
  }
  function when(ts){return ts?new Date(ts).toLocaleString(undefined,{day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'}):'—';}
  function pill(st){return '<span class="jd-pill '+esc(st)+'">'+esc(LABEL[st]||st)+'</span>';}
  function shortName(n){return String(n||'').replace(/^Migration Studio\s*-\s*/,'');}

  /* ── list ─────────────────────────────────────────────────────────── */
  window.jdSetStatus=function(st){
    state.status=st;
    [].forEach.call(document.querySelectorAll('#jdStatusSeg button'),function(b){b.classList.toggle('on',b.dataset.st===st);});
    window.jdLoad();
  };
  window.jdSearchChanged=function(){clearTimeout(state.searchT);state.searchT=setTimeout(window.jdLoad,350);};
  window.jdAutoRefresh=function(on){
    clearInterval(state.timer);state.timer=null;
    if(on)state.timer=setInterval(function(){if($('jdCard')&&$('jdCard').offsetParent)window.jdLoad(true);},30000);
  };

  function iso(d){return d.getFullYear()+'-'+('0'+(d.getMonth()+1)).slice(-2)+'-'+('0'+d.getDate()).slice(-2);}
  window.jdRangeChanged=function(){
    var custom=($('jdDays')||{}).value==='custom';
    if($('jdCustom'))$('jdCustom').style.display=custom?'inline-flex':'none';
    if(custom&&$('jdFrom')&&!$('jdFrom').value){
      var t=new Date();$('jdTo').value=iso(t);t.setDate(t.getDate()-6);$('jdFrom').value=iso(t);
    }
    window.jdLoad();
  };
  /* Custom range as browser-local day bounds in epoch ms; null when the dates are incomplete. */
  function jdRange(){
    var f=($('jdFrom')||{}).value,t=($('jdTo')||{}).value;
    if(!f||!t)return null;
    var a=new Date(f+'T00:00:00'),b=new Date(t+'T23:59:59.999');
    if(isNaN(a)||isNaN(b))return null;
    return {start_ms:a.getTime(),end_ms:b.getTime(),from:f,to:t};
  }
  window.jdRangeText=function(){
    var v=($('jdDays')||{}).value||'7';
    if(v==='custom'){var r=jdRange();return r?r.from+' to '+r.to:'custom range';}
    return v==='1'?'last 24 hours':'last '+v+' days';
  };

  window.jdLoad=function(quiet){
    if(!$('jdRuns'))return;
    var my=++state.seq;
    var dv=($('jdDays')||{}).value||'7',params={status:state.status,
      q:($('jdSearch')||{}).value||'',migration_only:($('jdMigOnly')||{}).checked?'1':'0'};
    if(dv==='custom'){
      var rg=jdRange();
      if(!rg){$('jdRuns').innerHTML='<div class="jd-empty">Pick both a start and an end date.</div>';return;}
      if(rg.end_ms<rg.start_ms){$('jdRuns').innerHTML='<div class="jd-empty">The end date is before the start date.</div>';return;}
      params.start_ms=rg.start_ms;params.end_ms=rg.end_ms;params.days='0';
    }else params.days=dv;
    var q=new URLSearchParams(params);
    if(!quiet)$('jdRuns').innerHTML='<div class="jd-empty">Loading runs…</div>';
    fetch('/api/v1/healer/runs?'+q.toString(),{cache:'no-store'}).then(function(r){return r.json();}).then(function(d){
      if(my!==state.seq)return;
      if(!d.success){$('jdRuns').innerHTML='<div class="jd-empty">'+esc(d.error||'Could not load runs')+'</div>';return;}
      state.runs=d.runs||[];state.summary=d.summary||{};
      renderKpis();renderRuns();
      if(state.sel&&quiet&&!(($('jdAiOut')||{}).innerHTML))window.jdDiagnose(state.sel,true);
    }).catch(function(e){if(my===state.seq)$('jdRuns').innerHTML='<div class="jd-empty">'+esc(e.message||e)+'</div>';});
  };

  function renderKpis(){
    var s=state.summary||{};
    var set=function(id,v){var e=$(id);if(e)e.textContent=v?'('+v+')':'';};
    set('jdCntAll',s.total);set('jdCntFailed',s.failed);set('jdCntSuccess',s.success);set('jdCntRunning',(s.running||0)+(s.pending||0));set('jdCntCanceled',s.canceled);
    var k=function(l,v,cls,t){return '<div class="jd-kpi" title="'+esc(t||'')+'"><div class="l">'+l+'</div><div class="v '+(cls||'')+'">'+v+'</div></div>';};
    $('jdKpis').innerHTML=
      k('Runs',s.total||0,'','All runs in the range (after search / migration filter)')
      +k('Success rate',s.success_rate!=null?s.success_rate+'%':'—',s.success_rate==null?'':(s.success_rate>=95?'good':s.success_rate<80?'bad':''),'Succeeded ÷ (succeeded + failed)')
      +k('Failed',s.failed||0,s.failed?'bad':'','Runs that ended FAILED / TIMEDOUT')
      +k('Running',(s.running||0)+(s.pending||0),(s.running||s.pending)?'info':'','Running or queued now')
      +k('Avg duration',s.avg_duration_ms?dur(s.avg_duration_ms):'—','','Mean duration of finished runs');
  }

  function renderRuns(){
    var rows=state.runs;
    if(!rows.length){
      $('jdRuns').innerHTML='<div class="jd-empty">'+(state.status==='failed'?'No failed runs in this range — all good.':'No runs match these filters.')+'</div>';return;
    }
    $('jdRuns').innerHTML='<table class="jd-table"><thead><tr><th>Status</th><th>Job</th><th>Started</th><th>Duration</th><th>Trigger</th><th style="text-align:right;">Actions</th></tr></thead><tbody>'
      +rows.map(function(r){
        var acts='<button class="btn btn-ghost" onclick="event.stopPropagation();jdDiagnose('+r.run_id+')">'+(r.status==='failed'?'Diagnose':'Details')+'</button>';
        if(r.status==='failed')acts+='<button class="btn btn-primary" onclick="event.stopPropagation();jdRepair('+r.run_id+')" title="Re-run only the failed tasks">Repair</button>';
        if(r.status==='running'||r.status==='pending')acts+='<button class="btn btn-ghost" onclick="event.stopPropagation();jdCancel('+r.run_id+')">Cancel</button>';
        if(r.url)acts+='<a class="btn btn-ghost" href="'+esc(r.url)+'" target="_blank" rel="noopener" onclick="event.stopPropagation();" title="Open in Databricks">&#8599;</a>';
        return '<tr class="jd-row'+(state.sel===r.run_id?' sel':'')+'" onclick="jdDiagnose('+r.run_id+')">'
          +'<td>'+pill(r.status)+'</td>'
          +'<td><div class="jd-name" title="'+esc(r.run_name)+'">'+esc(shortName(r.run_name)||('Job '+r.job_id))+'</div>'
          +(r.status==='failed'&&r.state_message?'<div class="jd-msg" title="'+esc(r.state_message)+'">'+esc(r.state_message)+'</div>':'<div class="jd-kv">Run #'+esc(r.run_id)+'</div>')+'</td>'
          +'<td title="'+esc(when(r.start_time))+'">'+esc(ago(r.start_time))+'</td>'
          +'<td>'+esc(dur(r.duration_ms))+'</td>'
          +'<td>'+esc(r.trigger||'—')+'</td>'
          +'<td><div class="jd-acts">'+acts+'</div></td></tr>';
      }).join('')+'</tbody></table>';
  }

  /* ── diagnosis ────────────────────────────────────────────────────── */
  window.jdDiagnose=function(runId,quiet){
    state.sel=runId;
    [].forEach.call(document.querySelectorAll('#jdRuns tr.jd-row'),function(tr){tr.classList.toggle('sel',tr.getAttribute('onclick')==='jdDiagnose('+runId+')');});
    var box=$('jdDiag');box.style.display='';
    if(!quiet){box.innerHTML='<div class="jd-empty">Analysing run #'+esc(runId)+' — reading task errors, stack traces and pipeline events…</div>';
      box.scrollIntoView({behavior:'smooth',block:'nearest'});}
    fetch('/api/v1/healer/runs/'+runId+'/diagnosis',{cache:'no-store'}).then(function(r){return r.json();}).then(function(d){
      if(state.sel!==runId)return;
      if(!d.success){box.innerHTML='<div class="jd-empty">'+esc(d.error||'Diagnosis failed')+'</div>';return;}
      renderDiag(d);
    }).catch(function(e){box.innerHTML='<div class="jd-empty">'+esc(e.message||e)+'</div>';});
  };

  function renderDiag(d){
    var r=d.run,rc=d.root_cause,p=d.pattern||{};
    var h='<div class="jd-diag-hd"><div style="flex:1;min-width:240px;"><div class="jd-diag-title">'+esc(shortName(r.run_name)||('Run '+r.run_id))+'</div>'
      +'<div class="jd-diag-meta">'+pill(r.status)+' &nbsp;Run #'+esc(r.run_id)+' · started '+esc(when(r.start_time))+' · '+esc(dur(r.duration_ms))
      +(r.trigger?' · '+esc(r.trigger):'')+(r.attempt?' · attempt '+(r.attempt+1):'')+'</div></div>'
      +'<button class="btn btn-ghost btn-xs" onclick="jdCloseDiag()">Close</button></div>';

    if(rc){
      h+='<div class="jd-rc '+esc(rc.severity)+'"><div class="jd-rc-t"><span class="jd-sev '+esc(rc.severity)+'">'+esc(rc.severity)+'</span>'
        +esc(rc.title)+'<span class="jd-cat">'+esc(rc.category)+'</span></div>'
        +'<p><b>Root cause:</b> '+esc(rc.summary||'')+' '+esc(rc.explanation||'')+'</p>'
        +(d.cascaded_tasks?'<p style="color:var(--t3);">'+d.cascaded_tasks+' downstream task(s) failed only because this one did — fixing it fixes them.</p>':'')
        +(rc.error?'<div class="jd-err"><button class="jd-copy" onclick="jdCopy(this)">Copy</button>'+esc(rc.error)+'</div>':'')
        +'<div style="font-size:12px;font-weight:700;color:var(--t1);margin-top:6px;">Recommended fix</div><ol class="jd-steps">'
        +(rc.steps||[]).map(function(s){return '<li>'+esc(s)+'</li>';}).join('')+'</ol>'
        +actionBar(d)+'</div>';
    }else if(r.status==='success'){
      h+='<div class="jd-rc ok"><div class="jd-rc-t">&#10003; Run succeeded</div><p>All '+d.tasks.length+' task(s) completed in '+esc(dur(r.duration_ms))+'.</p>'+actionBar(d)+'</div>';
    }else{
      h+='<div class="jd-rc warning"><div class="jd-rc-t">'+esc(LABEL[r.status]||r.status)+'</div><p>'+esc(r.state_message||'No error recorded for this run.')+'</p>'+actionBar(d)+'</div>';
    }

    // AI analysis
    if(r.status==='failed'||rc){
      h+='<div class="jd-ai" id="jdAi"><div class="jd-ai-hd"><div><div class="jd-ai-t">&#10024; AI root-cause analysis</div>'
        +'<div class="jd-kv">Sends this run\'s errors, stack traces, task parameters (secrets hidden) and history to a Databricks-hosted model.</div></div>'
        +'<div class="jd-ai-ctl"><select id="jdAiModel" class="form-inp jd-sel" aria-label="Model">'+modelOptions()+'</select>'
        +'<button class="btn btn-primary btn-xs" id="jdAiBtn" onclick="jdAiAnalyse('+r.run_id+')">Analyse with AI</button></div></div>'
        +'<div id="jdAiOut"></div></div>';
    }
    // parameters
    var pr=d.parameters||{},pt=pr.tasks||{};
    if(Object.keys(pt).length){
      h+='<details class="jd-sec" style="margin-bottom:12px;"><summary class="jd-sec-t" style="cursor:pointer;margin:0;">Task parameters (secrets hidden)</summary><table class="jd-table" style="margin-top:8px;"><thead><tr><th>Task</th><th>Parameter</th><th>Value</th></tr></thead><tbody>'
        +Object.keys(pt).map(function(tk){return Object.keys(pt[tk]).map(function(k){var v=pt[tk][k];
          return '<tr><td>'+esc(tk)+'</td><td><code>'+esc(k)+'</code></td><td>'+(v===''?'<span style="color:#b91c1c;font-weight:600;">(empty)</span>':esc(v))+'</td></tr>';}).join('');}).join('')
        +'</tbody></table></details>';
    }

    // timeline
    var total=Math.max(1,Math.max.apply(null,d.tasks.map(function(t){return (t.offset_ms||0)+(t.duration_ms||0);}).concat([1])));
    var tl=d.tasks.slice().sort(function(a,b){return (a.offset_ms||0)-(b.offset_ms||0);}).map(function(t,i){
      var left=100*(t.offset_ms||0)/total,width=Math.max(0.6,100*(t.duration_ms||0)/total);
      var x='';
      if(t.status==='failed'){
        x='<div class="jd-task-x">'+(t.diagnosis?'<div style="font-size:12px;"><b>'+esc(t.diagnosis.title)+'</b> <span class="jd-cat">'+esc(t.diagnosis.category)+'</span></div>':'')
          +(t.error_full?'<div class="jd-err"><button class="jd-copy" onclick="jdCopy(this)">Copy</button>'+esc(t.error_full)+'</div>':'')
          +((t.pipeline_errors||[]).length?'<div style="font-size:11px;font-weight:700;margin-top:4px;">Pipeline error events</div>'+t.pipeline_errors.map(function(m){return '<div class="jd-err">'+esc(m)+'</div>';}).join(''):'')
          +(t.error_trace?'<details><summary style="font-size:11px;cursor:pointer;">Stack trace</summary><div class="jd-err"><button class="jd-copy" onclick="jdCopy(this)">Copy</button>'+esc(t.error_trace)+'</div></details>':'')
          +(t.url?'<a class="btn btn-ghost btn-xs" target="_blank" rel="noopener" href="'+esc(t.url)+'">Open task run &#8599;</a>':'')+'</div>';
      }
      return '<div class="jd-task'+(t.status==='failed'&&i===0?'':'')+'" '+(t.status==='failed'?'onclick="this.classList.toggle(\'open\')"':'')+'>'
        +'<div class="jd-task-row" title="'+esc(t.kind+(t.notebook?' · '+t.notebook:''))+'"><div class="jd-task-k"><i class="jd-dot '+esc(t.status)+'"></i> '+esc(t.task_key)+'</div>'
        +'<div class="jd-track"><div class="jd-bar '+esc(t.status)+'" style="left:'+left.toFixed(2)+'%;width:'+width.toFixed(2)+'%;"></div></div>'
        +'<div class="jd-task-d">'+(t.status==='failed'?'<b style="color:#b91c1c;">failed</b>':esc(dur(t.duration_ms)))+'</div></div>'+x+'</div>';
    }).join('');

    var hist=(p.recent||[]).slice().reverse().map(function(x){return '<i class="'+esc(x.status)+'" title="'+esc(when(x.start_time)+' · '+(LABEL[x.status]||x.status)+' · '+dur(x.duration_ms))+'"></i>';}).join('');
    h+='<div class="jd-grid"><div class="jd-sec"><div class="jd-sec-t">Task timeline'+(d.failed_tasks?' · click a failed task for its error':'')+'</div>'+(tl||'<div class="jd-empty">No task details.</div>')+'</div>'
      +'<div class="jd-sec"><div class="jd-sec-t">This job\'s recent runs</div>'
      +(hist?'<div class="jd-hist">'+hist+'</div>':'<div class="jd-kv">No earlier runs in the last 60 days.</div>')
      +(p.verdict?'<div class="jd-verdict">'+esc(p.verdict.charAt(0).toUpperCase()+p.verdict.slice(1))+'</div>':'')
      +(p.failure_rate!=null?'<div class="jd-kv">Failure rate: '+p.failure_rate+'% of the last '+p.runs+' run(s)</div>':'')
      +(p.failed_before_in_row?'<div class="jd-kv">Failed '+p.failed_before_in_row+' time(s) in a row before this run</div>':'')
      +(p.last_success?'<div class="jd-kv">Last success: '+esc(when(p.last_success.start_time))+' ('+esc(dur(p.last_success.duration_ms))+')</div>':'')
      +'</div></div>';
    $('jdDiag').innerHTML=h;
    var firstFail=$('jdDiag').querySelector('.jd-task [class*="failed"]');
    if(firstFail){var t=firstFail.closest('.jd-task');if(t)t.classList.add('open');}
  }

  function actionBar(d){
    var r=d.run;
    return '<div class="jd-actbar">'+(d.actions||[]).map(function(a){
      if(a.url)return '<a class="btn btn-ghost btn-xs" target="_blank" rel="noopener" href="'+esc(a.url)+'">'+esc(a.label)+' &#8599;</a>';
      return '<button class="btn '+(a.primary?'btn-primary':'btn-ghost')+' btn-xs" onclick="jdAction(\''+esc(a.id)+'\','+r.run_id+','+(r.job_id||0)+')">'+esc(a.label)+'</button>';
    }).join('')
    +(d.root_cause?'<button class="btn btn-ghost btn-xs" onclick="jdAskGenie('+r.run_id+')">Ask Genie</button>':'')+'</div>';
  }

  var NAV={open_settings:['wf-settings','nav-wf-settings'],open_pipeline_studio:['wf-pipelines','nav-wf-pipelines'],
    open_schema_comparison:['wf-schema','nav-wf-schema'],open_reconciliation:['wf-recon','nav-wf-recon'],
    open_deploy_notebooks:['wf-metadata','nav-wf-metadata']};
  window.jdAction=function(id,runId,jobId){
    if(id==='repair')return window.jdRepair(runId);
    if(id==='cancel')return window.jdCancel(runId);
    if(id==='monitor'){
      var sel=$('hlRunId');
      if(sel){if(![].some.call(sel.options,function(o){return o.value==String(runId);})){var o=document.createElement('option');o.value=runId;o.textContent='#'+runId;sel.appendChild(o);}sel.value=String(runId);}
      if(typeof window.hlStartMonitor==='function')window.hlStartMonitor();
      var mc=$('hlMonitorCard');if(mc)mc.scrollIntoView({behavior:'smooth',block:'center'});return;
    }
    if(NAV[id]&&typeof window.switchTab==='function'){var n=NAV[id];window.switchTab(n[0],document.getElementById(n[1]));return;}
    var run=(state.runs.filter(function(x){return x.run_id===runId;})[0])||{};
    if(id==='open_job'&&run.url){window.open(run.url.replace(/\/run\/\d+$/,''),'_blank','noopener');return;}
    if(id==='open_pipeline'&&run.url){window.open(run.url,'_blank','noopener');return;}
  };

  window.jdRepair=function(runId){
    if(!confirm('Repair run #'+runId+'? Only the failed tasks (and the tasks after them) are re-run with the original parameters.'))return;
    fetch('/api/v1/healer/runs/'+runId+'/repair',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'})
      .then(function(r){return r.json();}).then(function(d){
        if(d.success){note('Repair started for run #'+runId+(d.repair_id?' (repair '+d.repair_id+')':''),'tok');setTimeout(function(){window.jdLoad(true);},2500);}
        else note('Repair failed: '+(d.error||'unknown error'),'terr');
        if(typeof window.hlRefreshHistory==='function')window.hlRefreshHistory();
      }).catch(function(e){note(e.message||String(e),'terr');});
  };
  window.jdCancel=function(runId){
    if(!confirm('Cancel run #'+runId+'?'))return;
    fetch('/api/v1/healer/runs/'+runId+'/cancel',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'})
      .then(function(r){return r.json();}).then(function(d){
        if(d.success){note('Cancel requested for run #'+runId,'tok');setTimeout(function(){window.jdLoad(true);},2000);}
        else note('Cancel failed: '+(d.error||'unknown error'),'terr');
      }).catch(function(e){note(e.message||String(e),'terr');});
  };
  window.jdCloseDiag=function(){state.sel=null;$('jdDiag').style.display='none';renderRuns();};
  window.jdCopy=function(btn){
    var t=btn.parentNode.textContent.replace(/^Copy/,'');
    (navigator.clipboard?navigator.clipboard.writeText(t):Promise.reject()).then(function(){btn.textContent='Copied';setTimeout(function(){btn.textContent='Copy';},1200);},function(){});
  };
  window.jdAskGenie=function(runId){
    var box=$('jdDiag'),rc=box.querySelector('.jd-rc .jd-err');
    var title=(box.querySelector('.jd-rc-t')||{}).textContent||'';
    var q='Databricks job run '+runId+' failed ('+title.trim()+'). Error: '+((rc&&rc.textContent.replace(/^Copy/,''))||'').slice(0,800)+' — explain the root cause and how to fix it.';
    if(typeof window.genieTogglePanel==='function')window.genieTogglePanel(true);
    setTimeout(function(){var i=$('genieInput');if(!i)return;i.value=q;i.focus();},400);
  };

  /* ── AI analysis ──────────────────────────────────────────────────── */
  var models=null,MKEY='jd.aiModel';
  function modelOptions(){
    if(!models){loadModels();return '<option value="">Loading models…</option>';}
    var saved='';try{saved=localStorage.getItem(MKEY)||'';}catch(e){}
    return models.map(function(m,i){return '<option value="'+esc(m.name)+'"'+((saved?m.name===saved:i===0)?' selected':'')+'>'+esc(m.display_name)+'</option>';}).join('')
      ||'<option value="">No models available</option>';
  }
  function loadModels(){
    if(loadModels.busy)return;loadModels.busy=true;
    fetch('/api/v1/healer/ai-models',{cache:'no-store'}).then(function(r){return r.json();}).then(function(d){
      models=(d&&d.models)||[];var sel=$('jdAiModel');if(sel)sel.innerHTML=modelOptions();
    }).catch(function(){models=[];}).then(function(){loadModels.busy=false;});
  }
  function md(t){
    var out=[],code=false,buf=[],list=null,tbl=null;
    var inline=function(x){return esc(x).replace(/`([^`]+)`/g,'<code>$1</code>').replace(/\*\*([^*]+)\*\*/g,'<b>$1</b>').replace(/(^|\s)_([^_]+)_(?=\s|$|[.,;:])/g,'$1<i>$2</i>');};
    var cells=function(l){return l.trim().replace(/^\|/,'').replace(/\|$/,'').split('|').map(function(c){return c.trim();});};
    var closeT=function(){if(!tbl)return;var h=tbl[0],rows=tbl.slice(1);
      out.push('<table class="jd-md-t"><thead><tr>'+h.map(function(c){return '<th>'+inline(c)+'</th>';}).join('')+'</tr></thead><tbody>'
        +rows.map(function(r){return '<tr>'+r.map(function(c){return '<td>'+inline(c)+'</td>';}).join('')+'</tr>';}).join('')+'</tbody></table>');tbl=null;};
    var close=function(){if(list){out.push('</'+list+'>');list=null;}closeT();};
    String(t||'').split(/\r?\n/).forEach(function(line){
      if(/^```/.test(line)){if(code){out.push('<pre class="jd-code">'+esc(buf.join('\n'))+'</pre>');buf=[];code=false;}else{close();code=true;}return;}
      if(code){buf.push(line);return;}
      var m;
      if(/^\s*\|.*\|\s*$/.test(line)){if(list){out.push('</'+list+'>');list=null;}
        if(/^\s*\|?\s*:?-{2,}/.test(line.replace(/\|/g,'|')) && /^[\s|:-]+$/.test(line))return;
        (tbl=tbl||[]).push(cells(line));return;}
      closeT();
      if((m=line.match(/^#{1,4}\s+(.*)/))){close();out.push('<div class="jd-md-h">'+inline(m[1])+'</div>');return;}
      if((m=line.match(/^\s*[-*]\s+(.*)/))){if(list!=='ul'){close();out.push('<ul>');list='ul';}out.push('<li>'+inline(m[1])+'</li>');return;}
      if((m=line.match(/^\s*\d+[.)]\s+(.*)/))){if(list!=='ol'){close();out.push('<ol>');list='ol';}out.push('<li>'+inline(m[1])+'</li>');return;}
      close();if(line.trim())out.push('<p>'+inline(line)+'</p>');
    });
    if(code)out.push('<pre class="jd-code">'+esc(buf.join('\n'))+'</pre>');
    close();return out.join('');
  }
  window.jdMd=md;
  window.jdAiAnalyse=function(runId,question){
    var sel=$('jdAiModel'),model=sel?sel.value:'';
    try{if(model)localStorage.setItem(MKEY,model);}catch(e){}
    var btn=$('jdAiBtn'),box=$('jdAiOut');if(!box)return;
    if(btn){btn.disabled=true;btn.textContent='Analysing…';}
    var wait=document.createElement('div');wait.className='jd-kv';wait.style.margin='8px 0';
    wait.textContent=(question?'Asking: '+question:'Analysing the run')+' with '+((sel&&sel.options[sel.selectedIndex]||{}).text||'the default model')+'…';
    if(!question)box.innerHTML='';box.appendChild(wait);
    fetch('/api/v1/healer/runs/'+runId+'/ai-diagnosis',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({model:model,question:question||''})})
      .then(function(r){return r.json();}).then(function(d){
        wait.remove();
        if(!d.success){var e=document.createElement('div');e.className='jd-err';e.textContent=d.error||'AI analysis failed';box.appendChild(e);return;}
        var card=document.createElement('div');card.className='jd-ai-ans';
        card.innerHTML=(question?'<div class="jd-ai-q">'+esc(question)+'</div>':'')+md(d.analysis)
          +'<div class="jd-kv" style="margin-top:6px;">Model: '+esc(d.model_display||d.model)+(d.usage&&d.usage.total_tokens?' · '+d.usage.total_tokens+' tokens':'')+'</div>'
          +(d.note?'<div class="jd-kv" style="color:#b45309;">&#8618; '+esc(d.note)+'</div>':'');
        box.appendChild(card);
        if(!$('jdAiFollow')){
          var f=document.createElement('div');f.className='jd-ai-follow';
          f.innerHTML='<input id="jdAiFollow" class="form-inp" placeholder="Ask a follow-up, e.g. “give me the exact GRANT statement”" onkeydown="if(event.key===\'Enter\'&&this.value.trim()){jdAiAnalyse('+runId+',this.value.trim());this.value=\'\';}"><button class="btn btn-ghost btn-xs" onclick="var i=document.getElementById(\'jdAiFollow\');if(i.value.trim()){jdAiAnalyse('+runId+',i.value.trim());i.value=\'\';}">Ask</button>';
          box.parentNode.appendChild(f);
        }
      }).catch(function(e){wait.textContent=e.message||String(e);})
      .then(function(){if(btn){btn.disabled=false;btn.textContent='Analyse again';}});
  };

  /* load when the Health Check page opens */
  var orig=window.switchTab;
  if(typeof orig==='function'){
    window.switchTab=function(id,btn){var r=orig.apply(this,arguments);if(id==='healer')window.jdLoad();return r;};
  }
  document.addEventListener('DOMContentLoaded',function(){if(location.hash==='#healer')setTimeout(window.jdLoad,300);});
  if(document.readyState!=='loading'&&location.hash==='#healer')setTimeout(window.jdLoad,300);
})();
