/* FinOps — migration workload costs (pane-wf-finops, dashboard card, Genie routing).
   Backend: GET /api/v1/finops/summary, POST /api/v1/finops/estimate, POST /api/v1/finops/ask (routes/finops.py).

   The period control (presets or a custom from/to range) is the single source of
   truth: every load, Refresh and Genie question reads it at the moment it runs.
   Responses that arrive after a newer request was started are dropped. */
(function(){
  var KEY='ms_finops_opts',RKEY='ms_finops_range',EKEY='ms_finops_est';
  var DEFAULTS={dbu_price:0.45,dbus_per_hour:4,ai_in_price:3,ai_out_price:15};
  var charts={trend:null,cats:null};
  var last=null,seq=0,freshToken=0,estSeq=0,estTimer=null,lastEst=null;

  function $(id){return document.getElementById(id);}
  function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
  function opts(){try{return Object.assign({},DEFAULTS,JSON.parse(localStorage.getItem(KEY)||'{}'));}catch(e){return Object.assign({},DEFAULTS);}}
  function money(v){if(v==null)return '—';var n=Number(v)||0;return '$'+n.toLocaleString(undefined,{minimumFractionDigits:n<100?2:0,maximumFractionDigits:n<100?2:0});}
  function num(v,d){if(v==null)return '—';return (Number(v)||0).toLocaleString(undefined,{maximumFractionDigits:d==null?1:d});}
  /* 943213456 -> "943.2M" (full number in the title attribute). */
  function big(v){if(v==null)return '—';var n=Number(v)||0,a=Math.abs(n);
    if(a<1e4)return num(n,0);
    var u=a>=1e9?[1e9,'B']:a>=1e6?[1e6,'M']:[1e3,'K'];return num(n/u[0],n/u[0]>=100?0:1)+u[1];}
  function bigCell(v){return v==null?'<span class="fo-dim">—</span>':'<span title="'+esc(num(v,0))+' rows">'+big(v)+'</span>';}
  function hrs(h){h=Number(h)||0;return h<1?Math.round(h*60)+' min':num(h,h<10?1:0)+' h';}
  /* Run time as 51m 5s / 5h 57m (same format as finops.fmt_duration and the Excel export). */
  function dur(h){var s=Math.round((Number(h)||0)*3600),H=Math.floor(s/3600),M=Math.floor((s%3600)/60),S=s%60;
    return H?H+'h '+M+'m':(M?M+'m '+S+'s':S+'s');}
  function gb(v){v=Number(v)||0;return v>=1024?num(v/1024,2)+' TB':v>=10?num(v,1)+' GB':v>=1?num(v,2)+' GB':num(v*1024,0)+' MB';}
  function durCell(h){return '<span title="'+esc(num(h,2))+' h">'+dur(h)+'</span>';}
  function iso(d){return d.getFullYear()+'-'+('0'+(d.getMonth()+1)).slice(-2)+'-'+('0'+d.getDate()).slice(-2);}
  function tag(kind){var t={actual:['Actual','act'],measured:['Measured','meas'],estimate:['Estimate','est'],assumed:['Assumed','est']}[kind]||[kind,'est'];
    return '<span class="fo-tag fo-tag-'+t[1]+'">'+t[0]+'</span>';}

  /* ── period ───────────────────────────────────────────────────────────── */
  /* {days} for presets, {start,end} for a custom range; null if the custom range is incomplete/invalid. */
  function datePeriod(){
    var s=$('foDays');
    if(!s)return {days:0};
    if(s.value!=='custom')return {days:Number(s.value)||0};
    var f=($('foFrom')||{}).value,t=($('foTo')||{}).value;
    if(!f||!t)return null;
    return f<=t?{start:f,end:t}:{start:t,end:f};
  }
  var TZ=(function(){try{return Intl.DateTimeFormat().resolvedOptions().timeZone||'';}catch(e){return '';}})();
  function period(){
    var p=datePeriod();
    if(!p)return null;
    p=Object.assign({},p);
    if(TZ)p.tz=TZ;
    if(batchSel.length)p.batches=batchSel.join(',');
    return p;
  }

  /* ── batches: groups of table jobs that ran in parallel ──────────────── */
  var batchList=[],batchSel=[],batchPending=[];
  function batchBtn(){
    var b=$('foBatchBtn');if(!b)return;
    var txt='All';
    if(batchSel.length===1){var w=batchList.filter(function(x){return x.id===batchSel[0];})[0];txt=w?w.name:'1 batch';}
    else if(batchSel.length>1)txt=batchSel.length+' batches';
    b.innerHTML='Batches: <b>'+esc(txt)+'</b> &#9662;';
  }
  function batchMenu(){
    var m=$('foBatchMenu');if(!m)return;
    if(!batchList.length){m.innerHTML='<div class="fo-batch-empty">No batches recorded in this period.</div>';return;}
    var days={},order=[];
    batchList.forEach(function(w){if(!days[w.date]){days[w.date]=[];order.push(w.date);}days[w.date].push(w);});
    var h='<label class="fo-batch-opt"><input type="checkbox" id="foBatchAll" '+(batchPending.length?'':'checked')+' onchange="foBatchAll(this.checked)"><span><b>All batches</b><div class="fo-batch-meta">'+batchList.length+' batch'+(batchList.length>1?'es':'')+' in the selected period</div></span></label>';
    order.forEach(function(d){
      h+='<div class="fo-batch-day"><span>'+esc(days[d][0].name.split(' · ')[0])+'</span><a onclick="foBatchDay(\''+d+'\')">whole day</a></div>';
      days[d].forEach(function(w){
        h+='<label class="fo-batch-opt"><input type="checkbox" value="'+esc(w.id)+'" '+(batchPending.indexOf(w.id)>=0?'checked':'')+' onchange="foBatchPick(this)"><span>'
          +esc(w.name.split(' · ').slice(1).join(' · '))
          +'<div class="fo-batch-meta">'+num(w.tables,0)+' tables · up to '+num(w.peak_parallel,0)+' in parallel · batch time '+dur(w.elapsed_sec/3600)+' · job time '+dur(w.job_time_sec/3600)+'</div></span></label>';
      });
    });
    h+='<div class="fo-batch-foot"><button type="button" class="btn btn-ghost btn-sm" onclick="foBatchAll(true)">Clear</button><button type="button" class="btn btn-primary btn-sm" onclick="foBatchApply()">Apply</button></div>';
    m.innerHTML=h;
  }
  window.foToggleBatches=function(ev){
    if(ev)ev.stopPropagation();
    var m=$('foBatchMenu');if(!m)return;
    if(m.classList.contains('open')){m.classList.remove('open');return;}
    batchPending=batchSel.slice();batchMenu();m.classList.add('open');
  };
  document.addEventListener('click',function(e){var w=$('foBatchWrap'),m=$('foBatchMenu');if(m&&w&&!w.contains(e.target))m.classList.remove('open');});
  window.foBatchPick=function(cb){
    var i=batchPending.indexOf(cb.value);
    if(cb.checked&&i<0)batchPending.push(cb.value);
    if(!cb.checked&&i>=0)batchPending.splice(i,1);
    var a=$('foBatchAll');if(a)a.checked=!batchPending.length;
  };
  window.foBatchAll=function(on){if(on){batchPending=[];batchMenu();}};
  window.foBatchDay=function(d){
    batchList.forEach(function(w){if(w.date===d&&batchPending.indexOf(w.id)<0)batchPending.push(w.id);});
    batchMenu();
  };
  window.foBatchApply=function(){
    batchSel=batchPending.slice();
    var m=$('foBatchMenu');if(m)m.classList.remove('open');
    batchBtn();window.foLoad();
  };
  function loadBatches(){
    var p=datePeriod();if(!p)return;
    var q=new URLSearchParams(Object.assign({},p,TZ?{tz:TZ}:{},freshToken?{fresh:freshToken}:{}));
    fetch('/api/v1/finops/batches?'+q.toString(),{cache:'no-store'}).then(function(r){return r.json();}).then(function(d){
      batchList=(d&&d.success&&d.batches)||[];
      var ids=batchList.map(function(w){return w.id;});
      var keep=batchSel.filter(function(x){return ids.indexOf(x)>=0;});
      var changed=keep.length!==batchSel.length;
      batchSel=keep;batchBtn();
      if(changed)window.foLoad();
    }).catch(function(){batchList=[];batchBtn();});
  }
  function periodLabel(p){
    if(!p)return 'an incomplete custom range';
    var b='';
    if(p.batches){var n=p.batches.split(',').length,w=n===1?batchList.filter(function(x){return x.id===p.batches;})[0]:null;b=w?' — '+w.name:' — '+n+' batches';}
    if(p.start)return p.start+' to '+p.end+b;
    return (p.days?'the last '+p.days+' days':'all time (migration to date)')+b;
  }
  function saveRange(){
    try{localStorage.setItem(RKEY,JSON.stringify({v:$('foDays').value,f:$('foFrom').value,t:$('foTo').value}));}catch(e){}
  }
  function restoreRange(){
    var r;try{r=JSON.parse(localStorage.getItem(RKEY)||'null');}catch(e){r=null;}
    if(!r||!$('foDays'))return;
    if([].some.call($('foDays').options,function(o){return o.value===r.v;}))$('foDays').value=r.v;
    if(r.f)$('foFrom').value=r.f;
    if(r.t)$('foTo').value=r.t;
    showCustom();
  }
  function showCustom(){
    var c=$('foCustom');if(!c)return;
    var on=$('foDays').value==='custom';
    c.style.display=on?'inline-flex':'none';
    if(on&&!$('foFrom').value&&!$('foTo').value){
      var t=new Date(),f=new Date();f.setDate(t.getDate()-29);
      $('foFrom').value=iso(f);$('foTo').value=iso(t);
    }
  }
  window.foRangeChanged=function(){showCustom();saveRange();batchSel=[];batchBtn();loadBatches();window.foLoad();};
  window.foCustomChanged=function(){saveRange();if(datePeriod()){batchSel=[];batchBtn();loadBatches();window.foLoad();}};

  /* Same intent as finops.COST_RX (server re-checks). */
  var COST_RX=/\b(cost|costs|costing|spend|spent|spending|price|pricing|priced|bill|billed|billing|invoice|dbus?|budget|finops|expensive|cheap(?:er|est)?|savings?|chargeback|showback|burn rate)\b|\$\s?\d/i;
  window.foIsCostQuestion=function(t){return COST_RX.test(t||'');};
  /* Read at send time by the Genie panel: always the range currently selected on the page. */
  window.foAskParams=function(){
    var o=opts(),p=period()||{start:'incomplete',end:'incomplete'};   // server answers 'invalid range' instead of guessing
    return Object.assign({},p,{fresh:freshToken,dbu_price:o.dbu_price,dbus_per_hour:o.dbus_per_hour,ai_in_price:o.ai_in_price,ai_out_price:o.ai_out_price});
  };

  function query(p,extra){
    var o=opts(),q=new URLSearchParams(Object.assign({},p,{dbu_price:o.dbu_price,dbus_per_hour:o.dbus_per_hour,
      ai_in_price:o.ai_in_price,ai_out_price:o.ai_out_price},freshToken?{fresh:freshToken}:{},extra||{}));
    return fetch('/api/v1/finops/summary?'+q.toString(),{cache:'no-store'}).then(function(r){return r.json();});
  }

  /* Excel export of the period on screen (same parameters as the summary request). */
  window.foExportExcel=function(){
    var p=period();
    if(!p){banner('err','Pick both a start and an end date for the custom range.');return;}
    var o=opts(),q=new URLSearchParams(Object.assign({},p,{dbu_price:o.dbu_price,dbus_per_hour:o.dbus_per_hour,
      ai_in_price:o.ai_in_price,ai_out_price:o.ai_out_price},freshToken?{fresh:freshToken}:{}));
    var a=document.createElement('a');a.href='/api/v1/finops/export.xlsx?'+q.toString();a.rel='noopener';
    document.body.appendChild(a);a.click();a.remove();
  };

  window.foLoad=function(refresh){
    var o=opts();
    if($('foDbuPrice')){$('foDbuPrice').value=o.dbu_price;$('foDbusHour').value=o.dbus_per_hour;$('foAiIn').value=o.ai_in_price;$('foAiOut').value=o.ai_out_price;}
    var p=period();
    if(!p){banner('err','Pick both a start and an end date for the custom range.');return;}
    var my=++seq;
    if(!refresh)window.foEstimate(true);
    banner('info','Loading migration cost data for '+esc(periodLabel(p))+'…');
    query(p,refresh?{refresh:1}:null).then(function(d){
      if(my!==seq)return;                     // a newer period/refresh was requested meanwhile
      if(!d.success){banner('err',esc(d.error||'Could not load cost data.'));return;}
      if(refresh&&d.cached_at)freshToken=d.cached_at;
      if(refresh||!batchList.length)loadBatches();
      last=d;render(d);
      if(refresh)window.foEstimate(true);
    }).catch(function(e){if(my===seq)banner('err','Could not load cost data: '+esc(e.message||e));});
  };

  function banner(kind,html){
    var b=$('foBanner');if(!b)return;
    b.className='fo-banner fo-'+kind;b.innerHTML=html;b.style.display=html?'':'none';
  }

  function render(d){
    var t=d.totals||{},a=d.assumptions,est=d.mode==='estimate',lbl=d.period_label||'';
    if(est){
      banner('warn','<b>Estimated cost</b> for <b>'+esc(lbl)+'</b>. Computed from '+num(t.compute_hours,2)+' run hours in <code>'+esc(d.source)+'</code> × '+a.dbus_per_hour+' DBU/hour × $'+a.dbu_price+'/DBU. '
        +'System billing tables are not readable by this identity, so actual cost is unavailable. See <a href="#" onclick="document.getElementById(\'foGrant\').open=true;document.getElementById(\'foAssumptions\').scrollIntoView({behavior:\'smooth\'});return false;">how to enable actual cost</a>.');
    }else{
      banner('ok','<b>Actual cost</b> for <b>'+esc(lbl)+'</b> at list price from <code>system.billing.usage</code>, covering only Migration Studio jobs, tagged workloads and SDP pipelines.');
    }
    $('foKpiCostTag').textContent=est?'est.':'actual';
    $('foKpiCost').textContent=money(t.cost);
    $('foKpiCostSub').textContent=(est?'estimate · ':'list price · ')+lbl;
    $('foKpiDbus').textContent=num(t.dbus,1);
    $('foKpiDbusSub').textContent=(t.runs!=null?(num(t.runs,0)+' runs · '+dur(t.compute_hours)):'')+(est?' · est.':'');
    var tEl=$('foKpiTime');
    if(tEl){
      var wall=t.batch_time_sec, cmp=t.compute_hours;
      if(wall){
        tEl.textContent=dur(wall/3600);tEl.title='elapsed wall-clock time; tables run as parallel jobs';
        var par=t.peak_parallel>1?'up to '+num(t.peak_parallel,0)+' tables in parallel':'';
        var bat=t.batches>1?num(t.batches,0)+' batches':'';
        $('foKpiTimeSub').textContent=[par,bat,(cmp!=null?dur(cmp)+' total job time across '+num(t.runs,0)+' stage runs':'')].filter(Boolean).join(' · ');
      }else if(cmp!=null){
        tEl.textContent=dur(cmp);tEl.title=num(cmp,2)+' h';
        $('foKpiTimeSub').textContent='total job time of '+num(t.runs,0)+' stage runs (no run windows recorded)';
      }else{
        tEl.textContent='n/a';$('foKpiTimeSub').textContent='no run history in this period';
      }
    }
    var zEl=$('foKpiSize');
    if(zEl){
      zEl.textContent=t.data_gb!=null?gb(t.data_gb):'—';
      var bl=t.size_by_layer||{},parts=[];
      if(bl.silver)parts.push('Silver '+gb(bl.silver.gb)+' on '+bl.silver.tables+' table(s) = current state');
      if(bl.bronze)parts.push('Bronze '+gb(bl.bronze.gb)+' on '+bl.bronze.tables+' table(s) (Silver size unreadable; Bronze keeps every loaded batch)');
      if(bl.other)parts.push('Other '+gb(bl.other.gb)+' on '+bl.other.tables+' table(s)');
      zEl.title=(parts.length?parts.join('\n')+'\n\n':'')+'Compressed Delta/Parquet size in Databricks. SQL Server/Azure SQL reports uncompressed pages plus indexes and free space, so the source is typically 2–5× larger than this.'
        +((d.volume||{}).size_note?'\n'+d.volume.size_note:'');
      $('foKpiSizeSub').textContent=t.data_gb!=null
        ?((bl.silver&&bl.bronze)?'Silver '+gb(bl.silver.gb)+' ('+bl.silver.tables+') + Bronze '+gb(bl.bronze.gb)+' ('+bl.bronze.tables+')':(t.size_layer||'Silver')+' · '+num(t.size_tables,0)+' tables')
          +' · compressed Delta'+(t.gb_per_hour?' · '+num(t.gb_per_hour,1)+' GB/h':'')+' · hover for details'
        :((d.volume||{}).size_note||'table sizes unavailable');
    }
    $('foKpiTables').textContent=num(t.tables,0);
    $('foKpiTablesSub').textContent=money(t.cost_per_table)+' per table'+(est?' (est.)':'');
    var rEl=$('foKpiRows');
    if(rEl){
      rEl.textContent=big(t.rows);rEl.title=t.rows!=null?num(t.rows,0)+' rows':'';
      $('foKpiRowsSub').textContent=t.rows!=null
        ?(t.cost_per_million_rows!=null?money(t.cost_per_million_rows)+' per 1M rows'+(est?' (est.)':'')+' · ':'')+num(t.successful_loads,0)+' successful loads'
        :'no successful loads recorded';
      $('foKpiCols').textContent=t.columns!=null?num(t.columns,0):'—';
      $('foKpiColsSub').textContent=t.columns!=null
        ?'avg '+num(t.avg_columns,0)+' per table'+(t.column_tables<t.row_tables?' · '+t.column_tables+' of '+t.row_tables+' tables known':' · '+num(t.column_tables,0)+' tables')
        :'needs saved source discovery';
    }
    $('foKpiFailed').textContent=t.failed_cost!=null?money(t.failed_cost):'n/a';
    $('foKpiFailedSub').textContent=t.failed_runs!=null?(num(t.failed_runs,0)+' failed runs · '+num(t.failed_pct,1)+'% of compute'):'needs run history';
    var f=d.forecast||{};
    $('foKpiForecast').textContent=money(f.next_30d);
    $('foKpiForecastSub').textContent='pace of this period: '+money(f.daily_run_rate)+'/day over '+num(f.basis_days,0)+' d'
      +(f.last_7d===0&&f.last_active?' · last run '+f.last_active:'');
    var ai=d.ai||{};
    $('foKpiAiTag').textContent=ai.measured?'tokens measured':'no usage';
    $('foKpiAi').textContent=money(ai.cost||0);
    $('foKpiAiSub').textContent=ai.measured?(num(ai.calls,0)+' calls · '+num((ai.prompt_tokens||0)+(ai.completion_tokens||0),0)+' tokens · price assumed'):'no metered model calls in this period';
    $('foTrendSub').textContent=lbl+(est?' · estimate':' · actual');
    // tables
    var list=d.by_table||[];
    var rows=list.map(function(x){
      var share=t.cost?Math.round(100*x.cost/t.cost):0;
      return '<tr><td class="fo-name" title="'+esc(x.name)+'">'+esc(x.name)+'</td>'
        +(x.runs!=null?'<td>'+num(x.runs,0)+(x.failed_runs?' <span class="fo-bad">('+x.failed_runs+' failed)</span>':'')+'</td><td>'+durCell(x.hours)+'</td>':'<td colspan="2">'+num(x.dbus,2)+' DBU</td>')
        +'<td class="fo-r">'+(x.gb!=null?gb(x.gb):'<span class="fo-dim">—</span>')+'</td><td class="fo-r">'+bigCell(x.rows)+'</td><td class="fo-r">'+(x.columns!=null?num(x.columns,0):'<span class="fo-dim">—</span>')+'</td>'
        +'<td><b>'+money(x.cost)+'</b></td><td><div class="fo-bar"><span style="width:'+share+'%"></span></div><span class="fo-pct">'+share+'%</span></td></tr>';
    }).join('');
    // Totals row covers every table in the period, not only the ones listed.
    var foot='<tfoot><tr><td>Total · '+num(t.tables,0)+' tables</td>'
      +(est?'<td>'+num(t.runs,0)+(t.failed_runs?' <span class="fo-bad">('+t.failed_runs+' failed)</span>':'')+'</td><td>'+durCell(t.compute_hours)+'</td>':'<td colspan="2">'+num(t.dbus,2)+' DBU</td>')
      +'<td class="fo-r">'+(t.data_gb!=null?gb(t.data_gb):'—')+'</td><td class="fo-r">'+bigCell(t.rows)+'</td><td class="fo-r">'+(t.columns!=null?num(t.columns,0):'—')+'</td>'
      +'<td>'+money(t.cost)+'</td><td><span class="fo-pct" style="margin:0;">100%</span></td></tr></tfoot>';
    var vnote=(d.volume||{}).note?'<div class="fo-note">'+esc(d.volume.note)+'</div>':'';
    $('foTables').innerHTML=rows?'<table class="fo-table"><thead><tr><th>Table</th><th>'+(est?'Runs':'DBUs')+'</th><th>'+(est?'Time':'')+'</th><th class="fo-r">Size</th><th class="fo-r">Rows</th><th class="fo-r">Cols</th><th>Cost '+(est?'(est.)':'(actual)')+'</th><th>Share</th></tr></thead><tbody>'+rows+'</tbody>'+foot+'</table>'+vnote:'<div class="fo-empty">No migration workloads in this period.</div>';
    var ts=$('foTablesSub');
    if(ts)ts.textContent=list.length?('top '+list.length+' of '+num(t.tables,0)+' · totals row covers all tables'):'';
    $('foRecs').innerHTML=(d.recommendations||[]).map(function(r){return '<li>'+esc(r)+'</li>';}).join('');
    renderAi(ai,lbl);
    var g=$('foGrant');if(g){g.style.display=est?'':'none';$('foGrantSql').textContent=(d.billing_access||{}).grant_sql||'';}
    charts_(d);
    mini(d);
  }

  function renderAi(ai,lbl){
    $('foAiSub').innerHTML=lbl?esc(lbl)+' · '+(ai.measured?tag('measured')+' tokens × '+tag('assumed')+' price ($'+ai.prices.in+' / $'+ai.prices.out+' per 1M in / out)':''):'';
    var rows=(ai.by_feature||[]).map(function(x){
      return '<tr><td class="fo-name">'+esc(x.name)+'</td><td>'+num(x.calls,0)+'</td><td>'+num(x.prompt_tokens,0)+'</td><td>'+num(x.completion_tokens,0)+'</td><td><b>'+money(x.cost)+'</b></td></tr>';
    }).join('');
    var note=ai.note?'<div class="fo-note">'+esc(ai.note)+'</div>':'';
    var src=ai.source?'<div class="fo-note">Source: <code>'+esc(ai.source)+'</code>. Genie Space questions run on your SQL warehouse and are not token-metered here.</div>':'';
    var foot='<tfoot><tr><td>Total</td><td>'+num(ai.calls,0)+'</td><td>'+num(ai.prompt_tokens,0)+'</td><td>'+num(ai.completion_tokens,0)+'</td><td>'+money(ai.cost)+'</td></tr></tfoot>';
    $('foAi').innerHTML=rows?'<table class="fo-table"><thead><tr><th>Feature</th><th>Calls</th><th>Input tokens</th><th>Output tokens</th><th>Cost (est.)</th></tr></thead><tbody>'+rows+'</tbody>'+foot+'</table>'+src+note
      :'<div class="fo-empty">No model calls recorded in this period. The estimator below includes an AI line based on assumed tokens per object and per question.</div>'+note;
  }

  function charts_(d){
    if(typeof Chart==='undefined'){setTimeout(function(){charts_(d);},600);return;}
    var byDay=d.by_day||[];
    $('foTrendEmpty').style.display=byDay.length?'none':'';
    if(charts.trend)charts.trend.destroy();
    // Daily bars plus a running total, so the page shows both pace and spend to date.
    var run=0, cum=byDay.map(function(x){run+=Number(x.cost)||0;return Math.round(run*100)/100;});
    charts.trend=new Chart($('foTrend'),{type:'bar',
      data:{labels:byDay.map(function(x){return x.date;}),datasets:[
        {label:'Daily cost',data:byDay.map(function(x){return x.cost;}),backgroundColor:'#10B981',borderRadius:3,maxBarThickness:28,yAxisID:'y',order:2},
        {type:'line',label:'Cumulative',data:cum,borderColor:'#7C3AED',fill:false,yAxisID:'y2',order:1}]},
      options:{responsive:true,maintainAspectRatio:false,plugins:{legend:{display:true,position:'top',align:'end'},tooltip:{callbacks:{label:function(c){return c.dataset.label+': '+money(c.parsed.y)+(d.mode==='estimate'?' (est.)':'');}}},
          msAnalyticsTheme:{emptyText:'No migration runs in this period',emptyHint:'Pick a longer period above'}},
        scales:{x:{grid:{display:false},ticks:{maxRotation:0,autoSkip:true,maxTicksLimit:10,font:{size:10}}},
          y:{beginAtZero:true,ticks:{callback:function(v){return '$'+v;},font:{size:10}}},
          y2:{beginAtZero:true,position:'right',grid:{display:false},ticks:{callback:function(v){return '$'+v;},font:{size:10}}}}}});
    var cats=d.by_category||[];
    $('foCatsEmpty').style.display=cats.length?'none':'';
    if(charts.cats)charts.cats.destroy();
    var pal=['#10B981','#3B82F6','#8B5CF6','#F59E0B','#EF4444','#0EA5E9','#64748B'];
    charts.cats=new Chart($('foCats'),{type:'doughnut',
      data:{labels:cats.map(function(x){return x.name;}),datasets:[{data:cats.map(function(x){return x.cost;}),backgroundColor:pal,borderWidth:2,borderColor:'#fff'}]},
      options:{responsive:true,maintainAspectRatio:false,cutout:'62%',plugins:{legend:{position:'bottom',labels:{boxWidth:10,font:{size:10}}},tooltip:{callbacks:{label:function(c){return c.label+': '+money(c.parsed)+(d.mode==='estimate'?' (est.)':'');}}},
        msAnalyticsTheme:{legendPosition:'bottom',centre:function(t){return money(t);},centreLabel:d.mode==='estimate'?'est. total':'total'}}}});
  }

  function mini(d){
    var el=$('dashFinopsMini');if(!el||!d)return;
    el.innerHTML='<span style="color:#059669;">'+money(d.totals.cost)+'</span> <span style="font-weight:500;color:var(--t4);">'+(d.mode==='estimate'?'est. ':'')+esc(d.period_label||'')+'</span>';
  }

  /* Dashboard card: small headline number, loaded lazily (cached 5 min server-side). */
  window.foDashMini=function(){
    if(!$('dashFinopsMini'))return;
    if(last){mini(last);return;}
    query({days:0}).then(function(d){if(d.success)mini(d);}).catch(function(){});
  };

  window.foSaveAssumptions=function(){
    var p=Number($('foDbuPrice').value),h=Number($('foDbusHour').value),ai=Number($('foAiIn').value),ao=Number($('foAiOut').value);
    if(!(p>0&&p<1000&&h>0&&h<1000&&ai>0&&ai<1000&&ao>0&&ao<1000)){banner('err','Enter prices and DBUs per hour greater than 0 (and below 1000).');return;}
    localStorage.setItem(KEY,JSON.stringify({dbu_price:p,dbus_per_hour:h,ai_in_price:ai,ai_out_price:ao}));
    window.foLoad();
  };

  window.foAskGenie=function(){
    var p=period();
    if(!p){banner('err','Pick both a start and an end date for the custom range before asking Genie.');return;}
    var q='What did the migration cost for '+periodLabel(p)+', which tables are most expensive, what did the AI features cost and how can we reduce it?';
    if(typeof window.genieTogglePanel==='function')window.genieTogglePanel(true);
    setTimeout(function(){
      var i=$('genieInput');if(!i)return;
      i.value=q;i.focus();
      if(!i.disabled&&typeof window.genieSendMessage==='function')window.genieSendMessage();
    },400);
  };

  /* ── estimator + ROI ──────────────────────────────────────────────────── */
  var EST_FIELDS={tables:'foEstTables',gb:'foEstGb',gb_mode:'foEstGbMode',source:'foEstSource',load_type:'foEstLoad',
    incremental_runs:'foEstIncrRuns',change_pct:'foEstChange',sql_objects:'foEstObjects',questions:'foEstQuestions',
    gb_per_hour:'foEstThroughput',concurrency:'foEstConc',manual_hours_per_table:'foRoiManT',manual_hours_per_object:'foRoiManO',
    studio_hours_per_table:'foRoiStuT',studio_hours_per_object:'foRoiStuO',hourly_rate:'foRoiRate'};
  function estInputs(){var o={};Object.keys(EST_FIELDS).forEach(function(k){var el=$(EST_FIELDS[k]);if(el)o[k]=el.value;});return o;}
  function restoreEst(){
    var s;try{s=JSON.parse(localStorage.getItem(EKEY)||'null');}catch(e){s=null;}
    if(s)Object.keys(EST_FIELDS).forEach(function(k){var el=$(EST_FIELDS[k]);if(el&&s[k]!=null&&s[k]!=='')el.value=s[k];});
    incrToggle();
  }
  function incrToggle(){var on=($('foEstLoad')||{}).value==='incremental';[].forEach.call(document.querySelectorAll('.fo-incr'),function(e){e.style.display=on?'':'none';});}

  window.foEstimate=function(now){
    if(!$('foEstimator'))return;
    clearTimeout(estTimer);
    estTimer=setTimeout(run,now?0:350);
    function run(){
      var inp=estInputs();
      try{localStorage.setItem(EKEY,JSON.stringify(inp));}catch(e){}
      var my=++estSeq;
      fetch('/api/v1/finops/estimate',{method:'POST',cache:'no-store',headers:{'Content-Type':'application/json'},
        body:JSON.stringify(Object.assign({},inp,opts(),{fresh:freshToken}))})
        .then(function(r){return r.json();})
        .then(function(d){if(my!==estSeq)return;if(!d.success){$('foEstBands').innerHTML='<div class="fo-empty">'+esc(d.error||'Estimate failed.')+'</div>';return;}lastEst=d;renderEst(d);})
        .catch(function(e){if(my===estSeq)$('foEstBands').innerHTML='<div class="fo-empty">Estimate failed: '+esc(e.message||e)+'</div>';});
    }
  };

  function renderEst(d){
    var r=d.range,i=d.inputs,a=d.assumptions;
    var band=function(k,title,cls){var b=r[k];
      return '<div class="fo-band '+cls+'"><div class="fo-band-h">'+title+'</div><div class="fo-band-v">'+money(b.total_cost)+'</div>'
        +'<div class="fo-band-l">'+hrs(b.elapsed_hours)+' runtime · '+num(b.compute_hours,1)+' compute h</div>'
        +'<div class="fo-band-l">'+num(b.dbus,0)+' DBU = '+money(b.compute_cost)+' · AI '+money(b.ai_cost)+'</div></div>';};
    $('foEstBands').innerHTML=band('low','Low','fo-band-low')+band('expected','Expected','fo-band-exp')+band('high','High','fo-band-high')
      +'<div class="fo-note" style="grid-column:1/-1;">'+tag('estimate')+' '+num(i.tables,0)+' tables · '+num(i.total_gb,1)+' GB · '+esc(i.load_type)+' load · runtime assumes '+num(i.concurrency,0)+' tables in parallel. '
      +(d.calibrated_from_history?'Per-table run time is '+tag('measured')+' from '+num(d.calibration.successful_runs,0)+' successful runs in this app.':'No successful run history yet, so per-table run time is '+tag('assumed')+'.')
      +' Not a quote.</div>';
    $('foEstBasis').innerHTML='<table class="fo-table fo-wrap"><thead><tr><th>Input</th><th>Value</th><th>Basis</th><th>Note</th></tr></thead><tbody>'
      +d.basis.map(function(b){return '<tr><td class="fo-name">'+esc(b.name)+'</td><td>'+esc(b.value)+'</td><td>'+tag(b.source)+'</td><td class="fo-dim">'+esc(b.note)+'</td></tr>';}).join('')
      +'</tbody></table>';
    $('foEstScen').innerHTML='<table class="fo-table"><thead><tr><th>Workload</th><th>Compute h (exp.)</th><th>Runtime @'+num(i.concurrency,0)+' parallel</th><th>Low</th><th>Expected</th><th>High</th><th>Est. saving vs manual</th></tr></thead><tbody>'
      +d.scenarios.map(function(s){return '<tr><td class="fo-name">'+num(s.tables,0)+' tables × '+(s.total_gb>=1024?num(s.total_gb/1024,1)+' TB':num(s.total_gb,0)+' GB')+(s.sql_objects?' · '+s.sql_objects+' SQL objects':'')+'</td><td>'+num(s.compute_hours,1)+'</td><td>'+hrs(s.elapsed_hours)+'</td><td>'+money(s.low)+'</td><td><b>'+money(s.expected)+'</b></td><td>'+money(s.high)+'</td><td>'+money(s.roi_savings)+'</td></tr>';}).join('')
      +'</tbody></table>';
    renderRoi(d.roi,i);
  }

  function renderRoi(r,i){
    var max=Math.max(r.manual_cost,r.studio_cost,1);
    var bar=function(lbl,v,h,cls){return '<div class="fo-roi-row"><div class="fo-roi-lbl">'+lbl+'</div><div class="fo-roi-bar"><span class="'+cls+'" style="width:'+Math.max(2,Math.round(100*v/max))+'%"></span></div><div class="fo-roi-v"><b>'+money(v)+'</b> · '+num(h,0)+' h</div></div>';};
    var pos=r.savings>=0;
    $('foRoiOut').innerHTML=bar('Manual migration',r.manual_cost,r.manual_hours,'fo-roi-man')+bar('Migration Studio',r.studio_cost,r.studio_hours,'fo-roi-stu')
      +'<div class="fo-roi-sum '+(pos?'':'fo-roi-neg')+'">'+(pos?'Estimated saving ':'Estimated extra cost ')+'<b>'+money(Math.abs(r.savings))+'</b> ('+num(Math.abs(r.savings_pct),0)+'%) · '+num(Math.abs(r.hours_saved),0)+' engineer hours '+(pos?'saved':'added')+' '+tag('estimate')+'</div>'
      +'<div class="fo-note">Manual = ('+num(i.tables,0)+' tables × '+i.manual_hours_per_table+' h + '+num(i.sql_objects,0)+' objects × '+i.manual_hours_per_object+' h) × $'+i.hourly_rate+'/h + compute. '
      +'Migration Studio = ('+num(i.tables,0)+' × '+i.studio_hours_per_table+' h + '+num(i.sql_objects,0)+' × '+i.studio_hours_per_object+' h) × $'+i.hourly_rate+'/h + compute + AI. '
      +esc(r.note)+' Effort hours are assumptions to replace with your own; they are not measured by this app.</div>';
  }

  document.addEventListener('DOMContentLoaded',function(){
    restoreRange();restoreEst();
    var ids=Object.keys(EST_FIELDS).map(function(k){return EST_FIELDS[k];});
    ids.forEach(function(id){var el=$(id);if(!el)return;
      el.addEventListener('input',function(){window.foEstimate();});
      el.addEventListener('change',function(){incrToggle();window.foEstimate();});});
    setTimeout(window.foDashMini,1500);
  });
})();
