/* Download Excel for the monitoring pages (Job Manager, Job Scheduler, Reports & Analytics,
   Migration Progress Tracker, System Health Check).

   Each workbook holds what the page shows — a Summary sheet of its KPI tiles and one sheet per
   table (named after its card) — plus the page's full in-memory data where the screen only shows
   part of it (e.g. every filtered job, not just the first page). The server only formats the
   sheets (/api/v1/export/xlsx); it reads nothing itself. */
(function(){
  'use strict';
  var $=function(id){return document.getElementById(id);};
  var NUM=/^-?\d{1,3}(,\d{3})*(\.\d+)?$|^-?\d+(\.\d+)?$/;

  function txt(el){return el?String(el.innerText||el.textContent||'').replace(/\s+/g,' ').trim():'';}
  /* Cell text; status icons carry their meaning in title / aria-label instead of text. */
  function cellTxt(c){
    var t=txt(c);if(t||!c)return t;
    var i=c.querySelector('[title],[aria-label]');
    return i?(i.getAttribute('title')||i.getAttribute('aria-label')||''):'';
  }
  function val(s){return NUM.test(s)?Number(s.replace(/,/g,'')):s;}
  function visible(el){return !!(el&&(el.offsetParent||el.getClientRects().length));}
  function titleOf(el,i){
    var card=el.closest('.card');
    var t=card&&card.querySelector('.card-title');
    return (t?txt(t):'')||('Table '+(i+1));
  }

  /* An HTML table -> {headers, rows}; drops action / checkbox columns and hidden (filtered-out) rows. */
  function tableSheet(t,name){
    var hdr=t.tHead&&t.tHead.rows.length?t.tHead.rows[t.tHead.rows.length-1]:t.rows[0];
    if(!hdr)return null;
    var heads=[].map.call(hdr.cells,txt);
    var body=[].filter.call(t.rows,function(r){return r!==hdr&&!(t.tHead&&t.tHead.contains(r))&&r.style.display!=='none';});
    var keep=heads.map(function(h,i){
      if(/^actions?$/i.test(h))return false;
      if(!h){                       // unlabeled: keep only if it carries text (not just a checkbox / buttons)
        return body.some(function(r){var c=r.cells[i];return c&&cellTxt(c)&&!c.querySelector('input[type=checkbox]');});
      }
      return true;
    });
    var rows=body.map(function(r){
      if(r.cells.length===1&&heads.length>1)return null;     // "No data" / loading placeholders
      return heads.map(function(_,i){return keep[i]?val(cellTxt(r.cells[i])):undefined;}).filter(function(_,i){return keep[i];});
    }).filter(Boolean);
    return {name:name,headers:heads.filter(function(_,i){return keep[i];}).map(function(h,i){return h||'Column '+(i+1);}),rows:rows};
  }

  /* KPI tiles used across the pages. */
  function kpis(pane){
    var out=[];
    [].forEach.call(pane.querySelectorAll('.kpi-card'),function(k){
      if(!visible(k))return;
      out.push([txt(k.querySelector('.kpi-label')),val(txt(k.querySelector('.kpi-value'))),txt(k.querySelector('.kpi-sub'))]);
    });
    [].forEach.call(pane.querySelectorAll('.jd-kpi'),function(k){
      if(!visible(k))return;
      out.push([txt(k.querySelector('.l')),val(txt(k.querySelector('.v'))),k.getAttribute('title')||'']);
    });
    return out.filter(function(r){return r[0];});
  }

  var SECRET=/password|passwd|secret|token|_b64$|credential|api_?key/i;
  /* Deep copy without credential-looking keys (job configs can carry connection parameters). */
  function scrub(v,depth){
    if(v==null||typeof v!=='object'||depth>6)return v;
    if(Array.isArray(v))return v.map(function(x){return scrub(x,depth+1);});
    var o={};Object.keys(v).forEach(function(k){if(!SECRET.test(k))o[k]=scrub(v[k],depth+1);});return o;
  }
  /* Array of objects -> sheet (union of keys; nested values as JSON). */
  function objSheet(name,arr,first){
    arr=arr||[];
    var seen={},all=[],cols;
    arr.slice(0,500).forEach(function(o){Object.keys(o||{}).forEach(function(k){if(!seen[k]){seen[k]=1;all.push(k);}});});
    cols=(first||[]).filter(function(k){return seen[k];});           // preferred order first, then the rest
    all.forEach(function(k){if(cols.indexOf(k)<0)cols.push(k);});
    cols=cols.filter(function(k){return !SECRET.test(k);});   // never export credentials
    return {name:name,headers:cols,rows:arr.map(function(o){return cols.map(function(k){
      var v=o==null?null:o[k];
      if(typeof v==='string'&&/^\s*[\[{]/.test(v)){try{v=JSON.parse(v);}catch(e){}}   // JSON text: scrub it too
      return v!=null&&typeof v==='object'?JSON.stringify(scrub(v,0)):v;});})};
  }

  function stamp(){var d=new Date(),p=function(n){return ('0'+n).slice(-2);};
    return d.getFullYear()+p(d.getMonth()+1)+p(d.getDate())+'_'+p(d.getHours())+p(d.getMinutes());}

  function collect(paneId){
    var pane=$(paneId),sheets=[];
    if(!pane)return sheets;
    var k=kpis(pane);
    if(k.length)sheets.push({name:'Summary',headers:['Metric','Value','Detail'],rows:k});
    [].forEach.call(pane.querySelectorAll('table'),function(t,i){
      if(!visible(t))return;
      var s=tableSheet(t,titleOf(t,i));
      if(s&&(s.rows.length||s.headers.length))sheets.push(s);
    });
    return sheets;
  }

  /* Page-specific additions: the complete data behind lists that only render part of it. */
  var EXTRA={
    'pane-wf-jobs':function(sheets){
      if(typeof _jmFiltered==='function'){
        var jobs=_jmFiltered();
        sheets.unshift(objSheet('Jobs',jobs,['job_name','job_id','stage','load_type','full_table','status',
          'run_count','fail_count','last_run_at','created_at','schedule','databricks_job_id']));
      }
    },
    'pane-wf-scheduler':function(sheets){
      if(typeof schAllSchedules!=='undefined'&&schAllSchedules.length)sheets.push(objSheet('All schedules',schAllSchedules));
      if(typeof schAllHistory!=='undefined'&&schAllHistory.length)sheets.push(objSheet('All execution history',schAllHistory));
    },
    'pane-wf-reports':function(sheets){
      if(typeof rptData!=='undefined'){
        if((rptData.jobs||[]).length)sheets.push(objSheet('All jobs (raw)',rptData.jobs));
        if((rptData.runs||[]).length)sheets.push(objSheet('All runs (raw)',rptData.runs));
      }
    },
    'pane-healer':function(sheets){
      var jd=jdSheets(),ff=ffSheets();
      for(var i=sheets.length-1;i>=0;i--){
        if((jd.length&&/^Job Diagnostics/.test(sheets[i].name))||(ff.length&&/^Failure Forecast/.test(sheets[i].name)))sheets.splice(i,1);
      }
      var rows=[].map.call(document.querySelectorAll('#hlChecks .hl-check-row'),function(r){
        var dot=r.querySelector('.hl-check-dot');
        return [txt(r.querySelector('.hl-check-name')),dot?(dot.className.replace('hl-check-dot','').trim()):'',txt(r.querySelector('.hl-check-detail'))];
      });
      if(rows.length)sheets.unshift({name:'System health',headers:['Check','Status','Detail'],
        rows:[['Overall',txt($('hlOverall')),'']].concat(rows)});
      [].push.apply(sheets,jd.concat(ff));          // full panel data instead of the on-screen tables
    }
  };

  function fmtTs(ms){if(!ms)return '';var d=new Date(Number(ms));return isNaN(d)?'':d.toLocaleString();}
  function secs(ms){return ms==null?null:Math.round(Number(ms)/100)/10;}

  /* Job Diagnostics: every run in the current range / filters, from the loaded data (not the screen). */
  function jdSheets(){
    if(typeof window.jdExportData!=='function')return [];
    var d=window.jdExportData(),s=d.summary||{};
    var rng=typeof window.jdRangeText==='function'?window.jdRangeText():'';
    return [
      {name:'JD summary',headers:['Metric','Value'],rows:[['Range',rng],['Status filter',d.status],['Runs',s.total],
        ['Succeeded',s.success],['Failed',s.failed],['Running',(s.running||0)+(s.pending||0)],['Canceled',s.canceled],
        ['Success rate (%)',s.success_rate],['Avg duration (s)',secs(s.avg_duration_ms)],['Exported',new Date().toLocaleString()]]},
      {name:'JD runs',headers:['Status','Job / run name','Run ID','Job ID','Started','Ended','Duration (s)','Trigger','Attempt',
        'Result state','Message','Migration job','Run URL'],
       rows:(d.runs||[]).map(function(r){return [r.status,r.run_name,r.run_id,r.job_id,fmtTs(r.start_time),fmtTs(r.end_time),
         secs(r.duration_ms),r.trigger,r.attempt,r.result_state,r.state_message,r.migration?'yes':'no',r.url];})}
    ];
  }

  /* Failure Forecast: every job's risk and reasons, the daily control chart, hotspots and contention. */
  function ffSheets(){
    if(typeof window.ffExportData!=='function')return [];
    var d=window.ffExportData();
    if(!d)return [];
    var s=d.summary||{},cc=d.control_chart||{},ct=d.contention||{};
    var win=$('ffDays')?(($('ffDays').value==='custom')?(($('ffFrom')||{}).value+' to '+(($('ffTo')||{}).value)):'last '+$('ffDays').value+' days'):'';
    var pct=function(v){return v==null?null:Math.round(Number(v)*1000)/10;};
    return [
      {name:'FF summary',headers:['Metric','Value'],rows:[['Learning window',win],['Jobs learned',s.jobs],['High risk',s.high],
        ['Watch (medium)',s.medium],['Healthy (low)',s.low],['Runs analysed',s.runs],['Expected failures next',s.expected_failures_next],
        ['Workspace failure rate (%)',pct(s.workspace_fail_rate)],['Anomalous days',s.anomaly_days],
        ['Generated',fmtTs(d.generated_at)]]},
      {name:'FF jobs',headers:['Job','Risk (%)','Level','Confidence','Runs','Finished','Failures','Failure rate (%)','Streak',
        'Flapping','Duration z','Overrun ×','Growth per run (%)','Median (s)','Next duration (s)','Top error','Last status',
        'Last run','Last run ID','Last failed run ID','Why (signals)','Job ID','Run URL'],
       rows:(d.jobs||[]).map(function(j){return [j.name||j.job,j.risk,j.level,j.confidence,j.runs,j.finished,j.failures,
         pct(j.fail_rate),j.streak,j.flapping,j.duration_z,j.overrun_x,j.growth_pct,j.median_s,j.projected_s,j.top_error,
         j.last_status,fmtTs(j.last_start),j.last_run_id,j.last_failed_run_id,
         (j.reasons||[]).map(function(r){return r.text;}).join(' | '),j.job_id,j.last_url];})},
      {name:'FF daily failure rate',headers:['Day','Runs','Failed','Rate (%)','Centre (%)','Upper limit (%)','Anomaly'],
       rows:(cc.points||[]).map(function(p){return [p.day,p.runs,p.failed,pct(p.rate),pct(p.centre),pct(p.ucl),p.anomaly?'yes':''];})},
      {name:'FF hour hotspots',headers:['Hour','Runs','Failed','Rate (%)','z-score'],
       rows:(d.hotspots||[]).map(function(h){return [h.hour,h.runs,h.failed,pct(h.rate),h.z];})},
      {name:'FF contention',headers:['Metric','Value'],rows:[['Detected',ct.detected?'yes':'no'],
        ['Failure rate when busy (%)',pct(ct.high_rate)],['Failure rate when quiet (%)',pct(ct.low_rate)],
        ['Busy threshold (concurrent runs)',ct.threshold],['Busy runs',ct.high_runs],['Quiet runs',ct.low_runs],
        ['Max concurrency',ct.max_concurrency]]}
    ];
  }

  function download(sheets,title,btn){
    sheets=(sheets||[]).filter(function(s){return s&&(s.rows.length||s.headers.length);});
    if(!sheets.length){if(typeof showToast==='function')showToast('Nothing to export yet — wait for the data to load.','info');return;}
    var fname=String(title||'export').toLowerCase().replace(/[^a-z0-9]+/g,'_')+'_'+stamp()+'.xlsx';
    var label=btn?btn.innerHTML:'';
    if(btn){btn.disabled=true;btn.innerHTML='Preparing…';}
    fetch('/api/v1/export/xlsx',{method:'POST',headers:{'Content-Type':'application/json','X-Requested-With':'MigrationStudio'},
      body:JSON.stringify({filename:fname,sheets:sheets})}).then(function(r){
      if(!r.ok||(r.headers.get('content-type')||'').indexOf('spreadsheet')<0)
        return r.json().catch(function(){return {};}).then(function(d){throw new Error(d.error||('HTTP '+r.status));});
      return r.blob();
    }).then(function(b){
      var a=document.createElement('a');a.href=URL.createObjectURL(b);a.download=fname;
      document.body.appendChild(a);a.click();a.remove();setTimeout(function(){URL.revokeObjectURL(a.href);},4000);
    }).catch(function(e){
      if(typeof showToast==='function')showToast('Excel export failed: '+(e.message||e),'error');
    }).then(function(){if(btn){btn.disabled=false;btn.innerHTML=label;}});
  }

  window.msExportPage=function(paneId,title,btn){
    var sheets=collect(paneId);
    try{if(EXTRA[paneId])EXTRA[paneId](sheets);}catch(e){}
    download(sheets,title,btn);
  };
  /* One panel on System Health Check. */
  window.msExportPanel=function(which,btn){
    if(which==='jd')download(jdSheets(),'Job Diagnostics',btn);
    else if(which==='ff')download(ffSheets(),'Failure Forecast',btn);
  };

  /* exposed for tests */
  window._msExport={tableSheet:tableSheet,objSheet:objSheet,collect:collect,jdSheets:jdSheets,ffSheets:ffSheets};
})();
