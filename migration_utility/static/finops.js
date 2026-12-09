/* FinOps — migration workload costs (pane-wf-finops, dashboard card, Genie routing).
   Backend: GET /api/v1/finops/summary, POST /api/v1/finops/ask (routes/finops.py). */
(function(){
  var KEY='ms_finops_opts';
  var DEFAULTS={dbu_price:0.45,dbus_per_hour:4};
  var charts={trend:null,cats:null};
  var last=null,loading=false;

  function $(id){return document.getElementById(id);}
  function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
  function opts(){try{return Object.assign({},DEFAULTS,JSON.parse(localStorage.getItem(KEY)||'{}'));}catch(e){return Object.assign({},DEFAULTS);}}
  function money(v){if(v==null)return '—';var n=Number(v)||0;return '$'+n.toLocaleString(undefined,{minimumFractionDigits:n<100?2:0,maximumFractionDigits:n<100?2:0});}
  function num(v,d){if(v==null)return '—';return (Number(v)||0).toLocaleString(undefined,{maximumFractionDigits:d==null?1:d});}
  function days(){var s=$('foDays');return s?Number(s.value):0;}

  /* Same intent as finops.COST_RX (server re-checks). */
  var COST_RX=/\b(cost|costs|costing|spend|spent|spending|price|pricing|priced|bill|billed|billing|invoice|dbus?|budget|finops|expensive|cheap(?:er|est)?|savings?|chargeback|showback|burn rate)\b|\$\s?\d/i;
  window.foIsCostQuestion=function(t){return COST_RX.test(t||'');};
  window.foAskParams=function(){var o=opts();return {days:last?last.period_days:days(),dbu_price:o.dbu_price,dbus_per_hour:o.dbus_per_hour};};

  function query(extra){
    var o=opts(),p=new URLSearchParams(Object.assign({days:days(),dbu_price:o.dbu_price,dbus_per_hour:o.dbus_per_hour},extra||{}));
    return fetch('/api/v1/finops/summary?'+p.toString()).then(function(r){return r.json();});
  }

  window.foLoad=function(refresh){
    if(loading)return;loading=true;
    var o=opts();if($('foDbuPrice'))$('foDbuPrice').value=o.dbu_price;if($('foDbusHour'))$('foDbusHour').value=o.dbus_per_hour;
    banner('info','Loading migration cost data…');
    query(refresh?{refresh:1}:null).then(function(d){
      loading=false;
      if(!d.success){banner('err',esc(d.error||'Could not load cost data.'));return;}
      last=d;render(d);
    }).catch(function(e){loading=false;banner('err','Could not load cost data: '+esc(e.message||e));});
  };

  function banner(kind,html){
    var b=$('foBanner');if(!b)return;
    b.className='fo-banner fo-'+kind;b.innerHTML=html;b.style.display=html?'':'none';
  }

  function render(d){
    var t=d.totals||{},a=d.assumptions,est=d.mode==='estimate';
    if(est){
      banner('warn','<b>Estimated cost.</b> Computed from '+num(t.compute_hours,2)+' run hours in <code>'+esc(d.source)+'</code> × '+a.dbus_per_hour+' DBU/hour × $'+a.dbu_price+'/DBU. '
        +'System billing tables are not readable by this identity, so actual cost is unavailable. See <a href="#" onclick="document.getElementById(\'foGrant\').open=true;document.getElementById(\'foAssumptions\').scrollIntoView({behavior:\'smooth\'});return false;">how to enable actual cost</a>.');
    }else{
      banner('ok','<b>Actual cost</b> at list price from <code>system.billing.usage</code>, covering only Migration Studio jobs, tagged workloads and SDP pipelines.');
    }
    $('foKpiCost').textContent=money(t.cost);
    $('foKpiCostSub').textContent=(est?'estimate · ':'list price · ')+(d.period_days?('last '+d.period_days+' days'):'migration to date');
    $('foKpiDbus').textContent=num(t.dbus,1);
    $('foKpiDbusSub').textContent=t.runs!=null?(num(t.runs,0)+' runs · '+num(t.compute_hours,1)+' h'):'';
    $('foKpiTables').textContent=num(t.tables,0);
    $('foKpiTablesSub').textContent=money(t.cost_per_table)+' per table';
    $('foKpiFailed').textContent=t.failed_cost!=null?money(t.failed_cost):'n/a';
    $('foKpiFailedSub').textContent=t.failed_runs!=null?(num(t.failed_runs,0)+' failed runs · '+num(t.failed_pct,1)+'% of compute'):'needs run history';
    var f=d.forecast||{};
    $('foKpiForecast').textContent=money(f.next_30d);
    $('foKpiForecastSub').textContent='run rate '+money(f.daily_run_rate)+'/day';
    // tables
    var rows=(d.by_table||[]).map(function(x){
      var share=t.cost?Math.round(100*x.cost/t.cost):0;
      return '<tr><td class="fo-name" title="'+esc(x.name)+'">'+esc(x.name)+'</td>'
        +(x.runs!=null?'<td>'+num(x.runs,0)+(x.failed_runs?' <span class="fo-bad">('+x.failed_runs+' failed)</span>':'')+'</td><td>'+num(x.hours,2)+'</td>':'<td colspan="2">'+num(x.dbus,2)+' DBU</td>')
        +'<td><b>'+money(x.cost)+'</b></td><td><div class="fo-bar"><span style="width:'+share+'%"></span></div><span class="fo-pct">'+share+'%</span></td></tr>';
    }).join('');
    $('foTables').innerHTML=rows?'<table class="fo-table"><thead><tr><th>Table</th><th>'+(est?'Runs':'')+'</th><th>'+(est?'Hours':'')+'</th><th>Cost</th><th>Share</th></tr></thead><tbody>'+rows+'</tbody></table>':'<div class="fo-empty">No migration workloads in this period.</div>';
    $('foRecs').innerHTML=(d.recommendations||[]).map(function(r){return '<li>'+esc(r)+'</li>';}).join('');
    var g=$('foGrant');if(g){g.style.display=est?'':'none';$('foGrantSql').textContent=(d.billing_access||{}).grant_sql||'';}
    $('foAssumptions').style.opacity=est?'1':'.6';
    charts_(d);
    mini(d);
  }

  function charts_(d){
    if(typeof Chart==='undefined'){setTimeout(function(){charts_(d);},600);return;}
    var byDay=d.by_day||[];
    $('foTrendEmpty').style.display=byDay.length?'none':'';
    if(charts.trend)charts.trend.destroy();
    charts.trend=new Chart($('foTrend'),{type:'bar',
      data:{labels:byDay.map(function(x){return x.date;}),datasets:[{label:'Cost (USD)',data:byDay.map(function(x){return x.cost;}),backgroundColor:'#10B981',borderRadius:3,maxBarThickness:28}]},
      options:{responsive:true,maintainAspectRatio:false,plugins:{legend:{display:false},tooltip:{callbacks:{label:function(c){return money(c.parsed.y);}}}},
        scales:{x:{grid:{display:false},ticks:{maxRotation:0,autoSkip:true,maxTicksLimit:10,font:{size:10}}},y:{beginAtZero:true,ticks:{callback:function(v){return '$'+v;},font:{size:10}}}}}});
    var cats=d.by_category||[];
    if(charts.cats)charts.cats.destroy();
    var pal=['#10B981','#3B82F6','#8B5CF6','#F59E0B','#EF4444','#0EA5E9','#64748B'];
    charts.cats=new Chart($('foCats'),{type:'doughnut',
      data:{labels:cats.map(function(x){return x.name;}),datasets:[{data:cats.map(function(x){return x.cost;}),backgroundColor:pal,borderWidth:2,borderColor:'#fff'}]},
      options:{responsive:true,maintainAspectRatio:false,cutout:'62%',plugins:{legend:{position:'bottom',labels:{boxWidth:10,font:{size:10}}},tooltip:{callbacks:{label:function(c){return c.label+': '+money(c.parsed);}}}}}});
  }

  function mini(d){
    var el=$('dashFinopsMini');if(!el||!d)return;
    el.innerHTML='<span style="color:#059669;">'+money(d.totals.cost)+'</span> <span style="font-weight:500;color:var(--t4);">'+(d.mode==='estimate'?'est. ':'')+(d.period_days?d.period_days+'d':'all time')+'</span>';
  }

  /* Dashboard card: small headline number, loaded lazily (cached 5 min server-side). */
  window.foDashMini=function(){
    if(!$('dashFinopsMini'))return;
    if(last){mini(last);return;}
    query({days:0}).then(function(d){if(d.success)mini(d);}).catch(function(){});
  };

  window.foSaveAssumptions=function(){
    var p=Number($('foDbuPrice').value),h=Number($('foDbusHour').value);
    if(!(p>0&&p<1000&&h>0&&h<1000)){banner('err','Enter a price per DBU and DBUs per hour greater than 0.');return;}
    localStorage.setItem(KEY,JSON.stringify({dbu_price:p,dbus_per_hour:h}));
    last=null;window.foLoad();
  };

  window.foAskGenie=function(){
    var q='What did the migration cost in the selected period, which tables are most expensive and how can we reduce it?';
    if(typeof window.genieTogglePanel==='function')window.genieTogglePanel(true);
    setTimeout(function(){
      var i=$('genieInput');if(!i)return;
      i.value=q;i.focus();
      if(!i.disabled&&typeof window.genieSendMessage==='function')window.genieSendMessage();
    },400);
  };

  document.addEventListener('DOMContentLoaded',function(){setTimeout(window.foDashMini,1500);});
})();
