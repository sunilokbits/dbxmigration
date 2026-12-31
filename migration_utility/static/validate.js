// ═══════════════════════════════════════════════════════════════════════════════
//  DEPLOY NOTEBOOKS — Validate step
//  Checks each converted notebook in "Ready to Deploy" against its source SQL
//  before Deploy All / Push to DevOps. Backend: routes/validate.py +
//  notebook_validator.py. Layers: static (always) → Unity Catalog tables
//  (optional) → run & compare on serverless (optional, read-only objects) →
//  AI review (optional).
// ═══════════════════════════════════════════════════════════════════════════════

let VALIDATION = null;   // {sig, results:[...], at}
const _VAL_STORE = 'ms_validation';
const _VAL_OPTS = 'ms_validation_opts';
const _VAL_ICON = {pass:'✓', warn:'⚠', fail:'✕', skip:'–', info:'ℹ'};
const _VAL_RANK = {fail:3, warn:2, pass:1, info:0, skip:0};

function _vesc(s){ return (s==null ? '' : String(s)).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;'); }

// Signature of the current conversion — validation goes stale when it changes.
function _valSig(){
  if(!HELPER_RESULT) return '';
  const f = (HELPER_RESULT.files||[]).map(x => x.name+':'+(x.code||'').length).join('|');
  return f + '#' + (HELPER_RESULT.helper_code||'').length;
}

function _valSrcSql(name){
  const m = (HELPER_RESULT && HELPER_RESULT.source_sql) || {};
  if(m[name]) return m[name];
  const o = (typeof ALL_OBJECTS!=='undefined' && Array.isArray(ALL_OBJECTS)) ? ALL_OBJECTS.find(x => x.key===name) : null;
  return (o && o.code) || '';
}

function _valOpts(){
  const o = {
    catalog: (G('valCatalog')||{}).value?.trim() || '',
    schema:  (G('valSchema')||{}).value?.trim() || '',
    check_catalog: !!(G('valChkCatalog')||{}).checked,
    exec: !!(G('valChkExec')||{}).checked,
    ai: !!(G('valChkAi')||{}).checked,
    auto: !!(G('valChkAuto')||{}).checked,
  };
  try{ localStorage.setItem(_VAL_OPTS, JSON.stringify(o)); }catch(e){}
  return o;
}

/* Mirrors notebook_validator.target_name_error. Each box takes one name or a
   comma-separated list; every schema is looked up in every catalog (first = default). */
function _valTargetError(catalog, schema){
  const split = v => (v||'').split(',').map(x => x.trim()).filter(Boolean);
  for(const [label, v] of [['Catalog', catalog], ['Schema', schema]]){
    for(const part of split(v)){
      if(/[\s.\/@`]/.test(part)){
        return `${label} '${part}' is not a valid name.` + (part.includes('@') ? ' It looks like an e-mail address — the browser may have autofilled it.' : '');
      }
    }
  }
  const nc = new Set(split(catalog)).size, ns = new Set(split(schema)).size;
  if(!!nc !== !!ns) return 'Enter both a catalog and a schema for the validation target (or leave both blank).';
  if(nc * ns > 25) return 'Too many catalog × schema combinations (max 25).';
  return '';
}

function _valCreds(){
  return {host:(G('dbHost')||{}).value?.trim()||'', token:(G('dbToken')||{}).value?.trim()||'',
          workspace_path:(G('depPath')||{}).value?.trim()||'/Shared/Migrations'};
}

function _valOverall(r){
  let s = r.status;
  [r.exec && r.exec.status, r.ai && r.ai.status].forEach(x => { if(x && (_VAL_RANK[x]||0) > (_VAL_RANK[s]||0)) s = x; });
  return s;
}

function _valSave(){ try{ sessionStorage.setItem(_VAL_STORE, JSON.stringify(VALIDATION)); }catch(e){} }

function _valPill(s, txt){ return `<span class="val-pill val-${s}">${_VAL_ICON[s]||''} ${txt||String(s).toUpperCase()}</span>`; }

function valBadge(name){
  if(!VALIDATION || VALIDATION.sig!==_valSig()) return '';
  const r = VALIDATION.results.find(x => x.name===name);
  return r ? _valPill(_valOverall(r)) : '';
}

function _valCheckRow(c){
  const items = (c.items||[]).length
    ? `<details class="val-items"><summary>${c.items.length} item${c.items.length!==1?'s':''}</summary><ul>${c.items.map(i=>`<li>${_vesc(i)}</li>`).join('')}</ul></details>` : '';
  return `<div class="val-chk val-c-${c.status}"><span class="val-ico">${_VAL_ICON[c.status]||''}</span>
    <div style="flex:1;min-width:0;"><span class="val-lbl">${_vesc(c.label)}</span> <span class="val-det">${_vesc(c.detail)}</span>${items}</div></div>`;
}

/* Source ⇄ target logic matrix (server: logic_compare.py). Open when something differs. */
function _valLogicHtml(r){
  const rows = r.logic || [];
  if(!rows.length) return '';
  const bad = rows.filter(x => x.status!=='pass').length;
  const cov = r.logic_coverage || {};
  const note = cov.unparsed ? ` · ${cov.unparsed} source statement${cov.unparsed!==1?'s':''} not analysed` : '';
  return `<details class="val-logic"${bad?' open':''}><summary>Source ⇄ target logic: <b>${rows.length-bad} of ${rows.length}</b> match${note}</summary>
    <table class="val-ltab"><thead><tr><th></th><th>Logic</th><th>Source (${_valDialect(r.dialect)})</th><th>Target (PySpark)</th></tr></thead><tbody>` +
    rows.map(x => `<tr class="val-l-${x.status}"><td>${_VAL_ICON[x.status]||''}</td><td class="val-ldim">${_vesc(x.dimension)}</td>
      <td>${_vesc(x.source)}</td><td>${_vesc(x.target)}${x.detail?`<div class="val-ldet">${_vesc(x.detail)}</div>`:''}</td></tr>`).join('') +
    `</tbody></table></details>`;
}

function _valExecHtml(r, idx){
  const e = r.exec; if(!e) return '';
  let h = `<div class="val-sub"><div class="val-sub-hd">Run &amp; compare ${e.status?_valPill(e.status):''}`;
  if(e.run_url) h += ` <a href="${_vesc(e.run_url)}" target="_blank" class="val-link">run ↗</a>`;
  h += '</div>';
  if(e.state) h += `<div class="val-det"><span class="spin" style="border-top-color:var(--accent-primary);width:10px;height:10px;"></span> ${_vesc(e.state)}</div>`;
  if(e.reason) h += `<div class="val-det">${_vesc(e.reason)}</div>`;
  const ap = e.auto_params || {};
  if(Object.keys(ap).length) h += `<div class="val-det">🤖 Auto-filled: ${Object.keys(ap).map(k => `<code>${(r.dialect||'tsql')==='tsql'?'@':''}${_vesc(k)} = ${_vesc(ap[k].value)}</code> <span style="opacity:.75">(${_vesc(ap[k].reason)})</span>`).join(' · ')}</div>`;
  if(e.needs_params && e.needs_params.length){
    h += `<div class="val-params">` + e.needs_params.map(p =>
      `<input class="form-inp" data-vp="${_vesc(p)}" id="vp_${idx}_${_vesc(p)}" placeholder="${(r.dialect||'tsql')==='tsql'?'@':''}${_vesc(p)}" value="${_vesc((r.paramValues||{})[p]||'')}">`).join('') +
      `<button class="btn btn-primary btn-xs" onclick="valRunExec(${idx}, true)">Run</button></div>`;
  }
  (e.checks||[]).forEach(c => { h += _valCheckRow(c); });
  return h + '</div>';
}

function _valAiHtml(r){
  const a = r.ai; if(!a) return '';
  let h = `<div class="val-sub"><div class="val-sub-hd">AI review ${a.status?_valPill(a.status):''}</div>`;
  if(a.state) h += `<div class="val-det"><span class="spin" style="border-top-color:var(--accent-primary);width:10px;height:10px;"></span> ${_vesc(a.state)}</div>`;
  if(a.error) h += `<div class="val-det">${_vesc(a.error)}</div>`;
  if(a.summary) h += `<div class="val-det">${_vesc(a.summary)}</div>`;
  (a.issues||[]).forEach(i => {
    const s = (i.severity==='fail') ? 'fail' : 'warn';
    h += _valCheckRow({status:s, label:i.issue||'', detail:i.fix?('Fix: '+i.fix):''});
  });
  return h + '</div>';
}

function _valFixHtml(r){
  const f = r.fix; if(!f) return '';
  let h = `<div class="val-sub"><div class="val-sub-hd">Fix with AI ${f.status?_valPill(f.status, f.label):''}</div>`;
  if(f.state) h += `<div class="val-det"><span class="spin" style="border-top-color:var(--accent-primary);width:10px;height:10px;"></span> ${_vesc(f.state)}</div>`;
  if(f.message) h += `<div class="val-det">${_vesc(f.message)}</div>`;
  (f.remaining||[]).slice(0,6).forEach(x => { h += _valCheckRow({status:'fail', label:'Still failing', detail:x}); });
  return h + '</div>';
}

/* Everything validation found for one notebook, as plain sentences for the model:
   failed/warned static checks, logic differences, Run & compare and AI review findings.
   Missing Unity Catalog tables are data problems, not code problems — left out. */
function _valProblems(r){
  const out = [];
  (r.checks||[]).forEach(c => {
    if(c.status!=='fail' && c.status!=='warn') return;
    if(c.id==='catalog' || String(c.id||'').startsWith('logic')) return;
    const items = (c.items||[]).slice(0,6).join('; ');
    out.push(`${c.label}: ${c.detail}${items?' ['+items+']':''}`);
  });
  (r.logic||[]).forEach(m => { if(m.status!=='pass') out.push(`Logic ${m.dimension}: source ${m.source} vs notebook ${m.target}${m.detail?' — '+m.detail:''}`); });
  const e = r.exec;
  if(e && (e.status==='fail' || e.status==='warn')){
    if(e.reason) out.push('Run & compare: '+e.reason);
    (e.checks||[]).forEach(c => {
      if((c.status==='fail' || c.status==='warn') && !['exec_cmp','exec_src','exec_tables'].includes(c.id)){
        const items = (c.items||[]).slice(0,40).join(', ');
        out.push(`Run & compare ${c.label}: ${c.detail}${items?' ['+items+']':''}`);
      }
    });
  }
  const a = r.ai;
  if(a && (a.status==='fail' || a.status==='warn')) (a.issues||[]).forEach(i => out.push(`AI review: ${i.issue}${i.fix?' (fix: '+i.fix+')':''}`));
  return out.slice(0,30);
}

const _VAL_DIALECTS = {tsql:'T-SQL', snowflake:'Snowflake', redshift:'Redshift', postgres:'PostgreSQL',
  oracle:'Oracle', mysql:'MySQL', teradata:'Teradata', bigquery:'BigQuery'};
function _valDialect(d){ return _VAL_DIALECTS[d||'tsql'] || 'SQL'; }

async function valFixAi(idx, quiet){
  const r = VALIDATION && VALIDATION.results[idx]; if(!r) return false;
  const fi = (HELPER_RESULT.files||[]).findIndex(x => x.name===r.name);
  if(fi < 0){ toast('Notebook not found — convert again.','terr'); return false; }
  const f = HELPER_RESULT.files[fi];
  const problems = _valProblems(r);
  if(!problems.length){
    r.fix = {status:'skip', label:'NOTHING TO FIX', message:'Only Unity Catalog / data findings remain — fix those in the catalog, not in the code.'};
    valRender(); _valSave(); return false;
  }
  r.fix = {state:'Regenerating the notebook with the validation findings (up to 2 rounds)…'}; valRender();
  // keep the provenance header written at conversion time
  const hm = f.code.match(/^(?:# ={10,}\n(?:#[^\n]*\n)*?# ={10,}\n\n?|# Converted from [^\n]*\n(?:# (?:Review|WARNING)[^\n]*\n)*\n?)/);
  const header = hm ? hm[0] : '';
  try{
    const o0 = _valOpts();
    const res = await _valFetch('/api/v1/notebooks/validate/ai-fix', {method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({name:f.name, object_type:f.object_type, code:f.code.slice(header.length), source_sql:_valSrcSql(f.name),
                            helper_code:HELPER_RESULT.helper_code||'', problems,
                            catalog: o0.check_catalog ? o0.catalog : '', schema: o0.check_catalog ? o0.schema : ''})});
    const d = await res.json();
    if(!d.success){ r.fix = {status:'skip', label:'UNAVAILABLE', message:'Fix with AI unavailable: '+(d.error||'')}; valRender(); _valSave(); return false; }
    if(!d.changed){
      const why = (d.rejected||[]).length ? ' Rejected attempts: '+d.rejected.join('; ')+'.' : '';
      r.fix = {status:'warn', label:'NO CHANGE', message:'The model could not produce a better notebook; the notebook was kept.'+why, remaining:d.remaining_issues||[]};
      valRender(); _valSave(); return false;
    }
    const code = header + d.pyspark_code;
    HELPER_RESULT.files[fi] = Object.assign({}, f, {code, lines:code.split('\n').length});
    try{ sessionStorage.setItem('ms_helper_result', JSON.stringify(HELPER_RESULT)); }catch(e){}
    if(typeof renderSeparateFiles==='function' && HELPER_RESULT.sp_view_count!=null){ try{ renderSeparateFiles(HELPER_RESULT); }catch(e){} }
    // re-validate this notebook exactly like the Validate button (incl. catalog check)
    const opts = _valOpts();
    const vr = await _valFetch('/api/v1/notebooks/validate', {method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({objects:[{name:f.name, object_type:f.object_type, code, source_sql:_valSrcSql(f.name)}],
                            helper_code:HELPER_RESULT.helper_code||'', catalog:opts.catalog, schema:opts.schema, check_catalog:opts.check_catalog})});
    const vd = await vr.json();
    const before = _valOverall(r);
    const rank = s => ({pass:0, info:0, skip:0, warn:1, fail:2})[s] ?? 1;
    if(vd.success && vd.results && vd.results[0] && rank(vd.results[0].status) > rank(r.status)){
      // never worse: the same checks (static + Unity Catalog) got worse — keep the old notebook
      HELPER_RESULT.files[fi] = f;
      try{ sessionStorage.setItem('ms_helper_result', JSON.stringify(HELPER_RESULT)); }catch(e){}
      if(typeof renderSeparateFiles==='function' && HELPER_RESULT.sp_view_count!=null){ try{ renderSeparateFiles(HELPER_RESULT); }catch(e){} }
      r.fix = {status:'warn', label:'REVERTED', message:`The AI version validated worse (${r.status.toUpperCase()} → ${vd.results[0].status.toUpperCase()}), so the previous notebook was kept.`,
               remaining:(vd.results[0].checks||[]).filter(c => c.status==='fail').map(c => c.label+': '+c.detail)};
      valRender(); _valSave(); return false;
    }
    if(vd.success && vd.results && vd.results[0]){
      const nr = vd.results[0];
      nr.fix = {status: nr.status==='fail' ? 'warn' : 'pass', label: `FIXED IN ${d.rounds} ROUND${d.rounds!==1?'S':''}`,
                message: `Notebook regenerated (${before.toUpperCase()} → ${nr.status.toUpperCase()}). Review the change before deploying.`,
                remaining: nr.status==='fail' ? (d.remaining_issues||[]) : []};
      VALIDATION.results[idx] = nr;
    }
    VALIDATION.sig = _valSig();
    _valSave(); updDeployList(); valRender();
    // Autopilot (quiet) runs the new review itself, in parallel with Run & compare.
    if(_valOpts().ai && !quiet) await valRunAi(idx);
    if(!quiet) toast(`${f.name}: notebook regenerated by AI and validated again.`, 'tok', 4500);
    return true;
  }catch(e){
    r.fix = {status:'skip', label:'UNAVAILABLE', message:e.message}; valRender(); _valSave(); return false;
  }
}

async function valFixAllFailing(){
  if(!VALIDATION) return;
  const btn = G('btnValFixAll'); if(btn) btn.disabled = true;
  const idxs = VALIDATION.results.map((r, i) => _valOverall(r)==='fail' ? i : -1).filter(i => i >= 0);
  let fixed = 0;
  for(const i of idxs){ if(await valFixAi(i, true)) fixed++; }
  toast(`Fix with AI: ${fixed} of ${idxs.length} failing notebook${idxs.length!==1?'s':''} regenerated.`, fixed ? 'tok' : 'tinfo', 5000);
}

let _valFilter = 'all', _valQuery = '', _valTyped = false;

// Toolbar (filter chips + search) is built once so typing in the search box keeps focus
// while Run & compare / AI review progress re-renders the list.
function _valEnsureLayout(box){
  if(G('valList')) return;
  box.innerHTML = `<div id="valHead"></div>
    <div class="val-tools" id="valTools">
      <div class="val-chips">${['all','fail','warn','pass'].map(k =>
        `<button class="val-chip val-chip-${k}${_valFilter===k?' on':''}" data-f="${k}" onclick="valSetFilter('${k}')">${k==='all'?'All':k[0].toUpperCase()+k.slice(1)} <b id="valCnt_${k}">0</b></button>`).join('')}</div>
      <input class="form-inp val-search" id="valSearch" type="search" name="val-notebook-filter" autocomplete="off"
        autocorrect="off" autocapitalize="off" spellcheck="false" data-lpignore="true" data-1p-ignore="true" data-form-type="other"
        readonly onfocus="this.removeAttribute('readonly')" onkeydown="_valTyped=true" onpaste="_valTyped=true"
        placeholder="Search notebooks…" value="${_vesc(_valQuery)}" oninput="valSetQuery(this.value)">
      <button class="btn btn-ghost btn-xs" onclick="valExpandAll(true)" title="Expand all details">⊕</button>
      <button class="btn btn-ghost btn-xs" onclick="valExpandAll(false)" title="Collapse all details">⊖</button>
    </div>
    <div id="valList"></div>`;
}

function valSetFilter(f){
  _valFilter = f;
  document.querySelectorAll('#valTools .val-chip').forEach(b => b.classList.toggle('on', b.dataset.f===f));
  valRender();
}
/* The browser's password manager can autofill the search box with the signed-in
   e-mail (the PAT field is a password input on the same page), which hid every
   result behind "No notebooks match 'name@company.com'". Text the user did not
   type or paste is ignored. */
function valSetQuery(q){
  q = q || '';
  if(q && !_valTyped && /@/.test(q)){
    const el = G('valSearch'); if(el) el.value = _valQuery;
    return;
  }
  _valQuery = q; valRender();
}
function valClearSearch(){
  _valQuery = ''; _valTyped = false;
  const el = G('valSearch'); if(el) el.value = '';
  if(_valFilter !== 'all') valSetFilter('all'); else valRender();
}
function valExpandAll(open){ document.querySelectorAll('#valList details').forEach(d => { d.open = open; }); }

function _valExportBtn(){
  const b = G('btnValExport');
  if(b) b.disabled = !(VALIDATION && (VALIDATION.results||[]).length);
}

/* Deploy readiness 0-100: each layer that ran contributes its weight (pass = full, warn = half,
   fail = 0); layers that did not run are left out, so the score reflects the evidence collected. */
const _VAL_W = {static:40, catalog:15, exec:30, ai:15};
function _valReadiness(r){
  const pts = s => s==='pass' ? 1 : (s==='warn' ? 0.5 : (s==='fail' ? 0 : null));
  const cat = (r.checks||[]).find(c => c.id==='catalog');
  const stat = (r.checks||[]).filter(c => c.id!=='catalog');
  const statS = stat.some(c => c.status==='fail') ? 'fail' : (stat.some(c => c.status==='warn') ? 'warn' : 'pass');
  const parts = {static:statS, catalog:cat&&cat.status, exec:r.exec&&!r.exec.state&&r.exec.status, ai:r.ai&&!r.ai.state&&r.ai.status};
  let got = 0, max = 0;
  Object.keys(_VAL_W).forEach(k => { const v = pts(parts[k]); if(v!=null){ got += v*_VAL_W[k]; max += _VAL_W[k]; } });
  const score = max ? Math.round(100*got/max) : 0;
  const blocked = _valOverall(r)==='fail';
  const label = blocked ? 'Blocked' : (score>=85 && parts.exec==='pass' ? 'Ready to deploy' : (score>=70 ? 'Review' : 'Needs work'));
  const cls = blocked ? 'fail' : (label==='Ready to deploy' ? 'pass' : 'warn');
  const missing = Object.keys(_VAL_W).filter(k => pts(parts[k])==null).map(k => ({static:'static', catalog:'Unity Catalog', exec:'Run & compare', ai:'AI review'})[k]);
  return {score, label, cls, missing};
}
function _valReadyHtml(r){
  const x = _valReadiness(r);
  return `<span class="val-ready val-ready-${x.cls}" title="Deploy readiness from the checks that ran${x.missing.length?' (not run: '+x.missing.join(', ')+')':''}">${x.score}% · ${x.label}</span>`;
}

/* AI Autopilot for one notebook: fix code findings → AI review → fix review findings →
   Run & compare on the final code → fix a failed comparison. At most 2 AI fixes per notebook;
   every fix is re-validated and kept only if it is not worse ("never worse"). */
async function _valAutopilot(idx, opts){
  const log = [];
  const cur = () => VALIDATION.results[idx];
  const codeProblems = r => _valOverall(r)!=='pass' && _valProblems(r).length > 0;
  let fixes = 0;
  const fix = async why => {
    if(fixes >= 2) return false;
    fixes++;
    const ok = await valFixAi(idx, true);
    const f = cur().fix || {};
    log.push(`AI fix (${why}): ${ok ? (f.label||'fixed') : (f.label||'no change')}`);
    return ok;
  };
  if(codeProblems(cur())) await fix('static / logic findings');
  // AI review and Run & compare don't depend on each other: run them at the same time.
  const canExec = () => opts.exec && cur().read_only && cur().status!=='fail';
  const jobs = [];
  if(opts.ai && !cur().ai) jobs.push(valRunAi(idx));
  if(canExec()) jobs.push(valRunExec(idx));
  await Promise.all(jobs);
  const a = cur().ai, e = cur().exec || {};
  if(opts.ai) log.push('AI review: ' + String((a||{}).status||'skip').toUpperCase());
  if(canExec() || cur().exec) log.push('Run & compare: ' + String(e.status||'skip').toUpperCase() + (e.auto_params && Object.keys(e.auto_params).length ? ' (parameters auto-filled)' : ''));
  // One AI fix for everything found; AI can fix a different result, not an unreachable source.
  const aiBad = opts.ai && a && (a.status==='warn' || a.status==='fail') && (a.issues||[]).length;
  const realDiff = (e.status==='fail' || e.status==='warn') &&
    (e.checks||[]).some(c => (c.status==='fail' || c.status==='warn') && !['exec_cmp','exec_src','exec_tables'].includes(c.id));
  if(aiBad || realDiff){
    if(await fix(aiBad && realDiff ? 'AI review + Run & compare' : (aiBad ? 'AI review findings' : 'Run & compare differences'))){
      const again = [];
      if(opts.ai) again.push(valRunAi(idx));
      if(canExec()) again.push(valRunExec(idx));
      await Promise.all(again);
      if(opts.ai) log.push('AI review (after fix): ' + String((cur().ai||{}).status||'skip').toUpperCase());
      if(cur().exec) log.push('Run & compare (after fix): ' + String((cur().exec||{}).status||'skip').toUpperCase());
    }
  }
  cur().autopilot = {log, fixes, at: new Date().toLocaleTimeString()};
  _valSave(); valRender();
}


/* fetch() for the validation endpoints: a long request can come back from the Databricks Apps
   proxy as an HTML error page (502/503/504), which made res.json() throw
   "Unexpected token '<'". Retry those twice with a pause, and always hand back JSON. */
async function _valFetch(url, opts){
  opts = Object.assign({}, opts||{});
  opts.headers = Object.assign({'X-Requested-With':'MigrationStudio'}, opts.headers||{});
  let last = '';
  for(let attempt = 0; attempt < 3; attempt++){
    if(attempt) await new Promise(ok => setTimeout(ok, 4000 * attempt));
    let res;
    try{ res = await fetch(url, opts); }
    catch(e){ last = e.message; continue; }
    const text = await res.text();
    let data = null;
    try{ data = JSON.parse(text); }catch(e){}
    if(data !== null) return {ok: res.ok, status: res.status, json: async () => data};
    last = `HTTP ${res.status}`;
    if(![502, 503, 504, 520, 524].includes(res.status) && !/^\s*</.test(text)) break;
  }
  const err = {success:false, error:`Server did not answer (${last}) after 3 attempts — the request took too long or the app restarted. Run it again.`};
  return {ok:false, status:0, json: async () => err};
}

const VAL_CONCURRENCY = 10;

async function _valPool(items, n, fn){
  let i = 0;
  const run = async () => { while(i < items.length){ const k = items[i++]; await fn(k); } };
  await Promise.all(Array.from({length: Math.min(n, items.length)}, run));
}

function _valAutopilotHtml(r){
  const a = r.autopilot; if(!a || !(a.log||[]).length) return '';
  return `<details class="val-items val-auto"><summary>🤖 Autopilot: ${a.log.length} step${a.log.length!==1?'s':''}, ${a.fixes} AI fix${a.fixes!==1?'es':''} · ${_vesc(a.at||'')}</summary><ol>${a.log.map(x=>`<li>${_vesc(x)}</li>`).join('')}</ol></details>`;
}

function valHowItWorks(){
  if(G('valHowModal')){ G('valHowModal').remove(); return; }
  const step = (n, t, where, body) => `<div class="vh-step"><div class="vh-n">${n}</div><div><div class="vh-t">${t} <span class="vh-where">${where}</span></div><div class="vh-b">${body}</div></div></div>`;
  document.body.insertAdjacentHTML('beforeend', `
  <div id="valHowModal" class="vh-overlay" onclick="if(event.target===this)this.remove()">
    <div class="vh-card">
      <div class="vh-hd"><div><div class="vh-title">How pre-deployment validation works</div>
        <div class="vh-sub">Every check runs <b>before</b> anything is deployed. Nothing is written to your target tables or to the source database.</div></div>
        <button class="btn btn-ghost btn-xs" onclick="G('valHowModal').remove()">✕</button></div>
      <div class="vh-flow">
        ${step(1,'Static analysis','in the app · no network','The notebook is parsed (Python AST) and compared with the source SQL (sqlglot): it compiles, every parameter is handled, every source table is read, no T-SQL syntax is left inside Spark SQL, no undefined names, source writes are not silently lost, and the <b>logic matrix</b> compares joins, filters, grouping keys, aggregates and window functions side by side.')}
        ${step(2,'Unity Catalog check','SQL warehouse · metadata only','The tables the notebook reads must exist in the validation target <code>catalog.schema</code> and carry the columns the source query uses. Read-only <code>information_schema</code> lookups.')}
        ${step(3,'AI fix loop','Databricks-hosted model','Findings from every layer go back to the conversion model, which regenerates the notebook (up to 2 rounds). Each candidate is validated again and kept only if <b>no check gets worse</b> — otherwise the previous notebook stays.')}
        ${step(4,'AI review','Databricks-hosted model','A second model reads source and notebook side by side and lists semantic differences a parser cannot see (integer vs decimal AVG, NULL handling, string collation, date rounding) with a concrete fix.')}
        ${step(5,'Run &amp; compare','source DB + serverless job','<b>Source:</b> the original procedure runs inside a transaction that is always <b>rolled back</b>. <b>Target:</b> the notebook is wrapped in a throwaway <i>harness</i> in <code>&lt;workspace&gt;/_validation</code> and runs once on serverless: the harness blocks every write (INSERT/MERGE/DROP/saveAsTable…), reads the real Unity Catalog tables, and returns only row count, column list and SUMs of numeric columns. Both profiles are compared with the same PASS/WARN/FAIL rules as reconciliation; the harness is deleted afterwards. Parameters without a default are filled automatically where safe (a date range gets 1900-01-01 → 2099-12-31 so every row is compared).')}
        ${step(6,'Readiness &amp; deploy gate','in the app','Each notebook gets a readiness score (static 40 · Unity Catalog 15 · Run &amp; compare 30 · AI review 15). Deploy and Push warn when a notebook is not validated, out of date or failing.')}
      </div>
      <div class="vh-foot">
        <div><b>AI Autopilot</b> chains 1 → 3 → 4 → 3 → 5 for every notebook with one click; you only review what is still WARN or FAIL.</div>
        <div><b>Safety:</b> read-only on both sides · writes blocked in the harness · source transaction rolled back · only read-only objects are executed · the audit log records every validation, fix and run.</div>
      </div>
    </div>
  </div>`);
}

function valRender(){
  const box = G('valResults'), sum = G('valSummary');
  _valExportBtn();
  if(!box) return;
  if(!VALIDATION || !(VALIDATION.results||[]).length){ if(sum) sum.textContent='Not validated'; return; }
  _valEnsureLayout(box);
  const stale = VALIDATION.sig !== _valSig();
  const counts = {pass:0, warn:0, fail:0};
  VALIDATION.results.forEach(r => { const s=_valOverall(r); if(counts[s]!=null) counts[s]++; });
  const total = VALIDATION.results.length;
  if(sum) sum.textContent = stale ? 'Out of date' : `${counts.pass} pass · ${counts.warn} warn · ${counts.fail} fail`;
  let head = '';
  if(stale) head += `<div class="alert a-warn" style="margin-bottom:10px;"><span class="a-ico">⚠</span> The notebooks changed since this validation (${_vesc(VALIDATION.at)}). Click <strong>Validate</strong> again.</div>`;
  else{
    const ready = VALIDATION.results.filter(r => _valReadiness(r).label==='Ready to deploy').length;
    const avg = Math.round(VALIDATION.results.reduce((a, r) => a + _valReadiness(r).score, 0) / Math.max(total,1));
    const fixed = VALIDATION.results.filter(r => r.autopilot && r.autopilot.fixes && r.fix && /FIXED/.test(r.fix.label||'')).length;
    head += `<div class="val-meta">Validated ${_vesc(VALIDATION.at)} · ${total} notebook${total!==1?'s':''} · readiness <b>${avg}%</b> · <b>${ready}</b> ready to deploy${fixed?` · <b>${fixed}</b> auto-fixed by AI`:''}
      · <a href="#" class="val-link" onclick="valHowItWorks();return false;">How validation works</a></div>`;
  }
  const pct = n => (100*n/Math.max(total,1)).toFixed(1)+'%';
  if(counts.fail && !stale) head += `<div class="val-fixall"><button class="btn btn-ghost btn-xs" id="btnValFixAll" onclick="valFixAllFailing()"
      title="Fix with AI for every failing notebook, one after another">✨ Fix all failing (${counts.fail})</button></div>`;
  head += `<div class="val-bar" title="${counts.pass} pass · ${counts.warn} warn · ${counts.fail} fail">
    <span class="val-bar-pass" style="width:${pct(counts.pass)}"></span><span class="val-bar-warn" style="width:${pct(counts.warn)}"></span><span class="val-bar-fail" style="width:${pct(counts.fail)}"></span></div>`;
  G('valHead').innerHTML = head;
  G('valCnt_all').textContent = total;
  ['pass','warn','fail'].forEach(k => { G('valCnt_'+k).textContent = counts[k]; });

  const sb = G('valSearch');
  if(sb && sb.value !== _valQuery && !_valTyped) sb.value = _valQuery;
  const q = _valQuery.trim().toLowerCase();
  let h = '', shown = 0;
  VALIDATION.results.forEach((r, idx) => {
    const s = _valOverall(r);
    if(_valFilter!=='all' && s!==_valFilter) return;
    if(q && !String(r.name||'').toLowerCase().includes(q)) return;
    shown++;
    // Logic checks are shown in the matrix instead of as rows.
    const checks = (r.checks||[]).filter(c => !(r.logic && r.logic.length && String(c.id||'').startsWith('logic')));
    const nonPass = checks.filter(c => c.status!=='pass');
    const passCnt = checks.length - nonPass.length;
    h += `<div class="val-obj val-o-${s}">
      <div class="val-obj-hd">${_valPill(s)}<span class="val-name">${_vesc(r.name)}</span>
        <span class="val-type">${_vesc((r.object_type||'').replace('stored_procedure','SP').toUpperCase())}</span>
        ${r.read_only?'<span class="val-ro" title="No writes on either side — eligible for Run & compare">read-only</span>':''}
        ${stale ? '' : _valReadyHtml(r)}
        <span style="margin-left:auto;display:flex;gap:6px;">
        ${(!r.exec && r.read_only && r.status!=='fail') ? `<button class="btn btn-ghost btn-xs" onclick="valRunExec(${idx})">▶ Run &amp; compare</button>` : ''}
        ${(s==='fail' || s==='warn') && !stale ? `<button class="btn btn-ghost btn-xs" onclick="valFixAi(${idx})" ${r.fix&&r.fix.state?'disabled':''}
            title="Send the failed checks to the AI converter, regenerate the notebook and validate it again (max 2 rounds)">✨ Fix with AI</button>` : ''}
        </span>
      </div>
      ${_valAutopilotHtml(r)}
      ${_valFixHtml(r)}
      ${nonPass.map(_valCheckRow).join('')}
      ${passCnt ? `<details class="val-items val-passed"><summary>${passCnt} check${passCnt!==1?'s':''} passed</summary>${checks.filter(c=>c.status==='pass').map(_valCheckRow).join('')}</details>` : ''}
      ${_valLogicHtml(r)}
      ${_valExecHtml(r, idx)}${_valAiHtml(r)}
    </div>`;
  });
  if(!shown) h = `<div class="val-none">No notebooks match ${_valFilter!=='all'?'<b>'+_valFilter.toUpperCase()+'</b>':''}${q?' “'+_vesc(_valQuery)+'”':''}.
    <a href="#" class="val-link" onclick="valClearSearch();return false;">Show all ${total}</a></div>`;
  G('valList').innerHTML = h;
}

// Excel workbook of everything on the card (server builds it: routes/validate.py → validation_export.py).
async function valExportExcel(){
  if(!VALIDATION || !(VALIDATION.results||[]).length){ toast('Click Validate first — there is nothing to export yet.','tinfo'); return; }
  const pending = VALIDATION.results.filter(r => (r.autopilot && (r.autopilot.queued || r.autopilot.running)) || (r.exec && r.exec.state) || (r.ai && r.ai.state)).length;
  if(pending && !confirm(`${pending} notebook${pending!==1?'s are':' is'} still being validated. Export now (those rows will say "queued" / "running") or wait for Autopilot to finish?\n\nOK = export now, Cancel = wait.`)) return;
  const btn = G('btnValExport'), lbl = G('valExportTxt');
  if(btn) btn.disabled = true; if(lbl) lbl.textContent = 'Exporting…';
  try{
    const o = _valOpts();
    const res = await fetch('/api/v1/notebooks/validate/export', {method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({results:VALIDATION.results, validated_at:VALIDATION.at, catalog:o.catalog, schema:o.schema,
                            stale: VALIDATION.sig !== _valSig()})});
    if(!res.ok){
      let msg = 'HTTP '+res.status;
      try{ msg = (await res.json()).error || msg; }catch(e){}
      throw new Error(msg);
    }
    const blob = await res.blob();
    const cd = res.headers.get('Content-Disposition') || '';
    const m = cd.match(/filename="([^"]+)"/);
    const a = document.createElement('a');
    a.href = URL.createObjectURL(blob);
    a.download = m ? m[1] : 'notebook_validation.xlsx';
    document.body.appendChild(a); a.click(); a.remove();
    setTimeout(() => URL.revokeObjectURL(a.href), 4000);
    toast(`Exported ${VALIDATION.results.length} notebook${VALIDATION.results.length!==1?'s':''} to ${a.download}`, 'tok', 4500);
  }catch(e){
    toast('Export failed: '+e.message, 'terr', 8000);
  }finally{
    if(lbl) lbl.textContent = 'Export to Excel';
    _valExportBtn();
  }
}

async function validateAll(){
  if(!HELPER_RESULT || !(HELPER_RESULT.files||[]).length){ toast('Convert objects in Step 1 first.','tinfo'); return; }
  const opts = _valOpts();
  // Autopilot means the full pipeline: static + Unity Catalog + Run & compare + AI review.
  if(opts.auto){ opts.exec = true; opts.ai = true; }
  const bad = _valTargetError(opts.catalog, opts.schema);
  if(bad){
    toast(bad,'terr',6000);
    const f = /^Catalog/.test(bad) ? G('valCatalog') : G('valSchema');
    if(f){ f.focus(); f.select && f.select(); }
    return;
  }
  const btn = G('btnValidate'), lbl = G('valBtnTxt');
  btn.disabled = true; lbl.textContent = 'Validating…';
  if(G('btnValExport')) G('btnValExport').disabled = true;
  G('valResults').innerHTML = '<div class="loading-state"><div class="spin spin-lg"></div><span>Checking notebooks against source SQL…</span></div>';
  try{
    const objects = HELPER_RESULT.files.map(f => ({name:f.name, object_type:f.object_type, code:f.code, source_sql:_valSrcSql(f.name)}));
    const r = await _valFetch('/api/v1/notebooks/validate', {method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({objects, helper_code:HELPER_RESULT.helper_code||'', catalog:opts.catalog, schema:opts.schema,
                            check_catalog: opts.check_catalog})});
    const d = await r.json();
    if(!d.success){ G('valResults').innerHTML = `<div class="alert a-err"><span class="a-ico">✕</span>${_vesc(d.error||'Validation failed')}</div>`; toast(d.error||'Validation failed','terr'); return; }
    VALIDATION = {sig:_valSig(), results:d.results, at:d.validated_at};
    _valSave(); updDeployList();
    const s = d.summary||{};
    toast(`Validation: ${s.pass||0} pass · ${s.warn||0} warn · ${s.fail||0} fail`, s.fail ? 'terr' : (s.warn ? 'tinfo' : 'tok'), 4500);
    if(opts.auto){
      const total = VALIDATION.results.length;
      let done = 0;
      VALIDATION.results.forEach(r => { r.autopilot = {queued:true, log:[], fixes:0}; });
      _valSave();
      const tick = () => { lbl.textContent = `Autopilot ${done}/${total} done · ${Math.min(VAL_CONCURRENCY, total - done)} running…`; };
      tick();
      await _valPool(VALIDATION.results.map((_, i) => i), VAL_CONCURRENCY, async i => {
        VALIDATION.results[i].autopilot = {running:true, log:[], fixes:0};
        try{ await _valAutopilot(i, opts); }
        catch(e){ console.warn('Autopilot', i, e); VALIDATION.results[i].autopilot = {log:['Autopilot error: ' + e.message], fixes:0}; }
        done++; tick();
      });
      const ready = VALIDATION.results.filter(r => _valReadiness(r).label==='Ready to deploy').length;
      toast(`AI Autopilot finished: ${ready} of ${VALIDATION.results.length} ready to deploy.`, 'tok', 6000);
      return;
    }
    // exec + AI review for every notebook, VAL_CONCURRENCY at a time (not all at once)
    const jobs = [];
    if(opts.exec) VALIDATION.results.forEach((x, i) => { if(x.read_only && x.status!=='fail') jobs.push(() => valRunExec(i)); });
    if(opts.ai) VALIDATION.results.forEach((x, i) => jobs.push(() => valRunAi(i)));
    if(opts.exec && !VALIDATION.results.some(x => x.read_only && x.status!=='fail'))
      toast('Run & compare skipped: no read-only notebook passed the static checks.','tinfo',4500);
    if(jobs.length) lbl.textContent = `Running ${jobs.length} check${jobs.length!==1?'s':''}, ${Math.min(VAL_CONCURRENCY, jobs.length)} in parallel…`;
    await _valPool(jobs, VAL_CONCURRENCY, f => f().catch(() => {}));
  }catch(e){
    G('valResults').innerHTML = `<div class="alert a-err"><span class="a-ico">✕</span>${_vesc(e.message)}</div>`;
    toast('Validation error: '+e.message,'terr');
  }finally{ btn.disabled = false; lbl.textContent = 'Validate'; }
}

async function valRunExec(idx, fromParams){
  const r = VALIDATION && VALIDATION.results[idx]; if(!r) return;
  const f = (HELPER_RESULT.files||[]).find(x => x.name===r.name); if(!f){ toast('Notebook not found — convert again.','terr'); return; }
  if(fromParams){
    r.paramValues = r.paramValues || {};
    document.querySelectorAll(`[id^="vp_${idx}_"]`).forEach(el => { r.paramValues[el.dataset.vp] = el.value.trim(); });
  }
  const opts = _valOpts();
  r.exec = {state:'Querying source and starting a serverless run…'}; valRender();
  try{
    const res = await _valFetch('/api/v1/notebooks/validate/execute', {method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify(Object.assign({name:f.name, object_type:f.object_type, code:f.code, source_sql:_valSrcSql(f.name),
        helper_code:HELPER_RESULT.helper_code||'', catalog:opts.catalog, schema:opts.schema, params:r.paramValues||{}}, _valCreds()))});
    const d = await res.json();
    if(!d.success){ r.exec = {status:'fail', reason:d.error||'Could not start'}; valRender(); _valSave(); return; }
    if(d.skipped){ r.exec = {status:'skip', reason:d.reason, needs_params:d.needs_params||[]}; valRender(); _valSave(); return; }
    r.exec = {state:'Serverless run submitted — waiting for it to finish…', run_url:d.run_url};
    valRender();
    const started = Date.now();
    while(Date.now() - started < 20*60*1000){
      await new Promise(ok => setTimeout(ok, 5000));
      const pr = await _valFetch('/api/v1/notebooks/validate/execute/status', {method:'POST', headers:{'Content-Type':'application/json'},
        body: JSON.stringify(Object.assign({run_id:d.run_id, harness_path:d.harness_path, source_profile:d.source_profile,
                                            source_message:d.source_message}, _valCreds()))});
      const p = await pr.json();
      if(!p.success){ r.exec = {status:'fail', reason:p.error||'Status check failed', run_url:d.run_url}; break; }
      if(p.done){ r.exec = {status:p.status, checks:p.checks, run_url:d.run_url, auto_params:d.auto_params||{}}; break; }
      r.exec.state = 'Serverless run ' + (p.state||'PENDING').toLowerCase().replace(/_/g,' ') + '…';
      valRender();
    }
    if(r.exec.state){ r.exec = {status:'warn', reason:'Still running after 20 minutes — check the run in Databricks.', run_url:d.run_url}; }
  }catch(e){ r.exec = {status:'fail', reason:e.message}; }
  _valSave(); updDeployList();
}

async function valRunAi(idx){
  const r = VALIDATION && VALIDATION.results[idx]; if(!r) return;
  const f = (HELPER_RESULT.files||[]).find(x => x.name===r.name); if(!f) return;
  r.ai = {state:'Reviewing logic with AI…'}; valRender();
  try{
    const res = await _valFetch('/api/v1/notebooks/validate/ai-review', {method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({name:f.name, object_type:f.object_type, code:f.code, source_sql:_valSrcSql(f.name),
                            helper_code:HELPER_RESULT.helper_code||''})});
    const d = await res.json();
    // An unreachable model is informational, not a verdict on the notebook.
    r.ai = d.success ? {status:d.status, summary:d.summary, issues:d.issues||[]} : {status:'skip', error:'AI review unavailable: '+(d.error||'')};
  }catch(e){ r.ai = {status:'skip', error:'AI review unavailable: '+e.message}; }
  _valSave(); updDeployList();
}

// Deploy / Push gate: warn when not validated (or stale) or when something failed.
function valGate(action){
  if(!HELPER_RESULT) return Promise.resolve(true);
  let title, body;
  if(!VALIDATION || VALIDATION.sig!==_valSig()){
    title = 'Notebooks not validated';
    body = 'These converted notebooks have not been validated against their source SQL' + (VALIDATION?' since they last changed':'') + '.';
  }else{
    const fails = VALIDATION.results.filter(r => _valOverall(r)==='fail');
    if(!fails.length) return Promise.resolve(true);
    title = `${fails.length} notebook${fails.length!==1?'s':''} failed validation`;
    body = 'Failing: <strong>' + fails.map(r => _vesc(r.name)).join(', ') + '</strong>. They are likely to error or return different results in Databricks.';
  }
  return new Promise(resolve => {
    const done = v => { const m=G('valGateModal'); if(m) m.remove(); resolve(v); };
    document.body.insertAdjacentHTML('beforeend', `
      <div id="valGateModal" style="position:fixed;inset:0;z-index:9999;display:flex;align-items:center;justify-content:center;background:rgba(0,0,0,0.5);">
        <div style="background:white;border-radius:12px;padding:24px;width:460px;max-width:90vw;box-shadow:0 20px 40px rgba(0,0,0,0.15);">
          <div style="display:flex;align-items:center;gap:10px;margin-bottom:12px;">
            <span style="font-size:20px;">🛡️</span><span style="font-size:16px;font-weight:700;color:#1E293B;">${_vesc(title)}</span>
          </div>
          <div style="font-size:12.5px;color:#475569;margin-bottom:18px;line-height:1.5;">${body}</div>
          <div style="display:flex;gap:8px;justify-content:flex-end;">
            <button class="btn btn-ghost" id="valGateCancel">Cancel</button>
            <button class="btn btn-ghost" id="valGateAnyway" style="border:1px solid var(--border);">${_vesc(action)} anyway</button>
            <button class="btn btn-primary" id="valGateRun">Validate first</button>
          </div>
        </div>
      </div>`);
    G('valGateCancel').onclick = () => done(false);
    G('valGateAnyway').onclick = () => done(true);
    G('valGateRun').onclick = () => { done(false); validateAll(); };
  });
}

// Restore options + last validation (survives reloads, like HELPER_RESULT).
(function(){
  try{
    const o = JSON.parse(localStorage.getItem(_VAL_OPTS)||'null');
    if(o){
      if(G('valCatalog')) G('valCatalog').value = o.catalog||'';
      if(G('valSchema')) G('valSchema').value = o.schema||'';
      if(G('valChkCatalog')) G('valChkCatalog').checked = o.check_catalog!==false;
      if(G('valChkExec')) G('valChkExec').checked = !!o.exec;
      if(G('valChkAi')) G('valChkAi').checked = !!o.ai;
      if(G('valChkAuto')) G('valChkAuto').checked = o.auto!==false;
    }
  }catch(e){}
  try{
    VALIDATION = JSON.parse(sessionStorage.getItem(_VAL_STORE)||'null');
    // An interrupted run/review can't resume after a reload.
    (VALIDATION && VALIDATION.results || []).forEach(r => {
      if(r.exec && r.exec.state) r.exec = {status:'skip', reason:'Interrupted by a page reload — run it again.'};
      if(r.ai && r.ai.state) delete r.ai;
      if(r.autopilot && (r.autopilot.queued || r.autopilot.running)) delete r.autopilot;
    });
  }catch(e){ VALIDATION = null; }
  if(typeof updDeployList==='function') updDeployList();
})();
