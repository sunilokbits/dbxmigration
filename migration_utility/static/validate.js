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

function _vesc(s){ const d=document.createElement('div'); d.textContent = s==null ? '' : String(s); return d.innerHTML; }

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
    <table class="val-ltab"><thead><tr><th></th><th>Logic</th><th>Source (T-SQL)</th><th>Target (PySpark)</th></tr></thead><tbody>` +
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
  if(e.needs_params && e.needs_params.length){
    h += `<div class="val-params">` + e.needs_params.map(p =>
      `<input class="form-inp" data-vp="${_vesc(p)}" id="vp_${idx}_${_vesc(p)}" placeholder="@${_vesc(p)}" value="${_vesc((r.paramValues||{})[p]||'')}">`).join('') +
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

function valRender(){
  const box = G('valResults'), sum = G('valSummary');
  if(!box) return;
  if(!VALIDATION || !(VALIDATION.results||[]).length){ if(sum) sum.textContent='Not validated'; return; }
  const stale = VALIDATION.sig !== _valSig();
  const counts = {pass:0, warn:0, fail:0};
  VALIDATION.results.forEach(r => { const s=_valOverall(r); if(counts[s]!=null) counts[s]++; });
  if(sum) sum.textContent = stale ? 'Out of date' : `${counts.pass} pass · ${counts.warn} warn · ${counts.fail} fail`;
  let h = '';
  if(stale) h += `<div class="alert a-warn" style="margin-bottom:10px;"><span class="a-ico">⚠</span> The notebooks changed since this validation (${_vesc(VALIDATION.at)}). Click <strong>Validate</strong> again.</div>`;
  else h += `<div class="val-meta">Validated ${_vesc(VALIDATION.at)} · ${VALIDATION.results.length} notebook${VALIDATION.results.length!==1?'s':''}</div>`;
  VALIDATION.results.forEach((r, idx) => {
    const s = _valOverall(r);
    // Logic checks are shown in the matrix instead of as rows.
    const checks = (r.checks||[]).filter(c => !(r.logic && r.logic.length && String(c.id||'').startsWith('logic')));
    const nonPass = checks.filter(c => c.status!=='pass');
    const passCnt = checks.length - nonPass.length;
    h += `<div class="val-obj val-o-${s}">
      <div class="val-obj-hd">${_valPill(s)}<span class="val-name">${_vesc(r.name)}</span>
        <span class="val-type">${_vesc((r.object_type||'').replace('stored_procedure','SP').toUpperCase())}</span>
        ${r.read_only?'<span class="val-ro" title="No writes on either side — eligible for Run & compare">read-only</span>':''}
        ${(!r.exec && r.read_only && r.status!=='fail') ? `<button class="btn btn-ghost btn-xs" style="margin-left:auto;" onclick="valRunExec(${idx})">▶ Run &amp; compare</button>` : ''}
      </div>
      ${nonPass.map(_valCheckRow).join('')}
      ${passCnt ? `<details class="val-items val-passed"><summary>${passCnt} check${passCnt!==1?'s':''} passed</summary>${checks.filter(c=>c.status==='pass').map(_valCheckRow).join('')}</details>` : ''}
      ${_valLogicHtml(r)}
      ${_valExecHtml(r, idx)}${_valAiHtml(r)}
    </div>`;
  });
  box.innerHTML = h;
}

async function validateAll(){
  if(!HELPER_RESULT || !(HELPER_RESULT.files||[]).length){ toast('Convert objects in Step 1 first.','tinfo'); return; }
  const opts = _valOpts();
  const bad = _valTargetError(opts.catalog, opts.schema);
  if(bad){
    toast(bad,'terr',6000);
    const f = /^Catalog/.test(bad) ? G('valCatalog') : G('valSchema');
    if(f){ f.focus(); f.select && f.select(); }
    return;
  }
  const btn = G('btnValidate'), lbl = G('valBtnTxt');
  btn.disabled = true; lbl.textContent = 'Validating…';
  G('valResults').innerHTML = '<div class="loading-state"><div class="spin spin-lg"></div><span>Checking notebooks against source SQL…</span></div>';
  try{
    const objects = HELPER_RESULT.files.map(f => ({name:f.name, object_type:f.object_type, code:f.code, source_sql:_valSrcSql(f.name)}));
    const r = await fetch('/api/v1/notebooks/validate', {method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify({objects, helper_code:HELPER_RESULT.helper_code||'', catalog:opts.catalog, schema:opts.schema,
                            check_catalog: opts.check_catalog})});
    const d = await r.json();
    if(!d.success){ G('valResults').innerHTML = `<div class="alert a-err"><span class="a-ico">✕</span>${_vesc(d.error||'Validation failed')}</div>`; toast(d.error||'Validation failed','terr'); return; }
    VALIDATION = {sig:_valSig(), results:d.results, at:d.validated_at};
    _valSave(); updDeployList();
    const s = d.summary||{};
    toast(`Validation: ${s.pass||0} pass · ${s.warn||0} warn · ${s.fail||0} fail`, s.fail ? 'terr' : (s.warn ? 'tinfo' : 'tok'), 4500);
    const jobs = [];
    if(opts.exec) VALIDATION.results.forEach((x, i) => { if(x.read_only && x.status!=='fail') jobs.push(valRunExec(i)); });
    if(opts.ai) VALIDATION.results.forEach((x, i) => jobs.push(valRunAi(i)));
    if(opts.exec && !VALIDATION.results.some(x => x.read_only && x.status!=='fail'))
      toast('Run & compare skipped: no read-only notebook passed the static checks.','tinfo',4500);
    await Promise.all(jobs);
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
    const res = await fetch('/api/v1/notebooks/validate/execute', {method:'POST', headers:{'Content-Type':'application/json'},
      body: JSON.stringify(Object.assign({name:f.name, object_type:f.object_type, code:f.code, source_sql:_valSrcSql(f.name),
        helper_code:HELPER_RESULT.helper_code||'', catalog:opts.catalog, schema:opts.schema, params:r.paramValues||{}}, _valCreds()))});
    const d = await res.json();
    if(!d.success){ r.exec = {status:'fail', reason:d.error||'Could not start'}; valRender(); _valSave(); return; }
    if(d.skipped){ r.exec = {status:'skip', reason:d.reason, needs_params:d.needs_params||[]}; valRender(); _valSave(); return; }
    r.exec = {state:'Serverless run submitted — waiting for it to finish…', run_url:d.run_url};
    valRender();
    const started = Date.now();
    while(Date.now() - started < 20*60*1000){
      await new Promise(ok => setTimeout(ok, 8000));
      const pr = await fetch('/api/v1/notebooks/validate/execute/status', {method:'POST', headers:{'Content-Type':'application/json'},
        body: JSON.stringify(Object.assign({run_id:d.run_id, harness_path:d.harness_path, source_profile:d.source_profile,
                                            source_message:d.source_message}, _valCreds()))});
      const p = await pr.json();
      if(!p.success){ r.exec = {status:'fail', reason:p.error||'Status check failed', run_url:d.run_url}; break; }
      if(p.done){ r.exec = {status:p.status, checks:p.checks, run_url:d.run_url}; break; }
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
    const res = await fetch('/api/v1/notebooks/validate/ai-review', {method:'POST', headers:{'Content-Type':'application/json'},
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
    }
  }catch(e){}
  try{
    VALIDATION = JSON.parse(sessionStorage.getItem(_VAL_STORE)||'null');
    // An interrupted run/review can't resume after a reload.
    (VALIDATION && VALIDATION.results || []).forEach(r => {
      if(r.exec && r.exec.state) r.exec = {status:'skip', reason:'Interrupted by a page reload — run it again.'};
      if(r.ai && r.ai.state) delete r.ai;
    });
  }catch(e){ VALIDATION = null; }
  if(typeof updDeployList==='function') updDeployList();
})();
