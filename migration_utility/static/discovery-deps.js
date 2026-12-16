/* ═══════════════════════════════════════════════════════════════════════════
   Discovery — Dependencies
   BOM dependency column + filter, RCA dependency section, and the
   Dependency Matrix section (Matrix · Migration Waves · Insights).
   Data comes from the scan report: each object carries depends_on / used_by /
   missing_refs / external_refs / migration_wave / in_cycle, and the report
   carries dependency_summary (edges, waves, cycles, hubs, ...).
   Uses G(), _he(), _discReport and discShowRCA() from main.js / discovery.js.
   ═══════════════════════════════════════════════════════════════════════════ */

const _DEP_KIND = {
  reads:         {code:'R',  label:'Reads',          cls:'dk-r'},
  writes:        {code:'W',  label:'Writes',         cls:'dk-w'},
  calls:         {code:'X',  label:'Executes',       cls:'dk-x'},
  uses_function: {code:'ƒ',  label:'Calls function', cls:'dk-f'},
  foreign_key:   {code:'FK', label:'Foreign key',    cls:'dk-k'},
};
const _DEP_TYPE = {
  stored_procedure:{ico:'⚙️', label:'Stored procedure', short:'SP'},
  view:            {ico:'👁️', label:'View',             short:'View'},
  udf:             {ico:'ƒ',  label:'Function',         short:'UDF'},
  table:           {ico:'🗃️', label:'Table',            short:'Table'},
};
let _depTab = 'matrix';

function _depHas(){ return !!(_discReport && _discReport.dependency_summary); }

/* One click handler for every element carrying data-dn (open that object). */
if(typeof document !== 'undefined' && !window._depClickInstalled){
  window._depClickInstalled = true;
  document.addEventListener('click', e => {
    const el = e.target.closest && e.target.closest('[data-dn]');
    if(!el) return;
    e.stopPropagation();
    discShowRCA(el.getAttribute('data-dn'));
  }, true);
}

/* ── BOM: filter + cell ─────────────────────────────────────────────────── */
function _discDepMatch(a, f){
  const uses = a.dep_count||0, by = a.used_by_count||0;
  switch(f){
    case 'uses':       return uses > 0;
    case 'used_by':    return by > 0;
    case 'standalone': return a.depends_on && uses===0 && by===0;
    case 'cycle':      return !!a.in_cycle;
    case 'missing':    return (a.missing_refs||[]).length + (a.external_refs||[]).length > 0;
    default:           return true;
  }
}

function _discDepCell(a){
  if(!a.depends_on) return '<span style="color:var(--t4);font-size:11px;">—</span>';
  const uses = a.dep_count||0, by = a.used_by_count||0;
  const miss = (a.missing_refs||[]).length + (a.external_refs||[]).length;
  const tip = `Uses ${uses} object(s) · used by ${by} · migrate in wave ${a.migration_wave}`
    + (a.impact_count ? ` · a change here affects ${a.impact_count} object(s)` : '')
    + (miss ? ` · ${miss} reference(s) not in this scan` : '')
    + (a.in_cycle ? ' · part of a circular dependency' : '');
  return `<span class="dep-cell" title="${_he(tip)}">`
    + `<span class="dep-pill dep-uses${uses?'':' dep-zero'}">↳ ${uses}</span>`
    + `<span class="dep-pill dep-by${by?'':' dep-zero'}">↰ ${by}</span>`
    + `<span class="dep-pill dep-wave">W${a.migration_wave||1}</span>`
    + (a.in_cycle ? '<span class="dep-pill dep-cyc">⟳</span>' : '')
    + (miss ? `<span class="dep-pill dep-miss">?${miss}</span>` : '')
    + '</span>';
}

/* ── RCA panel section ──────────────────────────────────────────────────── */
function _depKindBadges(kinds){
  return (kinds||[]).map(k => { const d=_DEP_KIND[k]||{code:k,label:k,cls:''};
    return `<span class="dep-kind ${d.cls}" title="${_he(d.label)}">${_he(d.label)}</span>`; }).join('');
}
function _depList(items, emptyText){
  if(!items.length) return `<div class="dep-empty">${_he(emptyText)}</div>`;
  return '<div class="dep-list">' + items.map(d => {
    const t=_DEP_TYPE[d.type]||{ico:'',label:d.type};
    return `<div class="dep-li" data-dn="${_he(d.name)}" title="Open ${_he(d.name)}">
      <span class="dep-li-ico" title="${_he(t.label)}">${t.ico}</span>
      <span class="dep-li-name">${_he(d.name)}</span>${_depKindBadges(d.kinds)}</div>`;
  }).join('') + '</div>';
}
function _discRcaDeps(obj){
  const miss = obj.missing_refs||[], ext = obj.external_refs||[];
  let h = '<h4>🔗 Dependencies</h4>';
  h += `<div class="dep-rca-stats">
    <div><b>${obj.dep_count||0}</b><span>Uses</span></div>
    <div><b>${obj.used_by_count||0}</b><span>Used by</span></div>
    <div><b>${obj.impact_count||0}</b><span>Impacted if changed</span></div>
    <div><b>W${obj.migration_wave||1}</b><span>Migration wave</span></div></div>`;
  if(obj.in_cycle){
    const grp = ((_discReport.dependency_summary||{}).cycles||[])[(obj.cycle_group||1)-1] || [];
    h += `<div class="dep-warn">⟳ Circular dependency with: ${grp.filter(n=>n!==obj.name).map(n=>_he(n)).join(', ')||'—'}. Migrate these together.</div>`;
  }
  h += '<div class="dep-sub">Depends on — migrate these first</div>' + _depList(obj.depends_on||[], 'No dependencies on other scanned objects.');
  h += '<div class="dep-sub">Used by — check these after changing this object</div>' + _depList(obj.used_by||[], 'Nothing in this scan uses this object.');
  if(miss.length || ext.length){
    h += '<div class="dep-sub">Not found in this scan</div><div class="disc-rca-refs">'
      + miss.map(m=>`<span class="disc-ref-chip dep-chip-miss" title="${_he(m.status)}">${_he(m.name)} · ${_he(m.status)}</span>`).join('')
      + ext.map(e=>`<span class="disc-ref-chip dep-chip-ext" title="${_he(e.kind)}">${_he(e.name)} · ${_he(e.kind)}</span>`).join('')
      + '</div>';
  }
  return h;
}

/* ── Dependency Matrix section ──────────────────────────────────────────── */
function discDepTab(tab){
  _depTab = tab;
  document.querySelectorAll('.dep-tab').forEach(b => b.classList.toggle('on', b.dataset.tab===tab));
  ['matrix','waves','insights'].forEach(t => { const p=G('depPane-'+t); if(p) p.style.display = t===tab ? '' : 'none'; });
  _discRenderDeps();
}

function _discRenderDeps(){
  const box = G('depSection'); if(!box || !_discReport) return;
  const s = _discReport.dependency_summary;
  const note = G('depNote');
  if(!s){
    if(note) note.textContent = 'Run the scan again to work out dependencies.';
    ['depMatrix','depWaves','depInsights'].forEach(id => { const e=G(id); if(e) e.innerHTML = '<div class="dep-empty" style="padding:28px;text-align:center;">Run Discovery Scan again to see dependencies for this inventory.</div>'; });
    return;
  }
  if(note) note.textContent = `${s.edge_count} links · ${s.objects_with_deps} objects use others · ${s.wave_count} migration waves`
    + (s.cycles.length ? ` · ${s.cycles.length} circular` : '');
  if(_depTab==='matrix') _depRenderMatrix();
  else if(_depTab==='waves') _depRenderWaves(s);
  else _depRenderInsights(s);
}

function _depRenderMatrix(){
  const el = G('depMatrix'); if(!el) return;
  const objs = _discReport.objects || [];
  const rType = G('depRowType')?.value || 'code';
  const cType = G('depColType')?.value || 'all';
  const q = (G('depSearch')?.value || '').toLowerCase();
  const onlyLinked = G('depOnlyLinked') ? G('depOnlyLinked').checked : true;
  const byName = {}; objs.forEach(a => byName[a.name] = a);

  const rowOk = a => rType==='all' || (rType==='code' ? a.object_type!=='table' : a.object_type===rType);
  let rows = objs.filter(a => rowOk(a) && (!onlyLinked || (a.dep_count||0) > 0));
  const colOk = d => cType==='all' || d.type===cType;
  if(q) rows = rows.filter(a => a.name.toLowerCase().includes(q) || (a.depends_on||[]).some(d => colOk(d) && d.name.toLowerCase().includes(q)));
  rows.sort((a,b) => (a.migration_wave-b.migration_wave) || a.name.localeCompare(b.name));

  const colSet = new Map();
  rows.forEach(a => (a.depends_on||[]).forEach(d => { if(colOk(d)) colSet.set(d.name, d.type); }));
  const order = {table:0, view:1, udf:2, stored_procedure:3};
  let cols = [...colSet.keys()].sort((x,y) => (order[colSet.get(x)]-order[colSet.get(y)]) || x.localeCompare(y));
  if(onlyLinked) rows = rows.filter(a => (a.depends_on||[]).some(d => colOk(d)));

  const MAXR = 250, MAXC = 150;
  const cut = rows.length > MAXR || cols.length > MAXC;
  rows = rows.slice(0, MAXR); cols = cols.slice(0, MAXC);
  const cnt = G('depMatrixCount');
  if(cnt) cnt.textContent = `${rows.length} objects × ${cols.length} dependencies` + (cut ? ' (first 250 × 150 shown, narrow with the filters)' : '');

  if(!rows.length || !cols.length){
    el.innerHTML = '<div class="dep-empty" style="padding:28px;text-align:center;">No dependencies match these filters. Try “All types” or untick “Only objects with dependencies”.</div>';
    return;
  }
  const usedByCol = {}; cols.forEach(c => usedByCol[c] = 0);
  let h = '<table class="dep-mx"><thead><tr><th class="dep-mx-corner"><div>Object ↓ &nbsp;uses&nbsp; dependency →</div></th>';
  h += cols.map(c => { const t=_DEP_TYPE[colSet.get(c)]||{ico:''};
    return `<th class="dep-mx-col" title="${_he(c)} (${_he(t.label||'')})"><div data-dn="${_he(c)}"><span>${t.ico} ${_he(c)}</span></div></th>`; }).join('');
  h += '<th class="dep-mx-tot">Uses</th></tr></thead><tbody>';
  rows.forEach(a => {
    const t=_DEP_TYPE[a.object_type]||{ico:''};
    const m = {}; (a.depends_on||[]).forEach(d => m[d.name] = d.kinds);
    let n = 0;
    h += `<tr><th class="dep-mx-row" data-dn="${_he(a.name)}" title="Open ${_he(a.name)}"><span class="dep-mx-w">W${a.migration_wave}</span>${t.ico} ${_he(a.name)}${a.in_cycle?' <span class="dep-cyc-i" title="Circular dependency">⟳</span>':''}</th>`;
    cols.forEach(c => {
      const k = m[c];
      if(!k){ h += '<td></td>'; return; }
      n++; usedByCol[c]++;
      const main = _DEP_KIND[k.includes('writes') ? 'writes' : k[0]] || {cls:''};
      const code = k.map(x => (_DEP_KIND[x]||{code:'?'}).code).join('');
      const tip = `${a.name} ${k.map(x => (_DEP_KIND[x]||{label:x}).label.toLowerCase()).join(' + ')} ${c}`;
      h += `<td class="dep-mx-hit ${main.cls}" title="${_he(tip)}">${_he(code)}</td>`;
    });
    h += `<td class="dep-mx-tot">${n}</td></tr>`;
  });
  h += '<tr class="dep-mx-foot"><th class="dep-mx-row">Used by (rows shown)</th>' + cols.map(c => `<td>${usedByCol[c]}</td>`).join('') + '<td></td></tr>';
  h += '</tbody></table>';
  el.innerHTML = h;
}

function _depRenderWaves(s){
  const el = G('depWaves'); if(!el) return;
  const tierCls = {Simple:'green',Moderate:'yellow',Complex:'orange','Very Complex':'red'};
  el.innerHTML = '<div class="dep-hint">Migrate wave by wave: every object only depends on objects in earlier waves (or its own circular group). Click an object for details.</div>'
    + '<div class="dep-waves">' + s.waves.map(w => {
      const types = Object.entries(w.by_type).map(([t,n]) => `<span class="dep-wt">${(_DEP_TYPE[t]||{ico:''}).ico} ${n} ${_he((_DEP_TYPE[t]||{short:t}).short)}</span>`).join('');
      const items = w.objects.map(o => `<div class="dep-wo" data-dn="${_he(o.name)}" title="${_he(o.name)}">
          <span>${(_DEP_TYPE[o.type]||{ico:''}).ico}</span><span class="dep-wo-n">${_he(o.name)}</span>
          ${o.in_cycle?'<span class="dep-cyc-i" title="Circular dependency">⟳</span>':''}
          <span class="disc-tag ${tierCls[o.tier]||''}" style="padding:1px 6px;font-size:9px;">${_he(o.tier||'')}</span></div>`).join('');
      return `<div class="dep-wave"><div class="dep-wave-h"><b>Wave ${w.wave}</b><span>${w.count} objects · ${w.effort_points} pts</span></div>
        <div class="dep-wave-t">${types}</div><div class="dep-wave-l">${items}</div></div>`;
    }).join('') + '</div>';
}

function _depRenderInsights(s){
  const el = G('depInsights'); if(!el) return;
  const kc = s.kind_counts || {};
  const stat = (n, l, c, tip) => `<div class="dep-stat" title="${_he(tip)}"><b style="color:${c}">${n}</b><span>${_he(l)}</span></div>`;
  let h = '<div class="dep-stats">'
    + stat(s.edge_count, 'Dependency links', '#3B82F6', 'Object → object links found')
    + stat((kc.reads||0)+'/'+(kc.writes||0), 'Read / write links', '#0EA5E9', 'Links where an object reads / writes a table or view')
    + stat((kc.calls||0)+(kc.uses_function||0), 'Proc & function calls', '#6366F1', 'EXEC calls and UDF calls')
    + stat(kc.foreign_key||0, 'Foreign keys', '#D97706', 'Table → parent table')
    + stat(s.cycles.length, 'Circular groups', s.cycles.length?'#DC2626':'#16A34A', 'Objects that depend on each other; migrate them together')
    + stat(s.missing.length, 'Refs not found', s.missing.length?'#D97706':'#16A34A', 'Referenced objects outside this scan, dropped, or misspelled')
    + stat(s.external.length, 'Cross-DB refs', s.external.length?'#D97706':'#16A34A', 'Other database / linked server: needs a catalog mapping')
    + stat(s.unused_tables.length, 'Unreferenced tables', '#64748B', 'No scanned procedure, view or function uses these tables')
    + '</div><div class="dep-ins-grid">';

  const maxI = Math.max(1, ...s.hubs.map(x => x.impact));
  h += '<div class="dep-card"><div class="dep-card-h">Highest impact — change with care</div>'
    + (s.hubs.length ? s.hubs.map(x => `<div class="dep-bar" data-dn="${_he(x.name)}" title="${x.impact} object(s) depend on this directly or indirectly">
        <span class="dep-bar-n">${(_DEP_TYPE[x.type]||{ico:''}).ico} ${_he(x.name)}</span>
        <span class="dep-bar-t"><i style="width:${Math.round(x.impact/maxI*100)}%"></i></span><b>${x.impact}</b></div>`).join('')
      : '<div class="dep-empty">No object is used by another.</div>') + '</div>';

  h += '<div class="dep-card"><div class="dep-card-h">Circular dependencies</div>'
    + (s.cycles.length ? s.cycles.map((g,i) => `<div class="dep-cyc-g"><b>Group ${i+1}</b> ${g.map(n => `<span class="disc-ref-chip" data-dn="${_he(n)}" style="cursor:pointer">${_he(n)}</span>`).join(' ⇄ ')}</div>`).join('')
      : '<div class="dep-empty">None found. Every object can be migrated after its dependencies.</div>') + '</div>';

  const miss = s.missing.concat(s.external.map(e => ({object:e.object, ref:e.ref, status:e.kind})));
  h += '<div class="dep-card"><div class="dep-card-h">References not found in this scan</div>'
    + (miss.length ? '<div class="dep-scroll"><table class="dep-tbl"><thead><tr><th>Object</th><th>References</th><th>Status</th></tr></thead><tbody>'
        + miss.slice(0,200).map(m => `<tr><td><a data-dn="${_he(m.object)}">${_he(m.object)}</a></td><td>${_he(m.ref)}</td><td>${_he(m.status)}</td></tr>`).join('')
        + '</tbody></table></div>' + (miss.length>200 ? `<div class="dep-empty">… ${miss.length-200} more in the CSV export</div>` : '')
      : '<div class="dep-empty">Every reference resolves to a scanned object.</div>') + '</div>';

  h += '<div class="dep-card"><div class="dep-card-h">Unreferenced tables — confirm they are still needed</div>'
    + (s.unused_tables.length ? '<div class="disc-rca-refs dep-scroll">' + s.unused_tables.map(n => `<span class="disc-ref-chip" data-dn="${_he(n)}" style="cursor:pointer">${_he(n)}</span>`).join('') + '</div>'
      : '<div class="dep-empty">Every table is used by a scanned object.</div>') + '</div>';
  h += '</div>';
  el.innerHTML = h;
}

window.discExportDeps = function(){ window.open('/api/v1/discovery/export/dependencies','_blank'); };
window.discDepTab = discDepTab;
