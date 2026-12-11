// ═══════════════════════════════════════════════════════════════════════════
//  CHART THEME — one look for every Chart.js chart on the panes that carry
//  class ".ms-analytics" (Analytics pages, Dashboard, Discovery, FinOps,
//  Audit & Compliance, …; see static/analytics.css). Charts elsewhere are
//  untouched. Loaded with `defer` right after Chart.js. Pages keep building
//  their charts as before; this plugin restyles them before the first render:
//    • Inter font, muted axes, light grid, no axis borders
//    • dark rounded tooltips with point-style swatches
//    • rounded bars, donuts instead of pies (with the total in the middle)
//    • smooth lines with a gradient fill and hover-only points
//    • a friendly empty state when a chart has nothing to show
//  Per-chart options (options.plugins.msAnalyticsTheme):
//    centre(total) → text for the donut centre (e.g. a currency), centreLabel,
//    legendPosition for donuts (default right), emptyText / emptyHint.
// ═══════════════════════════════════════════════════════════════════════════
(function(){
  if(typeof Chart === 'undefined') return;

  const FONT = "'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif";
  const INK = '#1A1F36', MUTED = '#6B7385', GRID = '#F1F3F6';

  const inScope = chart => !!(chart && chart.canvas && chart.canvas.closest && chart.canvas.closest('.ms-analytics'));
  const isObj = v => v && typeof v === 'object' && !Array.isArray(v);
  const ensure = (o, k) => (isObj(o[k]) ? o[k] : (o[k] = {}));

  // Solid colour from rgba()/rgb()/hex so gradients and borders stay crisp.
  function solid(c){
    if(typeof c !== 'string') return null;
    const m = c.match(/rgba?\(([^)]+)\)/);
    if(m){ const p = m[1].split(',').map(s => s.trim()); return `rgb(${p[0]},${p[1]},${p[2]})`; }
    return c;
  }
  function withAlpha(c, a){
    const s = solid(c); if(!s) return c;
    const m = s.match(/rgb\(([^)]+)\)/);
    if(m) return `rgba(${m[1]},${a})`;
    if(/^#([0-9a-f]{6})$/i.test(s)){
      const n = parseInt(s.slice(1), 16);
      return `rgba(${(n>>16)&255},${(n>>8)&255},${n&255},${a})`;
    }
    return s;
  }

  function isEmpty(chart){
    const ds = chart.data.datasets || [];
    if(!ds.length) return true;
    const labels = (chart.data.labels || []).map(String);
    if(labels.length === 1 && /^no data$/i.test(labels[0])) return true;
    return !ds.some(d => (d.data || []).some(v => {
      const n = typeof v === 'object' && v ? Number(v.y ?? v.x) : Number(v);
      return isFinite(n) && n !== 0;
    }));
  }

  function styleScales(o){
    const scales = ensure(o, 'scales');
    if(!Object.keys(scales).length){ scales.x = {}; scales.y = {}; }
    Object.values(scales).forEach(s => {
      if(!isObj(s)) return;
      const grid = ensure(s, 'grid'); grid.color = GRID; grid.drawTicks = false;
      ensure(s, 'border').display = false;
      const t = ensure(s, 'ticks'); t.color = MUTED; t.padding = 8;
      const f = ensure(t, 'font'); f.family = FONT; f.size = f.size || 11;
      if(isObj(s.title)){ s.title.color = MUTED; ensure(s.title, 'font').family = FONT; }
    });
  }

  function styleDatasets(chart){
    const type = chart.config.type;
    (chart.data.datasets || []).forEach(ds => {
      const t = ds.type || type;
      if(t === 'bar'){
        ds.borderRadius = ds.borderRadius == null || ds.borderRadius < 6 ? 6 : ds.borderRadius;
        ds.borderSkipped = false; ds.borderWidth = 0;
        ds.maxBarThickness = ds.maxBarThickness || 46;
        if(Array.isArray(ds.backgroundColor)) ds.hoverBackgroundColor = ds.backgroundColor.map(solid);
        else if(typeof ds.backgroundColor === 'string') ds.hoverBackgroundColor = solid(ds.backgroundColor);
        // Slightly translucent fills read as "soft"; make them solid and vivid.
        if(Array.isArray(ds.backgroundColor)) ds.backgroundColor = ds.backgroundColor.map(c => withAlpha(c, .88));
        else if(typeof ds.backgroundColor === 'string') ds.backgroundColor = withAlpha(ds.backgroundColor, .88);
      }else if(t === 'line'){
        const line = solid(ds.borderColor) || '#D30E8B';
        ds.borderColor = line; ds.borderWidth = 2.5; ds.tension = .35; ds.cubicInterpolationMode = 'monotone';
        ds.pointRadius = 0; ds.pointHoverRadius = 5; ds.pointHitRadius = 12;
        ds.pointBackgroundColor = '#fff'; ds.pointBorderColor = line; ds.pointBorderWidth = 2;
        if(ds.fill){
          ds.backgroundColor = ctx => {
            const a = ctx.chart.chartArea; if(!a) return withAlpha(line, .12);
            const g = ctx.chart.ctx.createLinearGradient(0, a.top, 0, a.bottom);
            g.addColorStop(0, withAlpha(line, .28)); g.addColorStop(1, withAlpha(line, .01));
            return g;
          };
        }
      }else if(t === 'doughnut' || t === 'pie'){
        ds.borderWidth = 3; ds.borderColor = '#fff'; ds.hoverOffset = 8; ds.borderRadius = 4;
        ds.spacing = 1;
        if(Array.isArray(ds.backgroundColor)) ds.backgroundColor = ds.backgroundColor.map(c => solid(c) || c);
      }
    });
  }

  const theme = {
    id: 'msAnalyticsTheme',
    beforeInit(chart){
      if(!inScope(chart)) return;
      const cfg = chart.config, o = cfg.options || (cfg.options = {});
      if(cfg.type === 'pie') cfg.type = 'doughnut';
      const round = cfg.type === 'doughnut';
      if(round){ o.cutout = '68%'; o.layout = {padding: 6}; }
      o.maintainAspectRatio = false;
      o.interaction = Object.assign({mode: round ? 'nearest' : 'index', intersect: round}, o.interaction || {});
      o.animation = Object.assign({duration: 700, easing: 'easeOutQuart'}, isObj(o.animation) ? o.animation : {});
      const p = ensure(o, 'plugins');
      const own = isObj(p.msAnalyticsTheme) ? p.msAnalyticsTheme : {};
      const lg = ensure(p, 'legend');
      if(lg.display !== false){
        if(round) lg.position = own.legendPosition || 'right';
        const l = ensure(lg, 'labels');
        Object.assign(l, {usePointStyle: true, pointStyle: 'circle', boxWidth: 8, boxHeight: 8, padding: 14, color: '#3C4257'});
        Object.assign(ensure(l, 'font'), {family: FONT, size: 11.5, weight: '600'});
        // Line points are hollow (white fill); give legend swatches the line colour.
        if(!round && !l.generateLabels){
          const base = Chart.defaults.plugins.legend.labels.generateLabels;
          l.generateLabels = c => base(c).map(i => {
            const ds = c.data.datasets[i.datasetIndex] || {};
            if((ds.type || c.config.type) === 'line' && typeof i.strokeStyle === 'string') i.fillStyle = i.strokeStyle;
            return i;
          });
        }
      }
      const tt = ensure(p, 'tooltip');
      Object.assign(tt, {backgroundColor: 'rgba(26,31,54,.94)', titleColor: '#fff', bodyColor: '#E2E8F0',
        borderColor: 'rgba(255,255,255,.08)', borderWidth: 1, padding: 10, cornerRadius: 8,
        usePointStyle: true, boxPadding: 4, caretSize: 6});
      Object.assign(ensure(tt, 'titleFont'), {family: FONT, size: 12, weight: '700'});
      Object.assign(ensure(tt, 'bodyFont'), {family: FONT, size: 11.5});
      if(!round) styleScales(o);
      styleDatasets(chart);
    },
    // Donuts: total (or the hovered slice) in the centre.
    afterDraw(chart, args, opts){
      if(!inScope(chart)) return;
      opts = opts || {};
      const area = chart.chartArea; if(!area) return;
      const c = chart.ctx;
      if(isEmpty(chart)){
        c.save();
        c.fillStyle = '#FAFBFC'; c.fillRect(area.left, area.top, area.right - area.left, area.bottom - area.top);
        c.textAlign = 'center'; c.textBaseline = 'middle';
        c.fillStyle = MUTED; c.font = `600 12.5px ${FONT}`;
        const cx = (area.left + area.right) / 2, cy = (area.top + area.bottom) / 2;
        c.fillText(opts.emptyText || 'No data yet', cx, cy - 8);
        c.fillStyle = '#A0A8B8'; c.font = `400 11px ${FONT}`;
        c.fillText(opts.emptyHint || 'Run a migration to see this chart fill in', cx, cy + 10);
        c.restore();
        return;
      }
      if(chart.config.type !== 'doughnut') return;
      const meta = chart.getDatasetMeta(0); if(!meta || !meta.data || !meta.data.length) return;
      const arc = meta.data[0];
      const vals = (chart.data.datasets[0].data || []).map(Number).filter(isFinite);
      const visible = vals.filter((v, i) => chart.getDataVisibility(i));
      const total = visible.reduce((a, b) => a + b, 0);
      const active = chart.getActiveElements ? chart.getActiveElements() : [];
      let big = typeof opts.centre === 'function' ? String(opts.centre(total)) : total.toLocaleString();
      let small = String(opts.centreLabel || 'TOTAL').toUpperCase();
      if(active.length){
        const i = active[0].index, v = Number(chart.data.datasets[0].data[i]) || 0;
        big = total ? Math.round(100 * v / total) + '%' : '0%';
        small = String(chart.data.labels[i] || '').toUpperCase().slice(0, 18);
      }
      c.save();
      c.textAlign = 'center'; c.textBaseline = 'middle';
      c.fillStyle = INK; c.font = `800 ${Math.max(16, Math.min(26, arc.innerRadius * .42))}px ${FONT}`;
      c.fillText(big, arc.x, arc.y - 6);
      c.fillStyle = '#A0A8B8'; c.font = `700 9.5px ${FONT}`;
      c.fillText(small, arc.x, arc.y + 13);
      c.restore();
    }
  };
  Chart.register(theme);
})();
