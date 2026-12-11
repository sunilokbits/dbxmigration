"""Dashboard, Discovery, MetadataFlow, Pipeline Studio, Job Scheduler, Data Modeling,
FinOps, System Health Check, Audit & Compliance, Settings and User Management share the Analytics look; their charts and tiles drill in."""

import os
import re
import unittest

_HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PANES = ("wf-dashboard", "wf-discovery", "wf-metadata", "wf-pipelines", "wf-scheduler", "wf-datamodel", "wf-finops", "healer", "wf-audit", "wf-settings", "wf-admin")


def _read(rel):
    with open(os.path.join(_HERE, rel), encoding="utf-8-sig") as f:
        return f.read()


def _pane(html, pane):
    """Markup of one pane: from its opening tag to the next pane's."""
    a = html.index(f'<div id="pane-{pane}"')
    m = re.search(r'\n\s*<div id="pane-', html[a + 10:])
    return html[a:a + 10 + (m.start() if m else len(html))]


class TestPageVisuals(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.html = _read("templates/index.html")
        cls.css = _read("static/analytics.css")
        cls.theme = _read("static/analytics-theme.js")
        cls.main = _read("static/main.js")
        cls.reports = _read("static/reports.js")
        cls.disc = _read("static/discovery.js")
        cls.finops = _read("static/finops.js")

    def test_panes_share_the_look_but_keep_their_card_padding(self):
        for p in PANES:
            self.assertRegex(self.html, rf'<div id="pane-{p}" class="tab-pane ms-analytics ms-page"')
        # Card padding is only forced on the Analytics panes; nav cards keep padding:0.
        self.assertIn(".ms-analytics:not(.ms-page) .card { padding:16px 18px !important; }", self.css)
        self.assertNotRegex(self.css, r"\.ms-analytics \.card \{[^}]*padding")

    def test_dashboard_overview_reuses_job_manager_visuals(self):
        dash = _pane(self.html, "wf-dashboard")
        for el in ("dbDonut", "dbActivity", "dbActSrc", "dbLayers"):
            self.assertIn(f'id="{el}"', dash)
        self.assertIn("function _jmDonutHtml(clickFn)", self.main)
        self.assertIn("function _jmActivityHtml(days)", self.main)
        self.assertIn("G('dbDonut'); if(d) d.innerHTML=_jmDonutHtml('dbGoJobs')", self.main)
        self.assertIn("['dbActivity','dbActSrc']", self.main)
        # Refreshing the job list also refreshes the dashboard overview.
        self.assertIn("jmRenderStages(); dbRenderOverview();", self.main)
        self.assertIn("if(id==='wf-dashboard') jmRefreshActivity();", self.main)

    def test_dashboard_tiles_drill_into_job_manager(self):
        dash = _pane(self.html, "wf-dashboard")
        for st in ("", "success", "failed"):
            self.assertIn(f"onclick=\"dbGoJobs('{st}')\"", dash)
        self.assertIn("function dbGoJobs(status, stage)", self.main)
        self.assertIn("switchTab('wf-jobs',G('nav-wf-jobs'));", self.main)
        # Every stage a layer can link to is an option of the Job Manager stage filter.
        jm_stage = re.search(r'<select class="inp" id="wfFilterStage".*?</select>', self.html, re.S).group(0)
        for stage in re.findall(r"stages:\[([^\]]*)\]", self.main.split("const DB_LAYERS=")[1].split("];")[0]):
            for s in re.findall(r"'([a-z_]+)'", stage):
                self.assertIn(f'value="{s}"', jm_stage)

    def test_audit_charts_and_tiles_filter_the_log(self):
        self.assertNotIn("type:'polarArea'", self.reports)
        self.assertIn("maChartFilter(auditCategoryChart, 'auditFilterCategory', labels, auditFilterLog);", self.reports)
        self.assertIn("maChartFilter(auditSeverityChart, 'auditFilterSeverity', ['info','warning','error','critical'], auditFilterLog);", self.reports)
        self.assertIn("function auditKpiFilter(cat)", self.reports)
        audit = _pane(self.html, "wf-audit")
        for cat in ("", "config", "access"):
            self.assertIn(f"onclick=\"auditKpiFilter('{cat}')\"", audit)
            if cat:
                self.assertIn(f'<option value="{cat}">', audit)
        # The score tile is white now; its value must not be forced to white text.
        self.assertNotIn("scoreEl.style.color='#fff'", self.reports)

    def test_discovery_tiles_and_charts_filter_the_bom(self):
        disc = _pane(self.html, "wf-discovery")
        tiles = re.findall(r'data-dk="(type|tier):([^"]+)" onclick="discKpiFilter\(\'\1\',\'\2\'\)"', disc)
        self.assertEqual(len(tiles), 9)
        type_opts = re.search(r'id="discFilterType".*?</select>', disc, re.S).group(0)
        tier_opts = re.search(r'id="discFilterTier".*?</select>', disc, re.S).group(0)
        for kind, val in tiles:
            self.assertIn(f'value="{val}"', type_opts if kind == "type" else tier_opts)
        self.assertIn("function discKpiFilter(kind, value)", self.disc)
        self.assertIn("_discMarkKpis();", self.disc)
        self.assertIn("discKpiFilter('tier', ['Simple','Moderate','Complex','Very Complex'][els[0].index])", self.disc)

    def test_finops_charts_label_estimates(self):
        self.assertIn("label:'Cumulative'", self.finops)
        self.assertIn("centre:function(t){return money(t);}", self.finops)
        self.assertIn("centreLabel:d.mode==='estimate'?'est. total':'total'", self.finops)
        # Tooltips keep the "(est.)" suffix when the figures are estimates.
        self.assertGreaterEqual(self.finops.count("(d.mode==='estimate'?' (est.)':'')"), 2)

    def test_theme_per_chart_options(self):
        self.assertIn("afterDraw(chart, args, opts)", self.theme)
        self.assertIn("typeof opts.centre === 'function'", self.theme)
        self.assertIn("own.legendPosition || 'right'", self.theme)
        # Legend swatches only borrow the stroke colour for line datasets.
        self.assertIn("(ds.type || c.config.type) === 'line'", self.theme)

    def test_data_modeling_tiles_use_the_shared_palette(self):
        dm = _pane(self.html, "wf-datamodel")
        self.assertIn('<div class="kpi-card kpi-amber">', dm)
        self.assertNotIn('<div class="kpi-card" style="background:linear-gradient', dm)
        self.assertEqual(dm.count('class="kpi-sub"'), 4)

    def test_pipeline_studio_overview_filters_the_group_list(self):
        ps = _pane(self.html, "wf-pipelines")
        for el in ("psKpis", "psDonut", "psLayers", "psRecent"):
            self.assertIn(f'id="{el}"', ps)
        self.assertIn("_wfRenderFilteredPipelines();\n    psRenderOverview();", self.main)
        self.assertIn("function psFilterStatus(st)", self.main)
        self.assertIn("function psFocusTable(t)", self.main)
        # Every status a tile or donut row can pick is an option of the list's status filter,
        # including the "in_progress" status list_pipeline_groups() returns.
        keys = re.search(r"const PS_KEYS=\[([^\]]*)\]", self.main).group(1)
        sel = re.search(r'id="wfPipelineStatusFilter".*?</select>', ps, re.S).group(0)
        for k in re.findall(r"'([a-z_]+)'", keys):
            self.assertIn(f'value="{k}"', sel)
            self.assertIn(f"{k}:{{label:", self.main)  # JM_STATUS has a label/colour for it
        self.assertIn("_msDonutHtml(gs, PS_KEYS, 'psFilterStatus'", self.main)

    def test_metadataflow_setup_progress(self):
        mf = _pane(self.html, "wf-metadata")
        for el in ("mfSteps", "mfStepsCount", "mfStepsBar"):
            self.assertIn(f'id="{el}"', mf)
        self.assertIn("if(id==='wf-metadata') mfRefresh();", self.main)
        self.assertIn("async function mfRefresh()", self.main)
        # Every step links somewhere that exists.
        for target in ("wf-settings", "wf-pipelines", "wf-jobs"):
            self.assertIn(f"switchTab('{target}',G('nav-{target}'))", self.main)
        for el in ("wfMetaCard", "wfNotebookCard"):
            self.assertIn(f'id="{el}"', mf)
        # Metadata table tiles open the page that uses that table and get a share-of-rows bar.
        self.assertEqual(len(re.findall(r'class="wf-meta-tbl" onclick="switchTab\(', mf)), 7)
        self.assertIn("mfRenderTableBars();", self.main)

    def test_settings_health_panel(self):
        st = _pane(self.html, "wf-settings")
        for el in ("cfgHealthRing", "cfgHealthPct", "cfgHealthCount", "cfgHealthNext"):
            self.assertIn(f'id="{el}"', st)
        # Six section tiles, each labelled, each opening (never closing) an existing accordion.
        tiles = re.findall(r'class="cfg-status-pill" id="(cfgStat\w+)" data-label="[^"]+" onclick="cfgOpenSection\(\'(\w+)\'\)"', st)
        self.assertEqual(len(tiles), 6)
        for _, acc in tiles:
            self.assertIn(f'id="{acc}"', st)
        self.assertEqual(st.count('class="cfg-pill-sub"'), 6)
        self.assertIn("window.cfgOpenSection=function(id)", self.main)
        self.assertIn("el.classList.add('open');", self.main)
        # The health panel re-renders whenever the section status dots change.
        self.assertIn("  cfgRenderHealth();\n};", self.main)

    def test_user_management_role_tiles_filter_the_list(self):
        adm = _pane(self.html, "wf-admin")
        for role in ("", "Admin", "Developer", "Viewer"):
            self.assertIn(f'data-role="{role}" onclick="adminRoleFilter(\'{role}\')"', adm)
        for el in ("adminStatTotal", "adminStatAdmins", "adminStatDevs", "adminStatViewers", "adminRoleMix", "adminRoleMixLeg"):
            self.assertIn(f'id="{el}"', adm)
        # Rows carry their role so the filter can match it; the filter combines role and search.
        self.assertIn('<tr data-role="${_esc(u.role||\'\')}"', self.main)
        self.assertIn("(!role||r.dataset.role===role)", self.main)
        self.assertIn("adminRenderMix(users);", self.main)
        # Every role the tiles use is one the Add/Edit user forms can assign.
        roles = re.search(r'id="adminNewRole".*?</select>', adm, re.S).group(0)
        for role in ("Admin", "Developer", "Viewer"):
            self.assertIn(f'value="{role}"', roles)

    def test_panes_stay_balanced(self):
        for p in PANES:
            seg = _pane(self.html, p)
            # Strip inline <style>/<script> blocks before counting tags.
            seg = re.sub(r"<(script|style)\b.*?</\1>", "", seg, flags=re.S)
            self.assertEqual(len(re.findall(r"<div\b", seg)), len(re.findall(r"</div>", seg)), p)


if __name__ == "__main__":
    unittest.main()
