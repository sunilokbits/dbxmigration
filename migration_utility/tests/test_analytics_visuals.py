"""Analytics pages (Reports, Progress Tracker, Schema Comparison, Reconciliation,
Data Quality): shared look and click-to-filter wiring."""

import os
import re
import unittest

_HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PANES = ("reports", "progress", "dq", "schema", "recon")


def _read(rel):
    with open(os.path.join(_HERE, rel), encoding="utf-8-sig") as f:
        return f.read()


class TestAnalyticsWiring(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.html = _read("templates/index.html")
        cls.css = _read("static/analytics.css")
        cls.theme = _read("static/analytics-theme.js")
        cls.reports = _read("static/reports.js")

    def test_every_analytics_pane_is_scoped(self):
        for p in PANES:
            self.assertRegex(self.html, rf'<div id="pane-wf-{p}" class="tab-pane ms-analytics"')
        # Other pages keep their own look.
        self.assertNotRegex(self.html, r'id="pane-wf-(finops|jobs|audit)" class="[^"]*ms-analytics')

    def test_assets_load_in_the_right_order(self):
        sup = self.html.index("/static/supplementary.css")
        self.assertGreater(self.html.index("/static/analytics.css"), sup)
        chart = self.html.index("chart.umd.min.js")
        theme = self.html.index('<script src="/static/analytics-theme.js')
        self.assertGreater(theme, chart)
        self.assertIn("analytics-theme.js?v=1\" defer", self.html)

    def test_palette_is_defined_for_analytics_panes(self):
        # main.css's :root never applies (double-encoded BOM), so the panes define it.
        for var in ("--green-light", "--red-fg", "--amber-border", "--blue-fg", "--t1", "--surface-2"):
            self.assertRegex(self.css, rf"\.ms-analytics \{{[^}}]*{re.escape(var)}:")

    def test_theme_is_scoped_and_registered(self):
        self.assertIn("closest('.ms-analytics')", self.theme)
        self.assertIn("Chart.register(theme)", self.theme)
        self.assertIn("if(typeof Chart === 'undefined') return;", self.theme)

    def test_charts_filter_on_click(self):
        self.assertIn("function maChartFilter(chart, selectId, values, after)", self.reports)
        for call in ("maChartFilter(rptCharts.statusPie, 'rptFilterStatus'",
                     "maChartFilter(rptCharts.stageBar, 'rptFilterStage'",
                     "maChartFilter(rcStatusChart, 'rcFilterStatus', ['PASS','WARN','FAIL']",
                     "maChartFilter(scDiffTypeChart, 'scFilterType'"):
            self.assertIn(call, self.reports)
        # Every <select> the charts drive exists on the page.
        for sel in ("rptFilterStatus", "rptFilterStage", "rcFilterStatus", "scFilterType"):
            self.assertIn(f'id="{sel}"', self.html)
        self.assertIn('<option value="dlt_bronze_silver">SDP Bronze+Silver</option>', self.html)

    def test_report_kpis_are_clickable_with_subtitles(self):
        for st in ("success", "failed", "running"):
            self.assertIn(f'data-st="{st}" onclick="rptKpiFilter(\'{st}\')"', self.html)
        for sub in ("rptKpiTotalSub", "rptKpiSuccessSub", "rptKpiFailedSub", "rptKpiRateSub", "rptKpiRunningSub"):
            self.assertIn(f'id="{sub}"', self.html)
            self.assertIn(f"'{sub}'", self.reports)

    def test_panes_stay_balanced(self):
        for p in PANES:
            a = self.html.index(f'<div id="pane-wf-{p}"')
            m = re.search(r'\n    <div id="pane-wf-|\n    <!-- ═+', self.html[a + 10:])
            seg = self.html[a:a + 10 + m.start()]
            self.assertEqual(len(re.findall(r"<div\b", seg)), len(re.findall(r"</div>", seg)), p)


if __name__ == "__main__":
    unittest.main()
