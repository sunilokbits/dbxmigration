"""Excel export of Deploy-page validation results.

The browser keeps the validation results (static checks, logic matrix, run &
compare, AI review) and posts them here; this module turns them into an .xlsx
workbook for offline analysis:

  Summary        one row per notebook: overall verdict + one column per layer
  Checks         every individual check (static, run & compare, AI issues)
  Logic          source ⇄ target logic matrix rows
  Run & compare  serverless comparison results per notebook

Nothing is recomputed: the workbook reports exactly what the page showed.
"""
from io import BytesIO

from openpyxl import Workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

MAX_OBJECTS = 1000
_MAX_CELL = 32000  # Excel's hard limit is 32,767 characters per cell

_RANK = {"fail": 3, "warn": 2, "pass": 1, "info": 0, "skip": 0}
_FILL = {
    "pass": PatternFill("solid", fgColor="D1FAE5"),
    "warn": PatternFill("solid", fgColor="FEF3C7"),
    "fail": PatternFill("solid", fgColor="FEE2E2"),
    "skip": PatternFill("solid", fgColor="F1F5F9"),
    "info": PatternFill("solid", fgColor="DBEAFE"),
}
_FONT = {
    "pass": Font(bold=True, color="047857"),
    "warn": Font(bold=True, color="B45309"),
    "fail": Font(bold=True, color="B91C1C"),
    "skip": Font(bold=True, color="64748B"),
    "info": Font(bold=True, color="1D4ED8"),
}
_HEAD_FILL = PatternFill("solid", fgColor="1A1F36")
_HEAD_FONT = Font(bold=True, color="FFFFFF")
_TITLE_FONT = Font(bold=True, size=14, color="D30E8B")
_THIN = Side(style="thin", color="E2E5EA")
_BORDER = Border(left=_THIN, right=_THIN, top=_THIN, bottom=_THIN)
_WRAP = Alignment(wrap_text=True, vertical="top")


def safe_cell(value):
    """Plain text for a cell: never a formula (CSV/Excel injection), never too long."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "Yes" if value else "No"
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, (list, tuple)):
        value = "\n".join(str(v) for v in value)
    s = str(value)
    if s[:1] in ("=", "+", "-", "@", "\t", "\r"):
        s = "'" + s
    return s[:_MAX_CELL]


def overall_status(r: dict) -> str:
    """Worst of static / run & compare / AI review — same rule as validate.js _valOverall."""
    s = (r.get("status") or "skip").lower()
    for layer in ("exec", "ai"):
        x = ((r.get(layer) or {}).get("status") or "").lower()
        if x and _RANK.get(x, 0) > _RANK.get(s, 0):
            s = x
    return s


def _status(v) -> str:
    return (v or "").lower() or "—"


def layer_status(r: dict, layer: str) -> str:
    """Status of the Run & compare / AI review layer for the export, saying why it has
    none: still queued or running, not applicable (the object writes data), or not run."""
    x = r.get(layer) or {}
    if x.get("state"):
        return "running"
    if x.get("status"):
        return _status(x.get("status"))
    ap = r.get("autopilot") or {}
    if ap.get("running"):
        return "running"
    if ap.get("queued"):
        return "queued"
    if layer == "exec" and not r.get("read_only"):
        return "n/a (writes data)"
    if layer == "exec" and (r.get("status") or "").lower() == "fail":
        return "blocked (static fail)"
    return "not run"


def source_compared(e: dict) -> str:
    """Yes when the source result was really compared, No when only Databricks ran."""
    ids = {c.get("id") for c in (e or {}).get("checks") or []}
    if ids & {"exec_count", "exec_value", "exec_cols", "exec_sums"}:
        return "Yes"
    if "exec_run" in ids:
        return "No — Databricks side only"
    return ""


def _sheet(wb, title, headers, rows, widths, status_cols=()):
    ws = wb.create_sheet(title)
    ws.append(headers)
    for c in range(1, len(headers) + 1):
        cell = ws.cell(row=1, column=c)
        cell.fill, cell.font, cell.border = _HEAD_FILL, _HEAD_FONT, _BORDER
        cell.alignment = Alignment(vertical="center")
    for row in rows:
        ws.append([safe_cell(v) for v in row])
    _style_body(ws, 2, len(headers), status_cols)
    for i, w in enumerate(widths, start=1):
        ws.column_dimensions[get_column_letter(i)].width = w
    ws.freeze_panes = "B2"
    if rows:
        ws.auto_filter.ref = f"A1:{get_column_letter(len(headers))}{len(rows) + 1}"
    return ws


def _style_body(ws, first_row, ncols, status_cols):
    for row in ws.iter_rows(min_row=first_row, max_row=ws.max_row, max_col=ncols):
        for cell in row:
            cell.alignment, cell.border = _WRAP, _BORDER
        for c in status_cols:
            cell = row[c - 1]
            key = str(cell.value or "").lower()
            if key in _FILL:
                cell.fill, cell.font = _FILL[key], _FONT[key]
                cell.value = key.upper()
                cell.alignment = Alignment(horizontal="center", vertical="top")


def _check_counts(checks):
    passed = sum(1 for c in checks if (c.get("status") or "") == "pass")
    return f"{passed} of {len(checks)}" if checks else ""


def _exec_detail(e: dict) -> str:
    if not e:
        return ""
    if e.get("reason"):
        return e["reason"]
    return "; ".join(f"{c.get('label', '')}: {c.get('detail', '')}" for c in (e.get("checks") or []))


def build_workbook(results: list, meta: dict | None = None) -> bytes:
    """Build the .xlsx bytes. `meta` may carry validated_at, catalog, schema, stale."""
    meta = meta or {}
    results = [r for r in (results or []) if isinstance(r, dict)][:MAX_OBJECTS]
    wb = Workbook()

    # ── Summary ────────────────────────────────────────────────────────────
    ws = wb.active
    ws.title = "Summary"
    counts = {"pass": 0, "warn": 0, "fail": 0}
    for r in results:
        s = overall_status(r)
        if s in counts:
            counts[s] += 1
    ws["A1"] = "Migration Studio — Notebook Validation Results"
    ws["A1"].font = _TITLE_FONT
    info = [
        ("Validated at", meta.get("validated_at") or ""),
        ("Validation target", ".".join(x for x in (meta.get("catalog"), meta.get("schema")) if x) or "(not set)"),
        ("Notebooks", len(results)),
        ("Pass / Warn / Fail", f"{counts['pass']} / {counts['warn']} / {counts['fail']}"),
    ]
    if meta.get("stale"):
        info.append(("Note", "The notebooks changed after this validation ran — re-validate before relying on it."))
    for i, (k, v) in enumerate(info, start=3):
        ws.cell(row=i, column=1, value=k).font = Font(bold=True, color="6B7385")
        ws.cell(row=i, column=2, value=safe_cell(v))
    head_row = 3 + len(info) + 1
    headers = ["Notebook", "Type", "Read-only", "Overall", "Static checks", "Checks passed",
               "Logic matched", "Run & compare", "Source compared", "Run & compare detail", "AI review",
               "AI summary", "AI issues", "Run link"]
    for c, h in enumerate(headers, start=1):
        cell = ws.cell(row=head_row, column=c, value=h)
        cell.fill, cell.font, cell.border = _HEAD_FILL, _HEAD_FONT, _BORDER
    for r in results:
        checks = r.get("checks") or []
        logic = r.get("logic") or []
        e, a = r.get("exec") or {}, r.get("ai") or {}
        logic_ok = sum(1 for x in logic if (x.get("status") or "") == "pass")
        ws.append([safe_cell(v) for v in (
            r.get("name"), (r.get("object_type") or "").replace("_", " ").upper(), bool(r.get("read_only")),
            overall_status(r), _status(r.get("status")), _check_counts(checks),
            f"{logic_ok} of {len(logic)}" if logic else "",
            layer_status(r, "exec"), source_compared(e), _exec_detail(e),
            layer_status(r, "ai"), a.get("summary") or a.get("error") or "",
            len(a.get("issues") or []) if a else "", e.get("run_url") or "",
        )])
    _style_body(ws, head_row + 1, len(headers), (4, 5, 8, 11))
    for i, w in enumerate((38, 12, 10, 11, 13, 13, 13, 16, 16, 50, 11, 60, 9, 40), start=1):
        ws.column_dimensions[get_column_letter(i)].width = w
    ws.freeze_panes = ws.cell(row=head_row + 1, column=2)
    if results:
        ws.auto_filter.ref = f"A{head_row}:{get_column_letter(len(headers))}{head_row + len(results)}"

    # ── Checks (every check row, all layers) ───────────────────────────────
    rows = []
    for r in results:
        name = r.get("name")
        for c in r.get("checks") or []:
            rows.append((name, "Static", c.get("label"), _status(c.get("status")), c.get("detail"), c.get("items") or ""))
        for c in (r.get("exec") or {}).get("checks") or []:
            rows.append((name, "Run & compare", c.get("label"), _status(c.get("status")), c.get("detail"), c.get("items") or ""))
        for i in (r.get("ai") or {}).get("issues") or []:
            sev = "fail" if (i.get("severity") or "") == "fail" else "warn"
            rows.append((name, "AI review", i.get("issue"), sev, ("Fix: " + i["fix"]) if i.get("fix") else "", ""))
    _sheet(wb, "Checks", ["Notebook", "Layer", "Check", "Status", "Detail", "Items"], rows,
           (38, 15, 34, 10, 70, 50), status_cols=(4,))

    # ── Logic matrix ───────────────────────────────────────────────────────
    rows = [(r.get("name"), x.get("dimension"), _status(x.get("status")), x.get("source"), x.get("target"), x.get("detail"))
            for r in results for x in (r.get("logic") or [])]
    _sheet(wb, "Logic", ["Notebook", "Logic", "Status", "Source (T-SQL)", "Target (PySpark)", "Detail"], rows,
           (38, 18, 10, 55, 55, 45), status_cols=(3,))

    # ── Run & compare ──────────────────────────────────────────────────────
    rows = []
    for r in results:
        e = r.get("exec")
        if not e:
            continue
        rows.append((r.get("name"), _status(e.get("status")), _exec_detail(e), e.get("run_url") or ""))
    _sheet(wb, "Run & compare", ["Notebook", "Status", "Result", "Run link"], rows, (38, 10, 90, 50), status_cols=(2,))

    buf = BytesIO()
    wb.save(buf)
    return buf.getvalue()
