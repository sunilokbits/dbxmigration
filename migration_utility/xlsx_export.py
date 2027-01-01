"""Small, shared Excel writer: a list of sheets -> .xlsx bytes.

Used by the Cost Optimisation export and by the generic page export
(Job Manager, Job Scheduler, Reports & Analytics, Migration Progress, System Health).
"""
from __future__ import annotations

import io
import re

MAX_SHEETS = 20
MAX_ROWS = 50_000
MAX_COLS = 60
MAX_CELL = 32_000          # Excel's cell limit is 32,767 characters
_BAD_SHEET = re.compile(r"[\[\]:*?/\\]")
_FORMULA = ("=", "+", "-", "@", "\t", "\r")


def safe_sheet_name(name, used: set) -> str:
    n = _BAD_SHEET.sub(" ", str(name or "Sheet")).strip()[:31] or "Sheet"
    base, i = n, 2
    while n.lower() in used:
        suffix = f" ({i})"
        n = base[:31 - len(suffix)] + suffix
        i += 1
    used.add(n.lower())
    return n


def _cell(v):
    """Numbers stay numbers; text is trimmed and never interpreted as a formula."""
    if v is None or isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return v
    if isinstance(v, (list, tuple)):
        v = ", ".join(str(x) for x in v)
    elif isinstance(v, dict):
        v = "; ".join(f"{k}: {x}" for k, x in v.items())
    s = str(v)[:MAX_CELL]
    if s.startswith(_FORMULA):
        s = "'" + s
    return s


def build_workbook(sheets: list[dict]) -> bytes:
    """``sheets``: [{"name", "headers": [...], "rows": [[...]], "money": [header, ...]}]."""
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    from openpyxl.utils import get_column_letter

    wb = Workbook()
    wb.remove(wb.active)
    head_font, head_fill = Font(bold=True, color="FFFFFF"), PatternFill("solid", fgColor="1F4E78")
    used: set = set()
    for sh in (sheets or [])[:MAX_SHEETS]:
        headers = [str(h)[:200] for h in (sh.get("headers") or [])][:MAX_COLS]
        rows = [list(r)[:MAX_COLS] if isinstance(r, (list, tuple)) else [r]
                for r in (sh.get("rows") or [])[:MAX_ROWS]]
        if not headers:
            headers = [f"Column {i + 1}" for i in range(max((len(r) for r in rows), default=1))]
        ws = wb.create_sheet(safe_sheet_name(sh.get("name"), used))
        ws.append(headers)
        for c in ws[1]:
            c.font, c.fill = head_font, head_fill
        for r in rows:
            ws.append([_cell(v) for v in r])
        money = set(sh.get("money") or [])
        for i, h in enumerate(headers, 1):
            width = max([len(h)] + [len(str(r[i - 1])) for r in rows[:500] if i - 1 < len(r) and r[i - 1] is not None])
            ws.column_dimensions[get_column_letter(i)].width = min(60, width + 2)
            if h in money:
                for col in ws.iter_cols(min_col=i, max_col=i, min_row=2):
                    for cell in col:
                        cell.number_format = '"$"#,##0.00'
        ws.freeze_panes = "A2"
    if not wb.sheetnames:
        wb.create_sheet("Empty").append(["No data"])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def safe_filename(name, default="export") -> str:
    n = re.sub(r"[^\w.-]+", "_", str(name or "")).strip("._")[:80] or default
    return n if n.lower().endswith(".xlsx") else n + ".xlsx"
