"""Apply detected PII to Unity Catalog: column tags and optional column masks.

Discovery profiling flags PII columns (data_profiler._pii_tags_for_column).
This turns those findings into Unity Catalog governance on the migrated
table instead of leaving them as a note in the UI:

* every PII column gets a ``pii`` tag (the detected categories) and the
  table gets ``contains_pii = true``;
* optionally, STRING PII columns get a column mask so only members of a
  named account group see the real values (everyone else sees ``****``).

All names are backtick-quoted and all values are escaped literals.
"""
from __future__ import annotations

import re

from security import bq, dbsql_literal

_TAG_VALUE_RE = re.compile(r"^[A-Za-z0-9_ \-]{1,64}$")
_GROUP_RE = re.compile(r"^[A-Za-z0-9_ .@\-]{1,128}$")


def parse_table_fqn(fqn: str) -> tuple[str, str, str]:
    parts = [p.strip().strip("`") for p in (fqn or "").split(".")]
    if len(parts) != 3 or not all(parts):
        raise ValueError("Enter the target table as catalog.schema.table")
    return parts[0], parts[1], parts[2]


def build_statements(fqn: str, columns: list[dict], mask_group: str = "") -> tuple[list[str], list[str]]:
    """(SQL statements, notes) for tagging / masking the PII columns."""
    cat, sch, tbl = parse_table_fqn(fqn)
    table = f"{bq(cat)}.{bq(sch)}.{bq(tbl)}"
    mask_group = (mask_group or "").strip()
    if mask_group and not _GROUP_RE.match(mask_group):
        raise ValueError("Invalid group name for the column mask")

    stmts: list[str] = []
    notes: list[str] = []
    pii_cols = []
    for col in columns or []:
        name = (col.get("name") or "").strip()
        tags = [str(t.get("tag") if isinstance(t, dict) else t) for t in (col.get("pii_tags") or [])]
        tags = [t for t in tags if t and _TAG_VALUE_RE.match(t)]
        if name and tags:
            pii_cols.append((name, tags, (col.get("data_type") or "").upper()))
    if not pii_cols:
        raise ValueError("No PII columns to apply")

    stmts.append(f"ALTER TABLE {table} SET TAGS ('contains_pii' = 'true')")
    for name, tags, _ in pii_cols:
        stmts.append(f"ALTER TABLE {table} ALTER COLUMN {bq(name)} "
                     f"SET TAGS ('pii' = {dbsql_literal(','.join(tags))})")

    if mask_group:
        fn_suffix = re.sub(r"[^a-z0-9_]", "_", mask_group.lower())[:60]
        fn = f"{bq(cat)}.{bq(sch)}.{bq('ms_mask_pii_' + fn_suffix)}"
        stmts.append(
            f"CREATE FUNCTION IF NOT EXISTS {fn}(v STRING) RETURNS STRING "
            f"COMMENT 'Migration Studio PII mask: only {mask_group.replace(chr(39), '')} sees real values' "
            f"RETURN CASE WHEN is_account_group_member({dbsql_literal(mask_group)}) THEN v ELSE '****' END"
        )
        for name, _, dtype in pii_cols:
            if dtype and not dtype.startswith(("STRING", "VARCHAR", "NVARCHAR", "CHAR", "NCHAR", "TEXT")):
                notes.append(f"{name}: not masked (type {dtype}; the mask applies to text columns)")
                continue
            stmts.append(f"ALTER TABLE {table} ALTER COLUMN {bq(name)} SET MASK {fn}")
    return stmts, notes
