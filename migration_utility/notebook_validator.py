"""Pre-deploy validation of converted PySpark notebooks against their source SQL.

Used by the Deploy Notebooks page's **Validate** button. Three layers, cheapest
first; each one only runs when the previous one gives it something to check:

1. Static (always, no network): the notebook compiles, every proc parameter
   is handled, every source table is read, SQL table aliases the converter
   carried over (``F.col("e.Id")``) are actually defined on a DataFrame, no
   T-SQL-only syntax is left inside Spark SQL strings, no undefined Python
   names, and source writes (INSERT/UPDATE/MERGE...) are not silently lost.
2. Catalog (SQL warehouse, read-only metadata): the tables the notebook reads
   exist in the chosen target ``catalog.schema`` and carry the columns the
   source query selects.
3. Execution (opt-in): the source query runs on the source database inside a
   transaction that is always rolled back, and the converted notebook runs as
   a one-time serverless job through a harness that only computes
   COUNT(*) / column list / SUM of numeric columns — the same
   PASS/WARN/FAIL rules the per-table reconciliation task uses. Only objects
   that the static layer proves read-only on both sides are executed.

This module is pure Python (no Flask) so it can be unit-tested offline; the
Flask routes live in ``routes/validate.py``.
"""
from __future__ import annotations

import ast
import base64

import sql_dialects
import builtins
import json
import re

PASS, WARN, FAIL, SKIP, INFO = "pass", "warn", "fail", "skip", "info"
_RANK = {FAIL: 3, WARN: 2, PASS: 1, INFO: 0, SKIP: 0}

# Names a Databricks notebook gets for free (no import needed).
_NOTEBOOK_GLOBALS = {
    "spark", "dbutils", "display", "displayHTML", "sc", "sqlContext",
    "getArgument", "table", "sql", "udf", "__file__",
}
_BUILTINS = set(dir(builtins))

_SQL_KEYWORDS = {
    "select", "from", "where", "join", "inner", "left", "right", "full", "outer",
    "cross", "on", "and", "or", "not", "group", "order", "by", "having", "as",
    "with", "union", "all", "into", "values", "set", "top", "distinct", "case",
    "when", "then", "else", "end", "is", "null", "in", "exists", "between",
    "like", "apply", "pivot", "unpivot", "nolock", "option", "for", "output",
    "update", "delete", "insert", "merge", "using", "matched", "begin", "if",
}

_WRITE_SQL = re.compile(
    r"^\s*(INSERT|UPDATE|DELETE|MERGE|TRUNCATE|DROP|CREATE|ALTER|REPLACE|COPY|"
    r"OPTIMIZE|VACUUM|GRANT|REVOKE|RESTORE)\b", re.I)

# T-SQL constructs Spark SQL does not understand. Only searched inside Python
# string literals (where SQL passed to spark.sql / F.expr / filter lives), so
# comments and docstrings that merely mention them never trigger.
_TSQL_LEFTOVERS = [
    (re.compile(r"(?<![\w@])@@\w+"), "T-SQL system variable"),
    (re.compile(r"(?<![\w@.])@[A-Za-z_]\w*"), "T-SQL @variable / parameter"),
    (re.compile(r"\bGETDATE\s*\(", re.I), "GETDATE() (use current_timestamp())"),
    (re.compile(r"\bGETUTCDATE\s*\(", re.I), "GETUTCDATE() (use current_timestamp())"),
    (re.compile(r"\bISNULL\s*\([^()]*,", re.I), "two-argument ISNULL (use coalesce)"),
    (re.compile(r"\bLEN\s*\(", re.I), "LEN() (use length())"),
    (re.compile(r"\bCHARINDEX\s*\(", re.I), "CHARINDEX() (use instr/locate)"),
    (re.compile(r"\bNEWID\s*\(", re.I), "NEWID() (use uuid())"),
    (re.compile(r"\bSCOPE_IDENTITY\s*\(", re.I), "SCOPE_IDENTITY()"),
    (re.compile(r"\bSELECT\s+TOP\s*\(?\s*\d+", re.I), "SELECT TOP n (use LIMIT)"),
    (re.compile(r"\bNOLOCK\b", re.I), "NOLOCK table hint"),
    (re.compile(r"\b(?:CROSS|OUTER)\s+APPLY\b", re.I), "CROSS/OUTER APPLY"),
    (re.compile(r"\bBEGIN\s+TRAN", re.I), "explicit transaction"),
    (re.compile(r"\bRAISERROR\b", re.I), "RAISERROR"),
    (re.compile(r"\bEXEC(?:UTE)?\s+[\w\[]", re.I), "EXEC of another procedure"),
    (re.compile(r"\[\w+\]\.\[?\w+"), "[bracketed] identifiers"),
    (re.compile(r"(?:FROM|JOIN|INTO)\s+#\w+", re.I), "#temp table"),
]

_CREATE_OBJ = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP(?:ORARY)?\s+)?(VIEW|TABLE|MATERIALIZED\s+VIEW)\s+"
    r"(?:IF\s+NOT\s+EXISTS\s+)?([`\w\.\{\}]+)", re.I)
# Statements that only register logic (temp views, functions, caches) — not data changes.
_LOGIC_DDL = re.compile(
    r"^\s*(?:CREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:GLOBAL\s+)?TEMP(?:ORARY)?\s+)(VIEW)|"
    r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP(?:ORARY)?\s+)?(FUNCTION)|"
    r"(DROP)\s+(?:TEMPORARY\s+)?(?:VIEW|FUNCTION)|(CACHE|UNCACHE)\s+(?:LAZY\s+)?TABLE)\s*"
    r"(?:IF\s+(?:NOT\s+)?EXISTS\s+)?([`\w\.\{\}]+)?", re.I)

_TODO = re.compile(r"\b(TODO|FIXME|MANUAL(?:\s+|_)REVIEW|NOT\s+SUPPORTED|UNSUPPORTED)\b", re.I)

_NUMERIC_SPARK = re.compile(r"^(tinyint|smallint|int|bigint|float|double|decimal.*|long|short|byte)$", re.I)


# ═══════════════════════════════════════════════════════════════════════════
# Source SQL analysis
# ═══════════════════════════════════════════════════════════════════════════

def _strip_sql_comments(sql: str) -> str:
    sql = re.sub(r"/\*.*?\*/", " ", sql or "", flags=re.S)
    return re.sub(r"--[^\n]*", " ", sql)


def _clean_ident(name: str) -> str:
    return re.sub(r"[\[\]`\"]", "", name or "").strip()


def _last_part(name: str) -> str:
    return _clean_ident(name).split(".")[-1]


def _norm(name: str) -> str:
    """Case/underscore-insensitive key: StartDate == start_date == STARTDATE."""
    return re.sub(r"[\W_]", "", (name or "").lower())


def _split_top_level(text: str, sep: str = ",") -> list[str]:
    out, depth, cur, quote = [], 0, [], None
    for ch in text:
        if quote:
            cur.append(ch)
            if ch == quote:
                quote = None
            continue
        if ch in ("'", '"'):
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == sep and depth == 0:
            out.append("".join(cur))
            cur = []
        else:
            cur.append(ch)
    if "".join(cur).strip():
        out.append("".join(cur))
    return out


DIALECT_LABEL = dict(sql_dialects.LABEL)


def detect_dialect(sql: str, source_type: str = "") -> str:
    """Source dialect (sqlglot name: tsql, snowflake, redshift, postgres, oracle, mysql,
    teradata, bigquery). The configured source type wins; otherwise the SQL is scored."""
    return sql_dialects.detect(sql, source_type, strip=_strip_sql_comments)


def _balanced(text: str, start: int) -> tuple[str, int]:
    """Contents of the parenthesis group opening at text[start] and the index after it."""
    depth = 0
    for i in range(start, len(text)):
        if text[i] == "(":
            depth += 1
        elif text[i] == ")":
            depth -= 1
            if depth == 0:
                return text[start + 1:i], i + 1
    return text[start + 1:], len(text)


# Snowflake keywords / functions that are written in capitals but are not parameters.
_SF_WORDS = {
    "SELECT", "FROM", "WHERE", "AND", "OR", "NOT", "NULL", "IS", "IN", "AS", "CASE", "WHEN", "THEN",
    "ELSE", "END", "BETWEEN", "LIKE", "ILIKE", "TRUE", "FALSE", "JOIN", "ON", "LEFT", "RIGHT", "INNER",
    "OUTER", "FULL", "CROSS", "GROUP", "BY", "ORDER", "HAVING", "WITH", "UNION", "ALL", "DISTINCT",
    "LIMIT", "OVER", "PARTITION", "ROWS", "RANGE", "UNBOUNDED", "PRECEDING", "FOLLOWING", "CURRENT",
    "ROW", "ASC", "DESC", "DAY", "MONTH", "YEAR", "WEEK", "HOUR", "MINUTE", "SECOND", "QUARTER",
    "FLOAT", "NUMBER", "VARCHAR", "STRING", "DATE", "TIMESTAMP", "INTEGER", "INT", "BOOLEAN", "QUALIFY",
    "EXISTS", "ANY", "SOME", "INTERVAL", "TABLE", "LATERAL", "USING", "NULLS", "FIRST", "LAST",
}


def _infer_snowflake_params(body: str, otype: str, declared: set) -> list[dict]:
    """Parameters of a Snowflake object loaded without its CREATE header (body only).
    Procedures bind them as :NAME; functions use bare upper-case names."""
    found = []
    for m in re.finditer(r"(?<![:\w]):([A-Za-z_]\w*)", body):
        nm = m.group(1)
        if nm.lower() not in declared and nm not in found:
            found.append(nm)
    if otype == "udf":
        masked = re.sub(r"'(?:[^']|'')*'", "''", body)
        qualified = {m.group(1).lower() for m in re.finditer(r"\.([A-Za-z_]\w*)", masked)}
        for m in re.finditer(r"(?<![\w.:'])([A-Z][A-Z0-9_]{1,})\b(?!\s*\()(?!\s*\.)", masked):
            nm = m.group(1)
            if (nm in _SF_WORDS or nm.lower() in declared or nm.lower() in qualified
                    or re.search(rf"\b(?:FROM|JOIN)\s+(?:\w+\.)*{nm}\b", masked) or nm in found):
                continue
            # A real column would usually also appear in lower case somewhere; parameters do not.
            if re.search(rf"\b{nm.lower()}\b", masked):
                continue
            found.append(nm)
    return [{"name": n, "type": "", "default": None, "output": False, "inferred": True} for n in found]


_PARAM_MODE = re.compile(r"^\s*(?:IN\s+OUT|INOUT|IN|OUT|VARIADIC|NOCOPY)\s+", re.I)
_TYPE_WORD = re.compile(
    r"^(?:int\w*|bigint|smallint|tinyint|byteint|integer|numeric|number|decimal|dec|float\d*|real|double|money|bit|"
    r"bool\w*|char\w*|varchar\w*|nvarchar\w*|nchar|text|string|date|datetime\w*|time\w*|interval|json\w*|uuid|"
    r"bytea|binary|varbinary|blob|clob|nclob|variant|object|array|geography|geometry|refcursor|record|super|long|raw|"
    r"rowid|pls_integer|binary_\w+|anyelement|regclass|struct|int64|float64|bignumeric|bytes)\b", re.I)


def _parse_param(chunk: str, idx: int) -> dict | None:
    """One parameter in any dialect: T-SQL-free forms `name type [DEFAULT v]`,
    `[IN|OUT|INOUT] name type`, Oracle `name IN OUT type := v`, unnamed `type` ($n)."""
    text = chunk.strip()
    if not text:
        return None
    output = bool(re.match(r"^\s*(?:IN\s+OUT|INOUT|OUT)\b", text, re.I))
    text = _PARAM_MODE.sub("", text)
    default = None
    dm = re.search(r"\s+(?:DEFAULT\b|:=|=)\s*(.+)$", text, re.I | re.S)
    if dm:
        default, text = dm.group(1).strip(), text[:dm.start()]
    toks = text.split(None, 1)
    unnamed = len(toks) == 1 or (_TYPE_WORD.match(toks[0]) and re.match(
        r"^(?:precision|varying|with(?:out)?\b|\(|unsigned)", toks[1], re.I))
    if unnamed:
        return {"name": f"arg{idx}", "type": text.strip().upper(), "default": default, "output": output,
                "positional": True}
    name, rest = toks[0].strip('"`[]'), toks[1]
    if re.match(r"^\s*(?:IN\s+OUT|INOUT|OUT)\b", rest, re.I):
        output = True
    rest = _PARAM_MODE.sub("", rest)
    return {"name": name, "type": rest.strip().upper(), "default": default, "output": output}


def _parse_header(clean: str, otype: str, dialect: str = "snowflake") -> dict | None:
    """CREATE PROCEDURE / FUNCTION / VIEW header + body for every non-T-SQL dialect
    (Snowflake, Redshift / PostgreSQL, Oracle, MySQL, Teradata, BigQuery)."""
    head = re.search(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:DEFINER\s*=\s*\S+\s+)?"
                     r"(?:SECURE\s+|TEMP(?:ORARY)?\s+|MATERIALIZED\s+|FORCE\s+|EDITIONABLE\s+|NONEDITIONABLE\s+|"
                     r"RECURSIVE\s+|MULTISET\s+)*"
                     r"(PROCEDURE|FUNCTION|VIEW|MACRO)\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w\.\"$`\[\]-]+)", clean, re.I)
    if not head:
        return None
    kind = head.group(1).upper()
    pos, params, out_cols, returns_table = head.end(), [], [], False
    rest = clean[pos:]
    lead = len(rest) - len(rest.lstrip())
    if rest.lstrip().startswith("("):
        plist, end = _balanced(clean, pos + lead)
        pos = end
        if kind != "VIEW":
            for i, chunk in enumerate(_split_top_level(plist), start=1):
                pm = _parse_param(chunk, i)
                if pm:
                    params.append(pm)
    rm = re.match(r"\s*(?:COPY\s+GRANTS\s+)?(RETURNS?)\s+", clean[pos:], re.I)
    if rm:
        rpos = pos + rm.end()
        tm = re.match(r"(?:TABLE|SETOF\s+TABLE)\s*(?=\()", clean[rpos:], re.I)
        if tm:
            returns_table = True
            cols, after = _balanced(clean, rpos + tm.end())
            out_cols = [re.match(r"\s*[\"`]?(\w+)", c).group(1) for c in _split_top_level(cols)
                        if re.match(r"\s*[\"`]?\w+", c)]
            pos = after
        elif re.match(r"SETOF\b", clean[rpos:], re.I):
            returns_table = True
    if kind == "FUNCTION" and dialect == "oracle" and re.search(r"\bPIPELINED\b", clean[pos:pos + 600], re.I):
        returns_table = True                  # Oracle pipelined table function: SELECT * FROM TABLE(f(...))
    body = None
    dq = re.search(r"\$(\w*)\$(.*)\$\1\$", clean[pos:], re.S)
    if dq:
        body = dq.group(2)
    elif kind == "VIEW":
        am = re.search(r"\bAS\b", clean[pos:], re.I)
        body = clean[pos + am.end():] if am else clean[pos:]
    else:
        am = re.search(r"\b(AS|IS)\b", clean[pos:], re.I)
        bm = re.search(r"\bBEGIN\b", clean[pos:], re.I)
        if am and (not bm or am.start() < bm.start()):
            body = clean[pos + am.end():].strip()
            quoted = re.match(r"^'((?:[^']|'')*)'", body, re.S)
            if quoted:
                body = quoted.group(1).replace("''", "'")
            elif dialect == "oracle" and not re.match(r"\s*BEGIN\b", body, re.I):
                body = "DECLARE " + body                      # PL/SQL: declarations sit before BEGIN
        elif bm:
            body = clean[pos + bm.start():]
        else:
            rt = re.search(r"\bRETURN\b", clean[pos:], re.I)
            body = clean[pos + rt.start():] if rt else clean[pos:]
    body = re.sub(r"(?is)\bEND\s*(?:\w+)?\s*;?\s*/?\s*$", "END;", body.strip()) if re.search(r"\bBEGIN\b", body, re.I) \
        else body.strip().rstrip("/").strip()
    if kind == "FUNCTION" and dialect == "bigquery" and body.startswith("(") and body.endswith(")"):
        body = body[1:-1]
    # positional parameters ($1, $2) -> their names, so the body reads like the others
    if any(p.get("positional") for p in params):
        body = re.sub(r"(?<![\w$])\$(\d+)\b",
                      lambda m: params[int(m.group(1)) - 1]["name"] if int(m.group(1)) <= len(params) else m.group(0),
                      body)
    return {"name": _clean_ident(head.group(2).replace("`", "")), "params": params, "body": body,
            "output_columns": out_cols, "returns_table": returns_table, "kind": kind}


def _parse_snowflake_header(clean: str, otype: str) -> dict | None:
    return _parse_header(clean, otype, "snowflake")


def _declared_vars(body: str) -> set:
    """Procedural variables: DECLARE sections (Snowflake / PL/pgSQL / PL/SQL), DECLARE x (MySQL,
    Teradata, BigQuery), LET, loop variables, := targets and cursors."""
    names = set()
    dm = re.search(r"\bDECLARE\b(.*?)\bBEGIN\b", body, re.I | re.S)
    if dm:
        for ln in re.split(r";", dm.group(1)):
            m = re.match(r"\s*(?:CURSOR\s+)?(\w+)\s+", ln, re.I)
            if m:
                names.add(m.group(1).lower())
    names |= {m.group(1).lower() for m in re.finditer(r"\bDECLARE\s+(\w+)\b(?!\s+(?:CONTINUE|EXIT|UNDO)\b)", body, re.I)}
    names |= {m.group(1).lower() for m in re.finditer(r"\bLET\s+(\w+)", body, re.I)}
    names |= {m.group(1).lower() for m in re.finditer(r"\bFOR\s+(\w+)\s+IN\b", body, re.I)}
    names |= {m.group(1).lower() for m in re.finditer(r"(?<![:\w])(\w+)\s*:=", body)}
    names |= {m.group(1).lower() for m in re.finditer(r"\bCURSOR\s+(\w+)", body, re.I)}
    names |= {m.group(1).lower() for m in re.finditer(r"\bSET\s+@?(\w+)\s*=", body, re.I)}
    return names - {"begin", "end", "exception"}


_declared_snowflake_vars = _declared_vars


def parse_source_sql(sql: str, object_type: str = "", dialect: str = "") -> dict:
    """Extract what validation needs from a T-SQL or Snowflake proc/view/function."""
    clean = _strip_sql_comments(sql)
    dialect = dialect or detect_dialect(sql)
    otype = (object_type or "").lower()
    if not otype:
        m = re.search(r"\bCREATE\s+(?:OR\s+(?:ALTER|REPLACE)\s+)?(?:SECURE\s+)?(PROC(?:EDURE)?|VIEW|FUNCTION)\b", clean, re.I)
        otype = {"proc": "stored_procedure", "procedure": "stored_procedure",
                 "view": "view", "function": "udf"}.get((m.group(1) if m else "").lower(), "stored_procedure")
    if dialect == "tsql":
        return _parse_tsql(clean, otype)
    return _parse_procedural(clean, otype, dialect)


_INTO_VARS = re.compile(r"\bINTO\s+(?:STRICT\s+)?:?\w+(?:\s*,\s*:?\w+)*\s*(?=\bFROM\b|;|$)", re.I)


def _parse_procedural(clean: str, otype: str, dialect: str) -> dict:
    """Snowflake, Redshift / PostgreSQL, Oracle, MySQL, Teradata, BigQuery objects."""
    hdr = _parse_header(clean, otype, dialect)
    body = hdr["body"] if hdr else clean
    declared = _declared_vars(body)
    params = hdr["params"] if hdr else []
    if not hdr and otype != "view" and dialect == "snowflake":
        params = _infer_snowflake_params(body, otype, declared)
    pkeys = {p["name"].lower() for p in params}
    # SELECT ... INTO v assigns variables outside T-SQL — it does not create a table
    scan = _INTO_VARS.sub(" ", body)
    res = _parse_tsql(scan, otype, header=False)
    temp = {m.group(1).split(".")[-1].strip('"`').lower() for m in re.finditer(
        r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:LOCAL\s+|GLOBAL\s+|MULTISET\s+)?(?:TEMP(?:ORARY)?|VOLATILE)\s+TABLE\s+"
        r"(?:IF\s+NOT\s+EXISTS\s+)?([\w\.\"`]+)", body, re.I)}
    res["tables"] = [t for t in res["tables"] if t.split(".")[-1].lower() not in temp | pkeys | declared]
    writes = [w for w in res["writes"] if w["table"].split(".")[-1].lower() not in temp | declared]
    for m in re.finditer(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TRANSIENT\s+|MULTISET\s+|SET\s+)?TABLE\s+"
                         r"(?:IF\s+NOT\s+EXISTS\s+)?([\w\.\"`]+)", body, re.I):
        writes.append({"op": "CREATE", "table": _clean_ident(m.group(1).replace("`", ""))})
    res["writes"] = writes
    res["calls_other_procs"] = bool(re.search(r"\b(?:CALL|PERFORM|EXEC(?:UTE)?\s+PROCEDURE)\s+[\w\.\"]+\s*\(", body, re.I))
    res["dynamic_sql"] = bool(re.search(
        r"\bEXECUTE\s+IMMEDIATE\b|\bIDENTIFIER\s*\(|\bEXECUTE\s+(?:format\s*\(|'|\w+\s*(?:USING\b|;))|"
        r"\bPREPARE\s+\w+\s+FROM\b|\bDBMS_SQL\b|\bsp_executesql\b", body, re.I))
    res["read_only"] = not res["writes"] and not res["calls_other_procs"] and not res["dynamic_sql"]
    res["params"] = params
    res["object_name"] = hdr["name"] if hdr else ""
    if hdr and hdr["output_columns"]:
        res["output_columns"] = hdr["output_columns"]
    res["returns_table"] = bool(hdr and hdr["returns_table"]) or otype == "view"
    res["has_header"] = bool(hdr)
    res["source_kind"] = (hdr or {}).get("kind", "")
    res["dialect"] = dialect
    return res


def _parse_snowflake(clean: str, otype: str) -> dict:
    return _parse_procedural(clean, otype, "snowflake")


def _parse_tsql(clean: str, otype: str, header: bool = True) -> dict:
    # ── header: name + parameters ─────────────────────────────────────────
    params = []
    head = re.search(
        r"\bCREATE\s+(?:OR\s+(?:ALTER|REPLACE)\s+)?(?:PROC(?:EDURE)?|FUNCTION|VIEW)\s+([\w\.\[\]\"]+)\s*(.*?)\bAS\b",
        clean, re.I | re.S) if header else None
    obj_name = _clean_ident(head.group(1)) if head else ""
    if head and otype != "view":
        plist = head.group(2).strip()
        plist = re.sub(r"(?is)\bRETURNS\b.*$", "", plist).strip()
        if plist.startswith("(") and plist.endswith(")"):
            plist = plist[1:-1]
        for chunk in _split_top_level(plist):
            pm = re.match(r"\s*@(\w+)\s+([\w]+(?:\s*\([^)]*\))?)\s*(?:=\s*(.+?))?\s*(OUT(?:PUT)?|READONLY)?\s*$",
                          chunk, re.I | re.S)
            if pm:
                default = pm.group(3).strip() if pm.group(3) else None
                params.append({"name": pm.group(1), "type": pm.group(2).upper(),
                               "default": default, "output": bool(pm.group(4) and pm.group(4).upper().startswith("OUT"))})

    body = clean[head.end():] if head else clean

    # ── CTE names, temp tables, table variables ───────────────────────────
    ctes = {m.group(1).lower() for m in re.finditer(r"(?:\bWITH|,)\s*(\w+)\s*(?:\([^)]*\))?\s+AS\s*\(", body, re.I)}
    table_vars = {m.group(1).lower() for m in re.finditer(r"\bDECLARE\s+@(\w+)\s+TABLE\b", body, re.I)}
    cursors = {m.group(1).lower() for m in re.finditer(r"\bDECLARE\s+(\w+)\s+(?:INSENSITIVE\s+|SCROLL\s+)?CURSOR\b", body, re.I)}
    # Aliases of temp tables / table variables / CTEs: UPDATE l ... FROM #Landing l
    temp_aliases = set()

    # ── base tables + aliases ─────────────────────────────────────────────
    tables, aliases = [], {}
    ref_rx = re.compile(
        r"\b(FROM|JOIN|INTO|UPDATE|MERGE(?:\s+INTO)?|USING)\s+((?:\[?[\w#@]+\]?\.){0,3}\[?[#@]?\w+\]?)"
        r"(?:\s+(?:AS\s+)?(\[?\w+\]?))?", re.I)
    for m in ref_rx.finditer(body):
        raw = m.group(2)
        nm = _clean_ident(raw)
        short = nm.split(".")[-1]
        al = _clean_ident(m.group(3) or "")
        if not short or short.lower() in _SQL_KEYWORDS or raw.startswith("("):
            continue
        if short.startswith(("#", "@")) or short.lower() in ctes or short.lower() in table_vars:
            if al and al.lower() not in _SQL_KEYWORDS:
                temp_aliases.add(al.lower())
            continue
        if short.lower() in cursors or re.search(r"FETCH\s+(?:NEXT\s+|PRIOR\s+|FIRST\s+|LAST\s+)?$",
                                                    body[max(0, m.start() - 20):m.start()], re.I):
            continue
        # FROM with a function call (FROM dbo.fn(@x)) or a derived table.
        after = body[m.end(2):m.end(2) + 2].lstrip()
        if after.startswith("("):
            continue
        # Dynamic SQL fragment: 'FROM dbo.' + @TableName
        if body[m.end(2):m.end(2) + 1] in (".", "'", "+"):
            continue
        if nm not in tables:
            tables.append(nm)
        if al and al.lower() not in _SQL_KEYWORDS:
            aliases[al.lower()] = nm
    # "UPDATE e SET ..." / "DELETE l FROM ..." name an alias, not a table.
    tables = [t for t in tables if "." in t or (t.lower() not in aliases and t.lower() not in temp_aliases)]

    # ── writes against real (non-temp) tables ─────────────────────────────
    writes = []
    for m in re.finditer(
            r"\b(INSERT\s+(?:INTO\s+)?|UPDATE\s+|DELETE\s+(?:FROM\s+)?|MERGE\s+(?:INTO\s+)?|TRUNCATE\s+TABLE\s+|DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?)"
            r"((?:\[?\w+\]?\.){0,3}\[?[#@]?\w+\]?)", body, re.I):
        tgt = _clean_ident(m.group(2))
        short = tgt.split(".")[-1]
        if short.upper() in ("SET", "FROM", "TOP"):        # MERGE ... THEN UPDATE SET / DELETE FROM x
            continue
        if short.startswith(("#", "@")) or short.lower() in ctes or short.lower() in table_vars \
                or short.lower() in temp_aliases:
            continue
        if short.lower() in aliases:     # UPDATE e SET ... FROM Employees e
            tgt = aliases[short.lower()]
        kind = m.group(1).split()[0].upper()
        writes.append({"op": kind, "table": tgt})
    calls_other = bool(re.search(r"\bEXEC(?:UTE)?\s+(?!sp_executesql\b)[\w\[\]\.]+", body, re.I))
    dynamic_sql = bool(re.search(r"\bsp_executesql\b|\bEXEC(?:UTE)?\s*\(", body, re.I))

    return {
        "object_name": obj_name,
        "object_type": otype,
        "params": params,
        "tables": tables,
        "aliases": aliases,
        "ctes": sorted(ctes),
        "writes": writes,
        "calls_other_procs": calls_other,
        "dynamic_sql": dynamic_sql,
        "output_columns": _final_select_columns(body),
        "read_only": not writes and not calls_other and not dynamic_sql,
        "returns_table": otype == "view" or bool(re.search(r"\bRETURNS\s+(?:@\w+\s+)?TABLE\b", clean, re.I)),
        "has_header": bool(head),
        "dialect": "tsql",
    }


def _final_select_columns(body: str) -> list[str]:
    """Output column names of the last top-level SELECT that returns rows
    (not SELECT ... INTO, not variable assignment). [] when unknown / SELECT *."""
    candidates = []
    for m in re.finditer(r"\bSELECT\b", body, re.I):
        depth = body[:m.start()].count("(") - body[:m.start()].count(")")
        if depth == 0:
            candidates.append(m.start())
    for start in reversed(candidates):
        seg = body[start + 6:]
        fm = None
        depth = 0
        for i in range(len(seg)):
            ch = seg[i]
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            elif depth == 0 and re.match(r"\bFROM\b", seg[i:i + 5], re.I) and (i == 0 or not seg[i - 1].isalnum()):
                fm = i
                break
        select_list = seg[:fm] if fm is not None else seg.split(";")[0]
        if re.search(r"\bINTO\b", select_list, re.I):
            continue
        select_list = re.sub(r"(?i)^\s*(DISTINCT\s+)?(TOP\s*\(?\s*\d+\s*\)?\s*(PERCENT\s+)?)?", "", select_list)
        cols = []
        for item in _split_top_level(select_list):
            item = item.strip()
            if not item:
                continue
            if re.match(r"^@\w+\s*=", item):        # SELECT @x = ... assignment
                cols = None
                break
            if item == "*" or item.endswith(".*"):
                return []
            am = re.search(r"(?i)\bAS\s+(\[[^\]]+\]|\"[^\"]+\"|'[^']+'|\w+)\s*$", item)
            if am:
                cols.append(_clean_ident(am.group(1)).strip("'"))
                continue
            eq = re.match(r"^(\[?\w+\]?)\s*=(?!=)", item)
            if eq:
                cols.append(_clean_ident(eq.group(1)))
                continue
            trail = re.search(r"\)\s+(\[?\w+\]?)\s*$", item) or re.search(r"[\w\]\)'\"]\s+(\[?\w+\]?)\s*$", item)
            if trail and trail.group(1).lower() not in _SQL_KEYWORDS:
                cols.append(_clean_ident(trail.group(1)))
                continue
            plain = re.match(r"^(?:\[?\w+\]?\.)*\[?(\w+)\]?$", item)
            if plain:
                cols.append(plain.group(1))
        if cols is None:
            continue
        return cols
    return []


# ═══════════════════════════════════════════════════════════════════════════
# PySpark analysis
# ═══════════════════════════════════════════════════════════════════════════

def _strip_magics(code: str) -> str:
    """Databricks %magic lines are not Python; blank them so line numbers hold."""
    return "\n".join("" if ln.lstrip().startswith("%") else ln for ln in (code or "").splitlines())


class _Names(ast.NodeVisitor):
    def __init__(self):
        self.bound, self.loaded = set(), {}

    def _bind_target(self, t):
        for n in ast.walk(t):
            if isinstance(n, ast.Name):
                self.bound.add(n.id)

    def visit_Name(self, n):
        if isinstance(n.ctx, ast.Load):
            self.loaded.setdefault(n.id, n.lineno)
        else:
            self.bound.add(n.id)

    def visit_Import(self, n):
        for a in n.names:
            self.bound.add((a.asname or a.name).split(".")[0])

    visit_ImportFrom = visit_Import

    def visit_FunctionDef(self, n):
        self.bound.add(n.name)
        a = n.args
        for arg in a.posonlyargs + a.args + a.kwonlyargs:
            self.bound.add(arg.arg)
        if a.vararg:
            self.bound.add(a.vararg.arg)
        if a.kwarg:
            self.bound.add(a.kwarg.arg)
        self.generic_visit(n)

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_Lambda(self, n):
        a = n.args
        for arg in a.posonlyargs + a.args + a.kwonlyargs:
            self.bound.add(arg.arg)
        self.generic_visit(n)

    def visit_ClassDef(self, n):
        self.bound.add(n.name)
        self.generic_visit(n)

    def visit_ExceptHandler(self, n):
        if n.name:
            self.bound.add(n.name)
        self.generic_visit(n)

    def visit_Global(self, n):
        self.bound.update(n.names)


def text_of(node, svars: dict | None = None):
    """Text of a string expression: "..." / f"..." (expressions become "{}"
    unless they name a known string variable) / a known string variable /
    "a" + "b".  None when it is not a string."""
    if isinstance(node, ast.Constant):
        return node.value if isinstance(node.value, str) else None
    if isinstance(node, ast.JoinedStr):
        parts = []
        for v in node.values:
            if isinstance(v, ast.Constant):
                parts.append(str(v.value))
            elif svars and isinstance(v, ast.FormattedValue) and isinstance(v.value, ast.Name) \
                    and v.value.id in svars:
                parts.append(svars[v.value.id])
            else:
                parts.append("{}")
        return "".join(parts)
    if isinstance(node, ast.Name) and svars and node.id in svars:
        return svars[node.id]
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        a, b = text_of(node.left, svars), text_of(node.right, svars)
        if a is not None and b is not None:
            return a + b
    return None


def string_vars(tree) -> dict:
    """{name: text} for `name = "..."` / f"..." assignments, so that
    spark.sql(view_sql) is read like spark.sql("...")."""
    out = {}
    for n in ast.walk(tree):
        if isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name):
            txt = text_of(n.value, out)
            if txt is not None and txt.strip():
                out[n.targets[0].id] = txt
    return out


def _string_literals(tree) -> list[str]:
    """Every string in the tree; an f-string counts once (its literal parts
    are not repeated as separate strings)."""
    out, inner = [], set()
    for n in ast.walk(tree):
        if isinstance(n, ast.JoinedStr):
            inner.update(id(v) for v in n.values)
            out.append(text_of(n))
        elif isinstance(n, ast.Constant) and isinstance(n.value, str) and id(n) not in inner:
            out.append(n.value)
    return out


def _docstring_ids(tree) -> set:
    ids = set()
    for n in ast.walk(tree):
        if isinstance(n, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and n.body:
            first = n.body[0]
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
                ids.add(id(first.value))
    return ids


def analyze_pyspark(code: str, helper_code: str = "") -> dict:
    src = _strip_magics(code)
    res = {"syntax_ok": True, "syntax_error": "", "strings": [], "sql_strings": [],
           "tables": [], "widgets": {}, "df_aliases": set(), "undefined": [],
           "writes": [], "reads_data": False, "temp_views": [], "created": [],
           "sql_args": set()}
    try:
        tree = ast.parse(src)
        compile(tree, "<notebook>", "exec")
    except SyntaxError as e:
        res["syntax_ok"] = False
        res["syntax_error"] = f"line {e.lineno}: {e.msg}" + (f" → {e.text.strip()}" if e.text else "")
        return res

    doc_ids = _docstring_ids(tree)
    svars = string_vars(tree)
    strings, inner = [], set()
    for n in ast.walk(tree):
        if id(n) in doc_ids:
            continue
        if isinstance(n, ast.JoinedStr):
            # literal parts of an f-string are Constants too: count the
            # f-string once, as a whole, not each fragment on its own.
            inner.update(id(v) for v in n.values)
            strings.append(text_of(n, svars))
        elif isinstance(n, ast.Constant) and isinstance(n.value, str) and id(n) not in inner:
            strings.append(n.value)
    res["strings"] = [s for s in dict.fromkeys(strings) if s.strip()]

    for n in ast.walk(tree):
        if not isinstance(n, ast.Call):
            continue
        fn = n.func
        attr = fn.attr if isinstance(fn, ast.Attribute) else (fn.id if isinstance(fn, ast.Name) else "")
        first = n.args[0] if n.args else None
        first_txt = text_of(first, svars) if first is not None else None

        if attr in ("forName", "forPath") and len(n.args) > 1:
            txt = text_of(n.args[1], svars)
            if txt and attr == "forName":
                res["tables"].append(txt)
            res["reads_data"] = True
        elif attr in ("table", "read_table") or (attr == "table" and isinstance(fn, ast.Attribute)):
            if first_txt:
                res["tables"].append(first_txt)
                res["reads_data"] = True
        elif attr == "sql" and first_txt is not None:
            res["sql_strings"].append(first_txt)
            for kw in n.keywords:
                # spark.sql("... :name ...", args={"name": v}) -> named markers
                if kw.arg == "args" and isinstance(kw.value, ast.Dict):
                    res["sql_args"].update(k.value.lower() for k in kw.value.keys
                                           if isinstance(k, ast.Constant) and isinstance(k.value, str))
            res["reads_data"] = True
            lm = _LOGIC_DDL.match(first_txt)
            if lm:
                # temp views / functions / caches register logic — no data changes
                kind = "TEMP VIEW" if lm.group(1) else ("FUNCTION" if lm.group(2) else None)
                if kind:
                    res["created"].append({"kind": kind, "name": lm.group(5) or ""})
                    if kind == "TEMP VIEW":
                        res["temp_views"].append(lm.group(5) or "")
            elif _WRITE_SQL.match(first_txt):
                res["writes"].append(f"spark.sql: {first_txt.strip()[:80]}")
                cm = _CREATE_OBJ.match(first_txt)
                if cm:
                    res["created"].append({"kind": cm.group(1).upper(), "name": cm.group(2)})
        elif attr in ("createOrReplaceTempView", "createTempView", "createGlobalTempView",
                      "createOrReplaceGlobalTempView"):
            res["temp_views"].append(first_txt or "")
        elif attr in ("load", "csv", "parquet", "json", "jdbc", "createDataFrame", "range"):
            res["reads_data"] = True
        elif attr in ("saveAsTable", "insertInto", "save", "writeTo", "toTable"):
            res["writes"].append(f".{attr}({(first_txt or '')[:60]})")
            if attr in ("saveAsTable", "toTable", "writeTo") and first_txt:
                res["created"].append({"kind": "TABLE", "name": first_txt})
        elif attr in ("merge", "delete", "update") and isinstance(fn, ast.Attribute) and "DeltaTable" in ast.unparse(fn.value):
            res["writes"].append(f"DeltaTable.{attr}")
        elif attr == "alias" and first_txt:
            res["df_aliases"].add(first_txt.lower())
        elif isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Attribute) \
                and fn.value.attr == "widgets" and attr in ("text", "dropdown", "combobox", "multiselect") and first_txt:
            default = None
            if len(n.args) > 1 and isinstance(n.args[1], ast.Constant):
                default = n.args[1].value
            for kw in n.keywords:
                if kw.arg in ("defaultValue", "default_value") and isinstance(kw.value, ast.Constant):
                    default = kw.value.value
            res["widgets"][first_txt.lower()] = {"name": first_txt, "default": default}
    # DeltaTable.forName(spark, "x") also reads data
    if "DeltaTable.forName" in src or "DeltaTable.forPath" in src:
        res["reads_data"] = True

    names = _Names()
    names.visit(tree)
    helper_bound = set()
    if helper_code:
        try:
            hv = _Names()
            hv.visit(ast.parse(_strip_magics(helper_code)))
            helper_bound = hv.bound
        except SyntaxError:
            pass
    res["identifiers"] = names.bound | set(names.loaded)
    known = names.bound | helper_bound | _NOTEBOOK_GLOBALS | _BUILTINS
    res["undefined"] = sorted(((nm, ln) for nm, ln in names.loaded.items() if nm not in known),
                              key=lambda x: x[1])
    return res


# ═══════════════════════════════════════════════════════════════════════════
# Static validation
# ═══════════════════════════════════════════════════════════════════════════

def _chk(cid, label, status, detail="", items=None):
    d = {"id": cid, "label": label, "status": status, "detail": detail}
    if items:
        d["items"] = items[:25]
    return d


def overall(checks: list[dict]) -> str:
    worst = max((_RANK.get(c["status"], 0) for c in checks), default=0)
    return {3: FAIL, 2: WARN}.get(worst, PASS)


def _table_key(name: str) -> str:
    return _norm(_last_part(name))


_REF_CACHE: dict = {}


def sql_table_refs(sql: str) -> list[str]:
    """Tables a Spark SQL string reads or writes, as written (catalog.schema.table).
    CTE names, the object a CREATE ... AS defines, table functions and
    EXTRACT(x FROM col) are not tables. Placeholders from f-strings ({}) become x."""
    if sql in _REF_CACHE:
        return _REF_CACHE[sql]
    text = re.sub(r"\{[^{}]*\}", "x", sql or "")
    out: list[str] = []
    try:
        import sqlglot
        from sqlglot import exp
        trees = sqlglot.parse(text, read="databricks", error_level=sqlglot.ErrorLevel.IGNORE)
        if not trees or any(t is None or isinstance(t, exp.Command) for t in trees):
            raise ValueError("unparsed")
        for t in trees:
            ctes = {c.alias_or_name.lower() for c in t.find_all(exp.CTE)}
            skip = None
            if isinstance(t, exp.Create):
                skip = t.this if isinstance(t.this, exp.Table) else t.this.find(exp.Table)
            for tb in t.find_all(exp.Table):
                if tb is skip or not tb.name or tb.name.lower() in ctes or isinstance(tb.this, exp.Func):
                    continue
                out.append(".".join(p for p in (tb.catalog, tb.db, tb.name) if p))
    except Exception:
        masked = re.sub(r"\b(?:EXTRACT|TRIM|SUBSTRING|POSITION|OVERLAY)\s*\([^()]*\)", " ", text, flags=re.I)
        ctes = {m.group(1).lower() for m in re.finditer(r"(?:\bWITH|,)\s*(\w+)\s*(?:\([^)]*\))?\s+AS\s*\(", masked, re.I)}
        created = {m.group(2).lower() for m in [_CREATE_OBJ.match(masked)] if m}
        for m in re.finditer(r"\b(?:FROM|JOIN|INTO|UPDATE|USING)\s+([`\w\.]+)", masked, re.I):
            nm = m.group(1).replace("`", "")
            if nm.lower() not in ctes and nm.lower() not in created and nm.split(".")[-1].lower() not in _SQL_KEYWORDS:
                out.append(nm)
    _REF_CACHE[sql] = out
    return out


def _local_names(an: dict) -> set:
    """Objects the notebook defines itself (temp views, created views/functions) —
    they do not have to exist in Unity Catalog."""
    names = {_table_key(v.replace("{}", "x")) for v in an.get("temp_views", []) if v}
    names |= {_table_key(c["name"].replace("{}", "x")) for c in an.get("created", []) if c.get("name")}
    return names


def _referenced_table_keys(an: dict) -> set:
    keys = set()
    for t in an["tables"]:
        keys.add(_table_key(t.replace("{}", "x")))
    for s in an["sql_strings"]:
        for t in sql_table_refs(s):
            keys.add(_table_key(t))
    return {k for k in keys if k and k != "x"} - _local_names(an)


def _view_only_writes(an: dict) -> bool:
    """True when every write the notebook does is creating its result object
    (CREATE VIEW/TABLE ... AS, saveAsTable / toTable) — what a converted view does."""
    if not an["writes"]:
        return False
    created_sql = sum(1 for c in an["created"] if c["kind"] in ("VIEW", "TABLE", "MATERIALIZED VIEW"))
    other = [w for w in an["writes"] if not (w.startswith((".saveAsTable", ".toTable", ".writeTo"))
                                            or (w.startswith("spark.sql:") and _CREATE_OBJ.match(w[10:])))]
    return not other and (created_sql or any(w.startswith((".saveAsTable", ".toTable", ".writeTo")) for w in an["writes"]))


def _table_names(an: dict) -> dict:
    """{normalized key: last name part as written in the notebook} for messages."""
    out = {}
    for t in an["tables"]:
        nm = _last_part(t.replace("{}", "x"))
        out.setdefault(_norm(nm), nm)
    for s in an["sql_strings"]:
        for t in sql_table_refs(s):
            nm = _last_part(t)
            out.setdefault(_norm(nm), nm)
    return out


# The AI reviewer sees the whole object (Claude has room for it); cutting the source made it
# report "the T-SQL source is truncated" for every long generator procedure.
AI_SOURCE_MAX = 150_000
AI_CODE_MAX = 200_000

_ELIDED = re.compile(
    r"(?im)^\s*#.*?\b(remaining (?:columns?|fields?|logic|rows?|cases?)|same pattern|for brevity|"
    r"abbreviated|not shown|left as an exercise|and so on|repeat (?:for|the same))\b.*$"
    r"|^\s*#\s*\.\.\.\s*$|^\s*\.\.\.\s*#.*$|^\s*(?:\.\.\.|…)\s*,?\s*$")
_PIPELINE_COL = re.compile(r"^(__\w+|_rescued_data)$", re.I)
_SYS_OBJ = re.compile(r"(?i)(^|\.)(sys|information_schema)\.|(^|\.)dm_\w+$")


def static_validate(name: str, object_type: str, source_sql: str, pyspark_code: str,
                    helper_code: str = "", source_type: str = "") -> dict:
    """Run every offline check for one converted object. source_type (the configured
    source, e.g. "snowflake") picks the SQL dialect; otherwise it is detected."""
    checks = []
    otype = (object_type or "").lower()
    dialect = detect_dialect(source_sql or "", source_type)
    dlabel = DIALECT_LABEL.get(dialect, "SQL")
    src = parse_source_sql(source_sql, object_type, dialect) if (source_sql or "").strip() else None
    an = analyze_pyspark(pyspark_code, helper_code)
    base = {"name": name, "object_type": object_type, "dialect": dialect}

    # 1. compiles
    if not an["syntax_ok"]:
        checks.append(_chk("syntax", "Python syntax", FAIL, "Notebook does not compile — " + an["syntax_error"]))
        return {**base, "status": FAIL, "checks": checks,
                "read_only": False, "source": src, "params": (src or {}).get("params", [])}
    checks.append(_chk("syntax", "Python syntax", PASS, "Notebook compiles."))

    if src is None:
        checks.append(_chk("source", "Source SQL", WARN,
                           "Original SQL was not available, so source-vs-PySpark checks were skipped. "
                           "Re-run Convert to PySpark from a loaded source to enable them."))

    # 2. undefined names
    if an["undefined"]:
        items = [f"{nm} (line {ln})" for nm, ln in an["undefined"]]
        checks.append(_chk("names", "Undefined names", FAIL,
                           f"{len(items)} name(s) are used but never defined — NameError at runtime.", items))
    else:
        checks.append(_chk("names", "Undefined names", PASS, "Every name used is defined or a notebook built-in."))

    # 3. reads data at all
    if not an["reads_data"] and otype != "udf":
        checks.append(_chk("reads", "Reads source data", FAIL,
                           "Notebook never reads a table (no spark.table / spark.sql / spark.read) — the logic was not converted."))

    # 4. parameters
    at = "@" if dialect == "tsql" else ""
    if src and src["params"]:
        missing, missing_inferred, lost_default = [], [], []
        widgets = {_norm(k): w for k, w in an["widgets"].items()}
        # Python variables only — "@MinSalary" left inside a SQL string is not handled.
        idents = {_norm(t) for t in an.get("identifiers", ())}
        for p in src["params"]:
            key = _norm(p["name"])
            w = widgets.get(key)
            if not w and key not in idents:
                (missing_inferred if p.get("inferred") else missing).append(f"{at}{p['name']} {p['type']}".strip())
            elif w and p["default"] not in (None, "NULL", "null") and (w["default"] in (None, "")):
                lost_default.append(f"{at}{p['name']} = {p['default']} (widget default is empty)")
        if missing:
            checks.append(_chk("params", "Parameters", FAIL,
                               f"{len(missing)} source parameter(s) are not handled in the notebook — add a widget for each.",
                               missing + missing_inferred))
        elif missing_inferred:
            checks.append(_chk("params", "Parameters", WARN,
                               f"{len(missing_inferred)} name(s) look like parameters of the source object but have no widget "
                               f"or variable in the notebook. The source was loaded without its CREATE header — load the "
                               f"objects again to get the exact parameter list.", missing_inferred))
        elif lost_default:
            checks.append(_chk("params", "Parameters", WARN,
                               "All parameters are widgets, but source defaults were dropped — a run without "
                               "explicit values gets an empty string instead.", lost_default))
        else:
            checks.append(_chk("params", "Parameters", PASS, f"All {len(src['params'])} parameter(s) mapped to widgets/variables."))
    elif src:
        checks.append(_chk("params", "Parameters", PASS, "Source has no parameters."))

    # 5. tables
    if src:
        ref = _referenced_table_keys(an)
        src_keys = {_table_key(t): t for t in src["tables"]}
        not_read = [t for k, t in src_keys.items() if k not in ref]
        if not src_keys:
            checks.append(_chk("tables", "Source tables", INFO, "No base tables found in the source SQL."))
        elif not_read:
            checks.append(_chk("tables", "Source tables", WARN,
                               f"{len(not_read)} of {len(src_keys)} source table(s) are not referenced in the notebook.",
                               not_read))
        else:
            checks.append(_chk("tables", "Source tables", PASS,
                               f"All {len(src_keys)} source table(s) are read: " + ", ".join(sorted(src_keys.values()))))
        # Source database / schema names copied into the notebook (INSURANCE.ECOM.CLAIMS, dbo.Orders)
        # do not exist in Unity Catalog — tables must come from {catalog}.{schema}.
        prefixes = {".".join(t.split(".")[:-1]).lower() for t in src["tables"] if t.count(".") >= 2}
        hard = sorted({t for t in an["tables"] + [m.group(1) for s in an["sql_strings"]
                       for m in re.finditer(r"\b(?:FROM|JOIN)\s+([\w\.]+)", s, re.I)]
                       if "{" not in t and t.count(".") >= 1 and ".".join(t.split(".")[:-1]).lower() in prefixes})
        if hard:
            checks.append(_chk("srcnames", "Source database names", FAIL,
                               "The notebook reads tables by their source database name, which does not exist in "
                               "Unity Catalog — use f\"{catalog}.{schema}.<table>\" with the catalog/schema widgets.", hard))

    # 6. SQL aliases carried over without a DataFrame alias
    if src and src["aliases"]:
        bad = []
        for s in an["strings"]:
            # Aliases a Spark SQL string defines itself (MERGE INTO t AS w ...) are fine.
            local = {a.lower() for a in re.findall(r"\bAS\s+(\w+)", s, re.I)}
            local |= {a.lower() for a in re.findall(
                r"\b(?:FROM|JOIN|INTO|USING|UPDATE)\s+[\w`.{}]+\s+(\w+)", s, re.I)}
            for m in re.finditer(r"(?<![\w`.{])([A-Za-z_]\w*)\.([A-Za-z_]\w*)\b", s):
                al = m.group(1).lower()
                if al in src["aliases"] and al not in an["df_aliases"] and al not in local:
                    ref = f"{m.group(1)}.{m.group(2)}"
                    if ref not in bad:
                        bad.append(ref)
        if bad:
            als = sorted({b.split(".")[0] for b in bad})
            checks.append(_chk("aliases", "Table aliases", FAIL,
                               f"Column references use SQL alias(es) {', '.join(als)} but no DataFrame is "
                               f".alias()'d with that name — AnalysisException at runtime. "
                               f"Add e.g. df.alias('{als[0]}') before the join.", bad))
        else:
            checks.append(_chk("aliases", "Table aliases", PASS, "Every alias-qualified column has a matching DataFrame alias."))

    # 7. source-dialect leftovers inside Spark SQL strings
    patterns = _TSQL_LEFTOVERS if dialect == "tsql" else sql_dialects.LEFTOVERS.get(dialect, [])
    spark_markers = set(an.get("sql_args") or ()) | set(an.get("widgets") or {})
    left = []
    for s in an["strings"]:
        if len(s) < 4 or not re.search(r"[A-Za-z]", s):
            continue
        if dialect != "tsql" and not re.search(r"\b(SELECT|FROM|WHERE|JOIN|CREATE|CASE|WHEN|OVER|SEL)\b|\$\$|::", s, re.I):
            continue          # ':' / '$1' in plain messages / paths is not SQL
        for rx, why in patterns:
            for m in rx.finditer(s):
                if why.endswith(":bind variable") and m.group(0)[1:].lower() in spark_markers:
                    continue      # Spark named parameter marker, bound via args={...}
                snippet = s[max(0, m.start() - 15): m.end() + 15].replace("\n", " ").strip()
                left.append(f"{why}: …{snippet}…")
                break
    left = list(dict.fromkeys(left))
    if left:
        checks.append(_chk("tsql", f"{dlabel} leftovers", WARN,
                           f"{len(left)} {dlabel}-only construct(s) remain inside Spark SQL strings.", left))
    else:
        checks.append(_chk("tsql", f"{dlabel} leftovers", PASS, f"No {dlabel}-only syntax left in Spark SQL strings."))

    # 7b. source functions translated with different semantics (DIV0NULL -> try_divide, ...)
    if src:
        code_only = "\n".join(ln for ln in _strip_magics(pyspark_code).splitlines() if not ln.lstrip().startswith("#"))
        found = sql_dialects.semantic_findings(_strip_sql_comments(source_sql), dialect, code_only)
        if found:
            worst = FAIL if any(st == "fail" for st, _ in found) else WARN
            checks.append(_chk("semantics", "Function semantics", worst,
                               f"{len(found)} {dlabel} function(s) were translated to Databricks functions that "
                               f"return different results.", [m for _, m in found]))
        else:
            checks.append(_chk("semantics", "Function semantics", PASS,
                               f"No {dlabel} functions with different Databricks semantics found."))

    # 8. a converted VIEW must create the view (the source object is CREATE VIEW)
    view_writes = otype == "view" and _view_only_writes(an)
    if otype == "view":
        src_view = _norm(_last_part((src or {}).get("object_name") or name))
        made = [c for c in an["created"] if c["kind"] in ("VIEW", "TABLE", "MATERIALIZED VIEW")]
        if not made:
            if an["temp_views"]:
                checks.append(_chk("persist", "View created", FAIL,
                                   "Only a temporary view is registered (createOrReplaceTempView) — it disappears when "
                                   "the session ends, so the view is never created in Unity Catalog. Add "
                                   "spark.sql(f\"CREATE OR REPLACE VIEW {catalog}.{schema}.<View> AS ...\").",
                                   an["temp_views"]))
            else:
                checks.append(_chk("persist", "View created", FAIL,
                                   "The notebook only builds result_df / display() — the view is never created in Unity "
                                   "Catalog, so nothing downstream can query it. Add "
                                   "spark.sql(f\"CREATE OR REPLACE VIEW {catalog}.{schema}.<View> AS <select>\") "
                                   "(or result_df.write.saveAsTable(...) to materialize it)."))
        elif src_view and not any(_norm(_last_part(c["name"].replace("{}", "x"))) == src_view for c in made):
            checks.append(_chk("persist", "View created", WARN,
                               "The notebook creates an object, but not under the source view's name.",
                               [f"{c['kind']} {c['name']}" for c in made]))
        else:
            kinds = sorted({c["kind"] for c in made})
            checks.append(_chk("persist", "View created", PASS,
                               f"Creates {' / '.join(kinds).lower()} {made[0]['name']}."))

    # 9. write parity
    if src:
        if src["writes"] and not an["writes"]:
            checks.append(_chk("writes", "Data changes", WARN,
                               "Source modifies data but the notebook never writes — those changes would be lost.",
                               [f"{w['op']} {w['table']}" for w in src["writes"]]))
        elif an["writes"] and not src["writes"]:
            if view_writes:
                checks.append(_chk("writes", "Data changes", INFO,
                                   "The only write is creating the view itself (blocked during Run & compare).",
                                   an["writes"]))
            else:
                checks.append(_chk("writes", "Data changes", WARN,
                                   "Notebook writes data although the source object is read-only.", an["writes"]))
        elif an["writes"]:
            checks.append(_chk("writes", "Data changes", INFO,
                               "Both sides write data; execution check is skipped for writing objects.",
                               [f"{w['op']} {w['table']}" for w in src["writes"]] + an["writes"]))
        if src["dynamic_sql"]:
            checks.append(_chk("dynsql", "Dynamic SQL", WARN,
                               "Source builds SQL dynamically (sp_executesql / EXEC(...) / EXECUTE IMMEDIATE); "
                               "verify the converted logic by hand."))
        if src["calls_other_procs"]:
            checks.append(_chk("calls", "Nested procedure calls", WARN,
                               "Source calls other procedures; make sure their logic was converted and is invoked."))

    # 10. output columns
    if src and src["output_columns"] and (not an["writes"] or view_writes):
        idents = {_norm(t) for t in re.findall(r"[A-Za-z_]\w*", pyspark_code)}
        miss = [c for c in src["output_columns"] if _norm(c) not in idents]
        if miss:
            checks.append(_chk("columns", "Output columns", WARN,
                               f"{len(miss)} of {len(src['output_columns'])} result column(s) of the source do not "
                               f"appear in the notebook.", miss))
        else:
            checks.append(_chk("columns", "Output columns", PASS,
                               f"All {len(src['output_columns'])} result column(s) appear in the notebook."))

    # 11. source-vs-target logic (joins, filters, grouping, aggregates, windows, ...)
    logic = {"matrix": [], "coverage": {}}
    if src and (source_sql or "").strip():
        try:
            import logic_compare
            ignore = [p["name"] for p in src["params"]] + list(an["widgets"].keys())
            logic = logic_compare.compare_logic(source_sql, pyspark_code, dialect=dialect, ignore_names=ignore)
            checks.extend(logic["checks"])
        except Exception as e:          # never let the comparison break validation
            checks.append(_chk("logic", "Source ⇄ target logic", INFO, f"Logic comparison failed: {str(e)[:200]}"))

    # 12. TODO markers
    todos = sorted({m.group(0).upper() for m in _TODO.finditer(pyspark_code)})
    if todos:
        checks.append(_chk("todo", "Manual-review markers", WARN,
                           "Converter left markers that need a human: " + ", ".join(todos)))

    # 13. Completeness: the converter abbreviated ("remaining columns follow the same pattern")
    # or the notebook is far shorter than the logic it replaces.
    elided = sorted({m.group(0).strip()[:60] for m in _ELIDED.finditer(pyspark_code or "")})
    if elided:
        checks.append(_chk("complete", "Complete conversion", FAIL,
                           "The notebook abbreviates the conversion — parts of the source logic are missing. "
                           "Convert again (or Fix with AI).", elided[:6]))
    elif src and (source_sql or "").strip():
        s_lines = len([ln for ln in _strip_sql_comments(source_sql).splitlines() if ln.strip()])
        n_lines = len([ln for ln in (pyspark_code or "").splitlines() if ln.strip() and not ln.strip().startswith("#")])
        if s_lines >= 120 and n_lines < s_lines * 0.25:
            checks.append(_chk("complete", "Complete conversion", WARN,
                               f"The notebook has {n_lines} code lines for {s_lines} source lines — check that no "
                               "logic was left out."))

    # 14. SQL Server system catalog: no such tables in Unity Catalog.
    if src:
        sys_objs = sorted({t for t in src.get("tables", []) if _SYS_OBJ.search(t)})
        if sys_objs:
            checks.append(_chk("sysobj", "SQL Server system views", WARN,
                               "The source reads SQL Server system views; they do not exist in Databricks. Use "
                               "{catalog}.information_schema.tables / columns and DESCRIBE DETAIL (size, files) "
                               "instead.", sys_objs))

    read_only = bool(src and src["read_only"] and (not an["writes"] or view_writes))
    return {**base, "status": overall(checks), "checks": checks,
            "read_only": read_only, "params": (src or {}).get("params", []),
            "tables": sorted(_referenced_table_keys(an)),
            "table_names": _table_names(an),
            "source_tables": (src or {}).get("tables", []),
            "source_object": (src or {}).get("object_name", ""),
            "returns_table": bool((src or {}).get("returns_table")),
            "output_columns": (src or {}).get("output_columns", []),
            "logic": logic.get("matrix", []), "logic_coverage": logic.get("coverage", {})}


# ═══════════════════════════════════════════════════════════════════════════
# Catalog check (target tables / columns exist) — query_fn is injected
# ═══════════════════════════════════════════════════════════════════════════

_IDENT_OK = re.compile(r"^[A-Za-z0-9_\-]+$")


def parse_targets(catalog: str, schema: str) -> list[tuple[str, str]]:
    """Comma-separated catalogs × schemas, in the order typed (first = default).
    "silver, gold" + "hr" → [("silver", "hr"), ("gold", "hr")]."""
    def _split(v):
        return list(dict.fromkeys(x.strip() for x in (v or "").split(",") if x.strip()))
    return [(c, sch) for c in _split(catalog) for sch in _split(schema)]


def _fmt_targets(targets) -> str:
    return ", ".join(f"{c}.{sch}" for c, sch in targets)


_NORM_SQL = "regexp_replace(lower(table_name), '[^a-z0-9]', '')"


def locate_tables(keys: list[str], targets: list[tuple[str, str]], query_fn) -> dict:
    """{table_key: {"target": (catalog, schema), "table": real name, "columns": set}} for
    the first target (in typed order) holding each table. Keys are normalized
    (fraud_alerts -> fraudalerts), so the lookup normalizes the catalog side the
    same way. One metadata query per catalog."""
    in_list = ", ".join("'" + re.sub(r"[^a-z0-9]", "", k.lower()) + "'" for k in keys)
    found = {}
    by_cat = {}
    for c, sch in targets:
        by_cat.setdefault(c, []).append(sch)
    hits = {}
    for c, schemas in by_cat.items():
        sch_list = ", ".join("'" + x.lower().replace("'", "") + "'" for x in schemas)
        rows = query_fn(f"SELECT lower(table_schema) AS s, lower(table_name) AS t, {_NORM_SQL} AS k, "
                        f"lower(column_name) AS c "
                        f"FROM `{c}`.information_schema.columns "
                        f"WHERE lower(table_schema) IN ({sch_list}) AND {_NORM_SQL} IN ({in_list})")
        for r in rows:
            sch = r.get("s") or (schemas[0].lower() if len(schemas) == 1 else None)
            k = r.get("k") or _norm(r.get("t") or "")
            ent = hits.setdefault((c.lower(), sch), {}).setdefault(k, {"table": r.get("t") or k, "columns": set()})
            ent["columns"].add(r.get("c"))
    for c, sch in targets:
        for k, ent in hits.get((c.lower(), sch.lower()), {}).items():
            if k not in found:
                found[k] = {"target": (c, sch), "table": ent["table"], "columns": ent["columns"]}
    return found


def find_elsewhere(keys: list[str], query_fn, limit: int = 4) -> dict:
    """{table_key: ["catalog.schema.table", ...]} — where else in Unity Catalog a
    missing table exists (system.information_schema, read-only). {} if unavailable."""
    if not keys:
        return {}
    in_list = ", ".join("'" + re.sub(r"[^a-z0-9]", "", k.lower()) + "'" for k in keys)
    try:
        rows = query_fn(f"SELECT table_catalog AS cat, table_schema AS sch, table_name AS t, {_NORM_SQL} AS k "
                        f"FROM system.information_schema.tables WHERE {_NORM_SQL} IN ({in_list}) "
                        f"AND table_schema <> 'information_schema' ORDER BY table_catalog, table_schema LIMIT 200")
    except Exception:  # noqa: BLE001 — a hint only
        return {}
    out = {}
    for r in rows:
        lst = out.setdefault(r.get("k") or "", [])
        if len(lst) < limit:
            lst.append(f"{r.get('cat')}.{r.get('sch')}.{r.get('t')}")
    return out


def catalog_validate(static_result: dict, catalog: str, schema: str, query_fn) -> dict:
    """Check the notebook's tables exist in the target catalog(s).schema(s) with the
    source's result columns. catalog/schema may be comma-separated lists.
    query_fn(sql) -> list[dict]; read-only metadata only."""
    targets = parse_targets(catalog, schema)
    if not targets or not all(_IDENT_OK.match(c) and _IDENT_OK.match(sch) for c, sch in targets):
        return _chk("catalog", "Target tables", SKIP, "Set a valid target catalog and schema to check tables in Unity Catalog.")
    keys = [k for k in static_result.get("tables", []) if re.match(r"^\w+$", k)]
    if not keys:
        return _chk("catalog", "Target tables", SKIP, "Notebook has no literal table names to look up.")
    names = static_result.get("table_names") or {}
    try:
        found = locate_tables(keys, targets, query_fn)
    except Exception as e:  # noqa: BLE001 — surfaced to the user as a skip
        return _chk("catalog", "Target tables", SKIP, f"Could not query Unity Catalog: {str(e)[:200]}")
    where = _fmt_targets(targets)
    missing = [k for k in keys if k not in found]
    if missing:
        elsewhere = find_elsewhere(missing, query_fn)
        items = []
        for k in missing:
            nm = names.get(k, k)
            base = f"{targets[0][0]}.{targets[0][1]}.{nm}" if len(targets) == 1 else f"{nm} (not in {where})"
            alt = elsewhere.get(k)
            items.append(base + (f" — found in {', '.join(alt)}" if alt else " — not found anywhere in Unity Catalog"))
        hint = (" Some exist in another catalog/schema: point the validation target (and the notebook's "
                "catalog/schema widgets) there, or migrate the table to this layer."
                if any(elsewhere.get(k) for k in missing) else
                " Migrate these tables (Pipeline Studio) before deploying this notebook.")
        return _chk("catalog", "Target tables", FAIL,
                    f"{len(missing)} table(s) the notebook reads do not exist in {where} — "
                    f"TABLE_OR_VIEW_NOT_FOUND at runtime." + hint, items)
    all_cols = set().union(*(f["columns"] for f in found.values())) if found else set()
    # Result columns that are plain source columns (not computed aliases) should exist somewhere.
    src_cols = [c for c in static_result.get("output_columns", []) if c.lower() not in all_cols]
    if len(targets) == 1:
        detail, items = f"All {len(keys)} table(s) exist in {where}.", None
    else:
        detail = f"All {len(keys)} table(s) found across {where}."
        items = [f"{found[k]['table']} → {found[k]['target'][0]}.{found[k]['target'][1]}" for k in keys]
    if src_cols:
        return _chk("catalog", "Target tables", INFO,
                    detail + f" {len(src_cols)} result column(s) are not physical columns (computed/aliased — fine if derived).",
                    src_cols)
    return _chk("catalog", "Target tables", PASS, detail, items)


def harness_table_map(static_result: dict, catalog: str, schema: str, query_fn) -> dict:
    """{table_key: "`cat`.`schema`.`table`"} so a run against several targets reads
    each table from where it lives. Empty for a single target (widgets suffice)."""
    targets = parse_targets(catalog, schema)
    keys = [k for k in static_result.get("tables", []) if re.match(r"^\w+$", k)]
    if len(targets) < 2 or not keys:
        return {}
    found = locate_tables(keys, targets, query_fn)
    return {k: f"`{v['target'][0]}`.`{v['target'][1]}`.`{v['table']}`" for k, v in found.items()}


# ═══════════════════════════════════════════════════════════════════════════
# Execution check — harness notebook + comparison
# ═══════════════════════════════════════════════════════════════════════════

def build_harness(name: str, pyspark_code: str, helper_code: str = "", table_map: dict | None = None,
                  fn_params: list | None = None) -> str:
    """Notebook source that exec()s the converted code with writes blocked and
    exits with JSON stats of its result DataFrame. Code travels base64-encoded
    so no quoting in the converted notebook can break the harness. table_map
    ({table_key: full name}) redirects spark.table / spark.read.table reads when
    the tables are spread over several catalogs/schemas."""
    b64 = base64.b64encode((pyspark_code or "").encode("utf-8")).decode("ascii")
    hb64 = base64.b64encode((helper_code or "").encode("utf-8")).decode("ascii")
    tmap = base64.b64encode(json.dumps(table_map or {}).encode("utf-8")).decode("ascii")
    # Functions: the notebook may only define the function; the harness then calls it with
    # the same parameter values the source was called with (fn_params = names in order).
    fnp = base64.b64encode(json.dumps(fn_params if fn_params is not None else None).encode("utf-8")).decode("ascii")
    fn_key = re.sub(r"[^a-z0-9]", "", str(name or "").split(".")[-1].lower())
    # The name lands in a comment line: strip line breaks so it can never
    # start a new line of executable code in the harness.
    safe_name = re.sub(r"[\r\n\u2028\u2029]+", " ", str(name or ""))[:200]
    return f'''# Databricks notebook source
# Migration Studio — validation harness for {safe_name}
# Runs the converted notebook read-only and reports COUNT / columns / SUMs.
# Safe to delete; the app removes it after reading the result.
import base64, json, re, traceback
from pyspark.sql import DataFrame, functions as F

_CODE = base64.b64decode("{b64}").decode("utf-8")
_HELPER = base64.b64decode("{hb64}").decode("utf-8")

# Writes are skipped (recorded, not executed) so a notebook that ends by creating
# its view / table still runs to the end and its result can be compared.
_skipped = []
def _blocked(*a, **k):
    _skipped.append("DataFrameWriter")
    return None
_patched = []
for _modname in ("pyspark.sql.readwriter", "pyspark.sql.connect.readwriter"):
    try:
        _mod = __import__(_modname, fromlist=["DataFrameWriter"])
        for _cls_name in ("DataFrameWriter", "DataFrameWriterV2"):
            _cls = getattr(_mod, _cls_name, None)
            if _cls is None:
                continue
            for _m in ("save", "saveAsTable", "insertInto", "create", "replace", "createOrReplace", "append", "overwrite", "overwritePartitions"):
                if hasattr(_cls, _m):
                    setattr(_cls, _m, _blocked)
                    _patched.append(_cls_name + "." + _m)
    except Exception:
        pass

# Serverless runs Spark Connect, whose DataFrame is a different class from the
# classic pyspark.sql.DataFrame — accept both (and anything DataFrame-shaped).
_DF_TYPES = [DataFrame]
try:
    from pyspark.sql.connect.dataframe import DataFrame as _ConnectDataFrame
    _DF_TYPES.append(_ConnectDataFrame)
except Exception:
    pass
_DF_TYPES = tuple(_DF_TYPES)

def _is_df(obj):
    if isinstance(obj, _DF_TYPES):
        return True
    return (type(obj).__name__ == "DataFrame" and hasattr(obj, "agg")
            and hasattr(obj, "dtypes") and hasattr(obj, "columns"))

# Tables spread over several catalogs/schemas: read each from where it lives.
_TABLE_MAP = json.loads(base64.b64decode("{tmap}").decode("utf-8"))
_redirected = []
def _resolve_table(name):
    if not _TABLE_MAP or not isinstance(name, str):
        return name
    key = re.sub(r"[^a-z0-9]", "", name.replace("`", "").split(".")[-1].strip().lower())
    full = _TABLE_MAP.get(key)
    if full:
        _redirected.append(key)
        return full
    return name
if _TABLE_MAP:
    for _obj in (spark, spark.read):
        _cls = type(_obj)
        _orig = getattr(_cls, "table", None)
        if _orig is not None:
            def _table(self, tableName, *a, _orig=_orig, **k):
                return _orig(self, _resolve_table(tableName), *a, **k)
            _cls.table = _table

_shown = []
def _capture_display(obj=None, *a, **k):
    if _is_df(obj):
        _shown.append(obj)

class _EarlyExit(Exception):
    pass

class _NotebookProxy:
    def __init__(self, real):
        self._real = real
    def exit(self, value=None):
        raise _EarlyExit(value)
    def __getattr__(self, name):
        return getattr(self._real, name)

class _DbutilsProxy:
    """dbutils with notebook.exit() turned into a normal end of the converted code,
    so it cannot end the harness run before the result is reported."""
    def __init__(self, real):
        self._real = real
        self.notebook = _NotebookProxy(real.notebook)
    def __getattr__(self, name):
        return getattr(self._real, name)

_WRITE_SQL = re.compile(r"^\\s*(INSERT|UPDATE|DELETE|MERGE|TRUNCATE|DROP|CREATE|ALTER|REPLACE|COPY|OPTIMIZE|VACUUM|GRANT|REVOKE|RESTORE)\\b", re.I)

_FN_DEF = re.compile(r"^\\s*CREATE\\s+(?:OR\\s+REPLACE\\s+)?(?:TEMP(?:ORARY)?\\s+)?FUNCTION\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?([`\\w.]+)", re.I)
_fn_alias = []
def _fn_rewrite(q):
    """A notebook that defines its own SQL function and then calls it: create it as a
    TEMPORARY function (nothing is written to Unity Catalog) and point the calls at it."""
    m = _FN_DEF.match(q)
    if m:
        parts = [p for p in m.group(1).replace("`", "").split(".") if p]
        short = parts[-1]
        if len(parts) > 1:
            _fn_alias.append((re.compile(r"`?" + r"`?\\.`?".join(re.escape(p) for p in parts) + r"`?", re.I), short))
        _skipped.append("CREATE FUNCTION " + ".".join(parts) + " -> temporary " + short)
        return "CREATE OR REPLACE TEMPORARY FUNCTION " + short + q[m.end():], True
    for rx, short in _fn_alias:
        q = rx.sub(short, q)
    return q, False

class _SparkProxy:
    """spark with write statements in spark.sql() skipped (recorded) — the
    converted notebook runs read-only."""
    def __init__(self, real):
        self._real = real
    def sql(self, sqlQuery, *a, **k):
        if isinstance(sqlQuery, str):
            sqlQuery, is_fn = _fn_rewrite(sqlQuery)
            if is_fn:
                return self._real.sql(sqlQuery, *a, **k)
        if isinstance(sqlQuery, str) and _WRITE_SQL.match(sqlQuery):
            _skipped.append(sqlQuery.strip()[:120])
            return self._real.range(0)
        return self._real.sql(sqlQuery, *a, **k)
    def __getattr__(self, name):
        return getattr(self._real, name)

_ns = {{"__name__": "__validation__", "spark": _SparkProxy(spark), "dbutils": _DbutilsProxy(dbutils),
        "display": _capture_display, "displayHTML": lambda *a, **k: None}}
out = {{"executed": False, "error": None, "patched": len(_patched)}}
try:
    if _HELPER.strip():
        exec(compile(_HELPER, "HelperFunction", "exec"), _ns)
    try:
        exec(compile(_CODE, {name!r}, "exec"), _ns)
    except _EarlyExit:
        pass
    out["executed"] = True
except Exception as e:
    out["error"] = (type(e).__name__ + ": " + str(e))[:1500]
    out["trace"] = traceback.format_exc()[-1500:]

_df, _src = None, None
for _k in ("result_df", "final_df", "output_df"):
    if _is_df(_ns.get(_k)):
        _df, _src = _ns[_k], _k
        break
if _df is None and _shown:
    _df, _src = _shown[-1], "display()"
if _df is None:
    _dfs = [k for k, v in _ns.items() if _is_df(v) and not k.startswith("_")]
    if _dfs:
        _df, _src = _ns[_dfs[-1]], _dfs[-1]

_FN_PARAMS = json.loads(base64.b64decode("{fnp}").decode("utf-8"))
if _df is None and out["executed"] and _FN_PARAMS is not None:
    import inspect
    def _norm(n):
        return re.sub(r"[^a-z0-9]", "", n.lower())
    _fns = [(k, v) for k, v in _ns.items() if inspect.isfunction(v) and not k.startswith("_")
            and getattr(v, "__module__", "") == "__validation__"]
    _want = "{fn_key}"
    _pick = [f for k, f in _fns if _norm(k) in (_want, _want[2:] if _want.startswith("fn") else _want)]
    if not _pick:
        _pick = [f for k, f in _fns if len(inspect.signature(f).parameters) == len(_FN_PARAMS)][-1:]
    _vals = []
    for _p in _FN_PARAMS:
        try:
            _vals.append(dbutils.widgets.get(_p))
        except Exception:
            _vals.append(None)
    for _f in _pick[:1]:
        for _mk in (lambda: [F.lit(v) for v in _vals], lambda: list(_vals)):
            try:
                _r = _f(*_mk())
            except Exception as e:
                out["fn_call_error"] = (type(e).__name__ + ": " + str(e))[:300]
                continue
            if _is_df(_r):
                _df, _src = _r, _f.__name__ + "(...)"
            elif _r is not None and type(_r).__name__ == "Column":
                _df, _src = spark.range(1).select(_r.alias("result")), _f.__name__ + "(...)"
            elif _r is not None:
                _df, _src = spark.createDataFrame([(str(_r),)], "result string"), _f.__name__ + "(...)"
            if _df is not None:
                out.pop("fn_call_error", None)
                break

if _df is not None and out["executed"]:
    try:
        _num = [c for c, t in _df.dtypes if t.split("(")[0] in ("tinyint", "smallint", "int", "bigint", "float", "double", "decimal")]
        _row = _df.agg(F.count(F.lit(1)).alias("__n"), *[F.sum(F.col("`" + c + "`").cast("double")).alias("s" + str(i)) for i, c in enumerate(_num)]).collect()[0]
        out.update({{"result_source": _src, "row_count": int(_row["__n"]),
                    "columns": _df.columns, "dtypes": dict(_df.dtypes),
                    "sums": {{c: (None if _row["s" + str(i)] is None else float(_row["s" + str(i)])) for i, c in enumerate(_num)}}}})
        if out["row_count"] == 1:
            _first = _df.limit(1).collect()[0].asDict()
            out["first_row"] = {{k: (None if v is None else str(v)) for k, v in _first.items()}}
    except Exception as e:
        out["executed"] = False
        out["error"] = ("Result evaluation failed — " + type(e).__name__ + ": " + str(e))[:1500]
elif out["executed"]:
    out["error"] = "Notebook ran but produced no DataFrame to compare (expected result_df or display(df))."

if _redirected:
    out["redirected"] = sorted(set(_redirected))
if _skipped:
    out["skipped_writes"] = _skipped[:20]
dbutils.notebook.exit(json.dumps(out, default=str))
'''


_BAD_NAME_CHARS = set(" ./@`\t\r\n")
_MAX_TARGETS = 25


def target_name_error(catalog: str, schema: str) -> str:
    """Why the validation target can't be used, or "" when it is fine. Each box takes
    one name or a comma-separated list. Converted notebooks build unquoted names
    (f"{catalog}.{schema}.Table"), so a value like an autofilled e-mail address
    turns into a parse error deep inside the run."""
    for label, v in (("Catalog", catalog), ("Schema", schema)):
        for part in (x.strip() for x in (v or "").split(",")):
            bad = sorted({c for c in part if c in _BAD_NAME_CHARS})
            if bad:
                shown = ", ".join("space" if c == " " else repr(c) for c in bad)
                hint = " It looks like an e-mail address — the browser may have autofilled it." if "@" in part else ""
                return f"{label} '{part}' is not a valid name (contains {shown}).{hint}"
    cats = [x for x in (catalog or "").split(",") if x.strip()]
    schs = [x for x in (schema or "").split(",") if x.strip()]
    if bool(cats) != bool(schs):
        return "Enter both a catalog and a schema for the validation target (or leave both blank)."
    if len(parse_targets(catalog, schema)) > _MAX_TARGETS:
        return f"Too many catalog × schema combinations (max {_MAX_TARGETS})."
    return ""


def harness_params(static_result: dict, catalog: str, schema: str, param_values: dict) -> dict:
    """Widget values for the harness run: target catalog/schema plus every
    proc parameter (user value, else the source default, else blank)."""
    p = {}
    targets = parse_targets(catalog, schema)
    if targets:  # several targets: the first is the notebook default, the table map does the rest
        p["catalog"], p["schema"] = targets[0]
    vals = {k.lstrip("@").lower(): v for k, v in (param_values or {}).items()}
    for prm in static_result.get("params", []):
        v = vals.get(prm["name"].lower())
        if v is None and prm.get("default") not in (None, "NULL", "null"):
            v = str(prm["default"]).strip("'")
        p[prm["name"]] = "" if v is None else str(v)
    return p


_DATE_T = re.compile(r"^(DATE|DATETIME2?|SMALLDATETIME|DATETIMEOFFSET|TIMESTAMP\w*|TIME)\b", re.I)
_NUM_T = re.compile(r"^(TINYINT|SMALLINT|INT|INTEGER|BIGINT|DECIMAL|NUMERIC|NUMBER|FLOAT|REAL|DOUBLE|MONEY|SMALLMONEY)\b", re.I)
_LOW_NAME = re.compile(r"(from|start|begin|min|since|after|lower|low)", re.I)
_HIGH_NAME = re.compile(r"(to|end|thru|through|until|max|before|upper|high)$|(^|_)(to|end)(_|$)", re.I)


def _param_usage(sql: str, name: str) -> str:
    """How the source compares a column with the parameter: 'low' (col >= @p), 'high' (col <= @p),
    'like', 'top', 'eq' or ''. Operators are read with the parameter on either side."""
    clean = _strip_sql_comments(sql or "")
    p = r"[@:$]?" + re.escape(name) + r"\b"
    if re.search(r"\bTOP\s*\(?\s*" + p, clean, re.I) or re.search(r"\bLIMIT\s+" + p, clean, re.I):
        return "top"
    if re.search(r"\bLIKE\s+" + p, clean, re.I):
        return "like"
    if re.search(r"\bBETWEEN\s+" + p + r"\s+AND\b", clean, re.I):
        return "low"
    if re.search(r"\bAND\s+" + p, clean, re.I) and re.search(r"\bBETWEEN\b[^;]{0,80}\bAND\s+" + p, clean, re.I):
        return "high"
    if re.search(r"(>=|>)\s*" + p, clean) or re.search(p + r"\s*(<=|<)(?!>)", clean):
        return "low"
    if re.search(r"(<=|<)(?!>)\s*" + p, clean) or re.search(p + r"\s*(>=|>)", clean):
        return "high"
    if re.search(r"=\s*" + p, clean):
        return "eq"
    return ""


def suggest_param_values(static_result: dict, source_sql: str, given: dict | None = None) -> dict:
    """Values for parameters that have no source default, so Run & compare needs no typing.

    Only where a value is safe without knowing the data: the open end of a range
    (date / number compared with >=, <=, BETWEEN) gets a bound that covers all rows,
    a LIKE pattern gets '%', TOP/LIMIT gets 1000. Equality parameters (WHERE Id = @Id)
    are left for the user -- any guess would compare an arbitrary slice.
    Returns {name: {"value": str, "reason": str}}."""
    have = {k.lstrip("@").lower() for k, v in (given or {}).items() if str(v).strip() != ""}
    out = {}
    for prm in static_result.get("params", []):
        name, typ = prm["name"], str(prm.get("type") or "")
        if name.lower() in have or prm.get("default") is not None or prm.get("output"):
            continue
        use = _param_usage(source_sql, name)
        is_date, is_num = bool(_DATE_T.match(typ)), bool(_NUM_T.match(typ))
        if use == "low" or (use == "" and _LOW_NAME.search(name) and (is_date or is_num)):
            side = "low"
        elif use == "high" or (use == "" and _HIGH_NAME.search(name) and (is_date or is_num)):
            side = "high"
        else:
            side = use
        if side in ("low", "high") and is_date:
            v = "1900-01-01" if side == "low" else "2099-12-31"
            out[name] = {"value": v, "reason": f"{'start' if side == 'low' else 'end'} of a date range — covers every row"}
        elif side in ("low", "high") and is_num:
            v = "-999999999" if side == "low" else "999999999"
            out[name] = {"value": v, "reason": f"{'lower' if side == 'low' else 'upper'} bound of a numeric range — covers every row"}
        elif side == "like":
            out[name] = {"value": "%", "reason": "LIKE pattern — matches every row"}
        elif side == "top" and is_num:
            out[name] = {"value": "1000", "reason": "TOP / LIMIT size"}
    return out


def sample_function_args(static_result: dict, names: list[str]) -> dict:
    """Test inputs for a scalar / table function's parameters (no table to sample from):
    the source and the converted function get the same value, so any valid value of the
    declared type is a fair test. {name: {"value", "reason"}}."""
    out = {}
    types = {p["name"].lower(): str(p.get("type") or "").upper() for p in static_result.get("params", [])}
    for n in names:
        t, low = types.get(n.lower(), ""), n.lower()
        if re.match(r"^(DATETIME2?|SMALLDATETIME|DATETIMEOFFSET|TIMESTAMP)", t):
            v = "2024-06-15 10:30:00"
        elif re.match(r"^DATE\b", t):
            v = "2024-06-15"
        elif re.match(r"^(BIT|BOOL)", t):
            v = "1"
        elif re.match(r"^(DECIMAL|NUMERIC|MONEY|SMALLMONEY|FLOAT|REAL|DOUBLE)", t):
            v = "123.45"
        elif re.match(r"^(TINYINT|SMALLINT|INT|INTEGER|BIGINT)", t):
            v = "2024" if "year" in low else ("6" if "month" in low else "1")
        elif "email" in low or "mail" in low:
            v = "john.doe@example.com"
        elif re.search(r"phone|mobile", low):
            v = "+1-555-0100"
        elif re.match(r"^(N?VARCHAR|N?CHAR|N?TEXT|STRING)", t) or not t:
            v = "Sample"
        else:
            continue
        out[n] = {"value": v, "reason": f"test input for the function ({t.lower() or 'text'})"}
    return out


def missing_param_values(static_result: dict, param_values: dict) -> list[str]:
    vals = {k.lstrip("@").lower() for k, v in (param_values or {}).items() if str(v).strip() != ""}
    return [p["name"] for p in static_result.get("params", [])
            if p["name"].lower() not in vals and p.get("default") in (None,) and not p.get("output")]


def _snowflake_exec_statement(object_name: str, otype: str, static_result: dict, param_values: dict,
                              database: str = "", schema: str = ""):
    parts = [p for p in _clean_ident(static_result.get("source_object") or object_name).split(".") if p]
    if len(parts) == 1 and schema:
        parts = [schema] + parts
    if len(parts) == 2 and database:
        parts = [database] + parts
    if not all(re.match(r"^[A-Za-z_$][\w$]*$", p) for p in parts):
        return None, f"Unsupported object name '{object_name}'."
    fq = ".".join(parts)
    if otype == "view":
        return f"SELECT * FROM {fq}", []
    vals = {k.lstrip("@:").lower(): v for k, v in (param_values or {}).items()}
    args, holes = [], []
    for prm in static_result.get("params", []):
        v = vals.get(prm["name"].lower())
        if v is None or str(v).strip() == "":
            if prm.get("default") not in (None,):
                break                      # trailing defaults: let Snowflake apply them
            return None, f"Enter a value for {prm['name']} to run the source side."
        args.append(v)
        holes.append("%s")
    call_args = ", ".join(holes)
    if otype == "stored_procedure":
        return f"CALL {fq}({call_args})", args
    if otype == "udf":
        if static_result.get("returns_table"):
            return f"SELECT * FROM TABLE({fq}({call_args}))", args
        return f"SELECT {fq}({call_args}) AS RESULT", args
    return None, f"Unsupported object type '{otype}'."


def _pg_exec_statement(object_name: str, otype: str, static_result: dict, param_values: dict, schema: str = ""):
    """Redshift / PostgreSQL: SELECT from a view or function, CALL a procedure (%s placeholders)."""
    parts = [p for p in _clean_ident(static_result.get("source_object") or object_name).split(".") if p]
    if len(parts) == 1 and schema:
        parts = [schema] + parts
    parts = parts[-2:]
    if not all(re.match(r"^[A-Za-z_][\w$]*$", p) for p in parts):
        return None, f"Unsupported object name '{object_name}'."
    fq = ".".join(f'"{p}"' if not p.islower() else p for p in parts)
    if otype == "view":
        return f"SELECT * FROM {fq}", []
    vals = {k.lstrip("@:").lower(): v for k, v in (param_values or {}).items()}
    args, holes = [], []
    for prm in static_result.get("params", []):
        v = vals.get(prm["name"].lower())
        if prm.get("output") and v in (None, ""):
            holes.append("NULL")              # INOUT / OUT: NULL is the neutral input
            continue
        if v is None or str(v).strip() == "":
            if prm.get("default") is not None:
                break
            return None, f"Enter a value for {prm['name']} to run the source side."
        args.append(v)
        holes.append("%s")
    call_args = ", ".join(holes)
    if otype == "stored_procedure":
        return f"CALL {fq}({call_args})", args
    if otype == "udf":
        if static_result.get("returns_table"):
            return f"SELECT * FROM {fq}({call_args})", args
        return f"SELECT {fq}({call_args}) AS result", args
    return None, f"Unsupported object type '{otype}'."


# Placeholder values in the args of an Oracle / Teradata statement for OUT parameters:
# the caller binds an output variable (Oracle) or nothing (Teradata names the parameter).
OUT_CURSOR = "__out_refcursor__"
OUT_SCALAR = "__out_scalar__"
_ORA_IDENT = re.compile(r"^[A-Za-z_][\w$#]*$")


def _oracle_exec_statement(object_name: str, otype: str, static_result: dict, param_values: dict, schema: str = ""):
    """Oracle: SELECT from a view / pipelined function, SELECT f(...) FROM DUAL for a scalar
    function, an anonymous block calling a procedure (results from a SYS_REFCURSOR OUT
    parameter or DBMS_SQL.RETURN_RESULT). Named notation so parameters left empty keep their
    DEFAULT. '?' placeholders (rdbms_client.bind_style turns them into :1, :2, ...)."""
    parts = [p for p in _clean_ident(static_result.get("source_object") or object_name).split(".") if p]
    if len(parts) == 1 and schema:
        parts = [schema] + parts
    parts = parts[-3:]                        # owner.package.member
    if not all(_ORA_IDENT.match(p) for p in parts):
        return None, f"Unsupported object name '{object_name}'."
    fq = ".".join(parts)                      # unquoted: Oracle folds to the upper-case catalogue name
    if otype == "view":
        return f"SELECT * FROM {fq}", []
    vals = {k.lstrip("@:").lower(): v for k, v in (param_values or {}).items()}
    args, named = [], []
    for prm in static_result.get("params", []):
        pname = prm["name"]
        if not _ORA_IDENT.match(pname):
            return None, f"Unsupported parameter name '{pname}'."
        v = vals.get(pname.lower())
        ptype = (prm.get("type") or "").upper()
        if prm.get("output") and "REFCURSOR" in ptype.replace("_", "").replace(" ", ""):
            named.append(f"{pname} => ?")
            args.append(OUT_CURSOR)
            continue
        if prm.get("output") and v in (None, ""):
            named.append(f"{pname} => ?")
            args.append(OUT_SCALAR)
            continue
        if v is None or str(v).strip() == "":
            if prm.get("default") is not None:
                continue                      # named notation: the DEFAULT applies
            return None, f"Enter a value for {pname} to run the source side."
        named.append(f"{pname} => ?")
        args.append(v)
    call = f"{fq}({', '.join(named)})" if named else fq
    if otype == "stored_procedure":
        return f"BEGIN {call}; END;", args
    if otype == "udf":
        if OUT_CURSOR in args or OUT_SCALAR in args:
            return None, "Functions with OUT parameters can't be called from SQL; only the Databricks side was run."
        if static_result.get("returns_table"):
            return f"SELECT * FROM TABLE({call})", args
        return f"SELECT {call} AS result FROM DUAL", args
    return None, f"Unsupported object type '{otype}'."


def _teradata_exec_statement(object_name: str, otype: str, static_result: dict, param_values: dict,
                             schema: str = ""):
    """Teradata: SELECT from a view, CALL a procedure (OUT parameters named, dynamic result
    sets returned), EXEC a macro, SELECT a scalar / table function. '?' placeholders (qmark)."""
    parts = [p for p in _clean_ident(static_result.get("source_object") or object_name).split(".") if p]
    if len(parts) == 1 and schema:
        parts = [schema] + parts
    parts = parts[-2:]
    if not all(re.match(r"^[A-Za-z_$#][\w$#]*$", p) for p in parts):
        return None, f"Unsupported object name '{object_name}'."
    fq = ".".join('"' + p + '"' for p in parts)
    if otype == "view":
        return f"SELECT * FROM {fq}", []
    vals = {k.lstrip("@:").lower(): v for k, v in (param_values or {}).items()}
    macro = (static_result.get("source_kind") or "").upper() == "MACRO"
    args, holes = [], []
    for prm in static_result.get("params", []):
        pname = prm["name"]
        v = vals.get(pname.lower())
        if prm.get("output") and v in (None, "") and not macro:
            if not re.match(r"^[A-Za-z_]\w*$", pname):
                return None, f"Unsupported parameter name '{pname}'."
            holes.append(pname)               # Teradata CALL names an OUT parameter
            continue
        if v is None or str(v).strip() == "":
            if macro and prm.get("default") is not None:
                continue
            return None, f"Enter a value for {pname} to run the source side."
        holes.append(f"{pname} = ?" if macro else "?")
        args.append(v)
    call_args = ", ".join(holes)
    if otype == "stored_procedure":
        if macro:
            return f"EXEC {fq}" + (f"({call_args})" if call_args else ""), args
        return f"CALL {fq}({call_args})", args
    if otype == "udf":
        if static_result.get("returns_table"):
            return f"SELECT * FROM TABLE({fq}({call_args})) AS t", args
        return f'SELECT {fq}({call_args}) AS "result"', args
    return None, f"Unsupported object type '{otype}'."


def source_exec_statement(object_name: str, object_type: str, static_result: dict, param_values: dict,
                          dialect: str = "tsql", database: str = "", schema: str = ""):
    """(sql, args) that returns the source object's result set, or (None, reason)."""
    otype = (object_type or "").lower()
    if otype == "procedure":
        otype = "stored_procedure"
    if dialect == "snowflake":
        return _snowflake_exec_statement(object_name, otype, static_result, param_values, database, schema)
    if dialect in ("redshift", "postgres"):
        return _pg_exec_statement(object_name, otype, static_result, param_values, schema)
    if dialect == "oracle":
        return _oracle_exec_statement(object_name, otype, static_result, param_values, schema)
    if dialect == "teradata":
        return _teradata_exec_statement(object_name, otype, static_result, param_values, schema)
    if dialect != "tsql":
        return None, f"Running {DIALECT_LABEL.get(dialect, dialect)} objects on the source is not supported yet."
    q = ".".join(f"[{p}]" for p in _clean_ident(object_name).split("."))
    if otype == "view":
        return f"SELECT * FROM {q}", []
    vals = {k.lstrip("@").lower(): v for k, v in (param_values or {}).items()}
    args, assigns = [], []
    for prm in static_result.get("params", []):
        if prm.get("output"):
            continue
        v = vals.get(prm["name"].lower())
        if v is None or str(v).strip() == "":
            continue                      # let the proc use its own default
        assigns.append(f"@{prm['name']} = ?")
        args.append(v)
    if otype == "stored_procedure":
        return f"EXEC {q} " + ", ".join(assigns), args
    if otype == "udf":
        # T-SQL functions take every argument positionally; DEFAULT uses the declared default.
        holes, fargs = [], []
        for prm in static_result.get("params", []):
            v = vals.get(prm["name"].lower())
            if v is None or str(v).strip() == "":
                if prm.get("default") is None:
                    return None, f"Enter a value for @{prm['name']} to run the source side."
                holes.append("DEFAULT")
                continue
            holes.append("?")
            fargs.append(v)
        call = f"{q}({', '.join(holes)})"
        if static_result.get("returns_table"):
            return f"SELECT * FROM {call}", fargs
        return f"SELECT {call} AS result", fargs
    return None, f"Unsupported object type '{object_type}'."


_EQ_COL = r"(?:\[?(?P<a>\w+)\]?\.)?\[?(?P<c>[A-Za-z_]\w*)\]?"
_EQ_EXPR = re.compile(r"(?:(?P<fn>YEAR|MONTH|DAY)\s*\(\s*" + _EQ_COL + r"\s*\)|" + _EQ_COL.replace("?P<a>", "?P<a2>")
                      .replace("?P<c>", "?P<c2>") + r")$", re.I)
_SQL_WORDS = {"and", "or", "not", "where", "on", "set", "select", "when", "then", "else", "case", "null", "is",
              "in", "exists", "declare", "return", "returns", "begin", "end", "if", "while"}


def eq_param_probes(static_result: dict, source_sql: str, names: list[str], dialect: str = "tsql") -> dict:
    """T-SQL read-only queries that sample a real value for parameters compared with
    `=` (WHERE CustomerId = @CustomerId, YEAR(d) = @Year), so Run & compare compares a
    slice that has rows instead of asking the user to type one.

    Returns {param: [(sql, label), ...]} — one candidate per source table that may hold
    the column; the most frequent non-NULL value is picked. Identifiers are validated
    (word characters only) and bracket-quoted; no value from the source text is ever
    interpolated as a literal.

    dialect "oracle" / "teradata": parameters are bare names (or :name) in PL/SQL / SPL,
    identifiers are left unquoted (both fold case like the catalogue) and the row limit is
    FETCH FIRST / TOP (rdbms_client.probe_query)."""
    clean = _strip_sql_comments(source_sql or "")
    tables = [t for t in static_result.get("source_tables", []) if re.match(r"^[\w.\[\]\"]+$", t or "")]
    plain = dialect in ("oracle", "teradata")
    out = {}
    for name in names:
        p = (r"(?<![\w$#.]):?" if plain else r"@") + re.escape(name) + r"\b"
        exprs = []
        for m in re.finditer(r"((?:YEAR|MONTH|DAY)\s*\(\s*[\w.\[\]]+\s*\)|[\w.\[\]]+)\s*=\s*" + p, clean, re.I):
            exprs.append(m.group(1))
        for m in re.finditer(p + r"\s*=\s*((?:YEAR|MONTH|DAY)\s*\(\s*[\w.\[\]]+\s*\)|[\w.\[\]]+)", clean, re.I):
            exprs.append(m.group(1))
        cands, seen = [], set()
        for e in exprs:
            m = _EQ_EXPR.match(e.strip())
            if not m:
                continue
            col = m.group("c") or m.group("c2")
            fn = (m.group("fn") or "").upper()
            if not col or col.lower() in _SQL_WORDS or col.startswith("@"):
                continue
            if plain and col.lower() == name.lower():
                continue
            if plain:
                sel = f"EXTRACT({fn} FROM {col})" if fn else col
            else:
                sel = f"{fn}([{col}])" if fn else f"[{col}]"
            for t in tables:
                parts = [x.strip('[]"') for x in t.split(".") if x.strip('[]"')]
                if not parts or not all(re.match(r"^\w+$", x) for x in parts):
                    continue
                fq = ".".join(parts[-2:]) if plain else ".".join(f"[{x}]" for x in parts[-2:])
                key = (sel, fq)
                if key in seen:
                    continue
                seen.add(key)
                label = f"{'.'.join(parts[-2:])}.{col}" + (f" ({fn.lower()})" if fn else "")
                if plain:
                    import rdbms_client
                    cands.append((rdbms_client.probe_query(dialect, sel, fq), label))
                else:
                    cands.append((f"SELECT TOP 1 {sel} AS v FROM {fq} WHERE [{col}] IS NOT NULL "
                                  f"GROUP BY {sel} ORDER BY COUNT(*) DESC", label))
        if cands:
            out[name] = cands
    return out


def profile_rows(columns: list[str], rows: list, capped: bool = False, scalar: bool = False) -> dict:
    """COUNT / columns / SUM of numeric columns for a fetched source result.
    scalar=True: the source returns one value (CALL of a proc RETURNing a number /
    string, scalar function) — compared by value, not by column name."""
    sums = {}
    for i, c in enumerate(columns):
        tot, numeric = 0.0, False
        for r in rows:
            v = r[i]
            if isinstance(v, bool) or v is None:
                continue
            try:
                if isinstance(v, (int, float)) or type(v).__name__ == "Decimal":
                    tot += float(v)
                    numeric = True
            except (TypeError, ValueError):
                pass
        if numeric:
            sums[c] = tot
    prof = {"row_count": len(rows), "columns": list(columns), "sums": sums, "capped": capped}
    if scalar and len(rows) == 1 and len(columns) == 1:
        v = rows[0][0]
        prof["scalar"] = True
        prof["value"] = None if v is None else str(v)
    return prof


def _scalar_compare(src: dict, tgt: dict) -> list[dict]:
    """Source returned a single value; find it in the notebook's one-row result."""
    sv = src.get("value")
    if tgt.get("row_count") != 1:
        return [_chk("exec_value", "Returned value", FAIL,
                     f"Source returns one value; the notebook result has {tgt.get('row_count')} rows.")]
    vals = (tgt.get("first_row") or {})
    if sv is None:
        ok = any(v is None for v in vals.values())
        return [_chk("exec_value", "Returned value", PASS if ok else WARN,
                     "Source returned NULL" + ("; so does the notebook." if ok else "; the notebook row has no NULL value."))]
    try:
        sf = float(sv)
        for c, v in vals.items():
            try:
                if v is not None and abs(float(v) - sf) < max(0.01, abs(sf) * 1e-6):
                    return [_chk("exec_value", "Returned value", PASS, f"Same value on both sides: {sv} (column {c}).")]
            except (TypeError, ValueError):
                continue
    except (TypeError, ValueError):
        for c, v in vals.items():
            if v is not None and str(v).strip() == sv.strip():
                return [_chk("exec_value", "Returned value", PASS, f"Same value on both sides: {sv!r} (column {c}).")]
    shown = ", ".join(f"{c}={v}" for c, v in list(vals.items())[:6])
    return [_chk("exec_value", "Returned value", FAIL, f"Source returned {sv}; notebook returned {shown or 'nothing'}.")]


def compare_profiles(src: dict, tgt: dict) -> dict:
    """Reconciliation-style comparison of source vs converted result."""
    checks = []
    if not tgt.get("executed"):
        checks.append(_chk("exec_run", "Notebook run", FAIL, tgt.get("error") or "Notebook failed."))
        return {"status": FAIL, "checks": checks}
    checks.append(_chk("exec_run", "Notebook run", PASS,
                       f"Ran on serverless; compared {tgt.get('result_source') or 'result'}."))
    if not src:
        # Only half the check ran: never report PASS for a result nobody compared.
        checks.append(_chk("exec_cmp", "Source comparison", WARN,
                           "NOT COMPARED — the source query did not run, so only the Databricks side was "
                           "executed. The reason is under 'Source side'."))
        return {"status": overall(checks), "checks": checks}

    sc, tc = src.get("row_count"), tgt.get("row_count")
    if tc is None:
        checks.append(_chk("exec_count", "Row count", FAIL,
                           tgt.get("error") or "The notebook ran but produced no result DataFrame to compare "
                                               "(assign the final rows to result_df or display(df))."))
        return {"status": overall(checks), "checks": checks}
    if sc is None:
        checks.append(_chk("exec_cmp", "Source comparison", WARN,
                           "NOT COMPARED — " + (src.get("error") or "the source result is not available; only the "
                                                                   "Databricks side was executed.")))
        return {"status": overall(checks), "checks": checks}
    if src.get("scalar"):
        checks.extend(_scalar_compare(src, tgt))
        return {"status": overall(checks), "checks": checks}
    if sc == tc:
        checks.append(_chk("exec_count", "Row count", PASS, f"{sc:,} rows on both sides."))
    elif src.get("capped") or tgt.get("result_source") == "display()":
        checks.append(_chk("exec_count", "Row count", WARN,
                           f"Source {sc:,} vs Databricks {tc:,} — one side was capped (fetch limit / display limit)."))
    else:
        diff = abs((sc or 0) - (tc or 0))
        checks.append(_chk("exec_count", "Row count", FAIL, f"Source {sc:,} vs Databricks {tc:,} rows (Δ {diff:,})."))

    s_cols = {c.lower(): c for c in src.get("columns", [])}
    t_cols = {c.lower(): c for c in tgt.get("columns", [])}
    miss = [s_cols[k] for k in s_cols if k not in t_cols]
    extra_all = [t_cols[k] for k in t_cols if k not in s_cols]
    # Audit columns the migration pipeline adds to every silver table (__landing_ts, __batch_id,
    # _rescued_data, …) come along with SELECT * — not a difference in the converted logic.
    audit = [c for c in extra_all if _PIPELINE_COL.match(c)]
    extra = [c for c in extra_all if not _PIPELINE_COL.match(c)]
    note = f" ({len(audit)} pipeline audit column(s) ignored)" if audit else ""
    if miss:
        checks.append(_chk("exec_cols", "Result columns", FAIL,
                           f"{len(miss)} source column(s) missing from the Databricks result.", miss + [f"+{e}" for e in extra]))
    elif extra:
        checks.append(_chk("exec_cols", "Result columns", WARN,
                           f"Databricks result has {len(extra)} extra column(s){note}.", extra))
    else:
        checks.append(_chk("exec_cols", "Result columns", PASS, f"Same {len(s_cols)} column(s){note}."))

    if src.get("capped"):
        # Totals of a capped source fetch can never match the full Databricks result.
        checks.append(_chk("exec_sums", "Numeric SUMs", INFO,
                           f"Not compared — the source result was capped at {sc:,} rows."))
        return {"status": overall(checks), "checks": checks}

    t_sums = {k.lower(): v for k, v in (tgt.get("sums") or {}).items()}
    bad, warn = [], []
    n = 0
    for c, s in (src.get("sums") or {}).items():
        if c.lower() not in t_sums:
            continue
        n += 1
        s = float(s or 0.0)
        b = float(t_sums[c.lower()] or 0.0)
        var = abs(s - b)
        pct = (var / abs(s) * 100) if s != 0 else (0.0 if var < 0.01 else 100.0)
        # Same thresholds as the per-table reconciliation task.
        # float SUMs of very large totals differ in the last digits between engines
        st = PASS if (var < 0.01 or pct < 1e-7) else (WARN if pct < 0.01 else FAIL)
        line = f"{c}: source {s:,.4f} vs Databricks {b:,.4f} (Δ {pct:.4f}%)"
        if st == FAIL:
            bad.append(line)
        elif st == WARN:
            warn.append(line)
    if n:
        if bad:
            checks.append(_chk("exec_sums", "Numeric SUMs", FAIL, f"{len(bad)} of {n} numeric column total(s) differ.", bad + warn))
        elif warn:
            checks.append(_chk("exec_sums", "Numeric SUMs", WARN, "Totals differ by < 0.01% (rounding).", warn))
        else:
            checks.append(_chk("exec_sums", "Numeric SUMs", PASS, f"All {n} numeric column total(s) match."))
    return {"status": overall(checks), "checks": checks}


def parse_harness_output(notebook_result: str) -> dict:
    try:
        d = json.loads(notebook_result or "")
    except (TypeError, ValueError):
        d = None
    if isinstance(d, dict) and "executed" in d:
        return d
    return {"executed": False,
            "error": "The harness did not return its result (the notebook may have ended the run itself). "
                     "Output: " + (str(notebook_result) if notebook_result else "none")[:300]}


# ═══════════════════════════════════════════════════════════════════════════
# AI review prompt
# ═══════════════════════════════════════════════════════════════════════════

AI_REVIEW_SYSTEM = """You review a SQL object ({dialect}) and its PySpark conversion for Databricks.
Compare the source and target logic step by step (each CTE / statement against the DataFrame
step that implements it) and report only differences that would change results or fail at
runtime: filters and their values, join types and keys, NULL handling (ISNULL/NVL/COALESCE,
NULL + string, NULL comparisons), integer vs decimal division (Snowflake '/' returns a decimal,
T-SQL int/int truncates), DIV0/DIV0NULL, data types/precision (NUMBER -> decimal(38,0)), rounding,
date math (DATEDIFF boundaries and argument order, DATEADD), ordering/TOP/LIMIT, grouping grain,
DISTINCT vs UNION/UNION ALL, window partitions/order/frames, parameter handling and defaults,
missing IF/ELSE branches, procedural RETURN values, lost writes (a VIEW must be created in
Unity Catalog, not only displayed), and Spark runtime errors (unresolved columns/aliases,
source database names like DB.SCHEMA.TABLE that do not exist in Unity Catalog).
Not differences (do not report): a temp table rebuilt as a temp view or DataFrame; integer
results held in a wider integer type (COUNT as BIGINT vs NUMBER(18,0)); widget/parameter
plumbing; catalog/schema placeholders replacing database.schema prefixes. Report a type change
only when values or precision change (decimal -> double rounding, truncation).
Facts about {dialect}: {facts}
A deterministic structural comparison is given; confirm or refute its findings and add what it
cannot see (expressions, semantics). Ignore style and formatting. Think briefly.
Respond ONLY with JSON:
{{"verdict":"pass|warn|fail","summary":"one sentence","issues":[{{"severity":"fail|warn","issue":"...","fix":"..."}}]}}"""


def ai_review_messages(name: str, source_sql: str, pyspark_code: str, static_result: dict | None = None) -> list[dict]:
    known = ""
    dkey = (static_result or {}).get("dialect") or detect_dialect(source_sql or "")
    dialect = DIALECT_LABEL.get(dkey, "SQL")
    if static_result:
        found = [f"- {c['label']}: {c['detail']}" for c in static_result.get("checks", []) if c["status"] in (FAIL, WARN)]
        if found:
            known = "\n\nStatic checks already found (do not repeat, add what they miss):\n" + "\n".join(found)
        matrix = static_result.get("logic") or []
        if matrix:
            known += "\n\nStructural logic comparison (source | target | status):\n" + "\n".join(
                f"- {m['dimension']}: {m['source']} | {m['target']} | {m['status']}"
                + (f" ({m['detail']})" if m.get("detail") else "") for m in matrix)
    return [
        {"role": "system", "content": AI_REVIEW_SYSTEM.format(
            dialect=dialect, facts=sql_dialects.REVIEW_FACTS.get(dkey, "standard SQL semantics."))},
        {"role": "user", "content": f"Object: {name} ({dialect})\n\n```sql\n{(source_sql or '')[:AI_SOURCE_MAX]}\n```\n\n"
                                    f"```python\n{(pyspark_code or '')[:AI_CODE_MAX]}\n```{known}"},
    ]


def parse_ai_review(text: str) -> dict:
    """Verdict JSON from the model's reply. A reply with no verdict (empty, cut off
    while reasoning, or raw content blocks) is SKIP — never shown as a summary."""
    raw = (text or "").strip()
    d = {}
    for m in re.finditer(r"\{.*\}", raw, re.S):
        try:
            cand = json.loads(m.group(0))
        except ValueError:
            continue
        if isinstance(cand, dict) and "verdict" in cand:
            d = cand
            break
    if not d:
        fence = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", raw, re.S)
        if fence:
            try:
                d = json.loads(fence.group(1))
            except ValueError:
                d = {}
    verdict = str(d.get("verdict", "")).lower()
    if verdict not in (PASS, WARN, FAIL):
        looks_raw = (not raw) or raw.startswith(("[{", "{'type'")) or "'signature'" in raw or "summary_text" in raw
        return {"status": SKIP, "no_verdict": True,
                "summary": "AI review returned no verdict" + ("" if looks_raw else ": " + raw[:300]) + ".",
                "issues": []}
    issues = [i for i in d.get("issues", []) if isinstance(i, dict)][:15]
    return {"status": verdict, "summary": str(d.get("summary", ""))[:500], "issues": issues}
