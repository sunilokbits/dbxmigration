"""Source-vs-target logic comparison for the Deploy page Validate step.

Builds the same "logic profile" from both sides and diffs it:

* source  — the T-SQL object, parsed with sqlglot (tsql dialect) after
  control-flow noise (BEGIN/END, TRY/CATCH, IF, cursors, transactions) is
  stripped so each SELECT / INSERT / UPDATE / DELETE / MERGE parses on its own;
* target  — the PySpark notebook, read with Python's ``ast``: DataFrame calls
  (join/filter/groupBy/agg/Window/distinct/union/limit/orderBy/when) plus any
  Spark SQL inside ``spark.sql`` / ``F.expr`` / ``selectExpr`` / string filters,
  which is parsed with sqlglot (spark dialect) the same way as the source.

A profile is a bag of logic elements per dimension (join types and keys,
filter columns and values, grouping keys, aggregates, window functions,
DISTINCT, set operations, TOP/LIMIT, CASE values). It is order- and
structure-agnostic, so a CTE that became a chained DataFrame still matches.

Pure Python; returns check dicts in the notebook_validator format plus a
side-by-side matrix for the UI.
"""
from __future__ import annotations

import ast
import re
from collections import Counter

try:
    import sqlglot
    from sqlglot import exp
except Exception:                       # pragma: no cover - dependency missing
    sqlglot = None
    exp = None

PASS, WARN, FAIL, INFO = "pass", "warn", "fail", "info"

_AGG_CANON = {
    "sum": "sum", "avg": "avg", "mean": "avg", "min": "min", "max": "max", "count": "count",
    "countdistinct": "count_distinct", "count_distinct": "count_distinct",
    "approx_count_distinct": "count_distinct", "approxcountdistinct": "count_distinct",
    "approxdistinct": "count_distinct",
    "sumdistinct": "sum", "sum_distinct": "sum", "stddev": "stddev", "stddev_samp": "stddev",
    "stddevsamp": "stddev", "std": "stddev", "stddev_pop": "stddev_pop", "stddevpop": "stddev_pop",
    "variance": "variance", "var_samp": "variance", "varsamp": "variance", "var_pop": "var_pop",
    "variancepop": "var_pop", "first": "first", "last": "last", "first_value": "first",
    "firstvalue": "first", "last_value": "last", "lastvalue": "last",
    "collect_list": "string_agg", "collect_set": "string_agg", "arrayagg": "string_agg",
    "groupconcat": "string_agg", "string_agg": "string_agg", "listagg": "string_agg",
    "median": "median", "percentile_approx": "percentile", "percentilecont": "percentile",
}
_WIN_ONLY = {"rank", "dense_rank", "row_number", "ntile", "lag", "lead", "percent_rank", "cume_dist"}
_WIN_CANON = {"rank": "rank", "denserank": "dense_rank", "dense_rank": "dense_rank",
              "rownumber": "row_number", "row_number": "row_number", "ntile": "ntile",
              "lag": "lag", "lead": "lead", "percentrank": "percent_rank", "percent_rank": "percent_rank",
              "cumedist": "cume_dist", "cume_dist": "cume_dist"}
_JOIN_CANON = {"inner": "inner", "": "inner", "left": "left", "leftouter": "left", "left_outer": "left",
               "right": "right", "rightouter": "right", "right_outer": "right", "full": "full",
               "outer": "full", "fullouter": "full", "full_outer": "full", "cross": "cross",
               "semi": "semi", "leftsemi": "semi", "left_semi": "semi", "anti": "anti",
               "leftanti": "anti", "left_anti": "anti"}
_LIT_SKIP = {"", "0", "1", "true", "false", "none", "null"}


def _n(name) -> str:
    """Case/underscore/alias-insensitive column key: o.Customer_ID -> customerid."""
    s = str(name or "").split(".")[-1]
    return re.sub(r"[\W_]", "", s.lower())


def _lit(v) -> str:
    s = str(v).strip().strip("'\"").lower()
    try:
        f = float(s)
        s = str(int(f)) if f == int(f) else str(f)
    except ValueError:
        pass
    return s


def empty_profile() -> dict:
    return {"joins": Counter(), "join_keys": set(), "filter_cols": set(), "filter_lits": set(),
            "group_by": set(), "aggs": set(), "windows": set(), "win_partitions": set(),
            "distinct": False, "set_ops": Counter(), "limit": None, "order_by": set(),
            "case_lits": set(), "all_cols": set(), "all_lits": set(), "derived": {},
            "statements": 0, "unparsed": 0}


# ═══════════════════════════════════════════════════════════════════════════
# SQL side (sqlglot) — used for the T-SQL source and for Spark SQL strings
# ═══════════════════════════════════════════════════════════════════════════

_CTRL = re.compile(
    r"\bBEGIN\s+TRY\b|\bEND\s+TRY\b|\bBEGIN\s+TRAN(?:SACTION)?\b(?:\s+\w+)?|"
    r"\bCOMMIT(?:\s+TRAN(?:SACTION)?)?\b|\bROLLBACK(?:\s+TRAN(?:SACTION)?)?\b|"
    r"\bSET\s+(?:NOCOUNT|XACT_ABORT|ANSI_NULLS|QUOTED_IDENTIFIER)\s+(?:ON|OFF)\b", re.I)
_STMT_START = re.compile(r"\b(SELECT|INSERT|UPDATE|DELETE|MERGE|WITH|DECLARE|SET|RETURN|EXEC|EXECUTE|PRINT|"
                         r"DROP|CREATE|TRUNCATE|RAISERROR|THROW|BEGIN|IF|WHILE|OPEN|CLOSE|FETCH|DEALLOCATE)\b", re.I)


def _blank_strings(sql: str) -> str:
    """Same-length copy with string literal contents blanked (for keyword scans)."""
    return re.sub(r"'(?:[^']|'')*'", lambda m: "'" + " " * (len(m.group(0)) - 2) + "'", sql)


def _depth_at(masked: str) -> list[int]:
    d, out = 0, []
    for ch in masked:
        if ch == "(":
            d += 1
        out.append(d)
        if ch == ")":
            d -= 1
    return out


def prepare_tsql(sql: str) -> str:
    """Strip CREATE header and control flow so data statements parse one by one."""
    s = re.sub(r"/\*.*?\*/", " ", sql or "", flags=re.S)
    s = re.sub(r"--[^\n]*", " ", s)
    s = re.sub(r"(?im)^\s*GO\s*$", ";", s)
    head = re.search(r"\bCREATE\s+(?:OR\s+ALTER\s+)?(?:PROC(?:EDURE)?|FUNCTION|VIEW)\s+[\w\.\[\]\"]+\s*(.*?)\bAS\b",
                     s, re.I | re.S)
    if head:
        s = s[head.end():]
    s = re.sub(r"\bBEGIN\s+CATCH\b.*?\bEND\s+CATCH\b", ";", s, flags=re.I | re.S)
    s = _CTRL.sub(";", s)
    # DECLARE c CURSOR ... FOR SELECT -> SELECT ; FETCH/OPEN/CLOSE/DEALLOCATE lines -> ;
    s = re.sub(r"\bDECLARE\s+\w+\s+(?:[\w\s]*?)CURSOR\b[\w\s]*?\bFOR\b", ";", s, flags=re.I)
    s = re.sub(r"\b(?:FETCH|OPEN|CLOSE|DEALLOCATE)\b[^;\n]*", ";", s, flags=re.I)
    s = re.sub(r"\bRETURNS\b\s+[@\w]+\s*(?:TABLE\b)?", " ", s, flags=re.I) if not head else s

    # BEGIN/END blocks (not CASE...END) and IF/WHILE conditions -> statement breaks.
    masked = _blank_strings(s)
    depth = _depth_at(masked)
    out, i, stack = [], 0, []
    tokens = list(re.finditer(r"\b(CASE|BEGIN|END|IF|WHILE|ELSE)\b", masked, re.I))
    cut = []                                  # (start, end, replacement)
    for t in tokens:
        w = t.group(1).upper()
        if w == "CASE":
            stack.append("case")
        elif w == "BEGIN":
            stack.append("begin")
            cut.append((t.start(), t.end(), ";"))
        elif w == "END":
            kind = stack.pop() if stack else "begin"
            if kind == "begin":
                cut.append((t.start(), t.end(), ";"))
        elif w == "ELSE":
            if not (stack and stack[-1] == "case"):
                cut.append((t.start(), t.end(), ";"))
        elif w in ("IF", "WHILE") and depth[t.start()] == 0:
            # condition runs to the next statement keyword at depth 0
            j = t.end()
            m = None
            for m2 in _STMT_START.finditer(masked, j):
                if depth[m2.start()] == 0 and not (m2.group(1).upper() == "SELECT" and False):
                    m = m2
                    break
            end = m.start() if m else len(s)
            cut.append((t.start(), end, ";"))
    for a, b, rep in sorted(cut):
        if a < i:
            continue
        out.append(s[i:a])
        out.append(rep)
        i = b
    out.append(s[i:])
    s = "".join(out)
    s = re.sub(r"(;\s*)+", ";\n", s)
    return s


def _func_name(node) -> str:
    if isinstance(node, exp.Anonymous):
        return str(node.this or "").lower()
    return type(node).__name__.lower()


def _cols(node) -> set:
    return {_n(c.name) for c in node.find_all(exp.Column) if c.name and not c.name.startswith("@")}


def _lits(node) -> set:
    out = set()
    for lit in node.find_all(exp.Literal):
        v = _lit(lit.this)
        if v not in _LIT_SKIP:
            out.add(v)
    return out


def _agg_key(func: str, node) -> str | None:
    name = func.replace("_", "")
    canon = _AGG_CANON.get(func) or _AGG_CANON.get(name)
    if not canon:
        return None
    arg = node.this if hasattr(node, "this") else None
    if canon == "count" and isinstance(arg, exp.Distinct):
        canon = "count_distinct"
    cols = sorted(_cols(node)) if arg is not None and not isinstance(arg, exp.Star) else []
    return f"{canon}({','.join(cols) or '*'})"


def profile_sql_tree(tree, prof: dict) -> None:
    """Accumulate logic elements of one parsed SQL statement / expression."""
    if tree is None:
        return
    prof["all_cols"] |= _cols(tree)
    prof["all_lits"] |= _lits(tree)
    for j in tree.find_all(exp.Join):
        side = (j.args.get("side") or "").lower()
        kind = (j.args.get("kind") or "").lower()
        if kind in ("cross",) or (not j.args.get("on") and not j.args.get("using") and not side and kind != "semi"):
            jt = "cross"
        elif kind in ("semi", "anti"):
            jt = kind
        else:
            jt = _JOIN_CANON.get(side, "inner")
        if isinstance(j.this, exp.Lateral) or "apply" in (j.sql(dialect="tsql")[:30].lower()):
            jt = "apply"
        prof["joins"][jt] += 1
        on = j.args.get("on")
        if on is not None:
            prof["join_keys"] |= _cols(on)
        for u in j.args.get("using") or []:
            prof["join_keys"].add(_n(getattr(u, "name", u)))
    for sel in tree.find_all(exp.Select):
        if sel.args.get("distinct"):
            prof["distinct"] = True
        for key in ("where", "having"):
            w = sel.args.get(key)
            if w is not None:
                prof["filter_cols"] |= _cols(w)
                prof["filter_lits"] |= _lits(w)
        g = sel.args.get("group")
        if g is not None:
            for e in g.expressions:
                prof["group_by"] |= _cols(e)
        lim = sel.args.get("limit")
        if lim is not None:
            prof["limit"] = _lit(lim.expression.this) if getattr(lim, "expression", None) is not None and hasattr(lim.expression, "this") else "n"
        o = sel.args.get("order")
        if o is not None and (lim is not None or sel.parent is None):
            for e in o.expressions:
                prof["order_by"] |= _cols(e)
    for top in tree.find_all(exp.Limit, exp.Fetch):
        if prof["limit"] is None:
            e = top.args.get("expression") or top.args.get("count")
            prof["limit"] = _lit(e.this) if e is not None and hasattr(e, "this") else "n"
    for u in tree.find_all(exp.Union):
        prof["set_ops"]["union" if u.args.get("distinct", True) else "union_all"] += 1
    for u in tree.find_all(exp.Intersect):
        prof["set_ops"]["intersect"] += 1
    for u in tree.find_all(exp.Except):
        prof["set_ops"]["except"] += 1
    windows = list(tree.find_all(exp.Window))
    in_window = set()
    for w in windows:
        fn = w.this
        in_window.add(id(fn))
        nm = _func_name(fn)
        canon = _WIN_CANON.get(nm) or _WIN_CANON.get(nm.replace("_", "")) or \
            (_AGG_CANON.get(nm) or _AGG_CANON.get(nm.replace("_", "")))
        if canon:
            prof["windows"].add(canon)
        for p in w.args.get("partition_by") or []:
            prof["win_partitions"] |= _cols(p)
    for a in tree.find_all(exp.AggFunc):
        if id(a) in in_window or isinstance(a.parent, exp.Window):
            continue
        k = _agg_key(_func_name(a), a)
        if k:
            prof["aggs"].add(k)
    for al in tree.find_all(exp.Alias):
        if al.alias and al.this is not None:
            prof["derived"].setdefault(_n(al.alias), set()).update(_cols(al.this))
    for c in tree.find_all(exp.Case):
        prof["case_lits"] |= _lits(c)
    for c in tree.find_all(exp.If):          # IIF
        prof["case_lits"] |= _lits(c)


def prepare_snowflake(sql: str) -> str:
    return prepare_procedural(sql, "snowflake")


_HEADER_ROUTINE = re.compile(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:DEFINER\s*=\s*\S+\s+)?(?:EDITIONABLE\s+|NONEDITIONABLE\s+)?"
                             r"(?:PROCEDURE|FUNCTION|MACRO)\b", re.I)


def prepare_procedural(sql: str, dialect: str = "snowflake") -> str:
    """Procedural SQL of any non-T-SQL dialect (Snowflake Scripting, PL/pgSQL for Redshift /
    PostgreSQL, Oracle PL/SQL, MySQL, Teradata, BigQuery) -> its data statements separated
    by ';' (same idea as prepare_tsql)."""
    s = re.sub(r"/\*.*?\*/", " ", sql or "", flags=re.S)
    s = re.sub(r"--[^\n]*", " ", s)
    if dialect == "snowflake":
        s = re.sub(r"//[^\n]*", " ", s)
    body = re.search(r"\$(\w*)\$(.*)\$\1\$", s, re.S)
    routine = bool(_HEADER_ROUTINE.search(s))
    hdr = None
    if routine:
        try:
            import notebook_validator as _nv
            hdr = _nv._parse_header(s, "", dialect)     # body with $1.. replaced by parameter names
        except Exception:   # noqa: BLE001
            hdr = None
    if hdr and hdr.get("body"):
        s = hdr["body"]
    elif body:
        s = body.group(2)
    elif not routine:
        s = re.sub(r"(?is)^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:SECURE\s+|MATERIALIZED\s+|FORCE\s+)*(?:RECURSIVE\s+)?VIEW\s+"
                   r"[\w\.\"$`]+(?:\s*\([^)]*\))?\s+(?:COPY\s+GRANTS\s+)?(?:COMMENT\s*=\s*'[^']*'\s+)?AS\b", " ", s)
    if body or routine:
        # scalar SQL function: the body is one expression -> profile it as SELECT <expr>
        one = s.strip().rstrip(";").strip()
        one = re.sub(r"(?is)^RETURN\s+(?!QUERY\b)", "", one) if not re.search(r"\bBEGIN\b", one, re.I) else one
        if not re.search(r"(?is)^\s*(?:SELECT|WITH|DECLARE|BEGIN|INSERT|UPDATE|DELETE|MERGE|CREATE|LET|CALL|"
                         r"def|import|from|function|var|return)\b", one) and ";" not in one:
            lang = re.search(r"\bLANGUAGE\s+'?(\w+)", sql or "", re.I)
            if not lang or lang.group(1).upper() in ("SQL", "PLPGSQL"):
                return "SELECT " + one
    masked = _blank_strings(s)
    # DECLARE section (variable / cursor / exception declarations) up to the first BEGIN
    dm = re.search(r"\bDECLARE\b.*?\bBEGIN\b", masked, re.I | re.S)
    if dm:
        s = s[:dm.start()] + "; BEGIN" + s[dm.end():]
    s = re.sub(r"\bEXCEPTION\b(?:\s+WHEN\b.*?)(?=\bEND\b\s*;)", ";", s, flags=re.I | re.S)
    s = re.sub(r"\bINTO\s+(?:STRICT\s+)?:\w+(?:\s*,\s*:\w+)*", " ", s, flags=re.I)        # SELECT ... INTO :a, :b
    s = re.sub(r"\bINTO\s+(?:STRICT\s+)?\w+(?:\s*,\s*\w+)*\s+(?=FROM\b)", " ", s, flags=re.I)  # SELECT ... INTO v FROM
    s = re.sub(r"\bRETURN\s+QUERY\b", ";", s, flags=re.I)                               # PL/pgSQL: keep the query
    s = re.sub(r"\bPERFORM\b", "; SELECT", s, flags=re.I)
    s = re.sub(r"\b(?:LET\s+)?\w+\s*(?:\w+\s*)?:=\s*(?=\(\s*(?:SELECT|WITH)\b)", ";", s, flags=re.I)  # res := (SELECT
    s = re.sub(r"\b(?:LET\s+)?\w+(?:\s+\w+)?\s*:=[^;]*;", ";", s, flags=re.I)          # x := expr;
    s = re.sub(r"\bLET\s+\w+\s+(?:CURSOR|RESULTSET)\b[^;]*;", ";", s, flags=re.I)
    s = re.sub(r"\bRETURN\b[^;]*;", ";", s, flags=re.I)
    s = re.sub(r"\b(?:RAISE|RAISE_APPLICATION_ERROR|SIGNAL)\b[^;]*;", ";", s, flags=re.I)
    s = re.sub(r"\bDBMS_\w+\.\w+[^;]*;", ";", s, flags=re.I)
    s = re.sub(r"\bEXIT\b(?:\s+WHEN\b)?[^;]*;", ";", s, flags=re.I)
    s = re.sub(r"\bEND\s+(?:IF|FOR|WHILE|LOOP|REPEAT|CASE)\b", ";", s, flags=re.I)
    s = re.sub(r"\b(?:ELSE\s*IF|ELSIF|ELSEIF|IF)\b.*?\bTHEN\b", ";", s, flags=re.I | re.S)
    s = re.sub(r"\bFOR\s+\w+\s+IN\s+(?=\(?\s*(?:SELECT|WITH)\b)", ";", s, flags=re.I)  # FOR r IN SELECT ... LOOP
    s = re.sub(r"\bFOR\s+\w+\s+IN\b.*?\b(?:DO|LOOP)\b", ";", s, flags=re.I | re.S)
    s = re.sub(r"\bWHILE\b.*?\b(?:DO|LOOP)\b", ";", s, flags=re.I | re.S)
    s = re.sub(r"\bLOOP\b", ";", s, flags=re.I)
    s = re.sub(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:LOCAL\s+|GLOBAL\s+|MULTISET\s+)?(?:TEMP(?:ORARY)?\s+|TRANSIENT\s+|VOLATILE\s+)?"
               r"TABLE\s+[\w\.\"]+\s+AS\b", ";", s, flags=re.I)                     # CTAS: keep the SELECT
    s = re.sub(r"\bEXECUTE\s+IMMEDIATE\b[^;]*;", ";", s, flags=re.I)
    s = re.sub(r"(?<![:\w]):(?=[A-Za-z_])", "", s)                                  # :BIND -> BIND
    s = _blocks_to_breaks(s)
    s = re.sub(r"(;\s*)+", ";\n", s)
    return s


def _blocks_to_breaks(s: str) -> str:
    """BEGIN / END blocks and procedural ELSE -> ';'. CASE ... ELSE ... END is kept."""
    masked = _blank_strings(s)
    stack, cut = [], []
    for t in re.finditer(r"\b(CASE|BEGIN|END|ELSE)\b", masked, re.I):
        w = t.group(1).upper()
        if w == "CASE":
            stack.append("case")
        elif w == "BEGIN":
            stack.append("begin")
            cut.append((t.start(), t.end()))
        elif w == "END":
            if (stack.pop() if stack else "begin") == "begin":
                cut.append((t.start(), t.end()))
        elif not (stack and stack[-1] == "case"):
            cut.append((t.start(), t.end()))
    out, i = [], 0
    for a, b in cut:
        out.append(s[i:a])
        out.append(";")
        i = b
    out.append(s[i:])
    return "".join(out)


def source_profile(sql: str, dialect: str = "tsql") -> dict:
    prof = empty_profile()
    if sqlglot is None:
        prof["error"] = "sqlglot not installed"
        return prof
    if dialect and dialect != "tsql":
        text, read = prepare_procedural(sql, dialect), dialect
    else:
        text, read = prepare_tsql(sql), "tsql"
    for chunk in [c for c in text.split(";") if c.strip()]:
        if not re.search(r"\b(SELECT|INSERT|UPDATE|DELETE|MERGE|WITH)\b", chunk, re.I):
            continue
        try:
            trees = sqlglot.parse(chunk, read=read, error_level=sqlglot.ErrorLevel.IGNORE)
        except Exception:
            prof["unparsed"] += 1
            continue
        for t in trees:
            if t is None:
                continue
            if isinstance(t, exp.Command):
                prof["unparsed"] += 1
                continue
            prof["statements"] += 1
            profile_sql_tree(t, prof)
    return prof


def _parse_spark(text: str, as_expr: bool):
    if sqlglot is None or not text.strip():
        return None
    try:
        if as_expr:
            return sqlglot.parse_one(text, read="spark", error_level=sqlglot.ErrorLevel.IGNORE)
        return sqlglot.parse(text, read="spark", error_level=sqlglot.ErrorLevel.IGNORE)
    except Exception:
        return None


# ═══════════════════════════════════════════════════════════════════════════
# PySpark side (ast)
# ═══════════════════════════════════════════════════════════════════════════

def _str_of(node, svars: dict | None = None) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        parts = []
        for v in node.values:
            if isinstance(v, ast.Constant):
                parts.append(str(v.value))
            elif svars and isinstance(v, ast.FormattedValue) and isinstance(v.value, ast.Name) \
                    and v.value.id in svars:
                parts.append(svars[v.value.id])
            else:
                parts.append("x")
        return "".join(parts)
    if svars and isinstance(node, ast.Name) and node.id in svars:
        return svars[node.id]
    return None


def _string_vars(tree) -> dict:
    """{name: text} for `name = "..."` / f"..." assignments (view_sql = f\"\"\"...\"\"\")."""
    out = {}
    for n in ast.walk(tree):
        if isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name):
            t = _str_of(n.value, out)
            if t and t.strip():
                out[n.targets[0].id] = t
    return out


_CREATE_VIEW_AS = re.compile(r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP(?:ORARY)?\s+)?VIEW\s+"
                             r"(?:IF\s+NOT\s+EXISTS\s+)?[`\w.]+\s*(?:\([^)]*\)\s*)?AS\s+", re.I)


def _attr(call: ast.Call) -> str:
    f = call.func
    return f.attr if isinstance(f, ast.Attribute) else (f.id if isinstance(f, ast.Name) else "")


_COL_FUNCS = {"col", "column"}
_NON_COL_FUNCS = {"lit", "expr", "when", "otherwise", "isin", "alias", "cast", "over", "partitionBy", "orderBy",
                  "rowsBetween", "rangeBetween", "desc", "asc", "desc_nulls_last", "asc_nulls_first",
                  "date_format", "to_date", "to_timestamp", "format_string", "regexp_replace",
                  "regexp_extract", "concat_ws", "split", "like", "rlike", "contains", "startswith",
                  "endswith", "substr", "substring", "lpad", "rpad", "round", "bround"}


def _py_cols(node) -> set:
    """Column names referenced in a PySpark expression."""
    out = set()
    for n in ast.walk(node):
        if isinstance(n, ast.Call):
            a = _attr(n)
            if a in _COL_FUNCS and n.args:
                s = _str_of(n.args[0])
                if s:
                    out.add(_n(s))
            elif a in ("expr",) and n.args:
                s = _str_of(n.args[0])
                t = _parse_spark(s or "", True)
                if t is not None:
                    out |= _cols(t)
            elif a not in _NON_COL_FUNCS and isinstance(n.func, ast.Attribute) \
                    and isinstance(n.func.value, ast.Name) and n.func.value.id in ("F", "functions") and n.args:
                s = _str_of(n.args[0])
                if s and re.match(r"^[A-Za-z_][\w.]*$", s):
                    out.add(_n(s))
            # F.substring("col", 1, 2) and friends: first-arg string is a column
            elif a in ("substring", "substr", "date_format", "to_date", "round", "regexp_replace", "split",
                       "lpad", "rpad") and n.args:
                s = _str_of(n.args[0])
                if s and re.match(r"^[A-Za-z_][\w.]*$", s):
                    out.add(_n(s))
        elif isinstance(n, ast.Subscript):
            s = _str_of(n.slice)
            if s and isinstance(n.value, ast.Name):
                out.add(_n(s))
    return out


_VALUE_FUNCS = {"lit", "isin", "otherwise", "when", "like", "rlike", "startswith", "endswith", "contains",
                "between", "eqNullSafe", "fillna", "coalesce"}


def _value_const(c) -> str | None:
    if isinstance(c, ast.Constant) and isinstance(c.value, (int, float, str)) and not isinstance(c.value, bool):
        if isinstance(c.value, str) and (len(c.value) > 60 or "{" in c.value):
            return None
        v = _lit(c.value)
        return None if v in _LIT_SKIP else v
    return None


def _py_lits(node) -> set:
    """Literal values used as data (F.lit / isin / comparisons / when values / numbers),
    not column names or SQL snippets."""
    out = set()
    for n in ast.walk(node):
        if isinstance(n, ast.Compare):
            for c in [n.left, *n.comparators]:
                v = _value_const(c)
                if v:
                    out.add(v)
        elif isinstance(n, ast.BinOp):
            for c in (n.left, n.right):
                v = _value_const(c)
                if v:
                    out.add(v)
        elif isinstance(n, ast.Call):
            a = _attr(n)
            if a == "expr" and n.args:
                t = _parse_spark(_str_of(n.args[0]) or "", True)
                if t is not None:
                    out |= _lits(t)
            elif a in _VALUE_FUNCS:
                args = n.args[1:] if a == "when" else n.args
                for c in args:
                    for x in (c.elts if isinstance(c, (ast.List, ast.Tuple, ast.Set)) else [c]):
                        v = _value_const(x)
                        if v and not (a == "coalesce" and isinstance(x.value, str)):
                            out.add(v)
                if a == "when" and n.args and not isinstance(n.args[0], ast.Compare):
                    s0 = _str_of(n.args[0])
                    t = _parse_spark(s0 or "", True) if s0 else None
                    if t is not None:
                        out |= _lits(t)
        elif isinstance(n, (ast.List, ast.Tuple, ast.Set)):
            # value lists held in variables: income_types = ["Revenue", "Other Income"]
            for c in n.elts:
                v = _value_const(c)
                if v:
                    out.add(v)
        elif isinstance(n, ast.Constant) and isinstance(n.value, (int, float)) and not isinstance(n.value, bool):
            v = _value_const(n)
            if v:
                out.add(v)
    return out


def _how(call: ast.Call) -> str:
    how = None
    if len(call.args) >= 3:
        how = _str_of(call.args[2])
    for kw in call.keywords:
        if kw.arg == "how":
            how = _str_of(kw.value)
    return _JOIN_CANON.get((how or "inner").lower().replace(" ", ""), (how or "inner").lower())


def target_profile(code: str) -> dict:
    prof = empty_profile()
    src = "\n".join("" if ln.lstrip().startswith("%") else ln for ln in (code or "").splitlines())
    try:
        tree = ast.parse(src)
    except SyntaxError as e:
        prof["error"] = f"syntax error line {e.lineno}"
        return prof
    over_inner = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Call) and _attr(n) == "over" and isinstance(n.func, ast.Attribute) \
                and isinstance(n.func.value, ast.Call):
            over_inner.add(id(n.func.value))
    prof["statements"] = 1
    svars = _string_vars(tree)
    seen_sql, view_bodies = set(), []
    for n in ast.walk(tree):
        if not isinstance(n, ast.Call):
            continue
        a = _attr(n)
        first = n.args[0] if n.args else None
        s0 = _str_of(first, svars if a == "sql" else None) if first is not None else None
        is_F = isinstance(n.func, ast.Attribute) and isinstance(n.func.value, ast.Name) \
            and n.func.value.id in ("F", "functions")
        if a == "join" and isinstance(n.func, ast.Attribute) and n.args:
            prof["joins"][_how(n)] += 1
            on = n.args[1] if len(n.args) > 1 else next((k.value for k in n.keywords if k.arg == "on"), None)
            if on is not None:
                if _str_of(on):
                    prof["join_keys"].add(_n(_str_of(on)))
                elif isinstance(on, (ast.List, ast.Tuple)):
                    for e in on.elts:
                        prof["join_keys"] |= ({_n(_str_of(e))} if _str_of(e) else _py_cols(e))
                else:
                    prof["join_keys"] |= _py_cols(on)
        elif a == "count" and not n.args and not is_F and isinstance(n.func, ast.Attribute):
            prof["aggs"].add("count(*)")          # df.count() == SELECT COUNT(*)
        elif a == "crossJoin":
            prof["joins"]["cross"] += 1
        elif a in ("filter", "where") and first is not None and isinstance(n.func, ast.Attribute):
            if s0 is not None:
                t = _parse_spark(s0, True)
                if t is not None:
                    prof["filter_cols"] |= _cols(t)
                    prof["filter_lits"] |= _lits(t)
            else:
                prof["filter_cols"] |= _py_cols(first)
                prof["filter_lits"] |= _py_lits(first)
        elif a in ("groupBy", "groupby", "rollup", "cube"):
            for e in n.args:
                if _str_of(e):
                    prof["group_by"].add(_n(_str_of(e)))
                elif isinstance(e, (ast.List, ast.Tuple)):
                    for x in e.elts:
                        prof["group_by"] |= ({_n(_str_of(x))} if _str_of(x) else _py_cols(x))
                else:
                    prof["group_by"] |= _py_cols(e)
        elif a == "agg" and n.args and isinstance(n.args[0], ast.Dict):
            for k, v in zip(n.args[0].keys, n.args[0].values):
                fn, col = _str_of(v), _str_of(k)
                c = _AGG_CANON.get((fn or "").lower())
                if c and col:
                    prof["aggs"].add(f"{c}({'*' if col == '*' else _n(col)})")
        elif is_F and (a.lower() in _AGG_CANON or a.lower().replace("_", "") in _AGG_CANON) \
                and a.lower() not in _WIN_ONLY:
            canon = _AGG_CANON.get(a.lower()) or _AGG_CANON.get(a.lower().replace("_", ""))
            if id(n) in over_inner:
                prof["windows"].add(canon)
                continue
            if canon == "count" and (s0 == "*" or (isinstance(first, ast.Call) and _attr(first) == "lit")):
                prof["aggs"].add("count(*)")
            else:
                cols = sorted(_py_cols(ast.Module(body=[ast.Expr(x) for x in n.args], type_ignores=[])))
                if not cols and s0:
                    cols = [_n(s0)]
                prof["aggs"].add(f"{canon}({','.join(cols) or '*'})")
        elif is_F and (a.lower() in _WIN_CANON or a.lower().replace("_", "") in _WIN_CANON):
            prof["windows"].add(_WIN_CANON.get(a.lower()) or _WIN_CANON[a.lower().replace("_", "")])
        elif a == "partitionBy" and isinstance(n.func, ast.Attribute) and isinstance(n.func.value, ast.Name) \
                and n.func.value.id == "Window" or (a == "partitionBy" and "Window" in ast.unparse(n.func)):
            for e in n.args:
                prof["win_partitions"] |= ({_n(_str_of(e))} if _str_of(e) else _py_cols(e))
        elif a in ("distinct", "dropDuplicates", "drop_duplicates") and isinstance(n.func, ast.Attribute):
            prof["distinct"] = True
        elif a in ("union", "unionAll", "unionByName"):
            prof["set_ops"]["union_all"] += 1
        elif a in ("intersect", "intersectAll"):
            prof["set_ops"]["intersect"] += 1
        elif a in ("subtract", "exceptAll"):
            prof["set_ops"]["except"] += 1
        elif a == "limit" and n.args:
            prof["limit"] = _lit(n.args[0].value) if isinstance(n.args[0], ast.Constant) else "n"
        elif a in ("orderBy", "sort"):
            for e in n.args:
                prof["order_by"] |= ({_n(_str_of(e))} if _str_of(e) else _py_cols(e))
        elif a == "when" and n.args:
            prof["case_lits"] |= _py_lits(ast.Expr(ast.Call(func=ast.Name("when"), args=n.args, keywords=[])))
        elif a == "otherwise" and n.args:
            v = _value_const(n.args[0])
            prof["case_lits"] |= ({v} if v else set()) | _py_lits(n.args[0])
        elif a in ("sql",) and s0 is not None:
            if _CREATE_VIEW_AS.match(s0):
                # CREATE VIEW v AS <q>: the same query is usually also built as the
                # result (spark.sql(<q>) or DataFrame code) — profiled at the end
                # only when nothing else carries the logic, so it is not counted twice.
                view_bodies.append(_CREATE_VIEW_AS.sub("", s0, count=1))
                continue
            key = re.sub(r"\s+", " ", s0).strip().lower()
            if key in seen_sql:
                continue
            seen_sql.add(key)
            for t in _parse_spark(s0, False) or []:
                if t is not None and not isinstance(t, exp.Command):
                    profile_sql_tree(t, prof)
        elif a in ("expr", "selectExpr") and n.args:
            for e in n.args:
                s = _str_of(e)
                t = _parse_spark(s or "", True)
                if t is not None:
                    profile_sql_tree(t, prof)
    has_logic = any(prof[k] for k in ("joins", "filter_cols", "group_by", "aggs", "windows",
                                       "case_lits", "all_cols", "order_by", "set_ops"))
    if not has_logic and not _py_cols(tree) - {"catalog", "schema"}:
        for body in view_bodies:
            key = re.sub(r"\s+", " ", body).strip().lower()
            if key in seen_sql:
                continue
            seen_sql.add(key)
            for t in _parse_spark(body, False) or []:
                if t is not None and not isinstance(t, exp.Command):
                    profile_sql_tree(t, prof)
    prof["all_cols"] |= _py_cols(tree)
    prof["all_lits"] |= _py_lits(tree)
    # Derived columns: withColumn("sale_year", F.year("sale_date")) / expr.alias("x") ->
    # grouping or partitioning by sale_year also counts as sale_date.
    derived = {}
    for n in ast.walk(tree):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute):
            a = _attr(n)
            if a == "withColumn" and len(n.args) >= 2 and _str_of(n.args[0]):
                derived.setdefault(_n(_str_of(n.args[0])), set()).update(_py_cols(n.args[1]))
            elif a == "alias" and n.args and _str_of(n.args[0]):
                derived.setdefault(_n(_str_of(n.args[0])), set()).update(_py_cols(n.func.value))
    for k, v in derived.items():
        prof["derived"].setdefault(k, set()).update(v)
    for key in ("group_by", "win_partitions", "join_keys", "filter_cols", "order_by"):
        for _ in range(2):
            prof[key] = prof[key] | {c for g in list(prof[key]) for c in derived.get(g, ())}
    # .union(x).distinct() is UNION (distinct): count .distinct() right after a union.
    for n in ast.walk(tree):
        if isinstance(n, ast.Call) and _attr(n) in ("distinct", "dropDuplicates") and isinstance(n.func, ast.Attribute) \
                and isinstance(n.func.value, ast.Call) and _attr(n.func.value) in ("union", "unionAll", "unionByName"):
            prof["set_ops"]["union_all"] -= 1
            prof["set_ops"]["union"] += 1
    return prof


# ═══════════════════════════════════════════════════════════════════════════
# Diff
# ═══════════════════════════════════════════════════════════════════════════

def _fmt(items, empty="—") -> str:
    items = sorted(items) if not isinstance(items, str) else items
    return ", ".join(items) if items else empty


def _counter_fmt(c: Counter) -> str:
    return ", ".join(f"{k} ×{v}" if v > 1 else k for k, v in sorted(c.items()) if v > 0) or "—"


def _expand(cols: set, derived: dict) -> set:
    out = set(cols)
    for _ in range(3):
        out |= {c for x in list(out) for c in derived.get(x, ())}
    return out


def _agg_match(a: str, pool: set, src_derived: dict | None = None, tgt_derived: dict | None = None) -> bool:
    fn, cols = a.split("(", 1)
    cols = _expand(set(filter(None, cols.rstrip(")").split(","))) - {"*"}, src_derived or {})
    for b in pool:
        fn2, cols2 = b.split("(", 1)
        cols2 = _expand(set(filter(None, cols2.rstrip(")").split(","))) - {"*"}, tgt_derived or {})
        if fn == fn2 and (cols == cols2 or (cols & cols2) or (not cols and not cols2)):
            return True
    if fn == "avg" and cols:
        # AVG written as SUM / COUNT (e.g. floor(sum(x) / count(x)) to keep T-SQL's integer AVG) is the same aggregate.
        sums = [b for b in pool if b.startswith("sum(") and
                (_expand(set(filter(None, b[4:].rstrip(")").split(","))), tgt_derived or {}) & cols)]
        if sums and any(b.startswith("count(") for b in pool):
            return True
    return False


def compare(src: dict, tgt: dict) -> dict:
    """Diff two profiles -> {"checks": [...], "matrix": [...], "coverage": {...}}."""
    rows, checks = [], []

    def row(dim, s, t, status, detail=""):
        rows.append({"dimension": dim, "source": s, "target": t, "status": status, "detail": detail})

    # Joins
    sj, tj = src["joins"], tgt["joins"]
    if sum(sj.values()):
        outer_src = sj["left"] + sj["right"]
        outer_tgt = tj["left"] + tj["right"]
        problems = []
        if outer_tgt < outer_src:
            problems.append(f"{outer_src - outer_tgt} LEFT/RIGHT join(s) of the source are not outer joins in the notebook "
                            f"— rows without a match would be dropped")
        if tj["full"] < sj["full"]:
            problems.append("FULL OUTER join became a narrower join")
        for k in ("semi", "anti", "cross"):
            if sj[k] > tj[k] and k != "cross":
                problems.append(f"{k} join missing")
        status = FAIL if problems else PASS
        if not problems and outer_tgt > outer_src:
            status = WARN
            problems.append(f"{outer_tgt - outer_src} INNER join(s) of the source became LEFT/RIGHT joins "
                            f"— unmatched rows would be added")
        total_s, total_t = sum(sj.values()), sum(v for v in tj.values() if v > 0)
        if not problems and total_t < total_s:
            status = WARN
            problems.append(f"source has {total_s} join(s), notebook {total_t} — check that no lookup was dropped")
        miss_keys = sorted(src["join_keys"] - tgt["join_keys"] - tgt["all_cols"])
        if miss_keys and status == PASS:
            status = WARN
            problems.append("join key column(s) not used in the notebook: " + ", ".join(miss_keys))
        row("Joins", _counter_fmt(sj) + (f" on {_fmt(src['join_keys'])}" if src["join_keys"] else ""),
            _counter_fmt(tj) + (f" on {_fmt(tgt['join_keys'])}" if tgt["join_keys"] else ""), status, "; ".join(problems))

    # Filters
    if src["filter_cols"] or src["filter_lits"]:
        miss_any = sorted(src["filter_cols"] - tgt["filter_cols"] - tgt["all_cols"])
        miss_filter = sorted(src["filter_cols"] - tgt["filter_cols"])
        miss_lits = sorted(src["filter_lits"] - tgt["filter_lits"] - tgt["all_lits"])
        if miss_any:
            status, detail = FAIL, "filter column(s) never used in the notebook: " + ", ".join(miss_any)
        elif miss_filter or miss_lits:
            status = WARN
            parts = []
            if miss_filter:
                parts.append("not in a filter: " + ", ".join(miss_filter))
            if miss_lits:
                parts.append("filter value(s) missing: " + ", ".join(miss_lits))
            detail = "; ".join(parts)
        else:
            status, detail = PASS, ""
        row("Filters (WHERE/HAVING)", _fmt(src["filter_cols"]) + (f" | values {_fmt(src['filter_lits'])}" if src["filter_lits"] else ""),
            _fmt(tgt["filter_cols"]) + (f" | values {_fmt(tgt['filter_lits'])}" if tgt["filter_lits"] else ""), status, detail)

    # Grouping
    if src["group_by"]:
        miss = sorted(src["group_by"] - tgt["group_by"])
        status = PASS if not miss else (WARN if not (set(miss) - tgt["all_cols"]) and tgt["group_by"] else FAIL)
        row("Grouping keys", _fmt(src["group_by"]), _fmt(tgt["group_by"]), status,
            ("missing from groupBy — the result grain changes: " + ", ".join(miss)) if miss else "")

    # Aggregates
    if src["aggs"]:
        miss = sorted(a for a in src["aggs"] if not _agg_match(a, tgt["aggs"], src["derived"], tgt["derived"]))
        row("Aggregations", _fmt(src["aggs"]), _fmt(tgt["aggs"]), FAIL if miss else PASS,
            ("not found in the notebook: " + ", ".join(miss)) if miss else "")

    # Windows
    if src["windows"]:
        miss = sorted(src["windows"] - tgt["windows"])
        miss_p = sorted(src["win_partitions"] - tgt["win_partitions"])
        status = FAIL if miss else (WARN if miss_p else PASS)
        detail = ("window function(s) missing: " + ", ".join(miss)) if miss else \
            (("PARTITION BY column(s) missing: " + ", ".join(miss_p)) if miss_p else "")
        row("Window functions", _fmt(src["windows"]) + (f" by {_fmt(src['win_partitions'])}" if src["win_partitions"] else ""),
            _fmt(tgt["windows"]) + (f" by {_fmt(tgt['win_partitions'])}" if tgt["win_partitions"] else ""), status, detail)

    # DISTINCT
    if src["distinct"]:
        row("DISTINCT", "yes", "yes" if tgt["distinct"] else "no", PASS if tgt["distinct"] else WARN,
            "" if tgt["distinct"] else "source de-duplicates rows; add .distinct()/.dropDuplicates() (or confirm the groupBy makes rows unique)")

    # Set operations
    so, to = src["set_ops"], tgt["set_ops"]
    if sum(so.values()):
        problems = []
        if so["union"] > to["union"] and so["union"] <= to["union"] + max(0, to["union_all"]):
            problems.append("UNION (distinct) became UNION ALL — PySpark union() keeps duplicates; add .distinct()")
        if so["union"] + so["union_all"] > to["union"] + max(0, to["union_all"]):
            problems.append("fewer unions in the notebook than in the source")
        for k in ("intersect", "except"):
            if so[k] > to[k]:
                problems.append(f"{k.upper()} missing")
        status = FAIL if any("fewer" in p or "missing" in p for p in problems) else (WARN if problems else PASS)
        row("Set operations", _counter_fmt(so), _counter_fmt(Counter({k: v for k, v in to.items() if v > 0})), status, "; ".join(problems))

    # TOP / LIMIT
    if src["limit"] is not None:
        if tgt["limit"] is None:
            status, detail = WARN, "source returns TOP/FETCH rows but the notebook has no limit()"
        elif src["limit"] not in ("n",) and tgt["limit"] not in ("n",) and src["limit"] != tgt["limit"]:
            status, detail = WARN, f"row limit differs ({src['limit']} vs {tgt['limit']})"
        else:
            status, detail = PASS, ""
        if src["order_by"] and not (src["order_by"] & (tgt["order_by"] | tgt["all_cols"])):
            status, detail = WARN, (detail + "; " if detail else "") + "ORDER BY used to pick the top rows is missing"
        row("TOP / ORDER BY", f"top {src['limit']}" + (f" by {_fmt(src['order_by'])}" if src["order_by"] else ""),
            (f"limit {tgt['limit']}" if tgt["limit"] is not None else "no limit") +
            (f" by {_fmt(tgt['order_by'])}" if tgt["order_by"] else ""), status, detail)

    # CASE values
    if src["case_lits"]:
        miss = sorted(src["case_lits"] - tgt["case_lits"] - tgt["all_lits"])
        row("CASE / IIF values", _fmt(src["case_lits"]), _fmt(tgt["case_lits"]), WARN if miss else PASS,
            ("value(s) not found in the notebook: " + ", ".join(miss)) if miss else "")

    for r in rows:
        if r["status"] in (FAIL, WARN):
            checks.append({"id": "logic_" + re.sub(r"\W+", "_", r["dimension"].lower()).strip("_"),
                           "label": "Logic: " + r["dimension"], "status": r["status"], "detail": r["detail"]})
    n_ok = sum(1 for r in rows if r["status"] == PASS)
    coverage = {"statements": src["statements"], "unparsed": src["unparsed"], "dimensions": len(rows), "matching": n_ok}
    if rows:
        worst = FAIL if any(r["status"] == FAIL for r in rows) else WARN if any(r["status"] == WARN for r in rows) else PASS
        summary = f"{n_ok} of {len(rows)} logic dimension(s) match"
        if src["unparsed"]:
            summary += f"; {src['unparsed']} source statement(s) could not be analysed"
        checks.insert(0, {"id": "logic", "label": "Source ⇄ target logic", "status": PASS if worst == PASS else INFO,
                          "detail": summary + "."})
    return {"checks": checks, "matrix": rows, "coverage": coverage}


def compare_logic(source_sql: str, pyspark_code: str, dialect: str = "tsql", ignore_names=()) -> dict:
    """ignore_names: source parameters / notebook widgets — names that look like
    columns in the source SQL (WHERE customer_id = CUST_ID) but are values."""
    if sqlglot is None:
        return {"checks": [{"id": "logic", "label": "Source ⇄ target logic", "status": INFO,
                            "detail": "Logic comparison unavailable (sqlglot is not installed)."}],
                "matrix": [], "coverage": {}}
    src = source_profile(source_sql, dialect)
    tgt = target_profile(pyspark_code)
    ignore = {_n(x) for x in ignore_names or () if x} - {"catalog", "schema"}
    if ignore:
        for k in ("filter_cols", "join_keys", "group_by", "win_partitions", "order_by"):
            src[k] = {c for c in src[k] if c not in ignore}
    if tgt.get("error"):
        return {"checks": [], "matrix": [], "coverage": {}}
    if src["statements"] == 0 and not src["unparsed"]:
        return {"checks": [], "matrix": [], "coverage": {"statements": 0, "unparsed": 0}}
    if src["statements"] == 0:
        return {"checks": [{"id": "logic", "label": "Source ⇄ target logic", "status": INFO,
                            "detail": "The source SQL could not be parsed for a logic comparison."}],
                "matrix": [], "coverage": {"statements": 0, "unparsed": src["unparsed"]}}
    return compare(src, tgt)
