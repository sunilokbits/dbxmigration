"""Rule-based Snowflake -> Databricks PySpark conversion (no LLM).

The general regex converter (sp_converter.sql_to_pyspark_auto) is written for
T-SQL; on Snowflake Scripting it produced notebooks that did not even compile.
This converter is small and conservative instead:

* every data statement is transpiled Snowflake -> Databricks SQL with sqlglot
  and run through ``spark.sql`` — tables become ``{catalog}.{schema}.<table>``,
  parameters and script variables become named parameter markers (``:name``
  with ``args={...}``), so no value is ever string-formatted into SQL;
* the code is generated, then compiled — the output is always valid Python;
* what it cannot translate faithfully (loops, cursors, EXECUTE IMMEDIATE,
  OBJECT_CONSTRUCT payloads, JavaScript bodies) is kept as a commented
  ``# TODO(manual): ...`` block, which the Validate step reports.

Object types:
  VIEW       result_df from the SELECT + CREATE OR REPLACE VIEW in Unity Catalog
  PROCEDURE  Snowflake Scripting -> Python (SELECT INTO, :=, IF/ELSEIF/ELSE,
             RETURN, RETURN TABLE(res), DML, temp tables)
  FUNCTION   table function -> Python function returning a DataFrame;
             scalar SQL function -> Python function returning a Column (F.expr);
             Python UDF -> its code, ready to register.
"""
from __future__ import annotations

import ast
import keyword
import re

try:
    import sqlglot
    from sqlglot import exp
except Exception:                          # pragma: no cover - dependency missing
    sqlglot = None
    exp = None

import notebook_validator as nv
import sql_dialects

_NUM_INT = re.compile(r"^(NUMBER|NUMERIC|DECIMAL|INT|INTEGER|BIGINT|SMALLINT|TINYINT|BYTEINT)(\s*\(\s*\d+\s*(,\s*0\s*)?\))?$", re.I)
_NUM_FLOAT = re.compile(r"^(FLOAT\d?|DOUBLE(\s+PRECISION)?|REAL|NUMBER\s*\(\s*\d+\s*,\s*[1-9]\d*\s*\)|"
                        r"DECIMAL\s*\(\s*\d+\s*,\s*[1-9]\d*\s*\)|NUMERIC\s*\(\s*\d+\s*,\s*[1-9]\d*\s*\))$", re.I)


# ─────────────────────────────────────────────────────────────────────────────
# small helpers
# ─────────────────────────────────────────────────────────────────────────────

def _py_name(name: str) -> str:
    n = re.sub(r"\W", "_", (name or "").strip().lower()) or "value"
    if n[0].isdigit():
        n = "_" + n
    return n + "_" if keyword.iskeyword(n) else n


def _short(name: str) -> str:
    return nv._clean_ident(name).split(".")[-1]


def _cast_expr(sf_type: str, raw: str, dialect: str = "snowflake") -> str:
    t = (sf_type or "").strip().upper()
    if dialect != "snowflake" and re.match(r"^(NUMERIC|DECIMAL|NUMBER)$", t):
        return f"float({raw}) if {raw} != '' else None"      # unscaled NUMERIC is not an integer here
    if _NUM_INT.match(t):
        return f"int({raw}) if {raw} != '' else None"
    if _NUM_FLOAT.match(t):
        return f"float({raw}) if {raw} != '' else None"
    if t.startswith("BOOLEAN"):
        return f"{raw}.strip().lower() in ('1', 'true', 'yes')"
    return raw


def _default_literal(default: str | None) -> str:
    if default is None:
        return ""
    d = default.strip()
    if d.upper() == "NULL":
        return ""
    return d.strip("'")


def _comment_block(text: str, indent: str = "") -> list[str]:
    return [f"{indent}# {ln}".rstrip() for ln in (text or "").strip().splitlines()]


def _split_statements(body: str) -> list[str]:
    """Split a Snowflake Scripting body at top-level ';' (outside strings and parens)."""
    out, cur, depth, quote, i = [], [], 0, None, 0
    while i < len(body):
        ch = body[i]
        if quote:
            cur.append(ch)
            if ch == quote:
                if i + 1 < len(body) and body[i + 1] == quote:   # '' escape
                    cur.append(body[i + 1])
                    i += 1
                else:
                    quote = None
        elif ch in ("'", '"'):
            quote = ch
            cur.append(ch)
        elif ch == "(":
            depth += 1
            cur.append(ch)
        elif ch == ")":
            depth -= 1
            cur.append(ch)
        elif ch == ";" and depth <= 0:
            if "".join(cur).strip():
                out.append("".join(cur).strip())
            cur = []
        else:
            cur.append(ch)
        i += 1
    if "".join(cur).strip():
        out.append("".join(cur).strip())
    return out


# ─────────────────────────────────────────────────────────────────────────────
# SQL translation
# ─────────────────────────────────────────────────────────────────────────────

class _Sql:
    """Translates Snowflake SQL fragments to Databricks SQL inside a notebook context."""

    def __init__(self, params: list[dict], temp_tables: set | None = None, dialect: str = "snowflake"):
        self.dialect = dialect if dialect in sql_dialects.LABEL else "snowflake"
        self.params = {p["name"].upper(): _py_name(p["name"]) for p in params}
        self.vars: dict[str, str] = {}                # SQL name (upper) -> python variable
        self.temp_tables = {t.upper() for t in (temp_tables or set())}
        self.problems: list[str] = []

    def declare(self, name: str) -> str:
        py = _py_name(name)
        self.vars[name.upper()] = py
        return py

    def _value_names(self) -> dict:
        d = dict(self.params)
        d.update(self.vars)
        return d

    def translate(self, sql: str, as_expression: bool = False, out_cols=None) -> tuple[str, dict]:
        """(databricks_sql_for_an_f_string, {marker: python_var}) — raises ValueError when
        sqlglot cannot parse it."""
        if sqlglot is None:
            raise ValueError("sqlglot is not installed")
        text = re.sub(r"(?<![:\w]):(?=[A-Za-z_])", "", sql.strip())          # :BIND -> BIND
        text = re.sub(r"\bINTO\s+\w+(?:\s*,\s*\w+)*\s+(?=FROM\b)", "", text, flags=re.I) if not as_expression else text
        src = f"SELECT {text}" if as_expression else text
        try:
            tree = sqlglot.parse_one(src, read=self.dialect)
        except Exception as e:   # noqa: BLE001
            raise ValueError(str(e)[:200])
        if tree is None or isinstance(tree, exp.Command):
            raise ValueError("not a SQL statement sqlglot understands")
        ctes = {c.alias_or_name.upper() for c in tree.find_all(exp.CTE)}
        tables: dict[str, str] = {}
        for i, t in enumerate(list(tree.find_all(exp.Table))):
            nm = t.name
            if not nm or nm.upper() in ctes or isinstance(t.this, (exp.Anonymous, exp.Func)):
                continue
            key = f"__TBL{i}__"
            if nm.upper() in self.temp_tables:
                tables[key] = nm.lower()
            else:
                tables[key] = "{catalog}.{schema}." + nm.lower()
            alias = t.args.get("alias")
            t.replace(exp.Table(this=exp.to_identifier(key), alias=alias))
        # source-exact semantics (RATIO_TO_REPORT, boundary DATEDIFF, LEN, ...)
        tree = sql_dialects.apply_semantics(tree, self.dialect)
        # RETURNS TABLE (a, b, c): the result columns take the declared names
        if out_cols and isinstance(tree, exp.Select) and len(tree.expressions) == len(out_cols):
            for e, want in zip(list(tree.expressions), out_cols):
                if e.alias_or_name.upper() != str(want).upper():
                    e.replace(exp.alias_(e.unalias().copy() if isinstance(e, exp.Alias) else e.copy(),
                                         str(want).lower()))
        markers: dict[str, str] = {}
        values = self._value_names()
        for col in list(tree.find_all(exp.Column)):
            if col.table:
                continue
            nm = col.name.upper()
            if nm in values:
                mk = f"__VAL_{nm}__"
                markers[nm] = values[nm]
                col.replace(exp.column(mk))
        out = tree.sql(dialect="databricks", pretty=True)
        if as_expression:
            out = re.sub(r"(?is)^\s*SELECT\s+", "", out, count=1)
        out = out.replace("{", "{{").replace("}", "}}")
        for key, full in tables.items():
            out = out.replace(key, full)
        for nm in markers:
            out = re.sub(rf"`?__VAL_{nm}__`?", f":{markers[nm]}", out)
        return out, {markers[nm]: markers[nm] for nm in markers}


def _sql_call(sql: str, args: dict, indent: str = "") -> str:
    q = '"""'
    body = "\n".join((indent + "    " + ln) if ln.strip() else "" for ln in sql.splitlines())
    a = ""
    if args:
        a = ", args={" + ", ".join(f'"{k}": {v}' for k, v in args.items()) + "}"
    return f"spark.sql(f{q}\n{body}\n{indent}{q}{a})"


# ─────────────────────────────────────────────────────────────────────────────
# notebook builders
# ─────────────────────────────────────────────────────────────────────────────

def _header(name: str, kind: str, params: list[dict], dialect: str = "snowflake") -> list[str]:
    label = sql_dialects.LABEL.get(dialect, "Snowflake")
    lines = [f"# {_short(name)}: converted from a {label} {kind}",
             f"# Source: {kind} {name} ({label})", "",
             "from pyspark.sql import functions as F", "",
             "# Parameters",
             'dbutils.widgets.text("catalog", "main")',
             'dbutils.widgets.text("schema", "default")']
    for p in params:
        lines.append(f'dbutils.widgets.text("{p["name"]}", "{_default_literal(p.get("default"))}")')
    lines += ['catalog = dbutils.widgets.get("catalog")', 'schema = dbutils.widgets.get("schema")']
    for p in params:
        raw = f'dbutils.widgets.get("{p["name"]}")'
        lines.append(f"{_py_name(p['name'])} = {_cast_expr(p.get('type', ''), raw, dialect)}")
    lines.append("")
    return lines


def _convert_view(name: str, info: dict, notes: list, dialect: str = "snowflake") -> list[str]:
    sx = _Sql([], dialect=dialect)
    lines = _header(name, "VIEW", [], dialect)
    view = _short(info.get("name") or name)
    try:
        sql, _ = sx.translate(info["body"])
    except ValueError as e:
        notes.append(f"View SELECT could not be translated automatically: {e}")
        return lines + ["# TODO(manual): translate the view SELECT to Spark SQL", *_comment_block(info["body"]),
                        "result_df = None"]
    q = '"""'
    body = "\n".join(("    " + ln) if ln.strip() else "" for ln in sql.splitlines())
    lines += ["# View logic (Databricks SQL)", f"view_sql = f{q}\n{body}\n{q}", "",
              "# Create the view in Unity Catalog",
              f'spark.sql(f"CREATE OR REPLACE VIEW {{catalog}}.{{schema}}.{view} AS {{view_sql}}")', "",
              "# Result", "result_df = spark.sql(view_sql)", "display(result_df)"]
    return lines


def _convert_function(name: str, info: dict, notes: list, dialect: str = "snowflake") -> list[str]:
    params = info["params"]
    fn = _py_name(_short(name))
    lang = info.get("language", "SQL")
    args = ", ".join(_py_name(p["name"]) for p in params)
    if lang == "PYTHON":
        code = info["body"].strip("\n")
        try:
            ast.parse(code)
        except SyntaxError as e:
            notes.append(f"Python UDF body does not parse: {e.msg}")
            return [f"# TODO(manual): Python UDF {name} could not be parsed", *_comment_block(code)]
        return [f"# {_short(name)}: {sql_dialects.LABEL.get(dialect, 'Snowflake')} Python UDF (handler code kept as-is).",
                "# TODO(manual): register the handler with spark.udf.register / @F.udf and the right return type.",
                code, ""]
    if lang not in ("SQL", ""):
        notes.append(f"{lang} function bodies are not converted automatically.")
        return [f"# TODO(manual): {lang} function {name} needs a manual rewrite", *_comment_block(info["body"])]
    sx = _Sql(params, dialect=dialect)
    body = info["body"].strip()
    if re.search(r"(?i)^\s*(DECLARE|BEGIN)\b", body):
        stmts = [x for x in _split_statements(re.sub(r"(?is)^\s*BEGIN\b|\bEND\s*;?\s*$", "", body).strip()) if x.strip()]
        rq = re.match(r"(?is)^RETURN\s+QUERY\s+(.*)$", stmts[0]) if len(stmts) == 1 else None
        if rq:                                        # PL/pgSQL: BEGIN RETURN QUERY <select>; END
            body = rq.group(1).strip()
        else:                                         # procedural function body: convert like a procedure
            return _convert_procedure(name, info, notes, dialect)
    if re.match(r"(?is)^RETURN\s+(?!QUERY\b)", body) and not re.search(r"\bBEGIN\b", body, re.I):
        body = re.sub(r"(?is)^RETURN\s+", "", body).rstrip(";").strip()     # SQL UDF: RETURN <expr>
    is_query = bool(re.match(r"\s*(SELECT|WITH)\b", body, re.I)) or info.get("returns_table")
    if is_query and not info.get("returns_table") and re.match(r"(?is)^\s*SELECT\b", body) \
            and not re.search(r"\bFROM\b", body, re.I):
        is_query = False                                   # SELECT <expr>: a scalar SQL UDF (Redshift, PostgreSQL)
        body = re.sub(r"(?is)^\s*SELECT\s+", "", body).rstrip(";").strip()
    if is_query:
        try:
            outs = [c if isinstance(c, str) else c.get("name") for c in (info.get("output_columns") or [])]
            sql, used = sx.translate(body, out_cols=[c for c in outs if c] or None)
        except ValueError as e:
            notes.append(f"Function query could not be translated automatically: {e}")
            return [f"def {fn}({args}):", f'    """TODO(manual): translate {name}."""',
                    *_comment_block(body, "    "), "    raise NotImplementedError", ""]
        sig = ", ".join([a for a in [args] if a] + ['catalog="main"', 'schema="default"'])
        return [f"def {fn}({sig}):",
                f'    """Table function {_short(name)} — returns a DataFrame from catalog.schema tables."""',
                f"    return {_sql_call(sql, used, '    ')}", ""]
    # scalar SQL expression: parameters become column expressions
    expr_sql = body
    try:
        tree = sqlglot.parse_one(f"SELECT {expr_sql}", read=sx.dialect)
        tree = sql_dialects.apply_semantics(tree, sx.dialect)
        pnames = {p["name"].upper() for p in params}
        for col in list(tree.find_all(exp.Column)):
            if not col.table and col.name.upper() in pnames:
                col.replace(exp.column(f"__ARG_{col.name.upper()}__"))
        out = re.sub(r"(?is)^\s*SELECT\s+", "", tree.sql(dialect="databricks"), count=1)
    except Exception as e:   # noqa: BLE001
        notes.append(f"Scalar function could not be translated automatically: {str(e)[:150]}")
        return [f"def {fn}({args}):", f'    """TODO(manual): translate {name}."""',
                *_comment_block(body, "    "), "    raise NotImplementedError", ""]
    out = out.replace("{", "{{").replace("}", "}}")
    for p in params:
        out = re.sub(rf"`?__ARG_{p['name'].upper()}__`?", "{" + _py_name(p["name"]) + "}", out)
    return ["from pyspark.sql import functions as F", "",
            f"def {fn}({args}):",
            f'    """Scalar function {_short(name)}. Pass column names / SQL expressions; returns a Column."""',
            f'    return F.expr(f"{out}")' if '"' not in out else f"    return F.expr(f'''{out}''')", ""]


_UNSUPPORTED = [
    (re.compile(r"^\s*FOR\b", re.I), "FOR loop"),
    (re.compile(r"^\s*WHILE\b", re.I), "WHILE loop"),
    (re.compile(r"^\s*(LOOP|REPEAT)\b", re.I), "loop"),
    (re.compile(r"\bEXECUTE\s+IMMEDIATE\b", re.I), "EXECUTE IMMEDIATE (dynamic SQL)"),
    (re.compile(r"\bCURSOR\b|^\s*(OPEN|FETCH|CLOSE)\b", re.I), "cursor"),
    (re.compile(r"\bOBJECT_CONSTRUCT\b|\bARRAY_APPEND\b|\bARRAY_CONSTRUCT\b", re.I), "OBJECT/ARRAY payload"),
    (re.compile(r"^\s*CALL\b", re.I), "call of another procedure"),
]


def _convert_procedure(name: str, info: dict, notes: list, dialect: str = "snowflake") -> list[str]:
    params = info["params"]
    lines = _header(name, "PROCEDURE", params, dialect)
    body = info["body"]
    if info.get("language", "SQL") not in ("SQL", ""):
        notes.append(f"{info['language']} procedures are not converted automatically.")
        return lines + [f"# TODO(manual): {info['language']} procedure body", *_comment_block(body), "result_df = None"]

    temp = {m.group(1).split(".")[-1] for m in re.finditer(
        r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP(?:ORARY)?|VOLATILE)\s+TABLE\s+([\w\.\"]+)", body, re.I)}
    sx = _Sql(params, temp, dialect)

    # DECLARE section
    dm = re.search(r"^\s*DECLARE\b(.*?)\bBEGIN\b", body, re.I | re.S)
    decl_lines = []
    if dm:
        for d in _split_statements(dm.group(1)):
            m = re.match(r"(\w+)\s+(.*?)(?:\s+(?:DEFAULT|:=)\s+(.*))?$", d.strip(), re.I | re.S)
            if not m:
                continue
            nm, typ, default = m.group(1), m.group(2).strip(), m.group(3)
            py = sx.declare(nm)
            if re.search(r"\bCURSOR\b|\bEXCEPTION\b", typ, re.I):
                if re.search(r"\bEXCEPTION\b", typ, re.I):
                    msg = re.search(r"'([^']*)'", typ)
                    decl_lines.append(f"{py} = ValueError({(msg.group(1) if msg else nm)!r})")
                else:
                    decl_lines += [f"# TODO(manual): cursor {nm} — rewrite set-based", *_comment_block(d)]
                    notes.append(f"Cursor {nm} needs a set-based rewrite.")
                continue
            lit = (default or "").strip()
            if default is None or lit.upper() == "NULL":
                decl_lines.append(f"{py} = None")
            elif re.fullmatch(r"-?\d+", lit):
                decl_lines.append(f"{py} = {int(lit)}")
            elif re.fullmatch(r"-?\d*\.\d+", lit):
                decl_lines.append(f"{py} = {float(lit)}")
            elif re.fullmatch(r"'(?:[^']|'')*'", lit):
                decl_lines.append(f"{py} = {lit[1:-1].replace(chr(39) * 2, chr(39))!r}")
            else:
                try:
                    e, used = sx.translate(default, as_expression=True)
                    decl_lines.append(f"{py} = {_sql_call('SELECT ' + e, used)}.first()[0]")
                except ValueError:
                    decl_lines += [f"{py} = None  # TODO(manual): default {default.strip()[:60]}"]
        body = body[dm.end():]
    else:
        body = re.sub(r"^\s*BEGIN\b", "", body, count=1, flags=re.I)
    body = re.sub(r"\bEND(?:\s+\w+)?\s*;?\s*$", "", body.strip(), flags=re.I)
    if decl_lines:
        lines += ["# Variables", *decl_lines, ""]

    out, indent, stack, skip_until = [], "", [], None
    returned = {"value": False}

    def emit(s):
        out.append(indent + s if s else "")

    def emit_return(expr_sql: str):
        e = expr_sql.strip()
        tm = re.match(r"TABLE\s*\(\s*(\w+)\s*\)$", e, re.I)
        if tm:
            v = sx.vars.get(tm.group(1).upper(), _py_name(tm.group(1)))
            emit(f"result_df = {v}")
        else:
            try:
                tr, used = sx.translate(e, as_expression=True)
                emit(f"result_df = {_sql_call('SELECT ' + tr + ' AS RESULT', used, indent)}")
            except ValueError as err:
                emit(f"result_df = None  # TODO(manual): RETURN {e[:80]} ({err})")
                notes.append(f"RETURN expression not translated: {e[:80]}")
        if stack:          # early return inside IF: stop the notebook here
            emit("display(result_df)")
            emit("dbutils.notebook.exit(str(result_df.first()[0]) if result_df is not None else '')")
        returned["value"] = True

    for st in _split_statements(body):
        s = st.strip()
        up = s.upper()
        if skip_until:
            out.extend(_comment_block(s, indent))
            if re.match(skip_until, s, re.I):
                skip_until = None
            continue
        # block structure
        m = re.match(r"(?is)^(ELSE\s*IF|ELSIF|ELSEIF|IF)\b\s*(.*?)\s*\bTHEN\b(.*)$", s)
        if m and m.group(1).upper() == "IF":
            m = m if not re.match(r"(?i)^IFF\b", s) else None
        if m:
            cond_sql, rest = m.group(2), m.group(3).strip()
            try:
                c, used = sx.translate(cond_sql, as_expression=True)
                cond_py = f"{_sql_call('SELECT ' + c, used, indent)}.first()[0]"
            except ValueError:
                cond_py = "False  # TODO(manual): condition " + re.sub(r"\s+", " ", cond_sql)[:80]
                notes.append("IF condition not translated.")
            if m.group(1).upper() != "IF":      # ELSEIF / ELSIF / ELSE IF
                indent = indent[:-4]
                emit(f"elif {cond_py}:")
            else:
                emit(f"if {cond_py}:")
                stack.append("if")
            indent += "    "
            emit("pass")
            if rest:
                s, up = rest, rest.upper()
            else:
                continue
        elif re.match(r"(?is)^ELSE\b", s) and stack:
            indent = indent[:-4]
            emit("else:")
            indent += "    "
            emit("pass")
            s = s[4:].strip()
            up = s.upper()
            if not s:
                continue
        if re.match(r"(?i)^END\s+IF$", s):
            if stack:
                stack.pop()
                indent = indent[:-4]
            continue
        if re.match(r"(?i)^(BEGIN|END)$", s):
            continue
        if re.match(r"(?i)^EXCEPTION\b", s):
            out.append(indent + "# TODO(manual): EXCEPTION handler — Delta writes are atomic; add try/except if needed")
            out.extend(_comment_block(s, indent))
            notes.append("EXCEPTION block kept as a comment.")
            skip_until = r"(?is)^END$"
            continue
        # Oracle: OPEN <ref cursor> FOR <select> returns that SELECT's rows to the caller
        # (SYS_REFCURSOR OUT parameter / DBMS_SQL.RETURN_RESULT) -> result_df.
        om = re.match(r"(?is)^OPEN\s+:?\w+\s+FOR\s+((?:SELECT|WITH)\b.*)$", s) if dialect == "oracle" else None
        if om:
            try:
                q, used = sx.translate(om.group(1))
                emit(f"result_df = {_sql_call(q, used, indent)}")
                returned["value"] = True
            except ValueError as err:
                emit(f"result_df = None  # TODO(manual): OPEN ... FOR not translated ({err})")
                out.extend(_comment_block(s, indent))
            continue
        if dialect == "oracle" and re.match(r"(?i)^DBMS_SQL\.RETURN_RESULT\b", s):
            emit("# DBMS_SQL.RETURN_RESULT: the cursor's rows are result_df above")
            continue
        bad = next((why for rx, why in _UNSUPPORTED if rx.search(s)), None)
        if bad:
            emit(f"# TODO(manual): {bad} — rewrite set-based")
            out.extend(_comment_block(s, indent))
            notes.append(f"{bad} needs a manual rewrite.")
            if re.match(r"(?i)^(FOR|WHILE|LOOP|REPEAT)\b", s):
                skip_until = r"(?is)^END\s+(FOR|WHILE|LOOP|REPEAT)\b"
            continue
        # statements
        rq = re.match(r"(?is)^RETURN\s+QUERY\s+(.*)$", s)
        if rq:
            try:
                q, used = sx.translate(rq.group(1))
                emit(f"result_df = {_sql_call(q, used, indent)}")
                returned["value"] = True
            except ValueError as err:
                emit(f"result_df = None  # TODO(manual): RETURN QUERY not translated ({err})")
                out.extend(_comment_block(s, indent))
            continue
        if re.match(r"(?i)^RETURN\s*$", s):          # bare RETURN in a procedure
            if stack:
                emit("dbutils.notebook.exit('')")
            continue
        if up.startswith("RETURN"):
            emit_return(s[6:])
            continue
        rm_ = re.match(r"(?is)^RAISE\s+(DEBUG|LOG|INFO|NOTICE|WARNING)\b(.*)$", s)
        if rm_:
            msg = re.search(r"'((?:[^']|'')*)'", rm_.group(2))
            text = msg.group(1) if msg else re.sub(r"\s+", " ", rm_.group(2).strip())
            emit(f"print({text[:120]!r})")
            continue
        rm_ = re.match(r"(?is)^(?:RAISE(?:\s+EXCEPTION)?|RAISE_APPLICATION_ERROR\s*\()\s*(.*)$", s)
        if rm_:
            arg = rm_.group(1).strip()
            msg = re.search(r"'((?:[^']|'')*)'", arg)
            if msg:
                emit(f"raise ValueError({msg.group(1).replace(chr(39) * 2, chr(39))!r})")
            else:
                emit(f"raise {sx.vars.get(arg.upper(), 'ValueError(' + repr(arg or 'raised') + ')')}")
            continue
        if re.match(r"(?i)^(COMMIT|ROLLBACK)(\s+(WORK|TRANSACTION))?$|^(DBMS_OUTPUT|DBMS_LOCK)\.", s):
            emit(f"# {s.splitlines()[0][:80]}  (not needed: Delta writes are atomic)")
            continue
        pm = re.match(r"(?is)^PERFORM\s+(.*)$", s)
        if pm:
            s = "SELECT " + pm.group(1)
            up = s.upper()
        m = re.match(r"(?is)^(?:LET\s+)?(\w+)(?:\s+\w+)?\s*:=\s*(.*)$", s)
        if m:
            target, rhs = m.group(1), m.group(2).strip()
            py = sx.vars.get(target.upper()) or sx.declare(target)
            if re.match(r"(?is)^\(\s*(SELECT|WITH)\b", rhs):
                try:
                    q, used = sx.translate(rhs.strip()[1:-1])
                    emit(f"{py} = {_sql_call(q, used, indent)}")
                except ValueError as err:
                    emit(f"{py} = None  # TODO(manual): {err}")
            else:
                try:
                    e, used = sx.translate(rhs, as_expression=True)
                    emit(f"{py} = {_sql_call('SELECT ' + e, used, indent)}.first()[0]")
                except ValueError as err:
                    emit(f"{py} = None  # TODO(manual): {rhs[:60]} ({err})")
            continue
        im = re.search(r"(?is)\bINTO\s+(:?\w+(?:\s*,\s*:?\w+)*)\s+(?=FROM\b)", s)
        if up.startswith(("SELECT", "WITH")) and im:
            targets = [t.strip().lstrip(":") for t in im.group(1).split(",")]
            try:
                q, used = sx.translate(s)
                emit(f"_row = {_sql_call(q, used, indent)}.first()")
                for i, t in enumerate(targets):
                    py = sx.vars.get(t.upper()) or sx.declare(t)
                    emit(f"{py} = _row[{i}] if _row is not None else None")
            except ValueError as err:
                emit(f"# TODO(manual): SELECT INTO not translated ({err})")
                out.extend(_comment_block(s, indent))
            continue
        cm = re.match(r"(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP(?:ORARY)?|VOLATILE)\s+TABLE\s+([\w\.\"]+)\s+AS\s+(.*)$", s)
        if cm:
            tname = cm.group(1).split(".")[-1]
            try:
                q, used = sx.translate(cm.group(2))
                py = _py_name(tname) + "_df"
                emit(f"{py} = {_sql_call(q, used, indent)}")
                emit(f'{py}.createOrReplaceTempView("{tname.lower()}")')
            except ValueError as err:
                emit(f"# TODO(manual): temp table {tname} ({err})")
                out.extend(_comment_block(s, indent))
            continue
        if re.match(r"(?i)^(INSERT|UPDATE|DELETE|MERGE|TRUNCATE|CREATE|SELECT|WITH)\b", s):
            try:
                q, used = sx.translate(s)
                if up.startswith(("SELECT", "WITH")):
                    emit(f"result_df = {_sql_call(q, used, indent)}")
                else:
                    emit(_sql_call(q, used, indent))
            except ValueError as err:
                emit(f"# TODO(manual): statement not translated ({err})")
                out.extend(_comment_block(s, indent))
                notes.append("A statement could not be translated automatically.")
            continue
        emit(f"# TODO(manual): {s.splitlines()[0][:80]}")
        out.extend(_comment_block(s, indent))

    lines += ["# Procedure logic", *out]
    if returned["value"]:
        lines += ["", "# Result", "display(result_df)"]
    return lines


def _drop_needless_pass(code: str) -> str:
    """Remove the `pass` placeholders written after if/elif/else when the
    block got real statements (same indent on the next code line)."""
    lines = code.split("\n")
    keep = []
    for i, ln in enumerate(lines):
        if ln.strip() == "pass":
            ind = len(ln) - len(ln.lstrip())
            nxt = next((x for x in lines[i + 1:] if x.strip() and not x.lstrip().startswith("#")), None)
            if nxt is not None and len(nxt) - len(nxt.lstrip()) == ind:
                continue
        keep.append(ln)
    return "\n".join(keep)


_LANG = {"SQL": "SQL", "PLPGSQL": "SQL", "SQLSCRIPT": "SQL", "PLSQL": "SQL", "": "SQL",
         "PYTHON": "PYTHON", "PLPYTHONU": "PYTHON", "PLPYTHON3U": "PYTHON", "PLPYTHON": "PYTHON"}


def convert_snowflake_object(name: str, object_type: str, sql: str) -> tuple[str, list[str]]:
    """Snowflake wrapper of convert_sql_object (kept for callers and tests)."""
    return convert_sql_object(name, object_type, sql, "snowflake")


def convert_sql_object(name: str, object_type: str, sql: str, dialect: str = "snowflake") -> tuple[str, list[str]]:
    """(notebook_code, notes) for a view / procedure / function written in any non-T-SQL
    dialect (Snowflake, Redshift, PostgreSQL, Oracle, MySQL, Teradata, BigQuery).
    The code always compiles."""
    dialect = dialect if dialect in sql_dialects.LABEL and dialect != "tsql" else "snowflake"
    otype = (object_type or "").lower()
    if otype in ("function", "scalar_function", "table_function"):
        otype = "udf"
    pre_notes: list[str] = []
    if dialect == "teradata":
        sql, pre_notes = sql_dialects.prepare_teradata(sql)
    clean = nv._strip_sql_comments(sql) if not re.search(r"\$\w*\$", sql or "") else (sql or "")
    hdr = nv._parse_header(clean, otype, dialect)
    lm = re.search(r"\bLANGUAGE\s+'?(\w+)", clean, re.I)
    raw_lang = lm.group(1).upper() if lm else "SQL"
    lang = _LANG.get(raw_lang, raw_lang)
    if hdr:
        info = dict(hdr, language=lang)
    else:                                   # body only (loaded before the connector fix)
        body = clean.strip()
        declared = nv._declared_vars(body)
        params = nv._infer_snowflake_params(body, otype, declared) if otype != "view" else []
        if otype == "udf" and re.search(r"^\s*(def|import|from)\s", body, re.M):
            lang = "PYTHON"
        info = {"name": name, "params": params, "body": body, "output_columns": [],
                "returns_table": False, "language": lang}
    notes: list[str] = list(pre_notes)
    if otype == "view":
        lines = _convert_view(name, info, notes, dialect)
    elif otype == "udf":
        lines = _convert_function(name, info, notes, dialect)
    else:
        lines = _convert_procedure(name, info, notes, dialect)
    code = _drop_needless_pass("\n".join(lines).rstrip()) + "\n"
    try:
        compile(code, name, "exec")
    except SyntaxError as e:
        notes.append(f"Generated code did not compile ({e.msg}); kept the source as a comment.")
        code = "\n".join([f"# TODO(manual): convert {name} (automatic conversion failed: {e.msg})",
                          *_comment_block(sql), ""])
    return code, notes or [f"Converted from {sql_dialects.LABEL[dialect]} with sqlglot ({otype or 'object'})."]


# ─────────────────────────────────────────────────────────────────────────────
# views: make sure the converted notebook really creates the view
# ─────────────────────────────────────────────────────────────────────────────

_VIEW_HEADER = re.compile(r"^\s*CREATE\s+(?:OR\s+(?:ALTER|REPLACE)\s+)?(?:SECURE\s+)?(?:RECURSIVE\s+)?VIEW\s+"
                          r"([\[\]\"`\w.]+)\s*(?:\([^)]*\)\s*)?(?:WITH\s+\w+(?:\s*,\s*\w+)*\s+)?"
                          r"(?:COPY\s+GRANTS\s+)?(?:COMMENT\s*=\s*'[^']*'\s+)?AS\s+", re.I | re.S)


def view_create_block(name: str, source_sql: str, dialect: str = "tsql") -> list[str] | None:
    """Lines that create the view in Unity Catalog from the source view's SELECT
    (translated with sqlglot), or None when the SELECT cannot be translated."""
    if sqlglot is None:
        return None
    clean = nv._strip_sql_comments(source_sql or "")
    m = _VIEW_HEADER.search(clean)
    if m:
        view = re.sub(r"[\[\]\"`]", "", m.group(1)).split(".")[-1] or _short(name)
        body = clean[m.end():].strip().rstrip(";").strip()
    elif re.match(r"(?is)^\s*\(?\s*(SELECT|WITH)\b", clean):        # definition only (e.g. Redshift)
        view, body = _short(name), clean.strip().rstrip(";").strip()
    else:
        return None
    read = dialect if dialect in sql_dialects.LABEL else "tsql"
    body = re.sub(r"(?is)\bWITH\s+CHECK\s+OPTION\s*$", "", body).strip()
    try:
        tree = sqlglot.parse_one(body, read=read)
    except Exception:   # noqa: BLE001
        return None
    if tree is None or isinstance(tree, exp.Command):
        return None
    tree = sql_dialects.apply_semantics(tree, read)
    ctes = {c.alias_or_name.upper() for c in tree.find_all(exp.CTE)}
    tables = {}
    for i, t in enumerate(list(tree.find_all(exp.Table))):
        nm = t.name
        if not nm or nm.upper() in ctes or isinstance(t.this, (exp.Anonymous, exp.Func)):
            continue
        key = f"__TBL{i}__"
        tables[key] = "{catalog}.{schema}." + (nm if read == "tsql" else nm.lower())
        t.replace(exp.Table(this=exp.to_identifier(key), alias=t.args.get("alias")))
    try:
        sql = tree.sql(dialect="databricks", pretty=True)
    except Exception:   # noqa: BLE001
        return None
    sql = sql.replace("{", "{{").replace("}", "}}")
    for key, full in tables.items():
        sql = sql.replace(key, full)
    if '"""' in sql:
        return None
    q = '"""'
    ind = "\n".join(("    " + ln) if ln.strip() else "" for ln in sql.splitlines())
    return ["", "# Create the view in Unity Catalog (source view SELECT, translated to Databricks SQL)",
            f"view_sql = f{q}\n{ind}\n{q}",
            f'spark.sql(f"CREATE OR REPLACE VIEW {{catalog}}.{{schema}}.{view} AS {{view_sql}}")']


def ensure_view_created(name: str, code: str, source_sql: str, dialect: str = "tsql") -> tuple[str, str | None]:
    """(code, note). Appends CREATE OR REPLACE VIEW when a converted view notebook
    only builds a DataFrame — the view would otherwise never exist in Databricks."""
    an = nv.analyze_pyspark(code)
    if not an["syntax_ok"] or any(c.get("kind") == "VIEW" for c in an["created"]):
        return code, None
    block = view_create_block(name, source_sql, dialect)
    if not block:
        return code, "TODO(manual): the notebook does not create the view — add CREATE OR REPLACE VIEW."
    prefix = []
    if "catalog" not in an.get("identifiers", set()):
        prefix = ['dbutils.widgets.text("catalog", "main")', 'dbutils.widgets.text("schema", "default")',
                  'catalog = dbutils.widgets.get("catalog")', 'schema = dbutils.widgets.get("schema")']
    new = code.rstrip() + "\n" + "\n".join(prefix + block) + "\n"
    try:
        compile(nv._strip_magics(new), name, "exec")
    except SyntaxError:
        return code, "TODO(manual): the notebook does not create the view — add CREATE OR REPLACE VIEW."
    return new, "Added CREATE OR REPLACE VIEW so the view exists in Unity Catalog."
