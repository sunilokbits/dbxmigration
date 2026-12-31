"""AI-Powered SQL to PySpark Converter — LLM-based with regex seed."""
import sql_dialects
import ast
import re
import json
import os
from databricks.sdk import WorkspaceClient


_SYSTEM_PROMPT = """You convert one T-SQL object (SQL Server / Azure SQL / Synapse) into a clean,
production-style Databricks PySpark notebook. Write it the way a senior Databricks engineer
would: short, readable, set-based, and faithful to the source logic. Nothing else.

NOTEBOOK LAYOUT (use exactly these sections, in this order, and only the ones that apply)
# <ObjectName>: <one-line business purpose>
# Source: <object type> <schema.ObjectName> (T-SQL)

from pyspark.sql import functions as F
from pyspark.sql.window import Window          # only if a window is used
from delta.tables import DeltaTable            # only if MERGE/UPDATE/DELETE is used

# Parameters
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "default")
dbutils.widgets.text("<param_name>", "<source default or empty>")   # one per T-SQL parameter
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
<param_name> = <cast>(dbutils.widgets.get("<param_name>"))             # cast to the SQL type

# Source tables
orders = spark.table(f"{catalog}.{schema}.Orders")

# <Step name>  (one short block per CTE / temp table / logical step, named after it)
order_stats = (
    orders.alias("o")
    .filter(...)
    .groupBy("CustomerID")
    .agg(F.sum("OrderTotal").alias("LifetimeValue"))
)

# Result
result_df = (...select(<exact source output columns, same names, same order>))
display(result_df)

RULES
- Parameters: widget name = the T-SQL parameter without "@" (keep its spelling); keep its
  default value; cast to the SQL type (int(), float(), Decimal, date.fromisoformat).
- Tables: f"{catalog}.{schema}.<Table>" with the source table name, dropping dbo./schema prefixes.
- DataFrame API with F.* functions. Use spark.sql only when the logic is far clearer in SQL
  (then valid Spark SQL only, parameters via args={...}, never string-formatted values).
- If a column is referenced as alias.col, the DataFrame must be .alias("alias")'d first.
- Variable names: snake_case nouns (orders, order_stats, result_df). The final rows a view /
  function / proc returns are ALWAYS in `result_df`.
- Views and procs that return rows: end with result_df and display(result_df).
- VIEWS MUST CREATE THE VIEW in Unity Catalog (a temp view or a DataFrame alone is not a
  migration): build the SELECT once as view_sql (Spark SQL f-string, tables as
  {catalog}.{schema}.<Table>), then
  spark.sql(f"CREATE OR REPLACE VIEW {catalog}.{schema}.<ViewName> AS {view_sql}"),
  then result_df = spark.sql(view_sql) and display(result_df). Keep the source view name.
- Procs that change data: write to Delta (saveAsTable / DeltaTable.merge / .update / .delete)
  with the same target table, keys and match conditions; no display unless the proc also
  returns rows.
- Scalar functions: a Python function that takes and returns pyspark Columns built from F.*
  (no Python UDF unless F.* cannot express it); table-valued functions: a function returning
  a DataFrame.
- SELECT * / alias.* stays a star: select("*") or select("alias.*"). NEVER replace it with a
  column list you think the table has — you do not know its columns. Drop only the migration's
  audit columns: .select([c for c in df.columns if not c.startswith("_")]).
- A function the notebook creates with CREATE FUNCTION and then calls: create it first, call it
  by the same name.
- Functions must be runnable on their own for validation: after defining the function, read its
  parameters from widgets and end with result_df — scalar: result_df =
  spark.range(1).select(<fn>(F.lit(<param>), ...).alias("result")); table-valued:
  result_df = <fn>(<params>); then display(result_df).
- SQL Server system views (sys.tables, sys.schemas, sys.columns, sys.dm_db_partition_stats,
  INFORMATION_SCHEMA.*) do not exist in Databricks: use {catalog}.information_schema.tables /
  columns, and DESCRIBE DETAIL <table> (sizeInBytes, numFiles) for sizes and row estimates.
- Cursors / WHILE loops / row-by-row logic: rewrite set-based (joins, Window, groupBy).
- Temp tables / table variables: DataFrame variables. Transactions, SET NOCOUNT, TRY/CATCH,
  PRINT, RAISERROR -> drop them (Delta writes are atomic); keep a validation as
  `raise ValueError(...)` only when the source deliberately aborts on a business rule.

SEMANTICS THAT MUST MATCH THE SOURCE
- Keep every join type (LEFT stays left, etc.), join keys, filters, grouping keys,
  aggregates, window partitions/order, DISTINCT, TOP/ORDER BY (-> orderBy + limit) and CASE values.
- UNION -> unionByName(...).distinct(); UNION ALL -> unionByName(...).
- ISNULL/COALESCE -> F.coalesce; NULLIF -> F.when(...).otherwise(None) or F.nullif.
- Integer division: T-SQL int/int truncates -> cast the result to int (or use F.floor).
- String + concatenation: NULL if any part is NULL -> F.concat (not concat_ws).
- GETDATE() -> F.current_timestamp(); CAST(GETDATE() AS DATE) -> F.current_date();
  DATEDIFF(day,a,b) -> F.datediff(b, a); DATEADD(day,n,d) -> F.date_add(d, n);
  DATEADD(month,n,d) -> F.add_months(d, n); DATEDIFF(month,a,b) -> month boundary count, not months_between.
- COUNT(DISTINCT x) -> F.countDistinct(x); COUNT(*) -> F.count(F.lit(1)); STRING_AGG -> F.concat_ws + F.collect_list.
- IIF / CASE -> F.when(...).otherwise(...); LEN -> F.length(F.rtrim(...)); LEFT/RIGHT -> F.substring / F.expr("right(...)").

COMPLETENESS (most important)
- Convert the ENTIRE object, however long. Every output column, every CASE/IIF branch, every
  constant, every list value and every statement must appear in the notebook.
- Never abbreviate: no "...", no "remaining columns follow the same pattern", no "omitted for
  brevity", no placeholders. A long notebook is expected and correct.

DO NOT
- No SparkSession builder, no `import *`, no unused imports.
- No print/logging, no try/except wrappers, no timing code, no row-count checks.
- No .cache()/.persist() unless the same DataFrame is used 3+ times.
- No display() of intermediate steps, no collect()/toPandas() for logic.
- No change logs, "fixes", explanations of the conversion, or commented-out code in the notebook.
  Comments only where the business logic is not obvious (max one line each).
- If something truly cannot be converted, write `# TODO(manual): <reason>` at that spot.

FORMAT
- PEP 8 / black style, max line length 100, chained calls wrapped in parentheses, one method per line.
- Reply with exactly one ```python code block containing the full notebook. After it you may add
  at most 3 bullet points headed "Notes:" for anything that needs manual review
  (one sentence each, max 120 characters).
"""

# per-dialect rules (exact function semantics etc.) live in sql_dialects.AI_RULES
_SNOWFLAKE_RULES = "\n" + sql_dialects.AI_RULES["snowflake"] + "\n"

_REPAIR_PROMPT = """The notebook you wrote fails these checks against the source {dialect}:
{problems}

Return the complete corrected notebook (same layout and rules) in one ```python block."""

_FIX_PROMPT = """Object: {name}
Type: {otype}
Source ({dialect}):
```sql
{sql}
```

Current Databricks notebook:
```python
{code}
```

Validation found these problems (static checks, execution and AI review):
{problems}

Fix every problem while keeping the source logic exactly (joins, filters, grouping, CASE
values, sort keys, output column names and types). Problems about tables missing from Unity
Catalog are data issues — do not invent or rename tables for them, and never add writes
(INSERT/UPDATE/MERGE/saveAsTable) to a read-only object.{uc}
Return the complete corrected notebook in one ```python block (same layout and rules)."""


def _dialect(sql_code: str, source_type: str = "") -> str:
    try:
        import notebook_validator as nv
        return nv.detect_dialect(sql_code or "", source_type)
    except Exception:
        return "tsql"


def system_prompt(dialect: str = "tsql") -> str:
    """Converter system prompt: the T-SQL layout and rules, plus the source dialect's
    exact-semantics rules (sql_dialects.AI_RULES) and the common semantic rules."""
    rules = sql_dialects.ai_rules(dialect)
    p = _SYSTEM_PROMPT
    if dialect != "tsql":
        label = sql_dialects.LABEL.get(dialect, "SQL")
        p = p.replace("You convert one T-SQL object (SQL Server / Azure SQL / Synapse) into",
                      f"You convert one {label} object into")
        p = p.replace("(T-SQL)", f"({label})").replace("one per T-SQL parameter", "one per source parameter")
        p = p.replace("widget name = the T-SQL parameter without \"@\"", "widget name = the source parameter name")
    return p.replace("\nSEMANTICS THAT MUST MATCH THE SOURCE",
                     "\n" + rules + "\n\nSEMANTICS THAT MUST MATCH THE SOURCE", 1)


def finalize_code(name: str, object_type: str, sql_code: str, code: str, dialect: str = "tsql") -> str:
    """Deterministic safety net after the model: tidy, and make a view notebook
    create its view when the model forgot."""
    code = tidy_code(code)
    if code and (object_type or "").lower() == "view":
        try:
            import snowflake_converter as sfc
            code, _ = sfc.ensure_view_created(name, code, sql_code, dialect)
        except Exception:
            pass
    return code


def ai_convert(name: str, object_type: str, sql_code: str, model: str = "databricks-claude-opus-4-7",
               use_seed: bool = False, source_type: str = "") -> dict:
    """Convert a SQL object to a clean PySpark notebook with an LLM.

    The regex converter's draft is no longer sent by default: its boilerplate and
    gaps made the model "repair" it (change logs, extra logging) instead of writing
    a clean conversion. One automatic repair round runs when the deterministic
    validator finds hard failures (syntax, undefined names, lost logic)."""
    if not sql_code or not sql_code.strip():
        return {"success": False, "error": "No SQL code provided"}

    seed_code = ""
    if use_seed:
        try:
            from sp_converter import sql_to_pyspark_auto
            seed_result = sql_to_pyspark_auto(name, object_type, sql_code)
            seed_code = seed_result[0] if isinstance(seed_result, tuple) else (seed_result or "")
        except Exception:
            seed_code = ""

    otype = (object_type or "stored_procedure").replace("_", " ")
    user_msg = f"Object: {name}\nType: {otype}\n\n```sql\n{sql_code[:SOURCE_MAX]}\n```"
    if seed_code:
        user_msg += ("\n\nA rule-based draft is attached for reference only (do not copy its "
                     f"boilerplate):\n```python\n{seed_code[:3000]}\n```")

    dialect = _dialect(sql_code, source_type)
    messages = [{"role": "system", "content": system_prompt(dialect)},
                {"role": "user", "content": user_msg}]
    try:
        response_text, resp = _chat(messages, model)
        pyspark_code = finalize_code(name, object_type, sql_code, _extract_code(response_text), dialect)
        usage = dict(resp.get("usage") or {})

        repaired, problems = False, _hard_failures(name, object_type, sql_code, pyspark_code, source_type)
        if problems:
            messages += [{"role": "assistant", "content": f"```python\n{pyspark_code}\n```"},
                         {"role": "user", "content": _REPAIR_PROMPT.format(
                             dialect=_DIALECT_NAMES.get(dialect, "SQL"),
                             problems="\n".join(f"- {p}" for p in problems))}]
            try:
                text2, resp2 = _chat(messages, model)
                code2 = finalize_code(name, object_type, sql_code, _extract_code(text2), dialect)
                if code2 and len(_hard_failures(name, object_type, sql_code, code2, source_type)) < len(problems):
                    pyspark_code, response_text, repaired = code2, text2, True
                for k, v in (resp2.get("usage") or {}).items():
                    if isinstance(v, (int, float)):
                        usage[k] = usage.get(k, 0) + v
            except Exception:
                pass

        validation = _validate_python(pyspark_code)
        notes = extract_notes(response_text)
        if resp.get("_truncated"):
            notes = ["The model stopped at its output limit even after continuing — the notebook may be "
                     "incomplete; Validate will flag missing logic."] + notes
        return {
            "success": True,
            "name": name,
            "object_type": object_type,
            "model": model,
            "pyspark_code": pyspark_code,
            "explanation": _extract_explanation(response_text),
            "notes": notes[:4],
            "truncated": bool(resp.get("_truncated")),
            "continued": int(resp.get("_continued") or 0),
            "valid_syntax": validation["valid"],
            "syntax_errors": validation.get("errors", []),
            "usage": {
                "prompt_tokens": usage.get("prompt_tokens", 0),
                "completion_tokens": usage.get("completion_tokens", 0),
                "total_tokens": usage.get("total_tokens", 0),
            },
            "had_seed": bool(seed_code),
            "repaired": repaired,
            "remaining_issues": _hard_failures(name, object_type, sql_code, pyspark_code, source_type)
            if repaired or problems else [],
            "dialect": dialect,
        }
    except Exception as exc:
        return {"success": False, "error": str(exc), "name": name}


_DIALECT_NAMES = {k: (v + " SQL" if k != "tsql" else v) for k, v in sql_dialects.LABEL.items()}


def short_error(e) -> str:
    """Model/SDK error for the UI: first part only (SDK messages append the
    client config — host, account and workspace ids)."""
    return re.split(r"\s*(?:\[ReqId:|Config:)", str(e), maxsplit=1)[0].strip()[:300] or "model unavailable"


def _table_keys(code: str) -> set:
    try:
        import notebook_validator as nv
        return nv._referenced_table_keys(nv.analyze_pyspark(code))
    except Exception:
        return set()


def _assess(name, object_type, sql_code, code, source_type, extra_check=None) -> dict:
    """Static validation (+ optional catalog check) of one candidate notebook."""
    import notebook_validator as nv
    res = nv.static_validate(name, object_type, sql_code, code, source_type=source_type)
    checks = list(res.get("checks", []))
    if extra_check and checks and checks[0].get("status") == "pass":          # compiles
        try:
            extra = extra_check(res)
            if extra:
                checks.append(extra)
        except Exception:
            pass
    fails = [c for c in checks if c.get("status") == "fail"]
    warns = [c for c in checks if c.get("status") == "warn"]
    src = {re.sub(r"[^a-z0-9]", "", str(t).split(".")[-1].lower()) for t in (res.get("source_tables") or [])}
    return {"fail_ids": {c.get("id") for c in fails}, "warn_ids": {c.get("id") for c in warns},
            "fails": [f"{c['label']}: {c.get('detail', '')}" + (
                f" [{'; '.join(str(i) for i in (c.get('items') or [])[:6])}]" if c.get("items") else "")
                for c in fails],
            "tables": set(res.get("tables") or []), "source_tables": src,
            "writes": not res.get("read_only", True), "source_read_only": bool((res.get("source") or {}).get("read_only"))}


def _worse(before: dict, after: dict) -> str:
    """Why `after` is worse than `before` ('' when it is not)."""
    new_tables = after["tables"] - before["tables"] - before["source_tables"]
    if new_tables:
        return "it reads table(s) the source and the current notebook do not use: " + ", ".join(sorted(new_tables))
    if after["writes"] and not before["writes"] and after["source_read_only"]:
        return "it writes data although the source object is read-only"
    added = after["fail_ids"] - before["fail_ids"]
    if added:
        return "it fails check(s) that passed before: " + ", ".join(sorted(i for i in added if i))
    if len(after["fails"]) > len(before["fails"]):
        return "it has more failing checks"
    if not after["fails"] and not before["fails"] and len(after["warn_ids"] - before["warn_ids"]) > 0 \
            and len(after["warn_ids"]) > len(before["warn_ids"]):
        return "it adds warnings: " + ", ".join(sorted(i for i in after["warn_ids"] - before["warn_ids"] if i))
    return ""


def ai_fix(name: str, object_type: str, sql_code: str, code: str, problems: list,
           model: str = "databricks-claude-opus-4-7", source_type: str = "", max_rounds: int = 2,
           extra_check=None, uc_tables: dict | None = None) -> dict:
    """Fix with AI: send the validation problems back to the converter model and
    regenerate; re-validate after each round (at most max_rounds).

    Never worse: a round's code is kept only when it is valid Python and, compared with
    the current best, reads no new tables, adds no writes to a read-only object, fails
    no check that passed and has no more failures (extra_check(static_result) adds the
    Unity Catalog table check when the caller has a target). uc_tables
    ({key: "catalog.schema.table (col, ...)"}) tells the model the real table names."""
    if not (sql_code or "").strip() or not (code or "").strip():
        return {"success": False, "error": "Fix with AI needs the source SQL and the current notebook."}
    probs = [str(p).strip()[:400] for p in (problems or []) if str(p).strip()][:30]
    dialect = _dialect(sql_code, source_type)
    try:
        best_eval = _assess(name, object_type, sql_code, code, source_type, extra_check)
    except Exception:
        best_eval = {"fail_ids": set(), "warn_ids": set(), "fails": [], "tables": set(), "source_tables": set(),
                     "writes": False, "source_read_only": False}
    best, best_fail = code, best_eval["fails"]
    probs = list(dict.fromkeys(probs + best_fail))
    if not probs:
        return {"success": True, "pyspark_code": code, "changed": False, "rounds": 0,
                "remaining_issues": [], "dialect": dialect}
    uc = ""
    if uc_tables:
        uc = ("\nTables that exist in the validation target (use these names, keep "
              "{catalog}.{schema} placeholders):\n" + "\n".join(f"- {v}" for v in list(uc_tables.values())[:20]))
    usage, rounds, notes, rejected = {}, 0, [], []
    otype = (object_type or "stored_procedure").replace("_", " ")
    current, current_probs = code, probs
    for rounds in range(1, max(1, min(max_rounds, 3)) + 1):
        messages = [{"role": "system", "content": system_prompt(dialect)},
                    {"role": "user", "content": _FIX_PROMPT.format(
                        name=name, otype=otype, dialect=_DIALECT_NAMES.get(dialect, "SQL"),
                        sql=sql_code[:SOURCE_MAX], code=current[:CODE_MAX], uc=uc,
                        problems="\n".join(f"- {p}" for p in current_probs))}]
        try:
            text, resp = _chat(messages, model)
        except Exception as e:
            if rounds == 1:
                return {"success": False, "error": short_error(e)}
            break
        for k, v in (resp.get("usage") or {}).items():
            if isinstance(v, (int, float)):
                usage[k] = usage.get(k, 0) + v
        new = finalize_code(name, object_type, sql_code, _extract_code(text), dialect)
        if not new or not _validate_python(new)["valid"]:
            rejected.append(f"round {rounds}: the model's notebook did not compile")
            continue
        ev = _assess(name, object_type, sql_code, new, source_type, extra_check)
        why = _worse(best_eval, ev)
        if why:
            rejected.append(f"round {rounds}: rejected because {why}")
            current_probs = list(dict.fromkeys(current_probs + [f"Your previous attempt was rejected: {why}."]))
            continue
        best, best_eval, best_fail = new, ev, ev["fails"]
        notes = extract_notes(text)
        if not ev["fails"]:
            break
        current, current_probs = new, ev["fails"]
    return {"success": True, "pyspark_code": best, "changed": best.strip() != code.strip(),
            "rounds": rounds, "remaining_issues": best_fail, "notes": notes, "dialect": dialect,
            "rejected": rejected,
            "usage": {k: usage.get(k, 0) for k in ("prompt_tokens", "completion_tokens", "total_tokens")}}


def extract_notes(text: str) -> list[str]:
    """Bullets under a "Notes:" heading after the code block (manual-review items)."""
    after = re.sub(r"```(?:python)?\s*\n.*?```", "", text or "", flags=re.DOTALL)
    m = re.search(r"(?im)^\s*\**notes?\**\s*:?\**\s*$|\bnotes?\s*:\**", after)
    if not m:
        return []
    out = []
    for ln in after[m.end():].splitlines():
        ln = re.sub(r"^\s*(?:[-*\u2022]|\d+[.)])\s*", "", ln).strip().strip("*").strip()
        if ln:
            first = re.split(r"(?<=[.!?])\s+", ln, maxsplit=1)[0]       # first sentence only
            out.append(first if len(first) <= 160 else first[:157].rstrip() + "...")
    return out[:3]


def _hard_failures(name: str, object_type: str, sql_code: str, code: str, source_type: str = "") -> list[str]:
    """FAIL-level findings of the Deploy page validator (offline checks only)."""
    try:
        import notebook_validator as nv
        res = nv.static_validate(name, object_type, sql_code, code, source_type=source_type)
    except Exception:
        return []
    out = []
    for c in res.get("checks", []):
        if c.get("status") == "fail":
            items = "; ".join(str(i) for i in (c.get("items") or [])[:6])
            out.append(f"{c['label']}: {c.get('detail', '')}" + (f" [{items}]" if items else ""))
    return out


# Whole objects go to the model: cutting the source at 12,000 characters made long
# generator procedures come back with most columns missing.
SOURCE_MAX = 150_000
CODE_MAX = 200_000
# Output budget per call, tried high to low (endpoints differ in their maximum),
# plus automatic "continue" calls when a reply still stops at the limit.
_OUT_BUDGETS = (32000, 16000, 8192)
_MAX_CONTINUE = 3
_CONTINUE_PROMPT = ("Your reply was cut off at the output limit. Continue EXACTLY from the last character you "
                    "wrote: no repetition, no new code fence, no commentary. Finish the notebook and close "
                    "the ```python block.")


def _finish_reason(resp: dict) -> str:
    try:
        ch = (resp.get("choices") or [{}])[0]
        return str(ch.get("finish_reason") or resp.get("stop_reason") or "").lower()
    except Exception:
        return ""


def _stitch(prev: str, more: str) -> str:
    """Join a continuation onto the cut-off text: drop a re-opened code fence and
    any overlap the model repeated."""
    more = re.sub(r"^\s*```(?:python)?\s*\n", "", more or "")
    tail = prev[-400:]
    for k in range(min(len(tail), len(more), 300), 20, -1):
        if tail.endswith(more[:k]):
            more = more[k:]
            break
    return prev + more


def _chat_once(payload: dict, model: str):
    try:
        return _invoke_chat(payload, model)
    except RuntimeError as e:
        if "temperature" not in str(e).lower() or "temperature" not in payload:
            raise
        payload.pop("temperature")
        return _invoke_chat(payload, model)


def _chat(messages: list, model: str):
    """One conversion reply, never silently cut: the largest output budget the endpoint
    accepts, then up to _MAX_CONTINUE continuation calls while the reply stops at the
    limit. resp["_truncated"] is True when it still did not finish."""
    last_err = None
    for budget in _OUT_BUDGETS:
        payload = {"messages": messages, "max_tokens": budget, "temperature": 0.1}
        try:
            text, resp = _chat_once(payload, model)
            break
        except RuntimeError as e:
            last_err = e
            if not re.search(r"max_tokens|max tokens|maximum|too large|exceed", str(e), re.I):
                raise
    else:
        raise last_err
    usage = dict(resp.get("usage") or {})
    n = 0
    while _finish_reason(resp) in ("length", "max_tokens") and n < _MAX_CONTINUE:
        n += 1
        cont = messages + [{"role": "assistant", "content": text}, {"role": "user", "content": _CONTINUE_PROMPT}]
        more, resp = _chat_once(dict(payload, messages=cont), model)
        text = _stitch(text, more)
        for k, v in (resp.get("usage") or {}).items():
            if isinstance(v, (int, float)):
                usage[k] = usage.get(k, 0) + v
    resp = dict(resp, usage=usage, _continued=n,
                _truncated=_finish_reason(resp) in ("length", "max_tokens"))
    return text, resp


_BOILERPLATE = [
    re.compile(r"^\s*spark\s*=\s*SparkSession\.builder.*$"),
    re.compile(r"^\s*from\s+pyspark\.sql\.types\s+import\s+\*\s*$"),
]


def tidy_code(code: str) -> str:
    """Deterministic clean-up of model output: drop SparkSession boilerplate and
    `import *`, unused SparkSession import, trailing spaces and extra blank lines."""
    if not code:
        return code
    lines = [ln.rstrip() for ln in code.replace("\r\n", "\n").split("\n")]
    lines = [ln for ln in lines if not any(rx.match(ln) for rx in _BOILERPLATE)]
    text = "\n".join(lines)
    if "SparkSession" not in re.sub(r"^from pyspark\.sql import .*$", "", text, flags=re.M):
        text = re.sub(r"^from pyspark\.sql import SparkSession\s*$\n?", "", text, flags=re.M)
        text = re.sub(r"^(from pyspark\.sql import )SparkSession,\s*", r"\1", text, flags=re.M)
        text = re.sub(r"^(from pyspark\.sql import .*?),\s*SparkSession\b", r"\1", text, flags=re.M)
    text = re.sub(r"\n{3,}", "\n\n", text).strip("\n")
    return text + "\n"


def _invoke_chat(payload: dict, model: str, feature: str = "ai_convert"):
    """POST a chat payload to a Databricks serving endpoint; returns (text, raw_response).
    Shared by ai_convert, the Deploy page's AI validation review and FinOps chat;
    ``feature`` labels the call in the AI usage meter (FinOps page)."""
    from config_cache import get_config
    from security import check_model_endpoint
    model = check_model_endpoint(model)
    host = (get_config().get("databricks_host") or "").strip().rstrip("/")
    if host:
        # Shared gateway: SP token then stored token, parameter quirks, and a
        # fallback model when the chosen one can't be called.
        import model_gateway
        try:
            out = model_gateway.invoke(model, payload, feature=feature, timeout=300)
        except model_gateway.ModelError as me:
            raise RuntimeError(str(me)) from None
        resp = out["resp"]
        if out.get("note"):
            resp = dict(resp, _model_note=out["note"], _endpoint=out["endpoint"])
    else:
        w = WorkspaceClient()
        raw = w.api_client.do("POST", f"/serving-endpoints/{model}/invocations", body=payload)
        resp = json.loads(raw.content) if hasattr(raw, "content") else raw
        try:
            import ai_usage
            ai_usage.record(feature, model, resp.get("usage") if isinstance(resp, dict) else None)
        except Exception:
            pass
    choices = resp.get("choices", [])

    # Handle array content (reasoning models)
    raw_content = choices[0].get("message", {}).get("content", "") if choices else ""
    if isinstance(raw_content, list):
        # Reasoning models return [{"type": "reasoning", ...}, {"type": "text", ...}]. When the
        # token budget runs out while reasoning there is no text block — return "" (callers
        # treat that as "no answer") instead of the stringified reasoning blocks.
        response_text = "\n".join(
            item.get("text", "") for item in raw_content
            if isinstance(item, dict) and item.get("type") == "text"
        ).strip()
    else:
        response_text = raw_content or ""

    return response_text, resp


def _extract_code(text: str) -> str:
    """Extract python code block from LLM response."""
    # Look for ```python ... ``` blocks
    pattern = r"```(?:python)?\s*\n(.*?)```"
    matches = re.findall(pattern, text, re.DOTALL)
    if matches:
        # Return the longest code block (main conversion)
        return max(matches, key=len).strip()
    # A reply cut off inside its code block has no closing fence: keep the code after the opening one.
    m = re.search(r"```(?:python)?\s*\n(.*)$", text or "", re.DOTALL)
    if m:
        return m.group(1).strip()
    # Fallback: if no code block, return full text
    return text.strip()


def _extract_explanation(text: str) -> str:
    """Extract explanation text (non-code portions) from response."""
    # Remove code blocks
    cleaned = re.sub(r"```(?:python)?\s*\n.*?```", "", text, flags=re.DOTALL)
    lines = [l.strip() for l in cleaned.strip().splitlines() if l.strip()]
    return "\n".join(lines[:10])  # First 10 lines of explanation


def _validate_python(code: str) -> dict:
    """Validate Python/PySpark syntax using ast.parse()."""
    try:
        ast.parse(code)
        return {"valid": True}
    except SyntaxError as e:
        return {
            "valid": False,
            "errors": [f"Line {e.lineno}: {e.msg}"]
        }
