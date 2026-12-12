"""AI-Powered SQL to PySpark Converter — LLM-based with regex seed."""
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
- Procs that change data: write to Delta (saveAsTable / DeltaTable.merge / .update / .delete)
  with the same target table, keys and match conditions; no display unless the proc also
  returns rows.
- Scalar functions: a Python function that takes and returns pyspark Columns built from F.*
  (no Python UDF unless F.* cannot express it); table-valued functions: a function returning
  a DataFrame.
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

_REPAIR_PROMPT = """The notebook you wrote fails these checks against the source T-SQL:
{problems}

Return the complete corrected notebook (same layout and rules) in one ```python block."""


def ai_convert(name: str, object_type: str, sql_code: str, model: str = "databricks-claude-opus-4-7",
               use_seed: bool = False) -> dict:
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
    user_msg = f"Object: {name}\nType: {otype}\n\n```sql\n{sql_code[:12000]}\n```"
    if seed_code:
        user_msg += ("\n\nA rule-based draft is attached for reference only (do not copy its "
                     f"boilerplate):\n```python\n{seed_code[:3000]}\n```")

    messages = [{"role": "system", "content": _SYSTEM_PROMPT},
                {"role": "user", "content": user_msg}]
    try:
        response_text, resp = _chat(messages, model)
        pyspark_code = tidy_code(_extract_code(response_text))
        usage = dict(resp.get("usage") or {})

        repaired, problems = False, _hard_failures(name, object_type, sql_code, pyspark_code)
        if problems:
            messages += [{"role": "assistant", "content": f"```python\n{pyspark_code}\n```"},
                         {"role": "user", "content": _REPAIR_PROMPT.format(problems="\n".join(f"- {p}" for p in problems))}]
            try:
                text2, resp2 = _chat(messages, model)
                code2 = tidy_code(_extract_code(text2))
                if code2 and len(_hard_failures(name, object_type, sql_code, code2)) < len(problems):
                    pyspark_code, response_text, repaired = code2, text2, True
                for k, v in (resp2.get("usage") or {}).items():
                    if isinstance(v, (int, float)):
                        usage[k] = usage.get(k, 0) + v
            except Exception:
                pass

        validation = _validate_python(pyspark_code)
        return {
            "success": True,
            "name": name,
            "object_type": object_type,
            "model": model,
            "pyspark_code": pyspark_code,
            "explanation": _extract_explanation(response_text),
            "notes": extract_notes(response_text),
            "valid_syntax": validation["valid"],
            "syntax_errors": validation.get("errors", []),
            "usage": {
                "prompt_tokens": usage.get("prompt_tokens", 0),
                "completion_tokens": usage.get("completion_tokens", 0),
                "total_tokens": usage.get("total_tokens", 0),
            },
            "had_seed": bool(seed_code),
            "repaired": repaired,
            "remaining_issues": _hard_failures(name, object_type, sql_code, pyspark_code) if repaired or problems else [],
        }
    except Exception as exc:
        return {"success": False, "error": str(exc), "name": name}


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


def _hard_failures(name: str, object_type: str, sql_code: str, code: str) -> list[str]:
    """FAIL-level findings of the Deploy page validator (offline checks only)."""
    try:
        import notebook_validator as nv
        res = nv.static_validate(name, object_type, sql_code, code)
    except Exception:
        return []
    out = []
    for c in res.get("checks", []):
        if c.get("status") == "fail":
            items = "; ".join(str(i) for i in (c.get("items") or [])[:6])
            out.append(f"{c['label']}: {c.get('detail', '')}" + (f" [{items}]" if items else ""))
    return out


def _chat(messages: list, model: str):
    payload = {"messages": messages, "max_tokens": 8192, "temperature": 0.1}
    try:
        return _invoke_chat(payload, model)
    except RuntimeError as e:
        if "temperature" not in str(e).lower():
            raise
        payload.pop("temperature")
        return _invoke_chat(payload, model)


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
    from config_cache import get_config, get_serving_endpoint_token
    from security import check_model_endpoint
    model = check_model_endpoint(model)
    host = (get_config().get("databricks_host") or "").strip().rstrip("/")
    # Serving endpoints declared as app.yml resources get CAN_QUERY
    # granted to the app's own service principal, not to whatever PAT
    # happens to be stored in secrets — use that SP token here.
    token = get_serving_endpoint_token()
    if host and token:
        # Databricks Apps always injects DATABRICKS_CLIENT_ID/SECRET, so
        # WorkspaceClient(token=...) dies with "more than one authorization
        # method configured: oauth and pat". Call the endpoint with the PAT
        # directly instead (same approach as databricks_connector).
        import requests as _rq
        _r = _rq.post(
            f"{host}/serving-endpoints/{model}/invocations",
            headers={"Authorization": f"Bearer {token}",
                     "Content-Type": "application/json"},
            json=payload, timeout=300,
        )
        if _r.status_code != 200:
            # raise_for_status() drops the response body, which is where
            # Databricks actually explains a 403 (e.g. PERMISSION_DENIED
            # vs FEATURE_DISABLED) — surface it instead of a bare "403
            # Forbidden" so the real cause (usually a workspace/endpoint
            # entitlement, not the app) is visible.
            raise RuntimeError(f"{_r.status_code} {_r.reason} for {model}: {_r.text[:500]}")
        resp = _r.json()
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
        response_text = "\n".join(
            item.get("text", "") for item in raw_content
            if isinstance(item, dict) and item.get("type") == "text"
        ) or str(raw_content)
    else:
        response_text = raw_content or "No response"

    return response_text, resp


def _extract_code(text: str) -> str:
    """Extract python code block from LLM response."""
    # Look for ```python ... ``` blocks
    pattern = r"```(?:python)?\s*\n(.*?)```"
    matches = re.findall(pattern, text, re.DOTALL)
    if matches:
        # Return the longest code block (main conversion)
        return max(matches, key=len).strip()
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
