"""Source SQL dialects: detection, leftovers, semantic traps and AI rules.

One table per concern, keyed by dialect, so the validator, the logic compare,
the rule-based converter and the AI prompts all agree on what each source
dialect means. Dialect keys are sqlglot dialect names.

  tsql       SQL Server / Azure SQL / Synapse
  snowflake  Snowflake SQL + Snowflake Scripting
  redshift   Amazon Redshift (PL/pgSQL procedures, SQL UDFs with $1 params)
  postgres   PostgreSQL (PL/pgSQL)
  oracle     Oracle (PL/SQL)
  mysql      MySQL / MariaDB
  teradata   Teradata
  bigquery   Google BigQuery
"""
from __future__ import annotations

import re

LABEL = {
    "tsql": "T-SQL", "snowflake": "Snowflake", "redshift": "Redshift", "postgres": "PostgreSQL",
    "oracle": "Oracle", "mysql": "MySQL", "teradata": "Teradata", "bigquery": "BigQuery",
}
ALL = tuple(LABEL)

# configured source type (source_registry connector types and common aliases) -> dialect
SOURCE_DIALECT = {
    "sqlserver": "tsql", "azuresql": "tsql", "synapse": "tsql", "mssql": "tsql", "fabric": "tsql",
    "snowflake": "snowflake",
    "redshift": "redshift",
    "postgres": "postgres", "postgresql": "postgres", "netezza": "postgres", "greenplum": "postgres",
    "oracle": "oracle",
    "mysql": "mysql", "mariadb": "mysql",
    "teradata": "teradata",
    "bigquery": "bigquery",
}

# Signals in the SQL text. A configured source type wins over these; they decide
# when the source type is unknown (pasted SQL, built-in demo objects).
HINTS = {
    "tsql": [r"(?<![\w@:])@[A-Za-z_]\w*", r"\bGETDATE\s*\(", r"\[\w+\]", r"\bNOLOCK\b", r"\bSET\s+NOCOUNT\b",
             r"\bCREATE\s+OR\s+ALTER\b", r"\bISNULL\s*\(", r"(?im)^\s*GO\s*$", r"\bNVARCHAR\b", r"\bRAISERROR\b",
             r"\bBEGIN\s+TRY\b", r"#\w+"],
    "snowflake": [r"\bLANGUAGE\s+(?:SQL|JAVASCRIPT|PYTHON|JAVA|SCALA)\b", r"\bINTO\s+:\w", r"\bRESULTSET\b",
                  r"\bRETURN\s+TABLE\s*\(", r"\bIFF\s*\(", r"\bDIV0(?:NULL)?\s*\(", r"\bDATE(?:ADD|DIFF)\s*\(\s*'",
                  r"\bELSEIF\b", r"\bEND\s+(?:FOR|WHILE)\b", r"\bOBJECT_CONSTRUCT\b", r"\bFLATTEN\s*\(",
                  r"\bRATIO_TO_REPORT\b", r"\bVARIANT\b", r"\bTIMESTAMP_NTZ\b"],
    "redshift": [r"\bLANGUAGE\s+plpgsql\b", r"\$[1-9]\b", r"\bGETDATE\s*\(\s*\)", r"\bDISTKEY\b|\bSORTKEY\b",
                 r"\bRAISE\s+(?:INFO|NOTICE|EXCEPTION)\b", r"\bSTABLE\b|\bIMMUTABLE\b|\bVOLATILE\b"],
    "postgres": [r"\bLANGUAGE\s+plpgsql\b", r"\$\w*\$", r"\bRETURN\s+QUERY\b", r"\bRAISE\s+(?:NOTICE|EXCEPTION)\b",
                 r"\bPERFORM\b", r"::\s*(?:int|text|numeric|date|timestamp)\b", r"\bSERIAL\b", r"\bILIKE\b"],
    "oracle": [r"\bSYSDATE\b", r"\bROWNUM\b", r"\bFROM\s+DUAL\b", r"%TYPE\b|%ROWTYPE\b", r"\bRAISE_APPLICATION_ERROR\b",
               r"\bDBMS_\w+", r"\bNVL2?\s*\(", r"\bVARCHAR2\b", r"\bELSIF\b", r"\(\+\)", r"\bCONNECT\s+BY\b",
               r"\b(?:IS|AS)\s*\n\s*\w+\s+\w+(?:\(\d+\))?\s*(?::=|;)"],
    "mysql": [r"`\w+`", r"\bDELIMITER\b", r"\bIFNULL\s*\(", r"\bLIMIT\s+\d+\s*,\s*\d+", r"\bENGINE\s*=",
              r"\bGROUP_CONCAT\s*\(", r"\bDATE_FORMAT\s*\([^)]*%", r"\bSTR_TO_DATE\s*\(", r"\bAUTO_INCREMENT\b"],
    "teradata": [r"(?im)^\s*SEL\s", r"\bVOLATILE\s+TABLE\b", r"\bZEROIFNULL\s*\(", r"\bNULLIFZERO\s*\(",
                 r"\bCASESPECIFIC\b", r"\bPRIMARY\s+INDEX\b", r"\(FORMAT\s+'"],
    "bigquery": [r"`[\w-]+\.\w+\.\w+`", r"\bSAFE_DIVIDE\s*\(", r"\bINT64\b|\bFLOAT64\b", r"\bSTRUCT\s*<",
                 r"\bSAFE_CAST\s*\(", r"\bDATE_SUB\s*\([^)]*INTERVAL\b", r"\bQUALIFY\b.*\bBigQuery\b"],
}


def from_source_type(source_type: str) -> str:
    return SOURCE_DIALECT.get((source_type or "").strip().lower(), "")


def detect(sql: str, source_type: str = "", strip=None) -> str:
    """Dialect of a source object. The configured source type wins; otherwise
    the SQL is scored against every dialect's hints (T-SQL on a tie)."""
    d = from_source_type(source_type)
    if d:
        return d
    s = strip(sql or "") if strip else (sql or "")
    scores = {k: sum(bool(re.search(p, s, re.I)) for p in v) for k, v in HINTS.items()}
    best = max(scores.values()) if scores else 0
    if best == 0:
        return "tsql"
    # PL/pgSQL is shared by Redshift and PostgreSQL: Redshift-only signals decide.
    winners = [k for k, v in scores.items() if v == best]
    if "tsql" in winners:
        return "tsql"
    if "redshift" in winners and "postgres" in winners:
        return "redshift" if re.search(r"\bGETDATE\s*\(|\bDISTKEY\b|\bSORTKEY\b|\$[1-9]\b", s, re.I) else "postgres"
    return winners[0]


# ── source constructs that Databricks SQL does not accept ────────────────────
# Only searched inside the notebook's string literals (where Spark SQL lives).
_BIND = (re.compile(r"(?<![:\w])(?<!\w:):(?!:)[A-Za-z_]\w*\b"), "Snowflake :bind variable")

LEFTOVERS = {
    "snowflake": [
        _BIND,
        (re.compile(r"\$\$"), "$$ script block"),
        (re.compile(r"\bLATERAL\s+FLATTEN\b|\bFLATTEN\s*\(\s*(?:INPUT\s*=>)?", re.I), "FLATTEN (use explode / posexplode)"),
        (re.compile(r"\bOBJECT_CONSTRUCT\s*\(", re.I), "OBJECT_CONSTRUCT (use named_struct / to_json)"),
        (re.compile(r"\bARRAY_CONSTRUCT\s*\(", re.I), "ARRAY_CONSTRUCT (use array())"),
        (re.compile(r"\bDIV0(?:NULL)?\s*\(", re.I), "DIV0 / DIV0NULL (use IF(b = 0 OR b IS NULL, 0, a / b))"),
        (re.compile(r"\bRATIO_TO_REPORT\s*\(", re.I), "RATIO_TO_REPORT (use x / NULLIF(SUM(x) OVER (...), 0))"),
        (re.compile(r"\bIDENTIFIER\s*\(\s*:", re.I), "IDENTIFIER(:variable)"),
        (re.compile(r"\bGENERATOR\s*\(", re.I), "GENERATOR (use range())"),
        (re.compile(r"\bSEQ[1248]\s*\(", re.I), "SEQn() (use monotonically_increasing_id / range)"),
        (re.compile(r"\bRESULT_SCAN\s*\(|\bLAST_QUERY_ID\s*\(", re.I), "RESULT_SCAN / LAST_QUERY_ID"),
        (re.compile(r"\bEXECUTE\s+IMMEDIATE\b", re.I), "EXECUTE IMMEDIATE"),
        (re.compile(r"\bRESULTSET\b", re.I), "RESULTSET variable"),
        (re.compile(r"\bUNIFORM\s*\(|\bRANDSTR\s*\(", re.I), "UNIFORM / RANDSTR"),
        (re.compile(r"::\s*(?:NUMBER|OBJECT|VARIANT|TIMESTAMP_LTZ|TIMESTAMP_TZ|TIMESTAMP_NTZ)\b", re.I),
         "Snowflake-only type in a :: cast"),
        (re.compile(r"\bDATE(?:ADD|DIFF)\s*\(\s*'\w+'", re.I), "DATEADD/DATEDIFF with a quoted unit"),
    ],
    "redshift": [
        (re.compile(r"(?<![\w$])\$[1-9]\d*\b"), "positional parameter $n"),
        (re.compile(r"\bGETDATE\s*\(\s*\)|\bSYSDATE\b", re.I), "GETDATE() / SYSDATE (use current_timestamp())"),
        (re.compile(r"\bTOP\s+\d+\b", re.I), "TOP n (use LIMIT n)"),
        (re.compile(r"\bCONVERT_TIMEZONE\s*\(", re.I), "CONVERT_TIMEZONE (use from_utc_timestamp / convert_timezone)"),
        (re.compile(r"\bDISTKEY\b|\bSORTKEY\b|\bDISTSTYLE\b|\bENCODE\b", re.I), "Redshift table attribute"),
        (re.compile(r"\bRAISE\s+(?:INFO|NOTICE|EXCEPTION)\b", re.I), "PL/pgSQL RAISE"),
        (re.compile(r"\$\$"), "$$ function body"),
    ],
    "postgres": [
        (re.compile(r"(?<![\w$])\$[1-9]\d*\b"), "positional parameter $n"),
        (re.compile(r"\bRETURNING\b", re.I), "RETURNING clause"),
        (re.compile(r"\bRAISE\s+(?:INFO|NOTICE|EXCEPTION)\b", re.I), "PL/pgSQL RAISE"),
        (re.compile(r"\bPERFORM\b", re.I), "PERFORM"),
        (re.compile(r"\bgenerate_series\s*\(", re.I), "generate_series (use sequence + explode / range)"),
        (re.compile(r"\bSTRING_AGG\s*\(", re.I), "STRING_AGG (use array_join(collect_list(...)))"),
        (re.compile(r"\$\w*\$"), "dollar-quoted body"),
    ],
    "oracle": [
        (re.compile(r"\bROWNUM\b", re.I), "ROWNUM (use row_number() / LIMIT)"),
        (re.compile(r"\bSYSDATE\b|\bSYSTIMESTAMP\b", re.I), "SYSDATE / SYSTIMESTAMP"),
        (re.compile(r"\bFROM\s+DUAL\b", re.I), "FROM DUAL"),
        (re.compile(r"\(\+\)"), "(+) outer join"),
        (re.compile(r"\bCONNECT\s+BY\b|\bSTART\s+WITH\b", re.I), "CONNECT BY hierarchy (use a recursive CTE / loop)"),
        (re.compile(r"\bTRUNC\s*\([^,()]*(?:\([^()]*\))?[^,()]*\)", re.I), "TRUNC(date) without a unit (use date_trunc('DAY', d))"),
        (re.compile(r"\bTRUNC\s*\([^)]*,\s*'(?:DD|DDD|J|HH|HH24|MI)'\s*\)", re.I),
         "TRUNC with a unit Spark trunc() does not support (use date_trunc)"),
        (re.compile(r"'[^']*\b(?:HH24|MI:SS|MON-YYYY|RRRR|YYYY-MM-DD)\b[^']*'"), "Oracle date format model (Spark uses yyyy-MM-dd HH:mm:ss)"),
        (re.compile(r"\bRAISE_APPLICATION_ERROR\b|\bDBMS_\w+", re.I), "PL/SQL package call"),
        (re.compile(r"\bMINUS\b", re.I), "MINUS (use EXCEPT)"),
    ],
    "mysql": [
        (re.compile(r"\bLIMIT\s+\d+\s*,\s*\d+", re.I), "LIMIT offset, n (use LIMIT n OFFSET offset)"),
        (re.compile(r"\bDATE_FORMAT\s*\([^)]*%", re.I), "MySQL % date format (Spark uses yyyy-MM-dd)"),
        (re.compile(r"\bSTR_TO_DATE\s*\(", re.I), "STR_TO_DATE (use to_date / to_timestamp)"),
        (re.compile(r"\bGROUP_CONCAT\s*\(", re.I), "GROUP_CONCAT (use array_join(collect_list(...)))"),
        (re.compile(r"\bIF\s*\(\s*[^,]+,[^,]+,[^)]+\)\s*AS\b.*\bON\s+DUPLICATE\b|\bON\s+DUPLICATE\s+KEY\b", re.I),
         "ON DUPLICATE KEY UPDATE (use MERGE)"),
        (re.compile(r"\bAUTO_INCREMENT\b|\bENGINE\s*=", re.I), "MySQL table option"),
    ],
    "teradata": [
        (re.compile(r"(?im)^\s*SEL\s"), "SEL (use SELECT)"),
        (re.compile(r"\bVOLATILE\s+TABLE\b", re.I), "VOLATILE TABLE (use a temp view)"),
        (re.compile(r"\bCASESPECIFIC\b|\bPRIMARY\s+INDEX\b", re.I), "Teradata table attribute"),
        (re.compile(r"\(FORMAT\s+'", re.I), "FORMAT phrase (use date_format)"),
        (re.compile(r"\bNULLIFZERO\s*\(", re.I), "NULLIFZERO (use NULLIF(x, 0))"),
    ],
    "bigquery": [
        (re.compile(r"`[\w-]+\.\w+\.\w+`"), "BigQuery project.dataset.table name"),
        (re.compile(r"\bSAFE_CAST\s*\(", re.I), "SAFE_CAST (use try_cast)"),
        (re.compile(r"\bINT64\b|\bFLOAT64\b|\bBIGNUMERIC\b", re.I), "BigQuery type name"),
        (re.compile(r"\bDATE_(?:ADD|SUB)\s*\([^)]*INTERVAL\b", re.I), "DATE_ADD/DATE_SUB with INTERVAL"),
        (re.compile(r"\bUNNEST\s*\(", re.I), "UNNEST (use explode / LATERAL VIEW)"),
    ],
}


# ── semantic traps: source functions whose obvious Databricks translation ───
# returns different results. (dialects, source regex, notebook regex that is
# wrong, notebook regex that shows it was handled or None, status, message)
SEMANTIC_RULES = [
    (("snowflake",), r"\bDIV0NULL\s*\(", r"\btry_divide\s*\(", None, "fail",
     "DIV0NULL(a, b) returns 0 when b is 0 or NULL, but try_divide returns NULL — results differ. "
     "Use IF(b = 0 OR b IS NULL, 0, a / b) (F.when((b == 0) | b.isNull(), 0).otherwise(a / b))."),
    (("snowflake",), r"\bDIV0\s*\(", r"\btry_divide\s*\(", None, "fail",
     "DIV0(a, b) returns 0 when b is 0, but try_divide returns NULL — results differ. "
     "Use IF(b = 0, 0, a / b)."),
    (("snowflake",), r"\bRATIO_TO_REPORT\s*\(", r"/\s*(?:F\.)?sum\s*\(", r"\bNULLIF\s*\(|\btry_divide\s*\(|\.otherwise\(",
     "warn",
     "RATIO_TO_REPORT returns NULL when the window total is 0; a plain x / SUM(x) OVER (...) raises "
     "DIVIDE_BY_ZERO under ANSI mode (serverless). Use x / NULLIF(SUM(x) OVER (...), 0) and do not "
     "COALESCE x (NULL rows must stay NULL)."),
    (("tsql", "snowflake", "redshift"),
     r"\bDATEDIFF\s*\(\s*'?(?:year|yy|yyyy|yrs?|years|month|mm|mon|mons|months|quarter|qq|q)'?\s*,",
     r"\bmonths_between\s*\(|\bDATEDIFF\s*\(\s*(?:YEAR|MONTH|QUARTER)\b|\btimestampdiff\s*\(|\bF\.months_between\b",
     None, "warn",
     "The source DATEDIFF counts calendar boundaries crossed (31 Dec → 1 Jan = 1 year); Databricks "
     "DATEDIFF(YEAR/MONTH, …) / months_between count whole elapsed units. Use YEAR(b) - YEAR(a), "
     "(YEAR(b) - YEAR(a)) * 12 + MONTH(b) - MONTH(a)."),
    (("tsql", "snowflake", "redshift"),
     r"\bDATEDIFF\s*\(\s*'?(?:day|dd|d|days)'?\s*,[^)]*(?:_ts\b|_at\b|_time\b|timestamp|GETDATE|SYSDATE|CURRENT_TIMESTAMP)",
     r"\bDATEDIFF\s*\(\s*DAY\b|\btimestampdiff\s*\(\s*DAY\b", None, "warn",
     "The source counts midnights crossed between two timestamps; Databricks DATEDIFF(DAY, ts1, ts2) "
     "counts full 24-hour periods. Use datediff(CAST(b AS DATE), CAST(a AS DATE))."),
    (("tsql",), r"\bLEN\s*\(", r"\blength\s*\(|\bF\.length\s*\(", r"\brtrim\s*\(|\bF\.rtrim\b", "warn",
     "LEN ignores trailing spaces; length() counts them. Use length(rtrim(x))."),
    (("tsql",), r"'\s*\+\s*\w|\w\s*\+\s*'", r"\bconcat_ws\s*\(|\bF\.concat_ws\s*\(", None, "warn",
     "T-SQL + concatenation returns NULL when any part is NULL; concat_ws skips NULLs. Use concat()."),
    (("bigquery",), r"\bSAFE_DIVIDE\s*\(", r"(?<![\w.])/(?!/)", r"\btry_divide\s*\(|\bNULLIF\s*\(|\bIF\s*\(", "warn",
     "SAFE_DIVIDE returns NULL on division by zero; plain / raises DIVIDE_BY_ZERO under ANSI mode. Use try_divide."),
    (("oracle",), r"=\s*''|''\s*=", r"=\s*''|''\s*=|==\s*\"\"", None, "warn",
     "Oracle treats '' as NULL, so = '' never matches; Databricks compares empty strings. Check the condition."),
    (("mysql",), r"\bIFNULL\s*\(|\bDATE_FORMAT\s*\(", r"%[YmdHisM]", None, "warn",
     "MySQL date format codes (%Y-%m-%d) are not Spark patterns (yyyy-MM-dd)."),
]


def semantic_findings(source_sql: str, dialect: str, notebook_text: str) -> list[tuple[str, str]]:
    """[(status, message)] for source functions translated with different semantics."""
    out = []
    for dialects, src_rx, bad_rx, ok_rx, status, msg in SEMANTIC_RULES:
        if dialect not in dialects:
            continue
        if not re.search(src_rx, source_sql or "", re.I):
            continue
        if not re.search(bad_rx, notebook_text or "", re.I):
            continue
        if ok_rx and re.search(ok_rx, notebook_text or "", re.I):
            continue
        out.append((status, msg))
    return out


# ── AI converter rules per source dialect ────────────────────────────────────
_COMMON_SEMANTICS = """- Division: Databricks serverless runs with ANSI mode, so x / 0 raises DIVIDE_BY_ZERO. Keep the
  source's zero/NULL behavior explicitly (NULLIF(d, 0), IF(d = 0, 0, x / d) or try_divide — whichever
  returns exactly what the source returns).
- Never add sort keys, filters, DISTINCT or COALESCE that the source does not have; ORDER BY <n>
  refers to the n-th output column.
- Keep result column names and numeric types: exact numerics (NUMBER/DECIMAL/NUMERIC(p,s)) stay
  DECIMAL(p,s) (DECIMAL(38,0) when no scale); COUNT(*) is BIGINT; FLOAT/REAL are DOUBLE."""

AI_RULES = {
    "snowflake": """SNOWFLAKE SOURCE (Snowflake SQL / Snowflake Scripting, not T-SQL)
- Parameters are `NAME TYPE` in the header (no "@"); in the body they appear as :NAME or bare
  NAME. Widget name = the parameter name in lower case, cast to its type.
- In spark.sql bind values with named markers and args, never string formatting:
  spark.sql(f"... FROM {catalog}.{schema}.claims WHERE customer_id = :cust_id", args={"cust_id": cust_id}).
  No :NAME marker may appear without a matching args key.
- Drop the database.schema prefix of every table (INSURANCE.ECOM.CLAIMS -> {catalog}.{schema}.claims).
- Snowflake Scripting: DECLARE / LET -> Python variables; SELECT ... INTO :v -> v = spark.sql(...).first()[0];
  := -> assignment; IF / ELSEIF / ELSE -> Python if; RETURN TABLE(res) -> result_df = res;
  RETURN <expr> -> result_df = spark.sql("SELECT <expr> AS RESULT", args=...); RESULTSET -> DataFrame;
  FOR/WHILE/cursor loops -> set-based rewrite; EXCEPTION blocks -> drop; RAISE -> raise ValueError(...).
- EXACT function semantics (do not approximate):
  DIV0(a, b)     -> IF(b = 0, 0, a / b)                    (NOT try_divide: that returns NULL)
  DIV0NULL(a, b) -> IF(b = 0 OR b IS NULL, 0, a / b)       (NOT try_divide: that returns NULL)
  RATIO_TO_REPORT(x) OVER (w) -> x / NULLIF(SUM(x) OVER (w), 0)   (no COALESCE on x)
  DATEDIFF('year', a, b)  -> YEAR(b) - YEAR(a)              (calendar boundaries, not elapsed years)
  DATEDIFF('month', a, b) -> (YEAR(b) - YEAR(a)) * 12 + MONTH(b) - MONTH(a)
  DATEDIFF('day', a, b)   -> datediff(CAST(b AS DATE), CAST(a AS DATE))
  DATEADD('day'|'month', n, d) -> date_add(d, n) / add_months(d, n); IFF -> if(); NVL -> coalesce;
  x::TYPE -> CAST(x AS TYPE) (NUMBER(p,s) -> DECIMAL(p,s), NUMBER -> DECIMAL(38,0), VARCHAR -> STRING,
  FLOAT -> DOUBLE); COUNT_IF is valid; LISTAGG(x, s) -> array_join(collect_list(x), s);
  ARRAY_AGG -> collect_list; OBJECT_CONSTRUCT -> named_struct / to_json; LATERAL FLATTEN -> explode;
  QUALIFY is valid in Databricks SQL.
- DataFrame columns: use df["col"] or F.col("col"); F.col("p.col") only after .alias("p").
- RETURNS TABLE (...) functions: a Python function returning a DataFrame with exactly the declared
  column names (alias unnamed expressions). Scalar SQL functions: a function returning a Column.
- PYTHON / JAVASCRIPT handler bodies: keep the logic, mark registration with # TODO(manual).""",
    "redshift": """REDSHIFT SOURCE (PostgreSQL-based SQL, PL/pgSQL procedures)
- Procedure parameters `name type` (modes IN/OUT/INOUT); SQL UDF parameters are positional $1, $2 —
  name the widgets arg1, arg2 (or the declared names) and bind them via args={...}.
- Drop schema prefixes of tables (public.orders -> {catalog}.{schema}.orders).
- PL/pgSQL: DECLARE -> Python variables; SELECT ... INTO v -> v = spark.sql(...).first()[0];
  v := expr -> assignment; IF / ELSIF / ELSE -> Python if; RAISE EXCEPTION -> raise ValueError;
  RAISE INFO/NOTICE -> drop; refcursor results -> result_df; loops -> set-based rewrite.
- Functions: GETDATE()/SYSDATE -> current_timestamp(); NVL -> coalesce; DECODE -> CASE;
  DATEDIFF(month, a, b) counts boundaries -> (YEAR(b) - YEAR(a)) * 12 + MONTH(b) - MONTH(a);
  DATEADD(day, n, d) -> date_add(d, n); LISTAGG -> array_join(collect_list(x), sep); TOP n -> LIMIT n;
  CONVERT_TIMEZONE -> from_utc_timestamp / convert_timezone; integer / integer truncates in Redshift ->
  cast to int or use div.""",
    "postgres": """POSTGRESQL SOURCE (PL/pgSQL)
- Parameters `[IN|OUT|INOUT] name type [DEFAULT v]`; positional $1 -> named widgets; bind via args={...}.
- PL/pgSQL: RETURN QUERY <select> -> result_df = spark.sql(<select>); SELECT ... INTO v -> .first()[0];
  v := expr; IF / ELSIF; RAISE EXCEPTION -> raise ValueError; PERFORM -> run the query or drop.
- Functions: x::type -> CAST; STRING_AGG -> array_join(collect_list(x), sep); generate_series ->
  sequence + explode; NOW() -> current_timestamp(); AGE() -> months_between/datediff;
  integer / integer truncates in PostgreSQL -> cast to int or use div; ILIKE is valid.""",
    "oracle": """ORACLE SOURCE (PL/SQL)
- Parameters `name [IN|OUT|IN OUT] type [DEFAULT v | := v]`; declarations sit between IS/AS and BEGIN.
- PL/SQL: SELECT ... INTO v -> v = spark.sql(...).first()[0]; v := expr; IF / ELSIF; cursors and
  FOR loops -> set-based; RAISE_APPLICATION_ERROR -> raise ValueError; DBMS_OUTPUT -> drop;
  COMMIT/ROLLBACK -> drop (Delta writes are atomic).
- Functions: NVL -> coalesce; NVL2 -> nvl2; DECODE -> CASE (NULL matches NULL in DECODE);
  SYSDATE -> current_timestamp() (current_date() for dates); TRUNC(d) -> date_trunc('DAY', d);
  ADD_MONTHS / MONTHS_BETWEEN exist; ROWNUM <= n -> LIMIT n / row_number(); (+) -> LEFT JOIN;
  MINUS -> EXCEPT; FROM DUAL -> no FROM; TO_CHAR/TO_DATE format models -> Spark patterns
  (YYYY-MM-DD HH24:MI:SS -> yyyy-MM-dd HH:mm:ss); '' is NULL in Oracle.""",
    "mysql": """MYSQL SOURCE
- Parameters `IN|OUT|INOUT name type`; user variables @x and DECLARE x -> Python variables.
- Functions: IFNULL -> coalesce; IF(c, a, b) is valid; GROUP_CONCAT -> array_join(collect_list(x), sep);
  DATE_FORMAT/STR_TO_DATE % codes -> Spark patterns (%Y-%m-%d -> yyyy-MM-dd); NOW() -> current_timestamp();
  LIMIT o, n -> LIMIT n OFFSET o; ON DUPLICATE KEY UPDATE -> MERGE; DATEDIFF(a, b) = days a - b.""",
    "teradata": """TERADATA SOURCE
- SEL -> SELECT; VOLATILE TABLE -> temp view; QUALIFY is valid; ZEROIFNULL(x) -> coalesce(x, 0);
  NULLIFZERO(x) -> NULLIF(x, 0); FORMAT phrases -> date_format; ADD_MONTHS exists;
  date - date = days -> datediff(a, b); integer / integer truncates -> cast to int.""",
    "bigquery": """BIGQUERY SOURCE
- `project.dataset.table` -> {catalog}.{schema}.table; SAFE_DIVIDE -> try_divide; SAFE_CAST -> try_cast;
  INT64/FLOAT64/NUMERIC -> BIGINT/DOUBLE/DECIMAL; DATE_SUB(d, INTERVAL n DAY) -> date_sub(d, n);
  DATE_DIFF(b, a, MONTH) counts boundaries -> (YEAR(b) - YEAR(a)) * 12 + MONTH(b) - MONTH(a);
  UNNEST -> explode; STRUCT/ARRAY -> named_struct/array.""",
    "tsql": "",
}


def ai_rules(dialect: str) -> str:
    rules = AI_RULES.get(dialect, "")
    return (rules + "\n" if rules else "") + _COMMON_SEMANTICS


# ── AI review: dialect facts the reviewer must apply ─────────────────────────
REVIEW_FACTS = {
    "snowflake": "DIV0(a,b)=0 when b=0; DIV0NULL(a,b)=0 when b=0 or NULL (try_divide returns NULL — a mismatch); "
                 "RATIO_TO_REPORT is NULL when the total is 0; DATEDIFF counts calendar boundaries; "
                 ":NAME and bare NAME in bodies are parameters; RETURN TABLE(res) returns the RESULTSET.",
    "tsql": "DATEDIFF counts calendar boundaries; int/int truncates; + concatenation is NULL if any part is NULL; "
            "LEN ignores trailing spaces; ISNULL(a,b) = coalesce.",
    "redshift": "GETDATE() is a timestamp; DATEDIFF counts boundaries; int/int truncates; $1.. are parameters.",
    "postgres": "int/int truncates; RETURN QUERY returns rows; $1.. are parameters.",
    "oracle": "'' is NULL; DECODE matches NULL to NULL; SYSDATE includes time; TRUNC(date) drops the time.",
    "mysql": "IFNULL = coalesce; DATEDIFF(a,b) is days a - b; % format codes differ from Spark patterns.",
    "teradata": "date - date = days; int/int truncates; ZEROIFNULL = coalesce(x, 0).",
    "bigquery": "SAFE_DIVIDE returns NULL on zero; DATE_DIFF counts boundaries.",
}


# ── deterministic semantic rewrites on a sqlglot tree ────────────────────────
# sqlglot maps functions by name; these keep the *results* of the source.
_UNIT_ALIASES = {
    "YEAR": "YEAR", "YEARS": "YEAR", "YY": "YEAR", "YYYY": "YEAR", "Y": "YEAR", "YR": "YEAR", "YRS": "YEAR",
    "QUARTER": "QUARTER", "QUARTERS": "QUARTER", "QQ": "QUARTER", "Q": "QUARTER", "QTR": "QUARTER",
    "MONTH": "MONTH", "MONTHS": "MONTH", "MM": "MONTH", "MON": "MONTH", "MONS": "MONTH",
    "WEEK": "WEEK", "WEEKS": "WEEK", "WK": "WEEK", "WW": "WEEK", "W": "WEEK",
    "DAY": "DAY", "DAYS": "DAY", "DD": "DAY", "D": "DAY",
    "HOUR": "HOUR", "HOURS": "HOUR", "HH": "HOUR", "HR": "HOUR",
    "MINUTE": "MINUTE", "MINUTES": "MINUTE", "MI": "MINUTE", "N": "MINUTE", "MIN": "MINUTE",
    "SECOND": "SECOND", "SECONDS": "SECOND", "SS": "SECOND", "S": "SECOND", "SEC": "SECOND",
}
# dialects whose DATEDIFF / DATE_DIFF counts calendar boundaries crossed
_BOUNDARY_DATEDIFF = {"tsql", "snowflake", "redshift", "bigquery"}
_DATEDIFF_TEMPLATES = {
    "YEAR": "(YEAR({b}) - YEAR({a}))",
    "QUARTER": "((YEAR({b}) - YEAR({a})) * 4 + QUARTER({b}) - QUARTER({a}))",
    "MONTH": "((YEAR({b}) - YEAR({a})) * 12 + MONTH({b}) - MONTH({a}))",
    "WEEK": "CAST(DATEDIFF(CAST(DATE_TRUNC('WEEK', {b}) AS DATE), CAST(DATE_TRUNC('WEEK', {a}) AS DATE)) / 7 AS BIGINT)",
    "HOUR": "CAST((UNIX_TIMESTAMP(DATE_TRUNC('HOUR', {b})) - UNIX_TIMESTAMP(DATE_TRUNC('HOUR', {a}))) / 3600 AS BIGINT)",
    "MINUTE": "CAST((UNIX_TIMESTAMP(DATE_TRUNC('MINUTE', {b})) - UNIX_TIMESTAMP(DATE_TRUNC('MINUTE', {a}))) / 60 AS BIGINT)",
    "SECOND": "(UNIX_TIMESTAMP(DATE_TRUNC('SECOND', {b})) - UNIX_TIMESTAMP(DATE_TRUNC('SECOND', {a})))",
}


def _unwrap_time(node):
    from sqlglot import exp
    while isinstance(node, (exp.TimeStrToTime, exp.TsOrDsToDate, exp.TsOrDsToTimestamp)) and node.this is not None:
        node = node.this
    return node


def apply_semantics(tree, dialect: str):
    """Rewrite a parsed (source-dialect) sqlglot tree so the Databricks SQL it generates returns
    what the source returned. Returns the tree (changed in place where possible)."""
    try:
        import sqlglot
        from sqlglot import exp
    except Exception:          # pragma: no cover
        return tree
    if tree is None:
        return tree

    def _sub(node, sql_text):
        new = sqlglot.parse_one(sql_text, read="databricks")
        if node is tree:
            return new
        node.replace(new)
        return None

    # RATIO_TO_REPORT(x) OVER (w) -> x / NULLIF(SUM(x) OVER (w), 0)  (NULL when the total is 0)
    for w in list(tree.find_all(exp.Window)):
        fn = w.this
        if isinstance(fn, exp.Anonymous) and str(fn.this).upper() == "RATIO_TO_REPORT" and fn.expressions:
            arg = fn.expressions[0]
            total = w.copy()
            total.set("this", exp.Sum(this=arg.copy()))
            w.replace(exp.Div(this=arg.copy(),
                              expression=exp.Nullif(this=total, expression=exp.Literal.number(0))))

    # DATEDIFF(unit, a, b): calendar boundaries crossed, not elapsed units
    if dialect in _BOUNDARY_DATEDIFF:
        classes = tuple(c for c in (getattr(exp, n, None) for n in
                                    ("DateDiff", "TsOrDsDiff", "DatetimeDiff", "TimestampDiff")) if c)
        for node in list(tree.find_all(*classes)):
            unit_node = node.args.get("unit")
            unit = _UNIT_ALIASES.get(str(unit_node.name if hasattr(unit_node, "name") else unit_node or "DAY")
                                     .strip("'\"").upper())
            if not unit or node.this is None or node.expression is None:
                continue
            b = _unwrap_time(node.this).sql(dialect="databricks")
            a = _unwrap_time(node.expression).sql(dialect="databricks")
            if unit == "DAY":
                new = exp.Anonymous(this="DATEDIFF", expressions=[
                    exp.Cast(this=_unwrap_time(node.this).copy(), to=exp.DataType.build("DATE")),
                    exp.Cast(this=_unwrap_time(node.expression).copy(), to=exp.DataType.build("DATE"))])
                if node is tree:
                    tree = new
                else:
                    node.replace(new)
                continue
            tpl = _DATEDIFF_TEMPLATES.get(unit)
            if tpl:
                r = _sub(node, tpl.format(a=a, b=b))
                if r is not None:
                    tree = r

    # T-SQL LEN ignores trailing spaces
    if dialect == "tsql":
        for node in list(tree.find_all(exp.Length)):
            if node.this is not None and not isinstance(node.this, exp.Trim):
                node.set("this", exp.Trim(this=node.this.copy(), position="TRAILING"))
    return tree
