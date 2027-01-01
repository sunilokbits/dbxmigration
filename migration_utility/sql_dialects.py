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
               r"\b(?:IS|AS)\s*\n\s*\w+\s+\w+(?:\(\d+\))?\s*(?::=|;)", r"\bPACKAGE\s+BODY\b",
               r"\.NEXTVAL\b|\.CURRVAL\b", r"\bBULK\s+COLLECT\b", r"\bPRAGMA\b", r"\bSYS_REFCURSOR\b"],
    "mysql": [r"`\w+`", r"\bDELIMITER\b", r"\bIFNULL\s*\(", r"\bLIMIT\s+\d+\s*,\s*\d+", r"\bENGINE\s*=",
              r"\bGROUP_CONCAT\s*\(", r"\bDATE_FORMAT\s*\([^)]*%", r"\bSTR_TO_DATE\s*\(", r"\bAUTO_INCREMENT\b"],
    "teradata": [r"(?im)^\s*SEL\s", r"\bVOLATILE\s+TABLE\b", r"\bZEROIFNULL\s*\(", r"\bNULLIFZERO\s*\(",
                 r"\bCASESPECIFIC\b", r"\bPRIMARY\s+INDEX\b", r"\(FORMAT\s+'", r"(?im)^\s*\.(?:LOGON|IF|QUIT|EXPORT|IMPORT|SET|GOTO|LABEL)\b",
                 r"\bCOLLECT\s+STAT(?:ISTICS)?\b", r"\bMULTISET\b", r"\bCREATE\s+MACRO\b", r"\bSAMPLE\s+\d"],
    "bigquery": [r"`[\w-]+\.\w+\.\w+`", r"\bSAFE_DIVIDE\s*\(", r"\bINT64\b|\bFLOAT64\b", r"\bSTRUCT\s*<",
                 r"\bSAFE_CAST\s*\(", r"\bDATE_SUB\s*\([^)]*INTERVAL\b", r"\bQUALIFY\b.*\bBigQuery\b"],
}


_BTEQ_CMD = re.compile(r"(?im)^[ \t]*\.(LOGON|LOGOFF|QUIT|EXIT|IF|SET|GOTO|LABEL|EXPORT|IMPORT|RUN|OS|REPEAT|"
                       r"REMARK|SEVERITY|ERRORLEVEL|MAXERROR|WIDTH|TITLEDASHES|SEPARATOR|RETRY|SHOW|HANG)\b[^\n]*\n?")
_TD_SHORT = ((re.compile(r"(?im)^(\s*)SEL(\s)"), r"\1SELECT\2"),
             (re.compile(r"(?im)^(\s*)DEL(\s+FROM\b)"), r"\1DELETE\2"),
             (re.compile(r"(?im)^(\s*)INS(\s+INTO\b)"), r"\1INSERT\2"),
             (re.compile(r"(?im)^(\s*)UPD(\s)"), r"\1UPDATE\2"))


def prepare_teradata(sql: str) -> tuple[str, list[str]]:
    """(sql, notes): BTEQ dot commands removed (they are client commands, not SQL) and
    the SEL / DEL / INS / UPD abbreviations expanded, so the SQL parser can read a
    BTEQ script. Notes say what was dropped and what it needs in the notebook."""
    notes = []
    cmds = [m.group(0).strip() for m in _BTEQ_CMD.finditer(sql or "")]
    out = _BTEQ_CMD.sub("", sql or "")
    for rx, rep in _TD_SHORT:
        out = rx.sub(rep, out)
    # CREATE MACRO m (p type) AS ( stmt; stmt; );  ->  procedure shape; :p -> p
    mm = re.search(r"(?is)\b(?:CREATE|REPLACE)\s+MACRO\s+([\w.\"$#]+)\s*(\((?:[^()]|\([^()]*\))*\))?\s*AS\s*\(", out)
    if mm:
        depth, i = 1, mm.end()
        while i < len(out) and depth:
            depth += {"(": 1, ")": -1}.get(out[i], 0)
            i += 1
        body = out[mm.end():i - 1].strip()
        params = mm.group(2) or "()"
        pnames = re.findall(r"(?:^|,)\s*\(?\s*(\w+)\s+\w", params.strip()[1:-1]) if params != "()" else []
        for pn in pnames:
            body = re.sub(r":" + re.escape(pn) + r"\b", pn, body, flags=re.I)
        rest = re.sub(r"^\s*;", "", out[i:])
        out = (out[:mm.start()] + f"CREATE PROCEDURE {mm.group(1)} {params}\nBEGIN\n{body}\nEND;" + rest)
        notes.append("Teradata macro converted like a procedure (EXEC name(...) -> run the notebook with widgets).")
    if cmds:
        kinds = sorted({c.split()[0].upper() for c in cmds})
        notes.append(f"Dropped {len(cmds)} BTEQ command(s) ({', '.join(kinds)}).")
        if any(c.upper().startswith(".IF") for c in cmds):
            notes.append("BTEQ .IF ERRORCODE checks: a failing statement now raises and fails the task "
                         "(wrap it in try/except if the script continued on error).")
        if any(c.upper().startswith((".EXPORT", ".IMPORT")) for c in cmds):
            notes.append("BTEQ .EXPORT / .IMPORT: read / write the files with a DataFrame (TODO(manual)).")
    return out, notes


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
        (re.compile(r"\b\w+\.(?:NEXTVAL|CURRVAL)\b", re.I), "sequence NEXTVAL / CURRVAL (use an IDENTITY column or row_number() + max)"),
        (re.compile(r"\bBULK\s+COLLECT\b|\bFORALL\b", re.I), "BULK COLLECT / FORALL (use a set-based DataFrame operation)"),
        (re.compile(r"\bEXECUTE\s+IMMEDIATE\b", re.I), "EXECUTE IMMEDIATE (build the SQL string and call spark.sql)"),
        (re.compile(r"%(?:ROW)?TYPE\b", re.I), "%TYPE / %ROWTYPE declaration"),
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
        (re.compile(r"\bZEROIFNULL\s*\(", re.I), "ZEROIFNULL (use coalesce(x, 0))"),
        (re.compile(r"(?im)^\s*\.(?:LOGON|LOGOFF|IF|QUIT|EXPORT|IMPORT|SET|GOTO|LABEL|RUN|OS)\b"), "BTEQ dot command (drop or use Python control flow)"),
        (re.compile(r"\bCOLLECT\s+STAT(?:ISTICS)?\b", re.I), "COLLECT STATISTICS (use ANALYZE TABLE or drop)"),
        (re.compile(r"\bMULTISET\b|\bNO\s+FALLBACK\b|\bNO\s+(?:BEFORE|AFTER)\s+JOURNAL\b", re.I), "Teradata table option"),
        (re.compile(r"\bSAMPLE\s+\d", re.I), "SAMPLE n (use TABLESAMPLE / LIMIT)"),
        (re.compile(r"\bHASH(?:ROW|BUCKET|AMP)\s*\(", re.I), "HASHROW / HASHBUCKET / HASHAMP (Teradata distribution)"),
        (re.compile(r"\b(?:OREPLACE|OTRANSLATE)\s*\(", re.I), "OREPLACE / OTRANSLATE (use replace / translate)"),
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
    (("oracle",), r"\bROWNUM\s*<=?\s*\d+[\s\S]*\bORDER\s+BY\b", r"\.orderBy\(|\bORDER\s+BY\b", r"row_number\s*\(|\bF\.row_number\b",
     "warn",
     "ROWNUM is assigned before ORDER BY in the same query block, so WHERE ROWNUM <= n ... ORDER BY picks n "
     "arbitrary rows and then sorts them; ORDER BY ... LIMIT n picks the top n. Check which one the source means."),
    (("teradata",), r"\bCREATE\s+SET\s+TABLE\b|\bCREATE\s+TABLE\b(?![\s\S]*\bMULTISET\b)[\s\S]*\bPRIMARY\s+INDEX\b",
     r"\.(?:saveAsTable|insertInto)\(|\bINSERT\s+INTO\b", r"dropDuplicates|\bDISTINCT\b|\bMERGE\b", "warn",
     "A Teradata SET table silently rejects duplicate rows; a Delta table keeps them. Deduplicate on insert "
     "(dropDuplicates / MERGE) if the load can produce duplicates."),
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
- Packages: a package member (owner.package.member) converts to one notebook; package-level
  variables / constants become module-level Python values; calls to sibling members -> Python
  functions in the same notebook or %run of their notebook. SYS_REFCURSOR OUT / DBMS_SQL.RETURN_RESULT
  -> result_df (the returned rows). %TYPE / %ROWTYPE -> the column's Spark type / a Row.
- Sequences: seq.NEXTVAL -> an IDENTITY column (GENERATED ALWAYS AS IDENTITY) on the target, or
  row_number() over an ordering + the current max id; seq.CURRVAL -> the last value assigned.
- BULK COLLECT / FORALL -> one DataFrame operation; EXECUTE IMMEDIATE -> spark.sql(built string);
  PRAGMA AUTONOMOUS_TRANSACTION -> drop (note it); MERGE is valid (MERGE INTO a Delta table);
  exceptions WHEN NO_DATA_FOUND -> check .first() is None; WHEN OTHERS -> try/except.
- CONNECT BY PRIOR / START WITH / LEVEL / SYS_CONNECT_BY_PATH -> an iterative self-join loop in
  PySpark (or WITH RECURSIVE where the runtime supports it); ROWNUM <= n -> LIMIT n; ROWNUM in a
  filter with ORDER BY in a subquery -> row_number() OVER (ORDER BY ...) <= n.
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
- SEL -> SELECT; DEL -> DELETE; INS -> INSERT; UPD -> UPDATE; QUALIFY is valid in Databricks SQL.
- VOLATILE / GLOBAL TEMPORARY tables -> createOrReplaceTempView; CREATE MULTISET/SET TABLE ...
  PRIMARY INDEX / NO FALLBACK / NO JOURNAL -> plain Delta table (SET tables reject duplicate rows:
  keep that with dropDuplicates() if the logic relies on it); COLLECT STATISTICS -> drop.
- Macros (CREATE MACRO name (p type) AS (...); EXEC name(...)) -> a notebook with widgets, like a
  procedure; :p inside a macro is the parameter.
- BTEQ scripts: .LOGON/.LOGOFF/.QUIT/.SET -> drop; .IF ERRORCODE <> 0 THEN .GOTO/.QUIT n -> Python
  try/except around the preceding statement (raise to fail the task); .EXPORT/.IMPORT -> DataFrame
  write/read; .LABEL -> structure the Python flow.
- Functions: ZEROIFNULL(x) -> coalesce(x, 0); NULLIFZERO(x) -> NULLIF(x, 0); FORMAT phrases ->
  date_format; ADD_MONTHS exists; date - date = days -> datediff(a, b); x MOD y -> x % y; ** -> power;
  OREPLACE -> replace; INDEX(s, t) -> instr(s, t); CHARACTERS(s) -> length(s); SAMPLE n -> LIMIT n
  (TABLESAMPLE for a random share); TOP n -> LIMIT n; integer / integer truncates -> cast to int.""",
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
    "oracle": "'' is NULL; DECODE matches NULL to NULL; SYSDATE includes time; TRUNC(date) drops the time; "
              "a DATE column carries a time of day; ROWNUM is assigned before ORDER BY.",
    "mysql": "IFNULL = coalesce; DATEDIFF(a,b) is days a - b; % format codes differ from Spark patterns.",
    "teradata": "date - date = days; int/int truncates; ZEROIFNULL = coalesce(x, 0); SET tables drop duplicate rows; "
                "comparisons are case-insensitive unless CASESPECIFIC.",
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

    # Oracle WHERE ... AND ROWNUM <= n (no ORDER BY in the same block) -> LIMIT n. With an
    # ORDER BY, ROWNUM picks rows before sorting: left as-is for a manual decision.
    if dialect == "oracle":
        for sel in list(tree.find_all(exp.Select)):
            where = sel.args.get("where")
            if where is None or sel.args.get("order") or sel.args.get("limit"):
                continue
            conj = list(where.this.flatten()) if isinstance(where.this, exp.And) else [where.this]
            keep, limit = [], None
            for c in conj:
                col, num, op = None, None, type(c)
                if isinstance(c, (exp.LTE, exp.LT, exp.GTE, exp.GT)):
                    l, r = c.this, c.expression
                    if isinstance(l, exp.Column) and l.name.upper() == "ROWNUM" and isinstance(r, exp.Literal):
                        col, num = l, r
                    elif isinstance(r, exp.Column) and r.name.upper() == "ROWNUM" and isinstance(l, exp.Literal):
                        col, num = r, l
                        op = {exp.GTE: exp.LTE, exp.GT: exp.LT, exp.LTE: exp.GTE, exp.LT: exp.GT}[op]
                if col is not None and limit is None and op in (exp.LTE, exp.LT) and num.is_int:
                    limit = int(num.this) - (1 if op is exp.LT else 0)
                    continue
                keep.append(c)
            if limit is None:
                continue
            if keep:
                sel.set("where", exp.Where(this=exp.and_(*keep)))
            else:
                sel.set("where", None)
            sel.set("limit", exp.Limit(expression=exp.Literal.number(max(limit, 0))))

    # T-SQL LEN ignores trailing spaces
    if dialect == "tsql":
        for node in list(tree.find_all(exp.Length)):
            if node.this is not None and not isinstance(node.this, exp.Trim):
                node.set("this", exp.Trim(this=node.this.copy(), position="TRAILING"))
    return tree
