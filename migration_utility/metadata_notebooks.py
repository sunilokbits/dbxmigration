"""
Metadata-Driven Medallion Notebooks
=====================================
Generates Databricks notebooks that read pipeline/job metadata from Delta tables
and dynamically execute the appropriate ETL stage.

Unlike the static `medallion_notebooks.py` (which embeds table lists in code),
these notebooks query the `wf_job_metadata` / `wf_pipeline_metadata` Delta tables
at runtime to determine WHAT to extract, WHERE to land, and HOW to transform.

The generated notebooks are idempotent — you deploy them ONCE, then trigger them
with parameters (job_id, run_id, load_type) from the Workflow Manager.

Notebooks produced:
  1. 00_Meta_Orchestrator.py  — reads metadata, chains Extract → Bronze → Silver
  2. 01_Meta_Extract.py       — JDBC extraction driven by metadata
  3. 02_Meta_Bronze.py        — Landing → Bronze (Delta) driven by metadata
  4. 03_Meta_Silver.py        — Bronze → Silver (Delta) driven by metadata
"""

import json
import os
from datetime import datetime


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  DEPLOY CONFIG LOADER
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _load_deploy_config() -> dict:
    """Load deployconfig.json from the same directory as this module."""
    cfg_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "deployconfig.json")
    if os.path.isfile(cfg_path):
        with open(cfg_path, "r", encoding="utf-8") as f:
            return json.load(f)
    return {}


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  PUBLIC API
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def generate_metadata_notebooks(
    catalog: str = "",
    schema: str = "",
    landing_path: str = "",
    workspace_path: str = "/Shared/MetadataPipeline",
    pipeline_mode: str = "standard",
    cdc_mode: str = "watermark",
    primary_keys: list = None,
) -> dict:
    """
    Generate metadata-driven notebooks.
    pipeline_mode: "standard" (4 notebooks) or "dlt" (3+1 notebooks with DLT).
    All parameters fall back to values from deployconfig.json when not provided.
    Returns: {success, notebooks: [{name, code, description, layer, lines}], summary}

    Reconciliation results always land in a fixed `reconciliation` schema
    under the metadata catalog -- no longer a separate user-configurable
    catalog (see _gen_reconciliation / workflow_manager._recon_fqn).
    The separate "Logging" layer / ExecutionLog table has been removed
    entirely: wf_run_history (workflow_manager.py) already captures every
    run's status/timing/error detail, more accurately (ExecutionLog's
    started_at/completed_at/duration_sec were never actually populated) and
    without a redundant table -- see the Audit & Compliance page, which now
    reads run history directly instead.
    """
    # ── Load defaults from deployconfig.json ──────────────────────────
    cfg = _load_deploy_config()

    catalog        = catalog        or cfg.get("catalogs", {}).get("bronze", {}).get("schemas", [""])[0] and "main"
    schema         = schema         or "default"
    landing_path   = landing_path   or cfg.get("volume_path") or ""
    from security import check_landing_path
    landing_path   = check_landing_path(landing_path)   # UC volume, never a DBFS mount

    ts = datetime.now().strftime("%Y-%m-%d %H:%M")

    if pipeline_mode == "dlt":
        notebooks = [
            {
                "name":        "_Meta_CommonFunctions",
                "code":        _gen_common_functions(ts),
                "description": "Shared helpers (SQL escaping, isolated stage-job launcher), %run'd by the Orchestrator, Extract and ExecutionLog",
                "layer":       "common",
            },
            {
                "name":        "01_Meta_Extract",
                "code":        _gen_extract(catalog, schema, landing_path, ts, "dlt"),
                "description": "Metadata-driven JDBC extraction → Landing Zone",
                "layer":       "extract",
            },
            {
                "name":        "02_Meta_SDP_Pipeline",
                "code":        _gen_dlt_pipeline(catalog, schema, landing_path, ts),
                "description": "Spark Declarative Pipeline — Bronze + Silver with Auto Loader & expectations",
                "layer":       "dlt",
            },
            {
                "name":        "00_Meta_Orchestrator",
                "code":        _gen_orchestrator_dlt(catalog, schema, landing_path, workspace_path, ts),
                "description": "SDP Orchestrator — Extract → Spark Declarative Pipeline trigger",
                "layer":       "orchestrator",
            },
            {
                "name":        "04_Meta_Reconciliation",
                "code":        _gen_reconciliation(catalog, schema, landing_path, ts),
                "description": "Aggregate reconciliation — Source vs Bronze numeric column validation",
                "layer":       "reconciliation",
            },
            {
                "name":        "03_Meta_Validate",
                "code":        _gen_validate(catalog, schema, ts),
                "description": "Standalone metadata validation — duplicate groups/jobs, stale SDP pipelines",
                "layer":       "validation",
            },
            {
                "name":        "06_Meta_Cleanup",
                "code":        _gen_cleanup(catalog, schema, landing_path, ts),
                "description": "Final task of each table job: clears that table's landing files after Bronze loads them",
                "layer":       "cleanup",
            },
            {
                "name":        "07_Meta_SDP_DQMetrics",
                "code":        _gen_sdp_dq_metrics(catalog, schema, ts),
                "description": "SDP table job task: Bronze/Silver data-quality metrics from the table's pipeline event log",
                "layer":       "dataquality",
            },
            {
                "name":        "05_Meta_ExecutionLog",
                "code":        _gen_execution_log(catalog, schema, ts),
                "description": "Marks the dlt_bronze_silver stage complete in wf_job_metadata / wf_pipeline_metadata / wf_run_history",
                "layer":       "logging",
            },
        ]
    else:
        notebooks = [
            {
                "name":        "_Meta_CommonFunctions",
                "code":        _gen_common_functions(ts),
                "description": "Shared helpers (SQL escaping, isolated stage-job launcher), %run'd by the Orchestrator and Extract/Bronze/Silver",
                "layer":       "common",
            },
            {
                "name":        "01_Meta_Extract",
                "code":        _gen_extract(catalog, schema, landing_path, ts, "standard"),
                "description": "Metadata-driven JDBC extraction → Landing Zone",
                "layer":       "extract",
            },
            {
                "name":        "02_Meta_Bronze",
                "code":        _gen_bronze(catalog, schema, landing_path, ts),
                "description": "Metadata-driven Landing → Bronze Delta layer",
                "layer":       "bronze",
            },
            {
                "name":        "03_Meta_Silver",
                "code":        _gen_silver(catalog, schema, ts),
                "description": "Metadata-driven Bronze → Silver Delta (cleansed)",
                "layer":       "silver",
            },
            {
                "name":        "00_Meta_Orchestrator",
                "code":        _gen_orchestrator(catalog, schema, landing_path, workspace_path, ts),
                "description": "Orchestrator — reads metadata, chains all stages",
                "layer":       "orchestrator",
            },
            {
                "name":        "04_Meta_Reconciliation",
                "code":        _gen_reconciliation(catalog, schema, landing_path, ts),
                "description": "Aggregate reconciliation — Source vs Bronze numeric column validation",
                "layer":       "reconciliation",
            },
            {
                "name":        "06_Meta_Cleanup",
                "code":        _gen_cleanup(catalog, schema, landing_path, ts),
                "description": "Final task of each table job: clears that table's landing files after Bronze loads them",
                "layer":       "cleanup",
            },
        ]

    for nb in notebooks:
        nb["lines"] = nb["code"].count("\n") + 1

    return {
        "success":   True,
        "notebooks": notebooks,
        "summary": {
            "total_notebooks":  len(notebooks),
            "catalog":          catalog,
            "schema":           schema,
            "landing_path":     landing_path,
            "workspace_path":   workspace_path,
            "pipeline_mode":    pipeline_mode,
            "multi_catalog":    "Supported — reads volumes_catalog, bronze_catalog, silver_catalog, target_schema from target_config at runtime",
            "generated_at":     ts,
        },
    }


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  0. SHARED HELPER FUNCTIONS — %run'd by every other notebook below
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

# Medallion "current state" of a Bronze history. Plain (non-f-string) source,
# injected verbatim into _Meta_CommonFunctions AND the SDP pipeline notebook
# (which cannot %run it), so Silver, Reconciliation and SDP share one rule:
#   * Bronze is the append-only raw history (every batch, tagged with
#     __batch_id / __load_type by Extract).
#   * The current state starts at the latest FULL snapshot: rows from older
#     batches are superseded by it (a full load = truncate + reload).
#   * Incremental batches after it are upserts: keep the newest version of
#     each primary key (by __batch_id, then watermark, then landing time).
#   * Without a primary key, exact duplicate data rows collapse to one.
_CURRENT_STATE_SRC = '''
def _job_primary_keys(job):
    """Primary keys configured for a job (source_config.primary_keys)."""
    import json as _json
    sc = job.get("source_config") or "{}"
    try:
        sc = _json.loads(sc) if isinstance(sc, str) else dict(sc)
    except Exception:
        sc = {}
    pks = sc.get("primary_keys") or []
    if isinstance(pks, str):
        pks = pks.split(",")
    return [str(p).strip() for p in pks if str(p).strip()]

def _current_state(df, primary_keys=None, watermark_col="", dedupe_without_key=True):
    """Collapse a Bronze history DataFrame to the current state (see above)."""
    from pyspark.sql import functions as _F
    from pyspark.sql.window import Window as _W
    _by_lower = {c.lower(): c for c in df.columns}
    if "__load_type" in _by_lower and "__batch_id" in _by_lower:
        _last_full = (df.filter(_F.col("__load_type") == "full")
                        .agg(_F.max("__batch_id").alias("__last_full_batch")))
        df = (df.crossJoin(_last_full)
                .filter(_F.col("__last_full_batch").isNull()
                        | (_F.col("__batch_id") >= _F.col("__last_full_batch")))
                .drop("__last_full_batch"))
    pks = [_by_lower[k.lower()] for k in (primary_keys or []) if k and k.lower() in _by_lower]
    if pks:
        _order = []
        for _c in ("__batch_id", watermark_col or "", "__landing_ts"):
            if _c and _c.lower() in _by_lower:
                _order.append(_F.col("`" + _by_lower[_c.lower()] + "`").desc_nulls_last())
        if not _order:
            return df.dropDuplicates(pks)
        _w = _W.partitionBy(*[_F.col("`" + k + "`") for k in pks]).orderBy(*_order)
        return (df.withColumn("__cs_rn", _F.row_number().over(_w))
                  .filter(_F.col("__cs_rn") == 1).drop("__cs_rn"))
    if dedupe_without_key:
        _data_cols = [c for c in df.columns if not c.startswith("__")]
        if _data_cols:
            return df.dropDuplicates(_data_cols)
    return df
'''


def _gen_common_functions(ts):
    """SQL-escaping helpers shared by Extract/Bronze/Silver/ExecutionLog.

    These were previously copy-pasted identically into each of those
    notebooks -- a fix to the escaping logic in one place silently never
    reached the others. Every notebook that needs them does
    `%run ./_Meta_CommonFunctions` instead of redefining them locally.
    Deliberately has no widgets/catalog-schema dependency: these are pure
    functions, so %run'ing this notebook works regardless of where in the
    calling notebook's cell order it happens.
    """
    return f'''# Databricks notebook source
# MAGIC %md
# MAGIC # 🔧 Common Functions — Shared Helpers
# MAGIC **Generated:** {ts}
# MAGIC
# MAGIC SQL-escaping helpers shared by the other metadata-driven notebooks via
# MAGIC `%run ./_Meta_CommonFunctions`. Keeping these in one place means a fix
# MAGIC here reaches every notebook that uses them, instead of needing the same
# MAGIC edit copy-pasted (and kept in sync by hand) across each one.
# MAGIC ---

# COMMAND ----------

def _sql_esc(val):
    """Escape a value for safe SQL string interpolation (no surrounding quotes)."""
    if val is None:
        return "NULL"
    # Backslash first: Databricks SQL treats it as an escape character.
    # Truncate before escaping so the cut can never split an escape sequence.
    s = str(val).replace("\\x00", "")[:500]
    return s.replace("\\\\", "\\\\\\\\").replace("'", "\\\\'").replace("\\n", " ").replace("\\r", " ")

def _esc(v):
    """Escape a value as a quoted SQL literal (NULL or 'escaped value')."""
    if v is None:
        return "NULL"
    return "'" + str(v).replace("\\\\", "\\\\\\\\").replace("'", "\\\\'") + "'"

def _resolve_bronze_table(target_config, metadata_catalog, metadata_schema, table_name, pipeline_mode):
    """Resolve the fully-qualified Bronze table name for a job from its
    stored target_config -- used by Extract to read MAX(watermark_column)
    live from the table Bronze actually writes to, instead of a separately
    maintained watermark bookkeeping table that can drift out of sync with
    reality. Pure name resolution only (no catalog/schema creation, no
    notebook.exit) -- safe to call even before the table exists, since
    callers wrap the resulting query in their own try/except.

    Mirrors two DIFFERENT pre-existing naming conventions depending on
    pipeline_mode, since each one was built independently:
      - "dlt": mirrors _gen_dlt_pipeline's bronze_full -- direct publish,
        no bronze_ prefix, lowercase table name.
      - anything else ("standard"): mirrors _gen_bronze's own MULTI_CATALOG
        vs single-catalog-with-bronze_-prefix fallback logic exactly, so
        Extract's read and Bronze's write always agree on the same name.
    """
    # Newer pipelines keep the Bronze location only under layer_mapping;
    # fold it into the flat keys the rest of this function reads.
    _lm = target_config.get("layer_mapping") or {{}}
    _lm_brz = _lm.get("bronze") or {{}}
    _lm_lnd = _lm.get("landing") or {{}}
    target_config = dict(target_config,
                         bronze_catalog=target_config.get("bronze_catalog", "") or _lm_brz.get("catalog", ""),
                         target_schema=target_config.get("target_schema", "") or _lm_brz.get("schema", ""),
                         volumes_catalog=target_config.get("volumes_catalog", "") or _lm_lnd.get("catalog", ""))
    bronze_cat = target_config.get("bronze_catalog", "") or "bronze"
    tgt_schema = target_config.get("target_schema", "") or metadata_schema

    if pipeline_mode == "dlt":
        return f"`{{bronze_cat}}`.`{{tgt_schema}}`.`{{table_name.lower()}}`"

    volumes_cat = target_config.get("volumes_catalog", "")
    multi_catalog = bool(volumes_cat and target_config.get("bronze_catalog", "") and tgt_schema)
    if multi_catalog:
        return f"`{{bronze_cat}}`.`{{tgt_schema}}`.`{{table_name}}`"

    fallback_cat = target_config.get("catalog", "")
    meta_cat = target_config.get("metadata_catalog", metadata_catalog)
    if fallback_cat and fallback_cat != meta_cat and fallback_cat != metadata_catalog:
        target_catalog = fallback_cat
    elif target_config.get("bronze_catalog", ""):
        target_catalog = bronze_cat
    else:
        target_catalog = metadata_catalog

    fallback_sch = target_config.get("schema", "")
    meta_sch = target_config.get("metadata_schema", metadata_schema)
    if fallback_sch and fallback_sch != meta_sch and fallback_sch != metadata_schema:
        target_schema = fallback_sch
    elif target_config.get("target_schema", ""):
        target_schema = tgt_schema
    else:
        target_schema = metadata_schema

    return f"`{{target_catalog}}`.`{{target_schema}}`.`bronze_{{table_name}}`"
{_CURRENT_STATE_SRC}
# COMMAND ----------

# Source connections. Serverless allows only a fixed whitelist of Spark data
# sources -- the generic "jdbc" format is NOT on it, the native per-vendor
# connectors format("snowflake") / format("sqlserver") are. Shared by Extract
# and Reconciliation so both always connect to the source the same way.
def _source_connection(source_config, password):
    """Returns (format, options, qtbl, qcol); qtbl/qcol quote identifiers in
    the SOURCE's SQL dialect (not Spark SQL)."""
    # "connector" is stamped by the app (source_registry); older pipelines
    # don't have it and keep using source_type exactly as before.
    src_type = source_config.get("connector") or source_config.get("source_type", "sqlserver")
    if src_type in ("oracle", "teradata"):
        return _jdbc_source_connection(src_type, source_config, password)
    if src_type not in ("snowflake", "sqlserver", "azuresql", "synapse"):
        raise ValueError(
            f"Source '{{source_config.get('source_type')}}' (connector '{{src_type}}') is not a database "
            "this notebook can query directly.")
    server = source_config.get("server", "") or (source_config.get("account", "") if src_type == "snowflake" else "")
    database = source_config.get("database", "")
    user = source_config.get("username", "")
    if src_type == "snowflake":
        # Snowflake identifies itself by account (e.g. xy12345.us-east-1), not host:port.
        account = source_config.get("account", "") or server
        print(f"🔧 Source: Snowflake account {{account}}")
        options = {{"sfUrl": f"{{account}}.snowflakecomputing.com", "sfUser": user, "sfPassword": password}}
        if database:
            options["sfDatabase"] = database
        if source_config.get("warehouse", ""):
            options["sfWarehouse"] = source_config["warehouse"]
        if source_config.get("role", ""):
            options["sfRole"] = source_config["role"]
        return ("snowflake", options,
                lambda sch, tbl: f'"{{sch}}"."{{tbl}}"',
                lambda col: f'"{{col}}"')
    encrypt = "true" if src_type in ("azuresql", "synapse") else "false"
    trust   = "false" if src_type in ("azuresql", "synapse") else "true"
    # Azure SQL often uses comma notation (server.database.windows.net,1433);
    # the connector only accepts host + port.
    if "," in server:
        host, port = server.rsplit(",", 1)
    elif ":" in server:
        host, port = server.rsplit(":", 1)
    else:
        host, port = server, "1433"
    print(f"🔧 Source: SQL Server {{host}}:{{port}}")
    options = {{"host": host, "port": port, "database": database, "user": user, "password": password,
               "encrypt": encrypt, "trustServerCertificate": trust}}
    return ("sqlserver", options,
            lambda sch, tbl: f"[{{sch}}].[{{tbl}}]",
            lambda col: f"[{{col}}]")

def _oracle_session_init():
    """Fixed NLS formats, so watermark strings like 2024-01-31 10:00:00 compare the
    same with DATE / TIMESTAMP columns on every Oracle database."""
    _alter = lambda p, f: "EXECUTE IMMEDIATE 'ALTER SESSION SET " + p + " = " + "''" + f + "''" + " '; "
    return ("BEGIN " + _alter("NLS_DATE_FORMAT", "YYYY-MM-DD HH24:MI:SS")
            + _alter("NLS_TIMESTAMP_FORMAT", "YYYY-MM-DD HH24:MI:SS.FF") + "END;")

def _jdbc_source_connection(src_type, source_config, password):
    """Oracle / Teradata through Spark's generic JDBC reader. Serverless compute
    doesn't allow format("jdbc") or Maven JARs, so the app runs Extract and
    Reconciliation for these sources on a classic job cluster with the vendor
    driver installed (ojdbc8 / terajdbc)."""
    server = (source_config.get("server", "") or "").strip()
    database = (source_config.get("database", "") or "").strip()
    user = source_config.get("username", "")
    if src_type == "oracle":
        if server.startswith("("):
            url = f"jdbc:oracle:thin:@{{server}}"
        else:
            # host[:port][/service], optional tcp:// or tcps:// prefix; port 2484 = TLS (TCPS)
            s, proto = server, ""
            for p in ("tcps://", "tcp://"):
                if s.lower().startswith(p):
                    proto, s = p[:-3], s[len(p):]
            hostport, _, svc = s.partition("/")
            host, _, port = hostport.partition(":")
            port = port or "1521"
            proto = proto or ("tcps" if port == "2484" else "tcp")
            pfx = "tcps://" if proto == "tcps" else "//"
            url = f"jdbc:oracle:thin:@{{pfx}}{{host}}:{{port}}/{{svc or database}}"
        options = {{"url": url, "driver": "oracle.jdbc.OracleDriver", "user": user, "password": password,
                   "fetchsize": "10000",
                   # an Oracle DATE carries a time of day: read it as a timestamp
                   "oracle.jdbc.mapDateToTimestamp": "true",
                   "sessionInitStatement": _oracle_session_init()}}
    else:
        host, _, port = server.partition(":")
        url = f"jdbc:teradata://{{host}}/DBS_PORT={{port or '1025'}},CHARSET=UTF8"
        if database:
            url += f",DATABASE={{database}}"
        if source_config.get("logmech"):
            url += f",LOGMECH={{source_config['logmech']}}"
        options = {{"url": url, "driver": "com.teradata.jdbc.TeraDriver", "user": user, "password": password,
                   "fetchsize": "10000"}}
    print(f"🔧 Source: {{src_type.title()}} via JDBC {{url}}")
    _q = lambda n: '"' + str(n).replace('"', '""') + '"'
    return ("jdbc", options, lambda sch, tbl: _q(sch) + "." + _q(tbl), _q)

def _read_source_with(fmt, options, sql_query=None, table=None):
    """Exactly one of sql_query (a plain SELECT, no wrapping parens/alias) or
    table (a name from qtbl) -- mirrors query vs dbtable on both connectors."""
    r = spark.read.format(fmt).options(**options)
    r = r.option("query", sql_query) if sql_query else r.option("dbtable", table)
    return r.load()

def _fail_task(payload):
    """Fail this notebook's job task: it shows Failed in the Jobs UI and
    downstream tasks don't run. Exiting cleanly with {{"status": "FAILED"}}
    left the task green and let later tasks run on missing data."""
    try:
        p = json.loads(payload) if isinstance(payload, str) else dict(payload)
    except Exception:
        p = {{"error": str(payload)}}
    raise RuntimeError(f"{{p.get('stage') or 'Task'}} failed: {{p.get('error') or p}}")

def _landing_dir_for(job, landing_path):
    """Landing folder Extract writes this job's table to (mirrors Extract's path rule)."""
    tc = job.get("target_config") or {{}}
    tc = json.loads(tc) if isinstance(tc, str) else dict(tc)
    vc, ts = tc.get("volumes_catalog", ""), tc.get("target_schema", "")
    base = f"/Volumes/{{vc}}/{{ts}}/landing" if (vc and ts) else landing_path
    return f"{{base.rstrip('/')}}/{{job['table_name']}}"

def _clear_landing(job, landing_path):
    """Landing is transit only. Once Bronze has loaded a batch, replace the
    table's landing files with ONE zero-row file of the same schema: Auto
    Loader cannot infer a schema from an empty folder, and a table whose
    landing has no files would drop out of the SDP pipeline (inactive)."""
    d = _landing_dir_for(job, landing_path)
    try:
        schema = spark.read.parquet(d).schema
        spark.createDataFrame([], schema).write.mode("overwrite").parquet(d)
        print(f"   🧹 Landing cleaned: {{d}}")
        return True
    except Exception as e:
        print(f"   ⚠️ Could not clean landing {{d}}: {{str(e)[:200]}}")
        return False

def _read_files_with(path, fmt="parquet"):
    """Read one source object's files (SNP Glue landing / file drops in ADLS
    or a UC Volume). Each object is a sub-folder of the landing folder."""
    fmt = (fmt or "parquet").lower()
    r = spark.read.format(fmt)
    if fmt == "csv":
        r = r.option("header", "true").option("inferSchema", "true")
    elif fmt == "json":
        r = r.option("multiLine", "true")
    return r.load(path)

# COMMAND ----------

# Isolated child runs: each stage notebook runs as its OWN Databricks job run
# (own serverless driver + executors, visible in the Jobs UI) instead of
# in-process via dbutils.notebook.run(), which shares the caller's session.
import json
_CHILD_RUNNER = {{"host": None, "headers": None, "jobs": {{}}}}

def _init_child_runner(child_jobs_json=""):
    """Call once from the orchestrator's main thread (notebook context is not
    reliably reachable from worker threads)."""
    try:
        _CHILD_RUNNER["jobs"] = json.loads(child_jobs_json) if child_jobs_json else {{}}
    except Exception:
        _CHILD_RUNNER["jobs"] = {{}}
    try:
        _ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
        try:
            _host = "https://" + spark.conf.get("spark.databricks.workspaceUrl")
        except Exception:
            _host = "https://" + _ctx.browserHostName().get()
        _CHILD_RUNNER["host"] = _host
        _CHILD_RUNNER["headers"] = {{"Authorization": f"Bearer {{_ctx.apiToken().get()}}",
                                    "Content-Type": "application/json"}}
        print(f"🧩 Isolated stage runs enabled ({{len(_CHILD_RUNNER['jobs'])}} stage job(s) registered)")
    except Exception as _e:
        _CHILD_RUNNER["host"] = None
        print(f"⚠️ Jobs API unavailable ({{_e}}) — stages will run in-process")

def _target_label(job, metadata_catalog, metadata_schema, pipeline_mode,
                  bronze_catalog="", silver_catalog="", target_schema=""):
    """Display-only target table name(s) shown in the Jobs UI run parameters;
    '' if it can't be resolved. Never used for processing."""
    try:
        tc = job.get("target_config") or {{}}
        tc = json.loads(tc) if isinstance(tc, str) else dict(tc)
        tbl = job.get("table_name") or str(job.get("full_table", "")).split(".")[-1]
        if not tbl:
            return ""
        if pipeline_mode == "dlt":
            # Mirrors the orchestrator's DLT_CATALOG/DLT_SCHEMA resolution and
            # the SDP notebook's direct-publish table names.
            if bronze_catalog:
                b_cat, sch = bronze_catalog, (target_schema or metadata_schema)
            else:
                b_cat, sch = tc.get("bronze_catalog", ""), (tc.get("target_schema", "") or "hr")
            if not b_cat:
                return ""
            s_cat = silver_catalog or b_cat
            bronze = f"{{b_cat}}.{{sch}}.{{tbl.lower()}}"
            silver = (f"{{s_cat}}.{{sch}}.{{tbl.lower()}}" if s_cat != b_cat
                      else f"{{b_cat}}.{{sch}}.silver_{{tbl.lower()}}")
            return f"{{bronze}} -> {{silver}}"
        return _resolve_bronze_table(tc, metadata_catalog, metadata_schema, tbl, pipeline_mode).replace("`", "")
    except Exception:
        return ""

def _run_child_notebook(notebook_path, timeout_seconds, arguments, label="", target=""):
    """Drop-in replacement for dbutils.notebook.run(): returns the child's
    dbutils.notebook.exit() value and raises on failure/timeout. Falls back to
    dbutils.notebook.run() only if no isolated run could be launched."""
    import time as _t
    import requests as _rq
    nb_name = notebook_path.rstrip("/").rsplit("/", 1)[-1]
    # The Jobs UI "Run parameters" column shows only the first parameter, so
    # the human-readable table names go first. Jobs API rejects non-ASCII
    # notebook parameters (HTTP 400), so these display-only labels are ASCII.
    _ascii = lambda v: str(v).encode("ascii", "replace").decode("ascii")
    params = {{}}
    if label:
        params["table"] = _ascii(label)
    if target:
        params["target_table"] = _ascii(target)
    params.update({{k: "" if v is None else str(v) for k, v in (arguments or {{}}).items()}})
    host, hdrs = _CHILD_RUNNER["host"], _CHILD_RUNNER["headers"]

    run_id = None
    if host and len(json.dumps(params)) <= 9500:  # Jobs API caps run parameters at 10 KB
        try:
            job_id = _CHILD_RUNNER["jobs"].get(nb_name)
            if job_id:
                _r = _rq.post(f"{{host}}/api/2.1/jobs/run-now", headers=hdrs, timeout=60,
                              json={{"job_id": int(job_id), "notebook_params": params}})
                if _r.ok:
                    run_id = _r.json().get("run_id")
                else:
                    print(f"⚠️ Stage job {{job_id}} could not be triggered (HTTP {{_r.status_code}}) — using a one-time run")
            if not run_id:
                _r = _rq.post(f"{{host}}/api/2.1/jobs/runs/submit", headers=hdrs, timeout=60, json={{
                    "run_name": f"Migration Studio - {{nb_name}}" + (f" - {{label}}" if label else ""),
                    "timeout_seconds": int(timeout_seconds),
                    "tasks": [{{"task_key": nb_name[:100], "environment_key": "Default",
                               "notebook_task": {{"notebook_path": notebook_path, "base_parameters": params}}}}],
                    "environments": [{{"environment_key": "Default", "spec": {{"client": "1"}}}}],
                }})
                _r.raise_for_status()
                run_id = _r.json().get("run_id")
        except Exception as _e:
            print(f"⚠️ Could not launch isolated run for {{nb_name}} ({{_e}}) — running in-process")
            run_id = None
    if not run_id:
        return dbutils.notebook.run(notebook_path, int(timeout_seconds), arguments)

    print(f"   🧩 {{nb_name}}{{' [' + str(label) + ']' if label else ''}} → job run {{run_id}}")
    # Queue/startup time is not part of the notebook's own timeout budget.
    deadline = _t.time() + int(timeout_seconds) + 900
    run, delay = {{}}, 5
    while True:
        try:
            _g = _rq.get(f"{{host}}/api/2.1/jobs/runs/get", headers=hdrs, timeout=60, params={{"run_id": run_id}})
            if _g.ok:
                run = _g.json()
                if run.get("state", {{}}).get("life_cycle_state") in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
                    break
        except Exception:
            pass
        if _t.time() > deadline:
            try:
                _rq.post(f"{{host}}/api/2.1/jobs/runs/cancel", headers=hdrs, timeout=60, json={{"run_id": run_id}})
            except Exception:
                pass
            raise TimeoutError(f"{{nb_name}} job run {{run_id}} exceeded {{timeout_seconds}}s and was cancelled")
        _t.sleep(delay)
        delay = min(delay + 5, 20)

    state = run.get("state", {{}})
    task_run_id = ((run.get("tasks") or [{{}}])[0]).get("run_id") or run_id
    out = {{}}
    try:
        _o = _rq.get(f"{{host}}/api/2.1/jobs/runs/get-output", headers=hdrs, timeout=60, params={{"run_id": task_run_id}})
        out = _o.json() if _o.ok else {{}}
    except Exception:
        pass
    if state.get("result_state") == "SUCCESS":
        return (out.get("notebook_output") or {{}}).get("result", "")
    detail = out.get("error") or state.get("state_message") or state.get("result_state") or "unknown error"
    trace = out.get("error_trace") or ""
    raise RuntimeError(f"{{nb_name}} job run {{run_id}} {{state.get('result_state') or state.get('life_cycle_state')}}: "
                       f"{{detail}}" + (f"\\nCaused by: {{trace[-1500:]}}" if trace else "")
                       + (f"\\nRun: {{run.get('run_page_url')}}" if run.get("run_page_url") else ""))
'''


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  1. METADATA-DRIVEN EXTRACT NOTEBOOK
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _gen_extract(catalog, schema, landing_path, ts, pipeline_mode="standard"):
    return f'''# Databricks notebook source
# MAGIC %md
# MAGIC # 📥 Metadata-Driven Extract — Landing Zone
# MAGIC **Generated:** {ts}
# MAGIC
# MAGIC This notebook reads job metadata from Delta tables and extracts
# MAGIC the specified source table via JDBC into the Landing Zone.
# MAGIC
# MAGIC **Parameters (widgets):**
# MAGIC - `job_id` — The job to execute (looked up from `wf_job_metadata`)
# MAGIC - `run_id` — Run tracking ID (written to `wf_run_history`)
# MAGIC - `load_type` — `full` or `incremental` (override)
# MAGIC - `password_b64` — Base64-encoded source DB password (use Databricks Secrets in prod)
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📋 Widget Configuration

# COMMAND ----------

dbutils.widgets.text("job_id", "", "Job ID")
dbutils.widgets.text("run_id", "", "Run ID")
dbutils.widgets.text("load_type", "", "Load Type Override (full/incremental)")
dbutils.widgets.text("password_b64", "", "Source DB Password (base64)")
dbutils.widgets.text("catalog", "{catalog}", "Metadata Catalog")
dbutils.widgets.text("schema", "{schema}", "Metadata Schema")
dbutils.widgets.text("landing_path", "{landing_path}", "Landing Base Path")
# Baked in at generation time from which manifest this notebook was built
# for -- Bronze tables are named differently per mode (_resolve_bronze_table
# in _Meta_CommonFunctions), and this notebook is shared by both.
dbutils.widgets.text("pipeline_mode", "{pipeline_mode}", "Pipeline Mode (standard/dlt)")

import base64

JOB_ID       = dbutils.widgets.get("job_id").strip()
RUN_ID       = dbutils.widgets.get("run_id").strip()
LOAD_OVERRIDE= dbutils.widgets.get("load_type").strip()
_PWD_B64     = dbutils.widgets.get("password_b64").strip()
# Decode base64 password — special chars like # ; {{ }} are safe this way
PASSWORD     = base64.b64decode(_PWD_B64.encode("ascii")).decode("utf-8") if _PWD_B64 else ""
CATALOG      = dbutils.widgets.get("catalog").strip()
SCHEMA       = dbutils.widgets.get("schema").strip()
LANDING_PATH = dbutils.widgets.get("landing_path").strip()
PIPELINE_MODE = dbutils.widgets.get("pipeline_mode").strip() or "standard"

print(f"🔧 Job ID  : {{JOB_ID}}")
print(f"🔧 Run ID  : {{RUN_ID}}")
print(f"🔧 Catalog : {{CATALOG}}.{{SCHEMA}}")
try:
    _NB_PATH = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
except Exception:
    _NB_PATH = "<path unavailable>"
print(f"📓 Extract notebook: {{_NB_PATH}}")

# COMMAND ----------

# MAGIC %run ./_Meta_CommonFunctions

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔍 Read Job Metadata from Delta

# COMMAND ----------

import json, re as _re
from pyspark.sql import functions as F
from datetime import datetime

job_tbl     = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata"
run_tbl     = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_run_history"      # READ from this (the latest-per-run_id view)
run_log_tbl = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_run_history_log"  # WRITE to this (append-only)

job_df = spark.sql(f"SELECT * FROM {{job_tbl}} WHERE job_id = '{{_sql_esc(JOB_ID)}}'")
if job_df.count() == 0:
    _fail_task(json.dumps({{"status": "FAILED", "error": f"Job {{JOB_ID}} not found in metadata"}}))

job = job_df.collect()[0].asDict()
print(f"📋 Job Name       : {{job['job_name']}}")
print(f"📋 Table           : {{job['full_table']}}")
print(f"📋 Stage           : {{job['stage']}}")
print(f"📋 Load Type (meta): {{job['load_type']}}")

# Parse source config (JSON string)
source_config = json.loads(job.get("source_config", "{{}}") or "{{}}")
SRC_TYPE = source_config.get("source_type", "sqlserver")
# Snowflake identifies itself by account, not "server" -- fall back to it
# so older metadata rows saved before that field was wired through don't
# end up with an empty connection target.
SERVER    = source_config.get("server", "") or (source_config.get("account", "") if SRC_TYPE == "snowflake" else "")
DATABASE = source_config.get("database", "")
USERNAME = source_config.get("username", "")
TABLE_SCHEMA = job["table_schema"]
TABLE_NAME   = job["table_name"]
FULL_TABLE   = job["full_table"]
LOAD_TYPE    = LOAD_OVERRIDE if LOAD_OVERRIDE else (job["load_type"] or "full")
WM_COL       = job.get("watermark_column", "")

# Multi-catalog: override landing path with UC Volumes
target_config = json.loads(job.get("target_config", "{{}}") or "{{}}")
VOLUMES_CATALOG = target_config.get("volumes_catalog", "")
TGT_SCHEMA      = target_config.get("target_schema", "")
if VOLUMES_CATALOG and TGT_SCHEMA:
    LANDING_PATH = f"/Volumes/{{VOLUMES_CATALOG}}/{{TGT_SCHEMA}}/landing"
    print(f"📦 Multi-catalog: Landing → UC Volumes: {{LANDING_PATH}}")
    # Auto-create schema and volume if they don't exist
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{{VOLUMES_CATALOG}}`.`{{TGT_SCHEMA}}`")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{{VOLUMES_CATALOG}}`.`{{TGT_SCHEMA}}`.`landing`")
    print(f"✅ Ensured volume exists: {{VOLUMES_CATALOG}}.{{TGT_SCHEMA}}.landing")

print(f"🔧 Source: {{SRC_TYPE}} → {{SERVER}}/{{DATABASE}}")
print(f"🔧 Load Type: {{LOAD_TYPE}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔌 JDBC Connection

# COMMAND ----------

# "adls" = files landed by SNP Glue or dropped in ADLS / a UC Volume: each
# source object is a sub-folder of the configured landing folder. "api" =
# REST endpoints: each source object is one GET endpoint, pulled with
# requests and normalised to a DataFrame. Everything else is a database
# read through the shared native connector.
_CONNECTOR     = source_config.get("connector") or SRC_TYPE
IS_FILE_SOURCE = (_CONNECTOR == "adls")
IS_API_SOURCE  = (_CONNECTOR == "api")
# Lakeflow Connect already ingested the source into Delta; read that table.
IS_LAKEFLOW_SOURCE = (_CONNECTOR == "lakeflow")
_LF_TABLE      = source_config.get("lakeflow_table", "")
_FILE_FORMAT   = (source_config.get("file_format") or "parquet").lower()
_SRC_OBJECT_PATH = f"{{SERVER.rstrip('/')}}/{{TABLE_NAME}}" if IS_FILE_SOURCE else ""

if IS_API_SOURCE:
    import requests as _requests
    from requests.adapters import HTTPAdapter as _HTTPAdapter
    from urllib3.util.retry import Retry as _Retry
    _api_rq = _requests.Session()
    _api_rq.mount("https://", _HTTPAdapter(max_retries=_Retry(total=3, connect=3, read=3, backoff_factor=2)))
    _API_BASE  = (source_config.get("api_base") or SERVER).rstrip("/")
    _AUTH_TYPE = (source_config.get("api_auth_type") or "none").strip().lower()
    _KEY_HDR   = (source_config.get("api_key_header") or "").strip() or "X-API-Key"
    # Registry REST profile (e.g. ServiceNow): table path, paging, OAuth token path/scope
    _API_PROFILE = source_config.get("api_profile") or {{}}
    _API_HEADERS = {{"Accept": "application/json", **(_API_PROFILE.get("headers") or {{}})}}
    if _AUTH_TYPE == "api_key" and PASSWORD:
        _API_HEADERS[_KEY_HDR] = PASSWORD
    elif _AUTH_TYPE == "bearer" and PASSWORD:
        _API_HEADERS["Authorization"] = PASSWORD if PASSWORD.lower().startswith("bearer ") else f"Bearer {{PASSWORD}}"
    elif _AUTH_TYPE == "basic" and (USERNAME or PASSWORD):
        _API_HEADERS["Authorization"] = "Basic " + base64.b64encode(f"{{USERNAME}}:{{PASSWORD}}".encode()).decode()

    def _api_oauth_login():
        """OAuth 2.0 client credentials; the client ID comes from the pipeline's source
        config, the client secret from the secret scope."""
        _scope = source_config.get("secret_scope") or "migration-studio"
        _cid = source_config.get("oauth_client_id") or USERNAME
        if not _cid:
            raise RuntimeError("OAuth Client ID missing -- enter it in Settings and re-create the pipeline")
        # token_url may be templated: {{tenant}} = Entra tenant, {{origin}} = scheme://host of the API
        _origin = "/".join(_API_BASE.split("/", 3)[:3])
        _tok_url = (_API_PROFILE.get("token_url") or (_API_BASE + _API_PROFILE.get("token_path", "/oauth/token")))
        _tok_url = _tok_url.replace("{{tenant}}", source_config.get("oauth_tenant_id", "")).replace("{{origin}}", _origin)
        _tok = _api_rq.post(_tok_url, timeout=(30, 90), data={{
            "grant_type": "client_credentials",
            "client_id": _cid,
            "client_secret": dbutils.secrets.get(_scope, source_config.get("oauth_client_secret_key", "")),
            "scope": (_API_PROFILE.get("scope") or "").replace("{{origin}}", _origin),
        }})
        if not (_tok.ok and "access_token" in _tok.text):
            raise RuntimeError(f"OAuth token request failed (HTTP {{_tok.status_code}})")
        _API_HEADERS["Authorization"] = "Bearer " + _tok.json()["access_token"]

    def _api_endpoint_for_table():
        """GET path for TABLE_NAME: the profile's table_path when set, else the
        OpenAPI path whose sanitized trailing segment(s) match, else /TABLE_NAME."""
        if _API_PROFILE.get("table_path"):
            return _API_PROFILE["table_path"].replace("{{table}}", TABLE_NAME)
        _san = lambda s: _re.sub(r"[^A-Za-z0-9_]", "_", s)
        for _sp in ("openapi.json", "swagger/v1/swagger.json", "v2/swagger.json",
                    "v3/swagger.json", "swagger.json"):
            try:
                _r = _api_rq.get(f"{{_API_BASE}}/{{_sp}}", headers=_API_HEADERS, timeout=30)
                if _r.status_code != 200:
                    continue
                for _p, _m in (_r.json().get("paths") or {{}}).items():
                    if not (isinstance(_m, dict) and "get" in _m):
                        continue
                    _segs = [s for s in _p.strip("/").split("/") if s]
                    for _d in range(1, len(_segs) + 1):
                        if _san("_".join(_segs[-_d:])) == TABLE_NAME:
                            return _p
            except Exception:
                continue
        return "/" + TABLE_NAME

    def _api_page(_path, _params):
        return _api_page_doc(_path, _params)[0]

    def _api_page_doc(_path, _params):
        """(records, raw_doc, request_url) for one GET; _path may also be an absolute (next) link."""
        _url = _path if _path.startswith("http") else f"{{_API_BASE}}{{_path}}"
        _r = _api_rq.get(_url, headers=_API_HEADERS, params=_params, timeout=(30, 180))
        _r.raise_for_status()
        _doc = _r.json()
        _recs = _doc if isinstance(_doc, list) else None
        if _recs is None and isinstance(_doc, dict):
            for _k in ("result", "items", "value", "results", "data", "records", "entries", "elements"):
                if isinstance(_doc.get(_k), list):
                    _recs = _doc[_k]
                    break
            if _recs is None and isinstance(_doc.get("d"), dict) and isinstance(_doc["d"].get("results"), list):
                _recs = _doc["d"]["results"]  # OData v2 envelope
        if _recs is None:
            _recs = [_doc] if isinstance(_doc, dict) else []
        return _recs, _doc, _r.url

    def _api_records(_path):
        _params = dict(_API_PROFILE.get("params") or {{}})
        if _API_PROFILE.get("paging") == "next_link":
            # OData: follow the next link (absolute in Dataverse/Graph, relative to the request in v3)
            from urllib.parse import urljoin as _urljoin
            _all, _next, _p = [], _path, _params
            while _next:
                _pg, _doc, _req_url = _api_page_doc(_next, _p)
                _all.extend(_pg)
                _nl = (_doc.get("@odata.nextLink") or _doc.get("odata.nextLink")) if isinstance(_doc, dict) else None
                _next = _urljoin(_req_url, _nl) if _nl else None
                _p = None
            return _all
        _lp, _op = _API_PROFILE.get("limit_param"), _API_PROFILE.get("offset_param")
        if not (_lp and _op):
            return _api_page(_path, _params)
        _size, _off, _all = int(_API_PROFILE.get("page_size") or 1000), 0, []
        while True:
            _pg = _api_page(_path, {{**_params, _lp: _size, _op: _off}})
            _all.extend(_pg)
            if len(_pg) < _size:
                return _all
            _off += _size

def _read_source(sql_query=None, table=None):
    return _read_source_with(_SRC_FORMAT, _SRC_OPTIONS, sql_query=sql_query, table=table)

# Verify source connectivity
try:
    if IS_FILE_SOURCE:
        print(f"🔧 Source: {{_FILE_FORMAT}} files at {{_SRC_OBJECT_PATH}}")
        dbutils.fs.ls(_SRC_OBJECT_PATH)
    elif IS_API_SOURCE:
        print(f"🔧 Source: REST API {{_API_BASE}} (auth={{_AUTH_TYPE}})")
        if _AUTH_TYPE == "oauth2":
            _api_oauth_login()
            print("🔐 OAuth 2.0 token acquired (client credentials)")
        _ping = _api_rq.get(_API_BASE, headers=_API_HEADERS, timeout=(30, 60))
        if _ping.status_code in (401, 403):
            raise RuntimeError(f"API authentication failed (HTTP {{_ping.status_code}})")
    elif IS_LAKEFLOW_SOURCE:
        if not _LF_TABLE:
            raise RuntimeError("No Lakeflow Connect destination table recorded -- re-create the pipeline")
        print(f"🔧 Source: Lakeflow Connect table {{_LF_TABLE}}")
        spark.table(_LF_TABLE).limit(0).collect()
    else:
        # Native serverless-supported connector + source-dialect quoting,
        # shared with Reconciliation via _Meta_CommonFunctions.
        _SRC_FORMAT, _SRC_OPTIONS, _qtbl, _qcol = _source_connection(source_config, PASSWORD)
        test_df = _read_source(sql_query="SELECT 1 AS ok FROM DUAL" if _CONNECTOR == "oracle" else "SELECT 1 AS ok")
        test_df.collect()
    print("✅ Source connection verified")
except Exception as e:
    msg = f"❌ Source connection failed: {{e}}"
    print(msg)
    try:
        spark.sql(f"""
            INSERT INTO {{run_log_tbl}} (run_id, status, error_message, completed_at, logged_at)
            VALUES ('{{RUN_ID}}', 'failed', '{{_sql_esc(e)}}', current_timestamp(), current_timestamp())
        """)
    except Exception:
        pass
    _fail_task(json.dumps({{"status": "FAILED", "stage": "connection", "error": (lambda _m: _m[_m.rfind("Caused by:"):] if "Caused by:" in _m else _m)(str(e))[:2000]}}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Read Watermark (Incremental)

# COMMAND ----------

# Read the current watermark live from the Bronze table Bronze itself
# writes to, instead of a separately-maintained bookkeeping table -- a
# bookkeeping table can drift out of sync with reality (its own write
# failing while the real data write succeeds, or vice versa); querying the
# data itself can't. Bronze doesn't exist yet on the very first run for a
# table, so "table/column not found" is expected and just means "no
# watermark yet, do a full load" -- same fallback behavior as before.
watermark = None
use_incremental = (LOAD_TYPE == "incremental" and WM_COL)

if use_incremental:
    try:
        _bronze_table = _resolve_bronze_table(target_config, CATALOG, SCHEMA, TABLE_NAME, PIPELINE_MODE)
        # Backticks here, not _qcol() -- this queries the Bronze Delta table
        # via Spark SQL, a different dialect than the source-DB quoting
        # _qcol() provides (double-quotes for Snowflake, [brackets] for
        # SQL Server) -- using those here would be invalid Spark SQL.
        wm_df = spark.sql(f"SELECT MAX(`{{WM_COL}}`) AS mx FROM {{_bronze_table}}")
        rows = wm_df.collect()
        if rows and rows[0]["mx"] is not None:
            watermark = str(rows[0]["mx"])
            print(f"🔄 Watermark found in {{_bronze_table}}: {{WM_COL}} > '{{watermark}}'")
        else:
            print(f"🔄 {{_bronze_table}} is empty — will do initial full load")
    except Exception as _wm_err:
        print(f"🔄 Bronze table not found or unreadable ({{_wm_err}}) — will do full load")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🚀 Extract Data

# COMMAND ----------

run_ts = datetime.now().strftime("%Y%m%d_%H%M%S")
landing_dest = f"{{LANDING_PATH}}/{{TABLE_NAME}}"

# Build query -- a plain SELECT statement for the `query` option (the native
# connectors push this straight to the source, no wrapping parens/alias
# needed the way the old spark.read.jdbc() subquery convention required).
if IS_FILE_SOURCE:
    _qualified_table, _query_sql = _SRC_OBJECT_PATH, None
    print(f"📥 {{'Incremental' if (use_incremental and watermark) else 'Full'}} read of "
          f"{{_FILE_FORMAT}} files from {{_qualified_table}}")
elif IS_API_SOURCE:
    _API_PATH = _api_endpoint_for_table()
    _qualified_table, _query_sql = f"{{_API_BASE}}{{_API_PATH}}", None
    print(f"📥 {{'Incremental' if (use_incremental and watermark) else 'Full'}} read of "
          f"REST endpoint {{_qualified_table}}")
elif IS_LAKEFLOW_SOURCE:
    _qualified_table, _query_sql = _LF_TABLE, None
    print(f"📥 {{'Incremental' if (use_incremental and watermark) else 'Full'}} read of "
          f"Lakeflow Connect table {{_qualified_table}}")
else:
    _qualified_table = _qtbl(TABLE_SCHEMA, TABLE_NAME)
    if use_incremental and watermark:
        _esc_wm = _sql_esc(watermark)
        _query_sql = f"SELECT * FROM {{_qualified_table}} WHERE {{_qcol(WM_COL)}} > '{{_esc_wm}}'"
        print(f"📥 Incremental extract: {{WM_COL}} > '{{_esc_wm}}'")
    else:
        _query_sql = None  # full load -- read the table directly via dbtable
        print(f"📥 Full extract from {{_qualified_table}}")

# Read from source
try:
    # Row count is informational only here -- the native connectors manage
    # their own read parallelism, unlike raw JDBC's numPartitions tuning
    # this notebook used to do (dropped along with spark.read.jdbc() itself,
    # since numPartitions isn't a guaranteed option on these connectors).
    if IS_FILE_SOURCE:
        df = _read_files_with(_SRC_OBJECT_PATH, _FILE_FORMAT)
        if use_incremental and watermark:
            df = df.filter(F.col(WM_COL) > F.lit(watermark))
    elif IS_API_SOURCE:
        import pandas as _pd
        _recs = _api_records(_API_PATH)
        if not _recs:
            raise RuntimeError(f"API endpoint {{_API_PATH}} returned no records")
        # Graph list items carry the columns under "fields"
        _rk = _API_PROFILE.get("record_key")
        if _rk:
            _recs = [_r[_rk] if isinstance(_r, dict) and isinstance(_r.get(_rk), dict) else _r for _r in _recs]
        # OData control annotations (@odata.etag, odata.type, ...) are not data columns
        _recs = [{{_k: _v for _k, _v in _r.items() if not str(_k).startswith(("@odata.", "odata."))}}
                 if isinstance(_r, dict) else _r for _r in _recs]
        _pdf = _pd.json_normalize(_recs)
        try:
            df = spark.createDataFrame(_pdf)
        except Exception:
            # Mixed/ragged JSON types -- fall back to all-string columns
            df = spark.createDataFrame(_pdf.astype(str))
        print(f"📊 Records fetched from API: {{len(_recs):,}}")
        # Delta/parquet-safe column names (json_normalize yields dotted names)
        df = df.toDF(*[_re.sub(r"[^A-Za-z0-9_]", "_", c) for c in df.columns])
        # Fields null in every record infer as VOID, which parquet can't store
        from pyspark.sql.types import NullType as _NullType
        df = df.select(*[F.col(c).cast("string").alias(c) if isinstance(df.schema[c].dataType, _NullType)
                         else F.col(c) for c in df.columns])
        if use_incremental and watermark:
            df = df.filter(F.col(WM_COL) > F.lit(watermark))
    elif IS_LAKEFLOW_SOURCE:
        df = spark.table(_LF_TABLE)
        if use_incremental and watermark:
            df = df.filter(F.col(WM_COL) > F.lit(watermark))
    else:
        try:
            _cnt_sql = f"SELECT COUNT(1) AS cnt FROM ({{_query_sql}}) q" if _query_sql else f"SELECT COUNT(1) AS cnt FROM {{_qualified_table}}"
            _est_count = _read_source(sql_query=_cnt_sql).collect()[0][0]
            print(f"📊 Estimated row count: {{_est_count:,}}")
        except Exception:
            pass

        df = _read_source(sql_query=_query_sql, table=_qualified_table)

    # Add audit columns
    df = (df
          .withColumn("__landing_ts", F.current_timestamp())
          .withColumn("__source_system", F.lit(f"{{SERVER}}/{{DATABASE}}"))
          .withColumn("__load_type", F.lit("incremental" if use_incremental and watermark else "full"))
          .withColumn("__batch_id", F.lit(run_ts))
          .withColumn("__job_id", F.lit(JOB_ID))
          .withColumn("__run_id", F.lit(RUN_ID)))

    row_count = df.count()
    print(f"📊 Rows extracted: {{row_count:,}}")

    # Pre-compute watermark BEFORE writing so we capture the exact max
    # from this batch.  Saved AFTER write succeeds to avoid data gaps.
    new_wm = None
    if use_incremental and WM_COL and row_count > 0:
        try:
            new_wm = df.agg(F.max(F.col(WM_COL)).cast("string")).collect()[0][0]
            if new_wm:
                print(f"📏 Pre-computed watermark: {{WM_COL}} → {{new_wm}}")
        except Exception as wm_err:
            print(f"⚠️ Watermark pre-compute failed (will skip update): {{wm_err}}")

    # Write to landing zone
    if LOAD_TYPE == "full" or not (use_incremental and watermark):
        df.write.mode("overwrite").option("overwriteSchema", "true").parquet(landing_dest)
        print(f"✅ Written to {{landing_dest}} (overwrite)")
    else:
        # Overwrite landing even for incremental — watermark guarantees we
        # only pull new rows, so landing is a transient staging area.
        # Appending would cause duplication when Bronze reads all files.
        df.write.mode("overwrite").option("overwriteSchema", "true").parquet(landing_dest)
        print(f"✅ Written to {{landing_dest}} (overwrite — watermark controls incrementality)")

    # Medallion full load = truncate + reload. Standard-mode Bronze overwrites
    # on a full load itself; SDP Bronze is an append-only streaming table, so
    # without this every full run appended another complete copy of the table.
    # Done only AFTER the new snapshot is safely in landing (a failed read
    # never empties Bronze); the SDP update that follows re-ingests it. Silver
    # is built from the latest full snapshot either way (_current_state).
    if PIPELINE_MODE == "dlt" and not (use_incremental and watermark):
        try:
            _brz_fqn = _resolve_bronze_table(target_config, CATALOG, SCHEMA, TABLE_NAME, PIPELINE_MODE)
            if spark.catalog.tableExists(_brz_fqn.replace("`", "")):
                spark.sql(f"DELETE FROM {{_brz_fqn}}")
                print(f"🧹 Full load: cleared {{_brz_fqn}} — the SDP update reloads it from this snapshot")
        except Exception as _trunc_err:
            print(f"⚠️ Full load: could not clear Bronze before reload ({{_trunc_err}}). "
                  "Silver still keeps only the latest snapshot; Bronze keeps the older batch(es).")

except Exception as e:
    msg = f"❌ Extract failed: {{e}}"
    print(msg)
    try:
        spark.sql(f"""
            INSERT INTO {{run_log_tbl}} (run_id, status, error_message, completed_at, logged_at)
            VALUES ('{{RUN_ID}}', 'failed', '{{_sql_esc(e)}}', current_timestamp(), current_timestamp())
        """)
    except Exception:
        pass
    _fail_task(json.dumps({{"status": "FAILED", "stage": "extract", "error": (lambda _m: _m[_m.rfind("Caused by:"):] if "Caused by:" in _m else _m)(str(e))[:2000]}}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 💾 Update Run History

# COMMAND ----------

# No separate watermark bookkeeping write anymore -- next run's incremental
# read picks up the new value live from Bronze (see the watermark-read cell
# above), so there's nothing to persist here.

# Update run history. duration_sec reads started_at back from run_tbl (the
# view) rather than carrying it forward from this notebook's own state,
# since the INITIAL 'running' row was inserted by the orchestrator, not
# here -- this notebook never knew that timestamp to begin with.
try:
    spark.sql(f"""
        INSERT INTO {{run_log_tbl}} (run_id, status, rows_processed, completed_at, duration_sec, logged_at)
        SELECT '{{RUN_ID}}', 'success', {{row_count}}, current_timestamp(),
               unix_timestamp(current_timestamp()) - unix_timestamp((SELECT started_at FROM {{run_tbl}} WHERE run_id = '{{RUN_ID}}')),
               current_timestamp()
    """)
except Exception as e:
    print(f"⚠️ Run history update failed: {{e}}")

# wf_job_metadata is never updated from a run (insert-only): this run's
# outcome is the row just appended to wf_run_history_log. Parallel table
# jobs therefore never write to the same metadata table rows.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Summary

# COMMAND ----------

exit_payload = json.dumps({{
    "status":       "COMPLETED",
    "job_id":       JOB_ID,
    "run_id":       RUN_ID,
    "table":        FULL_TABLE,
    "rows":         row_count,
    "load_type":    LOAD_TYPE,
    "landing_path": landing_dest,
    "batch_id":     run_ts,
}})

print(f"\\n✅ EXTRACT COMPLETE — {{FULL_TABLE}} — {{row_count:,}} rows")
dbutils.notebook.exit(exit_payload)
'''


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  2. METADATA-DRIVEN BRONZE NOTEBOOK
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _gen_bronze(catalog, schema, landing_path, ts):
    return f'''# Databricks notebook source
# MAGIC %md
# MAGIC # 🥉 Metadata-Driven Bronze Layer
# MAGIC **Generated:** {ts}
# MAGIC
# MAGIC Reads raw Parquet from Landing Zone, applies schema enforcement,
# MAGIC adds audit columns, and writes to Bronze Delta table.
# MAGIC Driven by `wf_job_metadata` — no hardcoded table names.
# MAGIC ---

# COMMAND ----------

dbutils.widgets.text("job_id", "", "Job ID")
dbutils.widgets.text("run_id", "", "Run ID")
dbutils.widgets.text("catalog", "{catalog}", "Metadata Catalog")
dbutils.widgets.text("schema", "{schema}", "Metadata Schema")
dbutils.widgets.text("landing_path", "{landing_path}", "Landing Base Path")

JOB_ID       = dbutils.widgets.get("job_id").strip()
RUN_ID       = dbutils.widgets.get("run_id").strip()
CATALOG      = dbutils.widgets.get("catalog").strip()
SCHEMA       = dbutils.widgets.get("schema").strip()
LANDING_PATH = dbutils.widgets.get("landing_path").strip()
try:
    _NB_PATH = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
except Exception:
    _NB_PATH = "<path unavailable>"
print(f"📓 Bronze notebook: {{_NB_PATH}}")

# COMMAND ----------

# MAGIC %run ./_Meta_CommonFunctions

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔍 Read Job Metadata

# COMMAND ----------

import json, re as _re
from pyspark.sql import functions as F
from datetime import datetime

job_tbl     = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata"
run_tbl     = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_run_history"      # READ from this (the latest-per-run_id view)
run_log_tbl = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_run_history_log"  # WRITE to this (append-only)

job_df = spark.sql(f"SELECT * FROM {{job_tbl}} WHERE job_id = '{{JOB_ID}}'")
if job_df.count() == 0:
    _fail_task(json.dumps({{"status": "FAILED", "error": f"Job {{JOB_ID}} not found"}}))

job = job_df.collect()[0].asDict()
TABLE_NAME   = job["table_name"]
TABLE_SCHEMA = job["table_schema"]
FULL_TABLE   = job["full_table"]
LOAD_TYPE    = job.get("load_type", "full") or "full"

target_config = json.loads(job.get("target_config", "{{}}") or "{{}}")
VOLUMES_CATALOG = target_config.get("volumes_catalog", "")
BRONZE_CATALOG  = target_config.get("bronze_catalog", "")
TGT_SCHEMA      = target_config.get("target_schema", "")

# ─── Auto-derive bronze_catalog if missing ────────────────────────────────────
if not BRONZE_CATALOG:
    BRONZE_CATALOG = "bronze"
    print(f"⚠️  bronze_catalog not set — defaulting to '{{BRONZE_CATALOG}}'")
try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS `{{BRONZE_CATALOG}}`")
    if TGT_SCHEMA:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{{BRONZE_CATALOG}}`.`{{TGT_SCHEMA}}`")
except Exception as _ce:
    _ce_msg = f"Could not auto-create bronze catalog/schema '{{BRONZE_CATALOG}}': {{_ce}}"
    print(f"❌ {{_ce_msg}}")
    # Verify the catalog exists — if not, fail fast instead of hiding the error
    _cat_missing = False
    try:
        _cat_missing = spark.sql(f"SHOW CATALOGS LIKE '{{BRONZE_CATALOG}}'").count() == 0
    except Exception:
        pass  # If we can't even check, continue and let downstream fail with clearer error
    if _cat_missing:
        _fail_task({{"status": "FAILED", "stage": "catalog_validation", "error": _ce_msg[:500]}})

MULTI_CATALOG   = bool(VOLUMES_CATALOG and BRONZE_CATALOG and TGT_SCHEMA)

if MULTI_CATALOG:
    TARGET_CATALOG = BRONZE_CATALOG
    TARGET_SCHEMA  = TGT_SCHEMA
    TABLE_PREFIX   = ""
    LANDING_PATH   = f"/Volumes/{{VOLUMES_CATALOG}}/{{TGT_SCHEMA}}/landing"
    print(f"✅ Multi-catalog medallion: {{VOLUMES_CATALOG}} → {{BRONZE_CATALOG}}.{{TGT_SCHEMA}} (no prefix)")
else:
    _fallback_cat = target_config.get("catalog", "")
    _meta_cat = target_config.get("metadata_catalog", CATALOG)
    if _fallback_cat and _fallback_cat != _meta_cat and _fallback_cat != CATALOG:
        TARGET_CATALOG = _fallback_cat
    elif BRONZE_CATALOG:
        TARGET_CATALOG = BRONZE_CATALOG
    else:
        TARGET_CATALOG = CATALOG
        print(f"⚠️ WARNING: No bronze_catalog — falling back to metadata catalog {{CATALOG}}")
    _fallback_sch = target_config.get("schema", "")
    _meta_sch = target_config.get("metadata_schema", SCHEMA)
    if _fallback_sch and _fallback_sch != _meta_sch and _fallback_sch != SCHEMA:
        TARGET_SCHEMA = _fallback_sch
    elif TGT_SCHEMA:
        TARGET_SCHEMA = TGT_SCHEMA
    else:
        TARGET_SCHEMA = SCHEMA
    TABLE_PREFIX   = "bronze_"

print(f"📋 Job: {{job['job_name']}}")
print(f"📋 Table: {{FULL_TABLE}}")
print(f"📋 Target: {{TARGET_CATALOG}}.{{TARGET_SCHEMA}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📂 Read from Landing Zone

# COMMAND ----------

landing_src = f"{{LANDING_PATH}}/{{TABLE_NAME}}"
print(f"📂 Reading from: {{landing_src}}")

try:
    df = spark.read.parquet(landing_src)
    row_count = df.count()
    print(f"📊 Rows in landing: {{row_count:,}}")
except Exception as e:
    msg = f"❌ Failed to read landing zone: {{e}}"
    print(msg)
    try:
        spark.sql(f"""
            INSERT INTO {{run_log_tbl}} (run_id, status, error_message, completed_at, logged_at)
            VALUES ('{{RUN_ID}}', 'failed', '{{_sql_esc(e)}}', current_timestamp(), current_timestamp())
        """)
    except Exception:
        pass
    _fail_task(json.dumps({{"status": "FAILED", "error": (lambda _m: _m[_m.rfind("Caused by:"):] if "Caused by:" in _m else _m)(str(e))[:2000]}}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔄 Schema Enforcement & Data Quality Checks

# COMMAND ----------

# Create restore point if table exists
restore_version = None
bronze_table = f"`{{TARGET_CATALOG}}`.`{{TARGET_SCHEMA}}`.`{{TABLE_PREFIX}}{{TABLE_NAME}}`"
try:
    history = spark.sql(f"DESCRIBE HISTORY {{bronze_table}} LIMIT 1").collect()
    if history:
        restore_version = history[0]["version"]
        print(f"📌 Restore point: v{{restore_version}}")
except Exception:
    print("📌 No existing table — first load")

# ── DQ-01: Empty file check ─────────────────────────────────────────
if row_count == 0:
    print("⚠️ DQ-01: Landing file has 0 rows — skipping Bronze write")
    try:
        spark.sql(f"""
            INSERT INTO {{run_log_tbl}} (run_id, status, error_message, completed_at, logged_at)
            VALUES ('{{RUN_ID}}', 'skipped', 'Empty landing file — 0 rows', current_timestamp(), current_timestamp())
        """)
    except Exception:
        pass
    dbutils.notebook.exit(json.dumps({{"status": "SKIPPED", "reason": "empty_landing", "rows": 0}}))

# ── DQ-02: Null-key row detection (all data cols null) ──────────────
audit_cols = [c for c in df.columns if c.startswith("__")]
data_cols  = [c for c in df.columns if c not in audit_cols]
null_key_count = 0
if data_cols:
    null_expr = data_cols[0]
    all_null = F.col(data_cols[0]).isNull()
    for dc in data_cols[1:]:
        all_null = all_null & F.col(dc).isNull()
    null_key_count = df.filter(all_null).count()
    if null_key_count > 0:
        print(f"⚠️ DQ-02: {{null_key_count}} all-null rows detected")

# ── DQ-03: Duplicate detection ──────────────────────────────────────
dup_count = row_count - df.dropDuplicates(data_cols).count() if data_cols else 0
if dup_count > 0:
    print(f"⚠️ DQ-03: {{dup_count}} duplicate rows detected")

# ── DQ-04: Schema drift detection ───────────────────────────────────
schema_drift = False
try:
    existing = spark.sql(f"DESCRIBE {{bronze_table}}").select("col_name").rdd.flatMap(lambda x: x).collect()
    existing_data_cols = [c for c in existing if not c.startswith("__") and not c.startswith("#")]
    incoming_data_cols = [c for c in df.columns if not c.startswith("__")]
    new_cols     = set(incoming_data_cols) - set(existing_data_cols)
    dropped_cols = set(existing_data_cols) - set(incoming_data_cols)
    if new_cols:
        schema_drift = True
        print(f"⚠️ DQ-04 Schema drift — new columns: {{new_cols}}")
    if dropped_cols:
        schema_drift = True
        print(f"⚠️ DQ-04 Schema drift — missing columns: {{dropped_cols}}")
except Exception:
    pass  # Table doesn't exist yet

# ── DQ-05: Quarantine flagging ──────────────────────────────────────
# Flag rows with all-null data columns as quarantined instead of dropping
if data_cols:
    all_null_expr = F.col(data_cols[0]).isNull()
    for dc in data_cols[1:]:
        all_null_expr = all_null_expr & F.col(dc).isNull()
    is_quarantined = all_null_expr
else:
    is_quarantined = F.lit(False)

# Add audit columns
df_bronze = (df
    .withColumn("__bronze_ts", F.current_timestamp())
    .withColumn("__bronze_version", F.lit(datetime.now().strftime("%Y%m%d_%H%M%S")))
    .withColumn("__source_table", F.lit(FULL_TABLE))
    .withColumn("__job_id", F.lit(JOB_ID))
    .withColumn("__run_id", F.lit(RUN_ID))
    .withColumn("__is_quarantined", is_quarantined)
)

quarantined_count = df_bronze.filter(F.col("__is_quarantined") == True).count()
clean_count = row_count - quarantined_count

print(f"\\n📊 Bronze DQ Summary:")
print(f"   Total rows      : {{row_count:,}}")
print(f"   Clean rows      : {{clean_count:,}}")
print(f"   Quarantined     : {{quarantined_count:,}}")
print(f"   Null-key rows   : {{null_key_count}}")
print(f"   Duplicates      : {{dup_count}}")
print(f"   Schema drift    : {{'Yes' if schema_drift else 'No'}}")

# ── Bronze DQ metrics are saved AFTER the Delta write succeeds ─────
# (moved below the write so a failed load can never record a passing score)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 💾 Write to Bronze Delta

# COMMAND ----------

try:
    if LOAD_TYPE == "full":
        (df_bronze.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(bronze_table))
        print(f"✅ Full load → {{bronze_table}} ({{row_count:,}} rows)")
    else:
        (df_bronze.write
            .format("delta")
            .mode("append")
            .saveAsTable(bronze_table))
        print(f"✅ Append → {{bronze_table}} ({{row_count:,}} rows)")

    # Explicit retention (not engine defaults): 90 days of history and
    # 30 days of time travel for audit, RESTORE and VACUUM. Idempotent.
    try:
        spark.sql(f"ALTER TABLE {{bronze_table}} SET TBLPROPERTIES ("
                  "'delta.logRetentionDuration' = 'interval 90 days', "
                  "'delta.deletedFileRetentionDuration' = 'interval 30 days')")
    except Exception as _ret_e:
        print(f"⚠️ Could not set retention properties on {{bronze_table}}: {{_ret_e}}")

    # ── Save Bronze DQ metrics (only after a successful write) ─────────
    try:
        dq_tbl = f"`{{CATALOG}}`.`dataquality`.`dq_metrics`"
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{{CATALOG}}`.`dataquality`")
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {{dq_tbl}} (
                run_id STRING, job_id STRING, table_name STRING, layer STRING,
                input_rows BIGINT, output_rows BIGINT, rejected_rows BIGINT,
                null_rows BIGINT, dupe_rows BIGINT, quarantined_rows BIGINT,
                schema_drift BOOLEAN, dq_checks_passed INT, dq_checks_total INT,
                dq_score DOUBLE, checked_at TIMESTAMP
            ) USING DELTA
        """)
        checks_passed = sum([1 for c in [row_count > 0, null_key_count == 0, dup_count < row_count * 0.5, not schema_drift] if c])
        checks_total = 4
        dq_score = round(checks_passed / checks_total * 100, 1)
        spark.sql(f"""
            INSERT INTO {{dq_tbl}} VALUES (
                '{{RUN_ID}}', '{{JOB_ID}}', '{{FULL_TABLE}}', 'bronze',
                {{row_count}}, {{clean_count}}, {{quarantined_count}},
                {{null_key_count}}, {{dup_count}}, {{quarantined_count}},
                {{'true' if schema_drift else 'false'}}, {{checks_passed}}, {{checks_total}},
                {{dq_score}}, current_timestamp()
            )
        """)
    except Exception as dq_e:
        print(f"⚠️ DQ metrics save failed: {{dq_e}}")

except Exception as e:
    # Attempt restore on failure
    if restore_version is not None:
        try:
            spark.sql(f"RESTORE TABLE {{bronze_table}} TO VERSION AS OF {{restore_version}}")
            print(f"🔄 Restored to v{{restore_version}} after failure")
        except Exception as restore_e:
            # Never hide a failed rollback: the table may now hold partial
            # data, so say so in the output and in the recorded error.
            print(f"❌ RESTORE of {{bronze_table}} to v{{restore_version}} FAILED: {{restore_e}} -- table may contain partial data")
            e = RuntimeError(f"{{e}} | ROLLBACK FAILED (RESTORE to v{{restore_version}}): {{restore_e}}")
    # Record the FAILED run in dq_metrics so the dashboard shows it honestly
    try:
        dq_tbl = f"`{{CATALOG}}`.`dataquality`.`dq_metrics`"
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{{CATALOG}}`.`dataquality`")
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {{dq_tbl}} (
                run_id STRING, job_id STRING, table_name STRING, layer STRING,
                input_rows BIGINT, output_rows BIGINT, rejected_rows BIGINT,
                null_rows BIGINT, dupe_rows BIGINT, quarantined_rows BIGINT,
                schema_drift BOOLEAN, dq_checks_passed INT, dq_checks_total INT,
                dq_score DOUBLE, checked_at TIMESTAMP
            ) USING DELTA
        """)
        spark.sql(f"""
            INSERT INTO {{dq_tbl}} VALUES (
                '{{RUN_ID}}', '{{JOB_ID}}', '{{FULL_TABLE}}', 'bronze',
                {{row_count}}, 0, 0, 0, 0, 0, false, 0, 4, 0.0, current_timestamp()
            )
        """)
    except Exception:
        pass
    try:
        spark.sql(f"""
            INSERT INTO {{run_log_tbl}} (run_id, status, error_message, completed_at, logged_at)
            VALUES ('{{RUN_ID}}', 'failed', '{{_sql_esc(e)}}', current_timestamp(), current_timestamp())
        """)
    except Exception:
        pass
    _fail_task(json.dumps({{"status": "FAILED", "error": (lambda _m: _m[_m.rfind("Caused by:"):] if "Caused by:" in _m else _m)(str(e))[:2000]}}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 💾 Update Metadata

# COMMAND ----------

try:
    spark.sql(f"""
        INSERT INTO {{run_log_tbl}} (run_id, status, rows_processed, completed_at, duration_sec, logged_at)
        SELECT '{{RUN_ID}}', 'success', {{row_count}}, current_timestamp(),
               unix_timestamp(current_timestamp()) - unix_timestamp((SELECT started_at FROM {{run_tbl}} WHERE run_id = '{{RUN_ID}}')),
               current_timestamp()
    """)
except Exception as e:
    print(f"⚠️ Run history update failed: {{e}}")

# wf_job_metadata is never updated from a run (insert-only): this run's
# outcome is the row just appended to wf_run_history_log. Parallel table
# jobs therefore never write to the same metadata table rows.

# COMMAND ----------

exit_payload = json.dumps({{
    "status": "COMPLETED", "job_id": JOB_ID, "run_id": RUN_ID,
    "table": FULL_TABLE, "rows": row_count, "bronze_table": bronze_table,
}})
print(f"\\n✅ BRONZE COMPLETE — {{FULL_TABLE}} — {{row_count:,}} rows")
dbutils.notebook.exit(exit_payload)
'''


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  3. METADATA-DRIVEN SILVER NOTEBOOK
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _gen_silver(catalog, schema, ts):
    return f'''# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 Metadata-Driven Silver Layer
# MAGIC **Generated:** {ts}
# MAGIC
# MAGIC Reads Bronze Delta, applies data quality checks, deduplication,
# MAGIC cleansing, and writes to Silver Delta table.
# MAGIC ---

# COMMAND ----------

dbutils.widgets.text("job_id", "", "Job ID")
dbutils.widgets.text("run_id", "", "Run ID")
dbutils.widgets.text("catalog", "{catalog}", "Metadata Catalog")
dbutils.widgets.text("schema", "{schema}", "Metadata Schema")

JOB_ID  = dbutils.widgets.get("job_id").strip()
RUN_ID  = dbutils.widgets.get("run_id").strip()
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA  = dbutils.widgets.get("schema").strip()
try:
    _NB_PATH = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
except Exception:
    _NB_PATH = "<path unavailable>"
print(f"📓 Silver notebook: {{_NB_PATH}}")

# COMMAND ----------

# MAGIC %run ./_Meta_CommonFunctions

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔍 Read Job Metadata

# COMMAND ----------

import json, re as _re
from pyspark.sql import functions as F
from datetime import datetime

job_tbl     = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata"
run_tbl     = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_run_history"      # READ from this (the latest-per-run_id view)
run_log_tbl = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_run_history_log"  # WRITE to this (append-only)

job_df = spark.sql(f"SELECT * FROM {{job_tbl}} WHERE job_id = '{{_sql_esc(JOB_ID)}}'")
if job_df.count() == 0:
    _fail_task(json.dumps({{"status": "FAILED", "error": f"Job {{JOB_ID}} not found"}}))

job = job_df.collect()[0].asDict()
TABLE_NAME   = job["table_name"]
FULL_TABLE   = job["full_table"]
LOAD_TYPE    = job.get("load_type", "full") or "full"

target_config = json.loads(job.get("target_config", "{{}}") or "{{}}")
BRONZE_CATALOG = target_config.get("bronze_catalog", "")
SILVER_CATALOG = target_config.get("silver_catalog", "")
TGT_SCHEMA     = target_config.get("target_schema", "")

# ─── Auto-derive silver_catalog if missing/duplicate (medallion separation) ───
def _derive_silver_catalog(bronze_cat: str) -> str:
    if not bronze_cat:
        return "silver"
    low = bronze_cat.lower()
    if "bronze" in low:
        return bronze_cat.replace("bronze", "silver").replace("BRONZE", "SILVER").replace("Bronze", "Silver")
    return "silver"

if not SILVER_CATALOG or SILVER_CATALOG == BRONZE_CATALOG:
    SILVER_CATALOG = _derive_silver_catalog(BRONZE_CATALOG)
    print(f"⚠️  silver_catalog auto-derived as '{{SILVER_CATALOG}}' to keep silver SEPARATE from bronze.")
try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS `{{SILVER_CATALOG}}`")
    if TGT_SCHEMA:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{{SILVER_CATALOG}}`.`{{TGT_SCHEMA}}`")
except Exception as _ce:
    print(f"⚠️  Could not auto-create silver catalog/schema: {{_ce}}")

MULTI_CATALOG  = bool(BRONZE_CATALOG and SILVER_CATALOG and TGT_SCHEMA and BRONZE_CATALOG != SILVER_CATALOG)

if MULTI_CATALOG:
    # Bronze and Silver are genuinely separate catalogs here, so there's no
    # object-name collision risk from dropping the layer prefix -- just a
    # plain, lowercased table name (Unity Catalog is case-insensitive for
    # identifiers but stores/displays whatever case you give it; lowercase
    # keeps every migrated table's name predictable regardless of the
    # source system's own casing convention).
    _TABLE_NAME_LC = TABLE_NAME.lower()
    bronze_table = f"`{{BRONZE_CATALOG}}`.`{{TGT_SCHEMA}}`.`{{_TABLE_NAME_LC}}`"
    silver_table = f"`{{SILVER_CATALOG}}`.`{{TGT_SCHEMA}}`.`{{_TABLE_NAME_LC}}`"
    # DQ metrics are centralized in the metadata catalog's `dataquality` schema
    # (same place Create MetadataFlow provisions dq_metrics), NOT the per-table
    # target catalog -- so the Data Quality page has one durable source.
    DQ_CATALOG   = CATALOG
    DQ_SCHEMA    = "dataquality"
    print(f"✅ Multi-catalog medallion: {{BRONZE_CATALOG}}.{{TGT_SCHEMA}} → {{SILVER_CATALOG}}.{{TGT_SCHEMA}} (no prefix)")
else:
    _fallback_cat = target_config.get("catalog", "")
    _meta_cat = target_config.get("metadata_catalog", CATALOG)
    if _fallback_cat and _fallback_cat != _meta_cat and _fallback_cat != CATALOG:
        TARGET_CATALOG = _fallback_cat
    elif SILVER_CATALOG:
        TARGET_CATALOG = SILVER_CATALOG
    elif BRONZE_CATALOG:
        TARGET_CATALOG = BRONZE_CATALOG
    else:
        TARGET_CATALOG = CATALOG
        print(f"⚠️ WARNING: No silver/bronze_catalog — falling back to metadata catalog {{CATALOG}}")
    _fallback_sch = target_config.get("schema", "")
    _meta_sch = target_config.get("metadata_schema", SCHEMA)
    if _fallback_sch and _fallback_sch != _meta_sch and _fallback_sch != SCHEMA:
        TARGET_SCHEMA = _fallback_sch
    elif TGT_SCHEMA:
        TARGET_SCHEMA = TGT_SCHEMA
    else:
        TARGET_SCHEMA = SCHEMA
    # Bronze and Silver share the SAME catalog.schema in this fallback (no
    # separate silver_catalog configured) -- the bronze_/silver_ prefix stays
    # here specifically because it's the only thing preventing Silver from
    # being written to the exact same table Bronze just used. Table name
    # itself is still lowercased.
    _TABLE_NAME_LC = TABLE_NAME.lower()
    bronze_table = f"`{{TARGET_CATALOG}}`.`{{TARGET_SCHEMA}}`.`bronze_{{_TABLE_NAME_LC}}`"
    silver_table = f"`{{TARGET_CATALOG}}`.`{{TARGET_SCHEMA}}`.`silver_{{_TABLE_NAME_LC}}`"
    # DQ metrics centralized in the metadata catalog's `dataquality` schema.
    DQ_CATALOG   = CATALOG
    DQ_SCHEMA    = "dataquality"

print(f"📋 Job: {{job['job_name']}}")
print(f"📋 Bronze: {{bronze_table}}")
print(f"📋 Silver: {{silver_table}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📂 Read from Bronze

# COMMAND ----------

PRIMARY_KEYS = _job_primary_keys(job)
WM_COL       = job.get("watermark_column") or ""
print(f"🔑 Primary key(s): {{PRIMARY_KEYS or '(none — exact-duplicate rows collapse)'}}")

try:
    df = spark.read.table(bronze_table)
    # Bronze keeps every incremental batch (append-only history). An
    # incremental Silver run only processes the batch just loaded and MERGEs
    # it below -- re-reading all of Bronze and appending it was what
    # duplicated Silver on every run. A full load overwrote Bronze with one
    # snapshot, so it reads (and replaces Silver with) that snapshot.
    if LOAD_TYPE != "full" and "__batch_id" in df.columns:
        _latest_batch = df.agg(F.max("__batch_id")).collect()[0][0]
        if _latest_batch is not None:
            df = df.filter(F.col("__batch_id") == _latest_batch)
            print(f"🔄 Incremental: processing Bronze batch {{_latest_batch}}")
    initial_count = df.count()
    print(f"📊 Bronze rows: {{initial_count:,}}")
except Exception as e:
    try:
        spark.sql(f"""
            INSERT INTO {{run_log_tbl}} (run_id, status, error_message, completed_at, logged_at)
            VALUES ('{{RUN_ID}}', 'failed', '{{_sql_esc(e)}}', current_timestamp(), current_timestamp())
        """)
    except Exception:
        pass
    _fail_task(json.dumps({{"status": "FAILED", "error": (lambda _m: _m[_m.rfind("Caused by:"):] if "Caused by:" in _m else _m)(str(e))[:2000]}}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🧹 Data Quality Checks

# COMMAND ----------

# Create restore point
restore_version = None
try:
    history = spark.sql(f"DESCRIBE HISTORY {{silver_table}} LIMIT 1").collect()
    if history:
        restore_version = history[0]["version"]
        print(f"📌 Restore point: v{{restore_version}}")
except Exception:
    print("📌 No existing silver table — first load")

# ── DQ-01: Filter quarantined rows ──────────────────────────────────
quarantined_count = df.filter(F.col("__is_quarantined") == True).count()
df_clean = df.filter(F.col("__is_quarantined") == False)
print(f"🚮 DQ-01 Quarantine filter: {{quarantined_count}} quarantined rows excluded")

# ── DQ-02: Remove all-null rows ─────────────────────────────────────
audit_cols = [c for c in df_clean.columns if c.startswith("__")]
data_cols  = [c for c in df_clean.columns if c not in audit_cols]

if data_cols:
    null_check = [F.col(c).isNull() for c in data_cols]
    all_null   = null_check[0]
    for nc in null_check[1:]:
        all_null = all_null & nc
    rejected_nulls = df_clean.filter(all_null).count()
    df_clean = df_clean.filter(~all_null)
    print(f"🚮 DQ-02 Null-key removal: {{rejected_nulls}} all-null rows dropped")
else:
    rejected_nulls = 0

# ── DQ-03: Per-column null percentage check ─────────────────────────
high_null_cols = []
total_for_null = df_clean.count()
if total_for_null > 0 and data_cols:
    null_counts = df_clean.select(
        *[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in data_cols]
    ).collect()[0].asDict()
    for col_name, cnt in null_counts.items():
        pct = (cnt / total_for_null) * 100 if cnt else 0
        if pct > 80:
            high_null_cols.append(f"{{col_name}}({{pct:.0f}}%)")
    if high_null_cols:
        print(f"⚠️ DQ-03 High null columns (>80%): {{', '.join(high_null_cols)}}")
    else:
        print(f"✅ DQ-03 No columns exceed 80% null threshold")

# ── DQ-04: Deduplication ────────────────────────────────────────────
before_dedup = df_clean.count()
# Latest version per primary key (exact duplicates when no key) -- the same
# current-state rule SDP Silver and Reconciliation use.
df_clean = _current_state(df_clean, PRIMARY_KEYS, WM_COL)
after_dedup = df_clean.count()
dupes_removed = before_dedup - after_dedup
print(f"🔄 DQ-04 Deduplication: {{dupes_removed}} duplicates removed")

# ── DQ-05: Trim string columns (whitespace normalization) ──────────
string_cols = [f.name for f in df_clean.schema.fields if str(f.dataType) == "StringType"]
for sc in string_cols:
    df_clean = df_clean.withColumn(sc, F.trim(F.col(sc)))
print(f"✅ DQ-05 String trimming: {{len(string_cols)}} columns normalized")

# ── DQ-06: Empty string → NULL normalization ────────────────────────
for sc in string_cols:
    df_clean = df_clean.withColumn(sc, F.when(F.col(sc) == "", None).otherwise(F.col(sc)))
print(f"✅ DQ-06 Empty-to-NULL: {{len(string_cols)}} string columns normalized")

# ── DQ-05/06 verification: confirm no un-normalized strings remain ──
trim_dirty_after = 0
empty_after = 0
if string_cols:
    _agg_exprs = []
    for _i, _sc in enumerate(string_cols):
        _agg_exprs.append(F.sum(F.when(F.trim(F.col(_sc)) != F.col(_sc), 1).otherwise(0)).alias(f"_t{{_i}}"))
        _agg_exprs.append(F.sum(F.when(F.col(_sc) == "", 1).otherwise(0)).alias(f"_e{{_i}}"))
    _row = df_clean.agg(*_agg_exprs).collect()[0].asDict()
    trim_dirty_after = sum(int(v or 0) for k, v in _row.items() if k.startswith("_t"))
    empty_after = sum(int(v or 0) for k, v in _row.items() if k.startswith("_e"))
if trim_dirty_after == 0 and empty_after == 0:
    print(f"✅ DQ-05/06 verified: no un-normalized strings remain")
else:
    print(f"⚠️ DQ-05/06 verification: {{trim_dirty_after}} untrimmed / {{empty_after}} empty cells remain")

# ── DQ-07: Row count anomaly detection ──────────────────────────────
row_anomaly = False
try:
    prev = spark.sql(f"SELECT MAX(output_rows) AS prev_rows FROM `{{DQ_CATALOG}}`.`{{DQ_SCHEMA}}`.dq_metrics WHERE table_name = '{{FULL_TABLE}}' AND layer = 'silver'").collect()[0]["prev_rows"]
    if prev and prev > 0:
        pct_change = abs(after_dedup - prev) / prev * 100
        if pct_change > 50:
            row_anomaly = True
            print(f"⚠️ DQ-07 Row count anomaly: {{pct_change:.0f}}% change vs previous ({{prev:,}} → {{after_dedup:,}})")
        else:
            print(f"✅ DQ-07 Row count change: {{pct_change:.1f}}% (within threshold)")
except Exception:
    print("ℹ️ DQ-07 No previous run — skipping anomaly detection")

# ── Compute DQ status per row ───────────────────────────────────────
if data_cols:
    _any_null = F.col(data_cols[0]).isNull()
    for dc in data_cols[1:]:
        _any_null = _any_null | F.col(dc).isNull()
    dq_status_expr = F.when(_any_null, F.lit("warn")).otherwise(F.lit("passed"))
else:
    dq_status_expr = F.lit("passed")

# Add silver audit columns
df_silver = (df_clean
    .withColumn("__silver_ts", F.current_timestamp())
    .withColumn("__silver_version", F.lit(datetime.now().strftime("%Y%m%d_%H%M%S")))
    .withColumn("__dq_status", dq_status_expr)
    .withColumn("__job_id", F.lit(JOB_ID))
    .withColumn("__run_id", F.lit(RUN_ID))
)

final_count = df_silver.count()
warn_count  = df_silver.filter(F.col("__dq_status") == "warn").count()
total_rejected = initial_count - final_count

# DQ score calculation
checks_passed = sum([1 for c in [
    quarantined_count == 0,
    rejected_nulls == 0,
    len(high_null_cols) == 0,
    dupes_removed == 0,
    trim_dirty_after == 0,   # verified — no untrimmed strings remain
    empty_after == 0,        # verified — no empty strings remain
    not row_anomaly,
] if c])
checks_total = 7
dq_score = round(checks_passed / checks_total * 100, 1)

print(f"\\n📊 Silver DQ Summary:")
print(f"   Input:          {{initial_count:,}}")
print(f"   Output:         {{final_count:,}}")
print(f"   Rejected:       {{total_rejected:,}} (quarantined={{quarantined_count}}, nulls={{rejected_nulls}}, dupes={{dupes_removed}})")
print(f"   Warn rows:      {{warn_count:,}} (partial nulls)")
print(f"   High-null cols: {{len(high_null_cols)}}")
print(f"   Row anomaly:    {{'Yes' if row_anomaly else 'No'}}")
print(f"   DQ Score:       {{dq_score}}% ({{checks_passed}}/{{checks_total}} checks passed)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 💾 Write to Silver Delta

# COMMAND ----------

try:
    if LOAD_TYPE == "full" or not spark.catalog.tableExists(silver_table.replace("`", "")):
        # Full load = truncate + reload: Silver becomes exactly this snapshot.
        (df_silver.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(silver_table))
        print(f"✅ Full load → {{silver_table}} ({{final_count:,}} rows)")
    else:
        # Incremental = upsert, so re-running a batch never duplicates rows.
        # With a primary key: update the existing row, insert new keys.
        # Without one: insert only rows not already present (null-safe match
        # on every data column).
        _src_view = f"__silver_src_{{_re.sub(r'[^A-Za-z0-9_]', '_', RUN_ID or 'run')}}"
        df_silver.createOrReplaceTempView(_src_view)
        _pk_cols = [c for c in df_silver.columns if c.lower() in {{k.lower() for k in PRIMARY_KEYS}}]
        _on_cols = _pk_cols or [c for c in df_silver.columns if not c.startswith("__")]
        _on = " AND ".join(f"t.`{{c}}` <=> s.`{{c}}`" for c in _on_cols)
        _matched = "WHEN MATCHED THEN UPDATE SET * " if _pk_cols else ""
        spark.sql(f"MERGE WITH SCHEMA EVOLUTION INTO {{silver_table}} AS t USING {{_src_view}} AS s "
                  f"ON {{_on}} {{_matched}}WHEN NOT MATCHED THEN INSERT *")
        print(f"✅ Merge → {{silver_table}} ({{final_count:,}} rows upserted on "
              f"{{'key ' + ', '.join(_pk_cols) if _pk_cols else 'all data columns'}})")

    # Explicit retention: 30 days of history, 7 days of time travel. Idempotent.
    try:
        spark.sql(f"ALTER TABLE {{silver_table}} SET TBLPROPERTIES ("
                  "'delta.logRetentionDuration' = 'interval 30 days', "
                  "'delta.deletedFileRetentionDuration' = 'interval 7 days')")
    except Exception as _ret_e:
        print(f"⚠️ Could not set retention properties on {{silver_table}}: {{_ret_e}}")
except Exception as e:
    if restore_version is not None:
        try:
            spark.sql(f"RESTORE TABLE {{silver_table}} TO VERSION AS OF {{restore_version}}")
            print(f"🔄 Restored to v{{restore_version}}")
        except Exception as restore_e:
            # Never hide a failed rollback: the table may now hold partial
            # data, so say so in the output and in the recorded error.
            print(f"❌ RESTORE of {{silver_table}} to v{{restore_version}} FAILED: {{restore_e}} -- table may contain partial data")
            e = RuntimeError(f"{{e}} | ROLLBACK FAILED (RESTORE to v{{restore_version}}): {{restore_e}}")
    try:
        spark.sql(f"""
            INSERT INTO {{run_log_tbl}} (run_id, status, error_message, completed_at, logged_at)
            VALUES ('{{RUN_ID}}', 'failed', '{{_sql_esc(e)}}', current_timestamp(), current_timestamp())
        """)
    except Exception:
        pass
    _fail_task(json.dumps({{"status": "FAILED", "error": (lambda _m: _m[_m.rfind("Caused by:"):] if "Caused by:" in _m else _m)(str(e))[:2000]}}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 💾 Update Metadata

# COMMAND ----------

# Save DQ metrics
try:
    dq_table = f"`{{DQ_CATALOG}}`.`{{DQ_SCHEMA}}`.dq_metrics"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{{DQ_CATALOG}}`.`{{DQ_SCHEMA}}`")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {{dq_table}} (
            run_id STRING, job_id STRING, table_name STRING, layer STRING,
            input_rows BIGINT, output_rows BIGINT, rejected_rows BIGINT,
            null_rows BIGINT, dupe_rows BIGINT, quarantined_rows BIGINT,
            schema_drift BOOLEAN, dq_checks_passed INT, dq_checks_total INT,
            dq_score DOUBLE, checked_at TIMESTAMP
        ) USING DELTA
    """)
    spark.sql(f"""
        INSERT INTO {{dq_table}} VALUES (
            '{{RUN_ID}}', '{{JOB_ID}}', '{{FULL_TABLE}}', 'silver',
            {{initial_count}}, {{final_count}}, {{total_rejected}},
            {{rejected_nulls}}, {{dupes_removed}}, {{quarantined_count}},
            false, {{checks_passed}}, {{checks_total}},
            {{dq_score}}, current_timestamp()
        )
    """)
except Exception as e:
    print(f"⚠️ DQ metrics save failed: {{e}}")

# Update run history
try:
    spark.sql(f"""
        INSERT INTO {{run_log_tbl}} (run_id, status, rows_processed, completed_at, duration_sec, logged_at)
        SELECT '{{RUN_ID}}', 'success', {{final_count}}, current_timestamp(),
               unix_timestamp(current_timestamp()) - unix_timestamp((SELECT started_at FROM {{run_tbl}} WHERE run_id = '{{RUN_ID}}')),
               current_timestamp()
    """)
except Exception as e:
    print(f"⚠️ Run history update failed: {{e}}")

# wf_job_metadata is never updated from a run (insert-only): this run's
# outcome is the row just appended to wf_run_history_log. Parallel table
# jobs therefore never write to the same metadata table rows.

# COMMAND ----------

exit_payload = json.dumps({{
    "status": "COMPLETED", "job_id": JOB_ID, "run_id": RUN_ID,
    "table": FULL_TABLE, "rows": final_count,
    "rejected": total_rejected, "silver_table": silver_table,
}})
print(f"\\n✅ SILVER COMPLETE — {{FULL_TABLE}} — {{final_count:,}} rows ({{total_rejected}} rejected)")
dbutils.notebook.exit(exit_payload)
'''


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  4. METADATA-DRIVEN ORCHESTRATOR
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _gen_orchestrator(catalog, schema, landing_path, workspace_path, ts):
    return f'''# Databricks notebook source
# MAGIC %md
# MAGIC # 🎯 Metadata-Driven Orchestrator
# MAGIC **Generated:** {ts}
# MAGIC
# MAGIC Reads pipeline metadata from Delta tables and chains:
# MAGIC   Extract → Bronze → Reconciliation → Silver for each pipeline group.
# MAGIC   Then logs all execution details to the Logging catalog.
# MAGIC
# MAGIC Can run a **single pipeline group** or **all groups**.
# MAGIC
# MAGIC Every stage runs as its **own Databricks job run** (isolated serverless
# MAGIC compute, visible in the Jobs UI) — not in-process in this notebook.
# MAGIC ---

# COMMAND ----------

# MAGIC %run ./_Meta_CommonFunctions

# COMMAND ----------

dbutils.widgets.text("group_id", "", "Pipeline Group ID (blank = run all)")
dbutils.widgets.text("load_type", "", "Load Type Override (full/incremental, blank = use metadata)")
dbutils.widgets.text("password_b64", "", "Source DB Password (base64)")
dbutils.widgets.text("catalog", "{catalog}", "Metadata Catalog")
dbutils.widgets.text("schema", "{schema}", "Metadata Schema")
dbutils.widgets.text("landing_path", "{landing_path}", "Landing Base Path")
dbutils.widgets.text("workspace_path", "{workspace_path}", "Notebook Workspace Path")
dbutils.widgets.text("child_jobs", "", "Stage Job IDs (JSON, set by the app)")

_init_child_runner(dbutils.widgets.get("child_jobs").strip())

GROUP_ID       = dbutils.widgets.get("group_id").strip()
LOAD_OVERRIDE  = dbutils.widgets.get("load_type").strip()
PASSWORD_B64   = dbutils.widgets.get("password_b64").strip()
CATALOG        = dbutils.widgets.get("catalog").strip()
SCHEMA         = dbutils.widgets.get("schema").strip()
LANDING_PATH   = dbutils.widgets.get("landing_path").strip()
WORKSPACE_PATH = dbutils.widgets.get("workspace_path").strip()
try:
    _NB_PATH = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
except Exception:
    _NB_PATH = "<path unavailable>"
print(f"📓 Orchestrator notebook: {{_NB_PATH}}")
print(f"📁 Workspace path (sub-notebooks resolve from here): {{WORKSPACE_PATH}}")

# COMMAND ----------

import json, uuid
from datetime import datetime

job_tbl     = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata"
run_tbl     = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_run_history"      # READ from this (the latest-per-run_id view)
run_log_tbl = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_run_history_log"  # WRITE to this (append-only)
pipe_tbl    = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_pipeline_metadata"

# Get pipeline groups
if GROUP_ID:
    groups_df = spark.sql(f"SELECT * FROM {{pipe_tbl}} WHERE group_id = '{{GROUP_ID}}'")
else:
    groups_df = spark.sql(f"SELECT * FROM {{pipe_tbl}}")

groups = [r.asDict() for r in groups_df.collect()]
print(f"📋 Pipeline groups to run: {{len(groups)}}")
for g in groups:
    print(f"   • {{g['full_table']}} ({{g.get('load_type','full')}})")
if not groups:
    raise RuntimeError(
        f"No pipeline group found in {{pipe_tbl}}"
        + (f" for group_id {{GROUP_ID}}" if GROUP_ID else "")
        + " — nothing to run. The pipeline is missing from the Databricks metadata tables. "
        "Re-create the pipeline in Migration Studio and run it again."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🚀 Execute Pipelines

# COMMAND ----------

stage_notebook = {{
    "extract":           f"{{WORKSPACE_PATH}}/01_Meta_Extract",
    "landing_to_bronze": f"{{WORKSPACE_PATH}}/02_Meta_Bronze",
    "bronze_to_silver":  f"{{WORKSPACE_PATH}}/03_Meta_Silver",
    "dlt_bronze_silver": "__STANDARD_CONVERT__",  # Will run bronze then silver
}}

results = []

for group in groups:
    gid = group["group_id"]
    print(f"\\n{{'='*60}}")
    print(f"🔗 Pipeline: {{group['full_table']}}")
    print(f"{{'='*60}}")

    # Get jobs for this group, ordered by job_order
    jobs_df = spark.sql(f"""
        SELECT * FROM {{job_tbl}}
        WHERE group_id = '{{gid}}' AND (enabled = true OR enabled IS NULL)
        ORDER BY job_order ASC
    """)
    jobs = [r.asDict() for r in jobs_df.collect()]
    if not jobs:
        print(f"   ❌ No enabled jobs in {{job_tbl}} for this pipeline group — re-create it in Migration Studio")
        results.append({{"job": group["full_table"], "status": "FAILED",
                        "error": f"No enabled jobs found in metadata for group {{gid}}"}})
        continue

    group_ok = True
    for job in jobs:
        job_id   = job["job_id"]
        stage    = job["stage"]
        nb_path  = stage_notebook.get(stage)
        if not nb_path:
            print(f"   ⚠️ Unknown stage '{{stage}}' — skipping")
            continue

        load_type = LOAD_OVERRIDE if LOAD_OVERRIDE else (job.get("load_type") or "full")

        # Convert DLT stage to standard (Bronze → Silver sequentially)
        if nb_path == "__STANDARD_CONVERT__":
            print(f"   🔄 Converting DLT stage to Standard (Bronze → Silver)")
            for _sub_stage, _sub_nb in [("landing_to_bronze", f"{{WORKSPACE_PATH}}/02_Meta_Bronze"), ("bronze_to_silver", f"{{WORKSPACE_PATH}}/03_Meta_Silver")]:
                _sub_run_id = uuid.uuid4().hex[:12]
                print(f"      ▶ Running: {{_sub_stage}} ({{_sub_nb}})")
                try:
                    _sub_result = _run_child_notebook(_sub_nb, 3600, {{
                        "job_id": job_id, "run_id": _sub_run_id,
                        "load_type": load_type, "password_b64": PASSWORD_B64,
                        "catalog": CATALOG, "schema": SCHEMA, "landing_path": LANDING_PATH,
                    }}, label=job.get("full_table", ""),
                        target=_target_label(job, CATALOG, SCHEMA, "standard") if _sub_stage == "landing_to_bronze" else "")
                    _sub_parsed = json.loads(_sub_result) if _sub_result else {{}}
                    if _sub_parsed.get("status") in ("FAILED", "ERROR"):
                        print(f"      ❌ {{_sub_stage}} failed: {{_sub_parsed.get('error','')}}")
                        group_ok = False
                        break
                    else:
                        print(f"      ✅ {{_sub_stage}} completed: {{_sub_parsed.get('rows', 0)}} rows")
                except Exception as _sub_e:
                    print(f"      ❌ {{_sub_stage}} exception: {{_sub_e}}")
                    group_ok = False
                    break
            results.append({{"group": gid, "table": group["full_table"], "status": "OK" if group_ok else "FAILED"}})
            continue

        run_id = uuid.uuid4().hex[:12]

        # Create run record in metadata
        try:
            spark.sql(f"""
                INSERT INTO {{run_log_tbl}} (run_id, job_id, job_name, stage, full_table,
                    load_type, watermark_column, status, started_at, logged_at)
                VALUES ('{{run_id}}', '{{job_id}}', '{{job["job_name"]}}', '{{stage}}',
                    '{{job["full_table"]}}', '{{load_type}}', '{{job.get("watermark_column","")}}',
                    'running', current_timestamp(), current_timestamp())
            """)
        except Exception as e:
            print(f"   ⚠️ Could not create run record: {{e}}")

        print(f"\\n   ▶ Running: {{job['job_name']}} ({{stage}})")

        try:
            result_json = _run_child_notebook(
                nb_path,
                timeout_seconds=3600,
                arguments={{
                    "job_id":       job_id,
                    "run_id":       run_id,
                    "load_type":    load_type,
                    "password_b64": PASSWORD_B64,
                    "catalog":      CATALOG,
                    "schema":       SCHEMA,
                    "landing_path": LANDING_PATH,
                }},
                label=job.get("full_table", ""),
                target=_target_label(job, CATALOG, SCHEMA, "standard") if stage in ("extract", "landing_to_bronze") else "",
            )
            result = json.loads(result_json) if result_json else {{}}
            status = result.get("status", "UNKNOWN")
            rows   = result.get("rows", 0)
            error  = result.get("error", "")

            if status in ("FAILED", "ERROR"):
                print(f"   ❌ {{job['job_name']}}: {{status}} — {{error}}")
                results.append({{"job": job["job_name"], "status": "FAILED", "rows": rows, "error": error}})
                group_ok = False
                print(f"   ⛔ Stopping pipeline for {{group['full_table']}} due to failure")
                break
            else:
                print(f"   ✅ {{job['job_name']}}: {{status}} ({{rows:,}} rows)")
                results.append({{"job": job["job_name"], "status": status, "rows": rows}})

                # ── Reconciliation after Bronze ──────────────────────────
                if stage == "landing_to_bronze":
                    print(f"\\n   🔍 Running Reconciliation for {{job['job_name']}}…")
                    try:
                        recon_json = _run_child_notebook(
                            f"{{WORKSPACE_PATH}}/04_Meta_Reconciliation",
                            timeout_seconds=1800,
                            arguments={{
                                "job_id":        job_id,
                                "run_id":        run_id,
                                "password_b64":  PASSWORD_B64,
                                "catalog":       CATALOG,
                                "schema":        SCHEMA,
                                "landing_path":  LANDING_PATH,
                            }},
                            label=job.get("full_table", ""),
                            target=_target_label(job, CATALOG, SCHEMA, "standard"),
                        )
                        recon_result = json.loads(recon_json) if recon_json else {{}}
                        r_status = recon_result.get("status", "UNKNOWN")
                        r_checks = recon_result.get("checks", 0)
                        r_passed = recon_result.get("passed", 0)
                        r_failed = recon_result.get("failed", 0)
                        print(f"   🔍 Reconciliation: {{r_status}} — {{r_checks}} checks ({{r_passed}} pass, {{r_failed}} fail)")
                        results.append({{"job": f"Recon_{{job['job_name']}}", "status": r_status, "rows": r_checks}})
                    except Exception as re:
                        print(f"   ⚠️ Reconciliation failed (non-blocking): {{re}}")
                        results.append({{"job": f"Recon_{{job['job_name']}}", "status": "WARN", "rows": 0, "error": str(re)[:200]}})

        except Exception as e:
            print(f"   ❌ {{job['job_name']}} FAILED: {{e}}")
            # Mark failure in run history
            try:
                spark.sql(f"""
                    INSERT INTO {{run_log_tbl}} (run_id, status, error_message, completed_at, logged_at)
                    VALUES ('{{run_id}}', 'failed', '{{_sql_esc(e)}}', current_timestamp(), current_timestamp())
                """)
            except Exception:
                pass
            results.append({{"job": job["job_name"], "status": "FAILED", "error": str(e)}})
            group_ok = False
            print(f"   ⛔ Stopping pipeline for {{group['full_table']}} due to failure")
            break

    # Landing is transit only: once every stage of the group succeeded, Bronze
    # holds the data. A failed group keeps its files for the re-run.
    _extract_job = next((j for j in jobs if j.get("stage") == "extract"), None)
    if group_ok and _extract_job and any(j.get("stage") != "extract" for j in jobs):
        _clear_landing(_extract_job, LANDING_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Orchestration Summary

# COMMAND ----------

if results and all(str(r.get("error", "")).startswith("No enabled jobs found") for r in results):
    raise RuntimeError(
        "No enabled jobs found in the Databricks metadata tables for the selected pipeline group(s) — "
        "nothing ran. Re-create the pipeline(s) in Migration Studio and run again."
    )

succeeded = [r for r in results if r.get("status") in ("COMPLETED", "SUCCESS") and not r.get("job","").startswith("Recon_")]
failed    = [r for r in results if r.get("status") == "FAILED" and not r.get("job","").startswith("Recon_")]
recon_results = [r for r in results if r.get("job","").startswith("Recon_")]
total_rows = sum(r.get("rows", 0) for r in results if not r.get("job","").startswith("Recon_"))

print(f"\\n{{'='*60}}")
print(f"📊 ORCHESTRATION COMPLETE")
print(f"{{'='*60}}")
print(f"  ✅ Succeeded : {{len(succeeded)}} / {{len(succeeded) + len(failed)}}")
print(f"  ❌ Failed    : {{len(failed)}} / {{len(succeeded) + len(failed)}}")
print(f"  📊 Total Rows: {{total_rows:,}}")
if recon_results:
    r_ok = sum(1 for r in recon_results if r.get("status") in ("COMPLETED",))
    r_warn = sum(1 for r in recon_results if r.get("status") not in ("COMPLETED",))
    print(f"  🔍 Recon     : {{r_ok}} pass, {{r_warn}} warn/fail")

if failed:
    print(f"\\n⚠️ Failed jobs:")
    for f_item in failed:
        print(f"   • {{f_item['job']}}: {{f_item.get('error','unknown')}}")

# Build error detail list for visibility
error_details = []
for f_item in failed:
    error_details.append(f"{{f_item['job']}}: {{f_item.get('error','unknown')[:200]}}")

exit_payload = json.dumps({{
    "status":     "COMPLETED" if not failed else "PARTIAL",
    "succeeded":  len(succeeded),
    "failed":     len(failed),
    "total_rows": total_rows,
    "groups":     len(groups),
    "errors":     error_details,
}})

# Any failed stage must show FAILED in the Jobs UI; the result JSON rides along.
if failed:
    _brief = json.dumps({{"status": "PARTIAL", "succeeded": len(succeeded), "failed": len(failed)}})
    raise RuntimeError(
        f"Pipeline run PARTIAL: {{len(failed)}} of {{len(succeeded) + len(failed)}} job(s) failed. Failed: "
        + "; ".join(error_details[:3]) + f" MIGRATION_STUDIO_RESULT={{_brief}}")

dbutils.notebook.exit(exit_payload)
'''


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  4b. AGGREGATE RECONCILIATION NOTEBOOK  (Source vs Bronze)
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _gen_reconciliation(catalog, schema, landing_path, ts):
    # Reconciliation results always live in a fixed `reconciliation` schema
    # under the metadata catalog (the same catalog CATALOG/`catalog` already
    # points at) -- previously its own dedicated, user-configurable
    # catalog+schema for this single table. One table doesn't need its own
    # catalog, so this is no longer configurable from Settings; table name
    # is lowercase, matching bronze/silver naming elsewhere.
    return f'''# Databricks notebook source
# MAGIC %md
# MAGIC # 🔍 Aggregate Reconciliation — Source vs Bronze
# MAGIC **Generated:** {ts}
# MAGIC
# MAGIC This notebook performs aggregate reconciliation between the **source database**
# MAGIC and the **Bronze Delta table** for the current pipeline execution.
# MAGIC
# MAGIC **What it does:**
# MAGIC 1. Identifies all numeric columns (int, bigint, float, decimal, numeric, smallint, tinyint, real, money)
# MAGIC 2. Computes SUM for each numeric column from **Source** (native Snowflake / SQL Server connector) and **Bronze** (Delta)
# MAGIC 3. Compares row counts
# MAGIC 4. Saves per-column results to `{{CATALOG}}.reconciliation.reconcilationdetails`
# MAGIC 5. Each execution creates a unique `recon_run_id` — no duplicates, full audit trail
# MAGIC ---

# COMMAND ----------

# MAGIC %run ./_Meta_CommonFunctions

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📋 Widget Configuration

# COMMAND ----------

dbutils.widgets.text("job_id", "", "Job ID")
dbutils.widgets.text("run_id", "", "Run ID")
dbutils.widgets.text("password_b64", "", "Source DB Password (base64)")
dbutils.widgets.text("catalog", "{catalog}", "Metadata Catalog")
dbutils.widgets.text("schema", "{schema}", "Metadata Schema")
dbutils.widgets.text("landing_path", "{landing_path}", "Landing Base Path")
dbutils.widgets.text("bronze_catalog", "", "Bronze Catalog (override)")
dbutils.widgets.text("target_schema", "", "Bronze/Silver Schema (override)")
dbutils.widgets.text("pipeline_mode", "", "Pipeline Mode (dlt|standard)")

import base64, json, uuid
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, TimestampType

JOB_ID       = dbutils.widgets.get("job_id").strip()
RUN_ID       = dbutils.widgets.get("run_id").strip()
_PWD_B64     = dbutils.widgets.get("password_b64").strip()
PASSWORD     = base64.b64decode(_PWD_B64.encode("ascii")).decode("utf-8") if _PWD_B64 else ""
CATALOG      = dbutils.widgets.get("catalog").strip()
SCHEMA       = dbutils.widgets.get("schema").strip()
LANDING_PATH = dbutils.widgets.get("landing_path").strip()
RECON_CATALOG= CATALOG
RECON_SCHEMA = "reconciliation"
RECON_TABLE  = "reconcilationdetails"

RECON_RUN_ID = uuid.uuid4().hex[:12]
try:
    _NB_PATH = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
except Exception:
    _NB_PATH = "<path unavailable>"
print(f"📓 Reconciliation notebook: {{_NB_PATH}}")

print(f"🔍 Reconciliation for Job: {{JOB_ID}}, Run: {{RUN_ID}}")
print(f"📦 Results → {{RECON_CATALOG}}.{{RECON_SCHEMA}}.{{RECON_TABLE}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## � Ensure Reconciliation Table Exists

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{{RECON_CATALOG}}`.`{{RECON_SCHEMA}}`")

recon_full_table = f"`{{RECON_CATALOG}}`.`{{RECON_SCHEMA}}`.`{{RECON_TABLE}}`"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {{recon_full_table}} (
        recon_run_id    STRING NOT NULL,
        pipeline_run_id STRING NOT NULL,
        job_id          STRING NOT NULL,
        source_table    STRING NOT NULL,
        bronze_table    STRING NOT NULL,
        column_name     STRING NOT NULL,
        data_type       STRING,
        source_value    DOUBLE,
        bronze_value    DOUBLE,
        variance        DOUBLE,
        variance_pct    DOUBLE,
        status          STRING,
        recon_timestamp TIMESTAMP
    ) USING DELTA
""")
print(f"📦 Table {{recon_full_table}} ready")

recon_schema_def = StructType([
    StructField("recon_run_id",    StringType(),    False),
    StructField("pipeline_run_id", StringType(),    False),
    StructField("job_id",          StringType(),    False),
    StructField("source_table",    StringType(),    False),
    StructField("bronze_table",    StringType(),    False),
    StructField("column_name",     StringType(),    False),
    StructField("data_type",       StringType(),    True),
    StructField("source_value",    DoubleType(),    True),
    StructField("bronze_value",    DoubleType(),    True),
    StructField("variance",        DoubleType(),    True),
    StructField("variance_pct",    DoubleType(),    True),
    StructField("status",          StringType(),    True),
    StructField("recon_timestamp", TimestampType(), True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## �🔍 Read Job Metadata

# COMMAND ----------

job_tbl = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata"
job_df  = spark.sql(f"SELECT * FROM {{job_tbl}} WHERE job_id = '{{JOB_ID}}'")

if job_df.count() == 0:
    dbutils.notebook.exit(json.dumps({{"status": "SKIPPED", "reason": f"Job {{JOB_ID}} not found"}}))

job = job_df.collect()[0].asDict()
TABLE_NAME   = job["table_name"]
TABLE_SCHEMA = job["table_schema"]
FULL_TABLE   = job["full_table"]

source_config = json.loads(job.get("source_config", "{{}}") or "{{}}")
SERVER   = source_config.get("server", "") or source_config.get("account", "")
DATABASE = source_config.get("database", "")

target_config = json.loads(job.get("target_config", "{{}}") or "{{}}")
# Bronze location, first non-empty of: explicit task parameter (set by the
# per-table job from the resolved run params) -> flat target_config keys ->
# target_config.layer_mapping.{{landing,bronze}} (newer pipelines store the
# location only there; missing it made recon fall back to the metadata catalog).
_lm = target_config.get("layer_mapping") or {{}}
_lm_brz = _lm.get("bronze") or {{}}
_lm_lnd = _lm.get("landing") or {{}}
BRONZE_CATALOG = (dbutils.widgets.get("bronze_catalog").strip()
                  or target_config.get("bronze_catalog", "") or _lm_brz.get("catalog", ""))
TGT_SCHEMA     = (dbutils.widgets.get("target_schema").strip()
                  or target_config.get("target_schema", "") or _lm_brz.get("schema", ""))
VOLUMES_CATALOG= target_config.get("volumes_catalog", "") or _lm_lnd.get("catalog", "")
PIPELINE_MODE  = (dbutils.widgets.get("pipeline_mode").strip()
                  or job.get("pipeline_mode") or "standard").lower()

# Mirror Bronze notebook's MULTI_CATALOG logic to resolve the actual bronze table name.
# In multi-catalog medallion mode (volumes + bronze + schema all set), the bronze
# notebook writes the table WITHOUT the legacy "bronze_" prefix.
MULTI_CATALOG = bool(VOLUMES_CATALOG and BRONZE_CATALOG and TGT_SCHEMA)

if PIPELINE_MODE == "dlt" and BRONZE_CATALOG and TGT_SCHEMA:
    # SDP publishes Bronze directly: no bronze_ prefix, lowercase name.
    BRONZE_TABLE = f"`{{BRONZE_CATALOG}}`.`{{TGT_SCHEMA}}`.`{{TABLE_NAME.lower()}}`"
elif MULTI_CATALOG:
    BRONZE_TABLE = f"`{{BRONZE_CATALOG}}`.`{{TGT_SCHEMA}}`.`{{TABLE_NAME}}`"
elif BRONZE_CATALOG and TGT_SCHEMA:
    # bronze_catalog + schema set, but volumes missing → bronze still uses prefix
    BRONZE_TABLE = f"`{{BRONZE_CATALOG}}`.`{{TGT_SCHEMA}}`.`bronze_{{TABLE_NAME}}`"
else:
    _fallback_cat = target_config.get('catalog', '')
    _meta_cat = target_config.get('metadata_catalog', CATALOG)
    if _fallback_cat and _fallback_cat != _meta_cat and _fallback_cat != CATALOG:
        BRONZE_TABLE = f"`{{_fallback_cat}}`.`{{target_config.get('schema', SCHEMA)}}`.`bronze_{{TABLE_NAME}}`"
    elif BRONZE_CATALOG:
        BRONZE_TABLE = f"`{{BRONZE_CATALOG}}`.`{{TGT_SCHEMA or SCHEMA}}`.`bronze_{{TABLE_NAME}}`"
    else:
        BRONZE_TABLE = f"`{{CATALOG}}`.`{{SCHEMA}}`.`bronze_{{TABLE_NAME}}`"
        print(f"⚠️ WARNING: No bronze_catalog — falling back to metadata catalog {{CATALOG}}")

# Defensive fallback: if the resolved table doesn't exist but the prefixed
# (or unprefixed) variant does, use whichever one is actually present.
def _table_exists(fq: str) -> bool:
    try:
        spark.sql(f"DESCRIBE TABLE {{fq}}").limit(1).collect()
        return True
    except Exception:
        return False

if not _table_exists(BRONZE_TABLE):
    _alt_candidates = []
    if BRONZE_CATALOG and TGT_SCHEMA:
        _alt_candidates += [f"`{{BRONZE_CATALOG}}`.`{{TGT_SCHEMA}}`.`{{TABLE_NAME}}`",
                            f"`{{BRONZE_CATALOG}}`.`{{TGT_SCHEMA}}`.`bronze_{{TABLE_NAME}}`"]
    else:
        _alt_candidates.append(f"`{{BRONZE_CATALOG or CATALOG}}`.`{{TGT_SCHEMA or SCHEMA}}`.`{{TABLE_NAME}}`")
    for _alt in _alt_candidates:
        if _table_exists(_alt):
            print(f"⚠️ Bronze table {{BRONZE_TABLE}} not found — using {{_alt}} instead")
            BRONZE_TABLE = _alt
            break

print(f"📋 Source: [{{TABLE_SCHEMA}}].[{{TABLE_NAME}}] on {{SERVER}}/{{DATABASE}}")
print(f"📋 Bronze: {{BRONZE_TABLE}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔌 Source Connection

# COMMAND ----------

# Database sources use the same native, serverless-supported connector as
# Extract (shared via _Meta_CommonFunctions). File sources (SNP Glue / file
# drops, connector "adls") are reconciled against their own files. API and
# Lakeflow Connect sources have nothing to aggregate here and are skipped.
_SRC_TYPE  = source_config.get("source_type", "sqlserver")
_CONNECTOR = source_config.get("connector") or _SRC_TYPE
IS_FILE_SOURCE = (_CONNECTOR == "adls")
if not IS_FILE_SOURCE and _CONNECTOR not in ("snowflake", "sqlserver", "azuresql", "synapse", "oracle", "teradata"):
    print(f"⏭️ Aggregate reconciliation needs a database or file source — {{_SRC_TYPE}} uses '{{_CONNECTOR}}'")
    dbutils.notebook.exit(json.dumps({{"status": "SKIPPED",
                                      "reason": f"Not applicable to {{_SRC_TYPE}} ({{_CONNECTOR}} connector)"}}))

try:
    if IS_FILE_SOURCE:
        _src_files_df = _read_files_with(f"{{SERVER.rstrip('/')}}/{{TABLE_NAME}}",
                                         source_config.get("file_format") or "parquet")
    else:
        _SRC_FORMAT, _SRC_OPTIONS, _qtbl, _qcol = _source_connection(source_config, PASSWORD)
except Exception as e:
    print(f"❌ Source connection failed: {{e}}")
    _fail_task(json.dumps({{"status": "FAILED", "error": (lambda _m: _m[_m.rfind("Caused by:"):] if "Caused by:" in _m else _m)(str(e))[:2000]}}))

def _read_source(sql_query):
    return _read_source_with(_SRC_FORMAT, _SRC_OPTIONS, sql_query=sql_query)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Identify Numeric Columns from Source

# COMMAND ----------

try:
    if IS_FILE_SOURCE:
        from pyspark.sql.types import NumericType
        numeric_cols = [(f.name, f.dataType.simpleString()) for f in _src_files_df.schema.fields
                        if isinstance(f.dataType, NumericType)]
    else:
        # INFORMATION_SCHEMA.COLUMNS on SQL Server / Snowflake (only the type names
        # differ); Oracle keeps columns in ALL_TAB_COLUMNS, Teradata in DBC.ColumnsV.
        _sch_lit = str(TABLE_SCHEMA).replace("'", "''")
        _tbl_lit = str(TABLE_NAME).replace("'", "''")
        if _CONNECTOR == "oracle":
            col_query = (
                "SELECT COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLUMNS "
                f"WHERE OWNER = '{{_sch_lit}}' AND TABLE_NAME = '{{_tbl_lit}}' "
                "AND DATA_TYPE IN ('NUMBER','FLOAT','BINARY_FLOAT','BINARY_DOUBLE','INTEGER') ORDER BY COLUMN_ID"
            )
        elif _CONNECTOR == "teradata":
            col_query = (
                "SELECT TRIM(ColumnName) AS COLUMN_NAME, TRIM(ColumnType) AS DATA_TYPE FROM DBC.ColumnsV "
                f"WHERE DatabaseName = '{{_sch_lit}}' AND TableName = '{{_tbl_lit}}' "
                "AND ColumnType IN ('I','I1','I2','I8','F','D','N')"
            )
        else:
            if _CONNECTOR == "snowflake":
                numeric_types_sql = ("('NUMBER','DECIMAL','NUMERIC','INT','INTEGER','BIGINT','SMALLINT','TINYINT',"
                                     "'BYTEINT','FLOAT','FLOAT4','FLOAT8','DOUBLE','DOUBLE PRECISION','REAL')")
            else:
                numeric_types_sql = "('int','bigint','smallint','tinyint','float','real','decimal','numeric','money','smallmoney')"
            col_query = (
                "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
                f"WHERE TABLE_SCHEMA = '{{_sch_lit}}' AND TABLE_NAME = '{{_tbl_lit}}' AND DATA_TYPE IN {{numeric_types_sql}}"
            )
        # by position: connectors differ in how they case returned column names
        numeric_cols = [(r[0], r[1]) for r in _read_source(col_query).collect()]
    print(f"🔢 Found {{len(numeric_cols)}} numeric columns:")
    for cn, ct in numeric_cols:
        print(f"   • {{cn}} ({{ct}})")
except Exception as e:
    print(f"❌ Failed to read column metadata: {{e}}")
    _fail_task(json.dumps({{"status": "FAILED", "error": (lambda _m: _m[_m.rfind("Caused by:"):] if "Caused by:" in _m else _m)(str(e))[:2000]}}))

if not numeric_cols:
    print("⚠️ No numeric columns found — reconciliation skipped")
    dbutils.notebook.exit(json.dumps({{"status": "SKIPPED", "reason": "No numeric columns"}}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Compute Source Aggregates

# COMMAND ----------

try:
    if IS_FILE_SOURCE:
        _src_vals = list(_src_files_df.agg(
            F.count("*"), *[F.sum(F.col(f"`{{cn}}`").cast("double")) for cn, _ in numeric_cols]).collect()[0])
    else:
        # One query: COUNT(*) plus SUM of each numeric column, in numeric_cols order.
        agg_exprs = [f"COUNT(*) AS {{_qcol('__row_count')}}"]
        for cn, _ in numeric_cols:
            # short positional alias: Oracle before 12.2 caps identifiers at 30 characters
            agg_exprs.append(f"SUM(CAST({{_qcol(cn)}} AS FLOAT)) AS {{_qcol('s' + str(len(agg_exprs)))}}")
        src_query = f"SELECT {{', '.join(agg_exprs)}} FROM {{_qtbl(TABLE_SCHEMA, TABLE_NAME)}}"
        # Read by position, not alias: connectors differ in how they case
        # returned column names (Snowflake returned no "__row_count" column).
        _src_vals = list(_read_source(src_query).collect()[0])
    src_count = int(_src_vals[0] or 0)
    src_sums = {{cn: _src_vals[i + 1] for i, (cn, _) in enumerate(numeric_cols)}}
    print(f"📊 Source row count: {{src_count:,}}")
except Exception as e:
    print(f"❌ Failed to compute source aggregates: {{e}}")
    _fail_task(json.dumps({{"status": "FAILED", "error": (lambda _m: _m[_m.rfind("Caused by:"):] if "Caused by:" in _m else _m)(str(e))[:2000]}}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Compute Bronze Aggregates (Delta)

# COMMAND ----------

try:
    # Compare the source with Bronze's CURRENT state (latest full snapshot
    # onward, newest row per key), not its full batch history -- otherwise an
    # updated row loaded twice by incremental runs would count twice.
    brz_df = _current_state(spark.table(BRONZE_TABLE), _job_primary_keys(job),
                            job.get("watermark_column") or "", dedupe_without_key=False)
    brz_count = brz_df.count()
    print(f"📊 Bronze row count: {{brz_count:,}}")

    # Compute SUM of each numeric column in Bronze
    brz_agg_exprs = [F.count("*").alias("__row_count")]
    for cn, _ in numeric_cols:
        brz_agg_exprs.append(F.sum(F.col(f"`{{cn}}`").cast("double")).alias(f"sum_{{cn}}"))

    brz_agg_df = brz_df.agg(*brz_agg_exprs)
    brz_row = brz_agg_df.collect()[0]
except Exception as e:
    print(f"❌ Failed to compute Bronze aggregates: {{e}}")
    _fail_task(json.dumps({{"status": "FAILED", "error": (lambda _m: _m[_m.rfind("Caused by:"):] if "Caused by:" in _m else _m)(str(e))[:2000]}}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔍 Compare & Build Reconciliation Results

# COMMAND ----------

recon_ts = datetime.now()
results = []

# Row count reconciliation
count_match = "PASS" if src_count == brz_count else "FAIL"
count_variance = abs(src_count - brz_count)
results.append({{
    "recon_run_id":    RECON_RUN_ID,
    "pipeline_run_id": RUN_ID,
    "job_id":          JOB_ID,
    "source_table":    FULL_TABLE,
    "bronze_table":    BRONZE_TABLE,
    "column_name":     "__ROW_COUNT__",
    "data_type":       "count",
    "source_value":    float(src_count),
    "bronze_value":    float(brz_count),
    "variance":        float(count_variance),
    "variance_pct":    round((count_variance / src_count * 100), 4) if src_count > 0 else 0.0,
    "status":          count_match,
    "recon_timestamp": recon_ts,
}})

# Per-column SUM reconciliation
for cn, ct in numeric_cols:
    src_val = src_sums[cn]
    brz_val = brz_row[f"sum_{{cn}}"]
    s = float(src_val) if src_val is not None else 0.0
    b = float(brz_val) if brz_val is not None else 0.0
    var = abs(s - b)
    pct = round((var / abs(s) * 100), 4) if s != 0.0 else 0.0
    status = "PASS" if var < 0.01 else ("WARN" if pct < 0.01 else "FAIL")

    results.append({{
        "recon_run_id":    RECON_RUN_ID,
        "pipeline_run_id": RUN_ID,
        "job_id":          JOB_ID,
        "source_table":    FULL_TABLE,
        "bronze_table":    BRONZE_TABLE,
        "column_name":     cn,
        "data_type":       ct,
        "source_value":    s,
        "bronze_value":    b,
        "variance":        var,
        "variance_pct":    pct,
        "status":          status,
        "recon_timestamp": recon_ts,
    }})

print(f"\\n📊 Reconciliation results: {{len(results)}} checks")
for r in results:
    icon = "✅" if r["status"] == "PASS" else ("⚠️" if r["status"] == "WARN" else "❌")
    print(f"   {{icon}} {{r['column_name']:<30}} src={{r['source_value']:>15,.2f}}  brz={{r['bronze_value']:>15,.2f}}  var={{r['variance_pct']:.4f}}%  {{r['status']}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 💾 Save to Reconciliation Table

# COMMAND ----------

# Ensure reconciliation catalog, schema, and table exist (already done early — safe to repeat)
recon_df = spark.createDataFrame(results, schema=recon_schema_def)

# Append — each execution creates new rows with unique recon_run_id
recon_df.write.mode("append").option("mergeSchema", "true").saveAsTable(recon_full_table)

total_checks = len(results)
passed  = sum(1 for r in results if r["status"] == "PASS")
warned  = sum(1 for r in results if r["status"] == "WARN")
failed_ = sum(1 for r in results if r["status"] == "FAIL")

print(f"\\n💾 Saved {{total_checks}} reconciliation records to {{recon_full_table}}")
print(f"   ✅ PASS: {{passed}}  ⚠️ WARN: {{warned}}  ❌ FAIL: {{failed_}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Summary

# COMMAND ----------

exit_payload = json.dumps({{
    "status":       "COMPLETED",
    "recon_run_id": RECON_RUN_ID,
    "job_id":       JOB_ID,
    "run_id":       RUN_ID,
    "table":        FULL_TABLE,
    "checks":       total_checks,
    "passed":       passed,
    "warned":       warned,
    "failed":       failed_,
    "recon_table":  recon_full_table,
}})

print(f"\\n✅ RECONCILIATION COMPLETE — {{FULL_TABLE}} — {{total_checks}} checks ({{passed}} pass, {{warned}} warn, {{failed_}} fail)")
dbutils.notebook.exit(exit_payload)
'''


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  5. DLT PIPELINE NOTEBOOK  (Bronze + Silver combined)
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _gen_validate(catalog, schema, ts):
    return f'''# Databricks notebook source
# MAGIC %md
# MAGIC # ✅ Metadata Validation — Duplicate & Ownership Checks
# MAGIC **Generated:** {ts}
# MAGIC
# MAGIC Run standalone (from the UI) or before an orchestrator run. Validates
# MAGIC duplicate pipeline groups, duplicate jobs, and stale SDP pipelines, then
# MAGIC exits with `{{"status": "PASSED"|"FAILED", "issues": [...]}}`.
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📋 Widget Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "{catalog}", "Metadata Catalog")
dbutils.widgets.text("schema", "{schema}", "Metadata Schema")

import json
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA  = dbutils.widgets.get("schema").strip()
try:
    _NB_PATH = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
except Exception:
    _NB_PATH = "<path unavailable>"
print(f"✅ Validation notebook: {{_NB_PATH}}")

job_tbl  = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata"
pipe_tbl = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_pipeline_metadata"
issues = []
findings = []

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1️⃣ Duplicate Pipeline Groups (wf_pipeline_metadata)

# COMMAND ----------

try:
    _rows = spark.sql(f"""
        SELECT full_table, COUNT(DISTINCT group_id) AS n, concat_ws(', ', collect_set(group_id)) AS gids
        FROM {{pipe_tbl}}
        WHERE full_table IS NOT NULL AND lower(coalesce(status,'')) <> 'superseded'
        GROUP BY full_table HAVING COUNT(DISTINCT group_id) > 1
        ORDER BY full_table
    """).collect()
    for _r in _rows:
        findings.append(("wf_pipeline_metadata", _r["full_table"], _r["gids"], "Keep newest group; disable others"))
        issues.append(f"Duplicate groups for {{_r['full_table']}}: {{_r['gids']}}")
    print(f"{{'❌' if _rows else '✅'}} Duplicate pipeline groups: {{len(_rows)}}")
except Exception as e:
    print(f"⚠️ pipeline-group check failed: {{e}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2️⃣ Duplicate Jobs (wf_job_metadata by full_table + stage)

# COMMAND ----------

try:
    _rows = spark.sql(f"""
        SELECT full_table, stage, COUNT(DISTINCT group_id) AS n, concat_ws(', ', collect_set(group_id)) AS gids
        FROM {{job_tbl}}
        WHERE full_table IS NOT NULL AND (enabled = true OR enabled IS NULL)
        GROUP BY full_table, stage HAVING COUNT(DISTINCT group_id) > 1
        ORDER BY full_table, stage
    """).collect()
    for _r in _rows:
        findings.append(("wf_job_metadata", f"{{_r['full_table']}} [{{_r['stage']}}]", _r["gids"], "Disable duplicate-group jobs"))
        issues.append(f"Duplicate {{_r['stage']}} jobs for {{_r['full_table']}}: {{_r['gids']}}")
    print(f"{{'❌' if _rows else '✅'}} Duplicate jobs: {{len(_rows)}}")
except Exception as e:
    print(f"⚠️ job check failed: {{e}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3️⃣ Stale SDP Pipelines (group no longer active)

# COMMAND ----------

try:
    import requests
    ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    try:
        HOST = "https://" + spark.conf.get("spark.databricks.workspaceUrl")
    except Exception:
        HOST = "https://" + ctx.browserHostName().get()
    TOKEN = ctx.apiToken().get()
    _hdrs = {{"Authorization": f"Bearer {{TOKEN}}", "Content-Type": "application/json"}}
    _active = set(r[0] for r in spark.sql(f"SELECT DISTINCT group_id FROM {{pipe_tbl}} WHERE group_id IS NOT NULL AND lower(coalesce(status,'')) <> 'superseded'").collect() if r[0])
    _pipes = []
    for _pat in ("MetadataPipeline_%", "Migration Studio - 02 SDP%"):
        _pl = requests.get(f"{{HOST}}/api/2.0/pipelines", params={{"max_results": 100, "filter": f"name LIKE '{{_pat}}'"}}, headers=_hdrs)
        _pipes += _pl.json().get("statuses", []) if _pl.ok else []
    _stale = []
    for _p in _pipes:
        _pid = _p.get("pipeline_id", "")
        try:
            _pd = requests.get(f"{{HOST}}/api/2.0/pipelines/{{_pid}}", headers=_hdrs).json()
            _gid = _pd.get("spec", {{}}).get("configuration", {{}}).get("pipeline.group_id", "")
            if _gid and _gid not in _active:
                _stale.append((_p.get("name", ""), _pid, _gid))
        except Exception:
            continue
    for _n, _pid, _gid in _stale:
        findings.append(("SDP pipeline", _n, _gid, "Stale (group gone) — safe to delete"))
        issues.append(f"Stale pipeline {{_n}} (group {{_gid}} no longer active)")
    print(f"{{'⚠️' if _stale else '✅'}} Stale SDP pipelines: {{len(_stale)}} of {{len(_pipes)}} metadata SDP pipelines")
except Exception as e:
    print(f"⚠️ pipeline ownership check skipped: {{e}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Summary Report

# COMMAND ----------

_status = "FAILED" if issues else "PASSED"
_rows_html = "".join(f"<tr><td>{{_a}}</td><td>{{_b}}</td><td>{{_c}}</td><td>{{_d}}</td></tr>" for _a, _b, _c, _d in findings) or "<tr><td colspan='4'>No issues found ✅</td></tr>"
_color = "#dc2626" if issues else "#059669"
try:
    displayHTML(f"""
      <div style="font-family:sans-serif;">
        <h2 style="color:{{_color}};">Metadata Validation: {{_status}}</h2>
        <p>{{len(issues)}} issue(s) found.</p>
        <table border="1" cellpadding="6" style="border-collapse:collapse;">
          <tr style="background:#f1f5f9;"><th>Source</th><th>Object</th><th>Group IDs</th><th>Action Needed</th></tr>
          {{_rows_html}}
        </table>
      </div>
    """)
except Exception:
    pass
print(f"\\n{{'='*50}}")
print(f"VALIDATION {{_status}} — {{len(issues)}} issue(s)")
for _i in issues:
    print(f"  ❌ {{_i}}")

dbutils.notebook.exit(json.dumps({{"status": _status, "issues": issues}}))
'''


def _gen_cleanup(catalog, schema, landing_path, ts):
    """Final task of a table's job: Bronze has loaded the landing files, so
    replace them with a zero-row schema file (see _clear_landing)."""
    return f'''# Databricks notebook source
# MAGIC %md
# MAGIC # 🧹 Landing Cleanup
# MAGIC **Generated:** {ts}
# MAGIC
# MAGIC Runs after Bronze has loaded this table: landing is transit only.
# MAGIC ---

# COMMAND ----------

# MAGIC %run ./_Meta_CommonFunctions

# COMMAND ----------

dbutils.widgets.text("job_id", "", "Extract job ID")
dbutils.widgets.text("catalog", "{catalog}", "Metadata Catalog")
dbutils.widgets.text("schema", "{schema}", "Metadata Schema")
dbutils.widgets.text("landing_path", "{landing_path}", "Landing Base Path")

JOB_ID       = dbutils.widgets.get("job_id").strip()
CATALOG      = dbutils.widgets.get("catalog").strip()
SCHEMA       = dbutils.widgets.get("schema").strip()
LANDING_PATH = dbutils.widgets.get("landing_path").strip()

_rows = spark.sql(
    f"SELECT * FROM `{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata WHERE job_id = '{{_sql_esc(JOB_ID)}}'"
).collect()
if not _rows:
    _fail_task({{"stage": "cleanup", "error": f"Job {{JOB_ID}} not found in metadata"}})
_cleaned = _clear_landing(_rows[0].asDict(), LANDING_PATH)
dbutils.notebook.exit(json.dumps({{"status": "COMPLETED" if _cleaned else "SKIPPED", "cleaned": _cleaned}}))
'''


def _gen_sdp_dq_metrics(catalog, schema, ts):
    """SDP table job task: write this table's Bronze/Silver data-quality rows
    (same rows the shared orchestrator's Phase 2b wrote) to dataquality.dq_metrics."""
    return f'''# Databricks notebook source
# MAGIC %md
# MAGIC # 📊 SDP Data-Quality Metrics
# MAGIC **Generated:** {ts}
# MAGIC
# MAGIC Runs after the table's pipeline update: reads expectation results from the
# MAGIC pipeline event log and writes one row per layer to `dataquality.dq_metrics`.
# MAGIC ---

# COMMAND ----------

import json, uuid, requests

dbutils.widgets.text("catalog", "{catalog}", "Metadata Catalog")
dbutils.widgets.text("schema", "{schema}", "Metadata Schema")
dbutils.widgets.text("group_id", "", "Pipeline group")
dbutils.widgets.text("table", "", "Source table")
dbutils.widgets.text("pipeline_id", "", "Table pipeline ID")
dbutils.widgets.text("bronze_catalog", "", "Bronze catalog")
dbutils.widgets.text("silver_catalog", "", "Silver catalog")
dbutils.widgets.text("target_schema", "", "Target schema")
dbutils.widgets.text("run_id", "", "Run ID")

CATALOG     = dbutils.widgets.get("catalog").strip()
GROUP_ID    = dbutils.widgets.get("group_id").strip()
PIPELINE_ID = dbutils.widgets.get("pipeline_id").strip()
BRONZE_CAT  = dbutils.widgets.get("bronze_catalog").strip()
SILVER_CAT  = dbutils.widgets.get("silver_catalog").strip() or BRONZE_CAT
TGT_SCHEMA  = dbutils.widgets.get("target_schema").strip()
RUN_ID      = dbutils.widgets.get("run_id").strip() or uuid.uuid4().hex[:12]
TABLE       = dbutils.widgets.get("table").strip().split(".")[-1]
_tl = TABLE.lower()

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
try:
    HOST = "https://" + spark.conf.get("spark.databricks.workspaceUrl")
except Exception:
    HOST = "https://" + ctx.browserHostName().get()
_hdrs = {{"Authorization": f"Bearer {{ctx.apiToken().get()}}"}}

# COMMAND ----------

_dq_tbl = f"`{{CATALOG}}`.`dataquality`.`dq_metrics`"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{{CATALOG}}`.`dataquality`")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {{_dq_tbl}} (
        run_id STRING, job_id STRING, table_name STRING, layer STRING,
        input_rows BIGINT, output_rows BIGINT, rejected_rows BIGINT,
        null_rows BIGINT, dupe_rows BIGINT, quarantined_rows BIGINT,
        schema_drift BOOLEAN, dq_checks_passed INT, dq_checks_total INT,
        dq_score DOUBLE, checked_at TIMESTAMP
    ) USING DELTA
""")

# Latest completed flow per layer from the pipeline event log (best effort).
_exp_by = {{}}
try:
    _rr = requests.get(f"{{HOST}}/api/2.0/pipelines/{{PIPELINE_ID}}/events",
                       params={{"max_results": 250, "order_by": "timestamp desc"}}, headers=_hdrs, timeout=60)
    for _e in (_rr.json().get("events", []) if _rr.ok else []):
        if _e.get("event_type") != "flow_progress":
            continue
        _fp = (_e.get("details", {{}}) or {{}}).get("flow_progress", {{}}) or {{}}
        if _fp.get("status") != "COMPLETED":
            continue
        _dsn = str((_e.get("origin", {{}}) or {{}}).get("flow_name") or (_e.get("origin", {{}}) or {{}}).get("dataset_name") or "")
        _lyr = "silver" if "silver" in _dsn.lower() else "bronze"
        if _lyr in _exp_by:
            continue
        _dq = _fp.get("data_quality", {{}}) or {{}}
        _exps = _dq.get("expectations", []) or []
        _exp_by[_lyr] = {{
            "passed":  sum(int(x.get("passed_records", 0) or 0) for x in _exps),
            "failed":  sum(int(x.get("failed_records", 0) or 0) for x in _exps),
            "dropped": int(_dq.get("dropped_records", 0) or 0),
            "ctot":    len(_exps),
            "cpass":   sum(1 for x in _exps if int(x.get("failed_records", 0) or 0) == 0),
        }}
except Exception as _ee:
    print(f"ℹ️ Event-log enrichment skipped: {{_ee}}")

_q2 = lambda v: str(v).replace("'", "''")
_bfqn = f"`{{BRONZE_CAT}}`.`{{TGT_SCHEMA}}`.`{{_tl}}`"
_sfqn = (f"`{{SILVER_CAT}}`.`{{TGT_SCHEMA}}`.`{{_tl}}`" if SILVER_CAT != BRONZE_CAT
         else f"`{{BRONZE_CAT}}`.`{{TGT_SCHEMA}}`.`silver_{{_tl}}`")
_written = 0
for _lyr, _fqn in (("bronze", _bfqn), ("silver", _sfqn)):
    try:
        _cnt = int(spark.sql(f"SELECT COUNT(*) AS c FROM {{_fqn}}").first()["c"])
    except Exception:
        continue  # not published
    _ex = _exp_by.get(_lyr, {{}})
    _passed, _failed, _dropped = _ex.get("passed", 0), _ex.get("failed", 0), _ex.get("dropped", 0)
    _score = round(_passed / (_passed + _failed) * 100, 1) if (_passed + _failed) > 0 else 100.0
    spark.sql(f"""
        INSERT INTO {{_dq_tbl}} VALUES (
            '{{_q2(RUN_ID)}}', '{{_q2(GROUP_ID)}}', '{{_q2(_tl)}}', '{{_lyr}}',
            {{_cnt + _dropped}}, {{_cnt}}, {{_dropped}}, 0, 0, {{_dropped}},
            false, {{_ex.get("cpass", 0)}}, {{_ex.get("ctot", 0)}}, {{_score}}, current_timestamp()
        )
    """)
    _written += 1
print(f"📊 Logged {{_written}} data-quality metric row(s) to {{_dq_tbl}}")
dbutils.notebook.exit(json.dumps({{"status": "COMPLETED", "rows": _written}}))
'''


def _gen_execution_log(catalog, schema, ts):
    return f'''# Databricks notebook source
# MAGIC %md
# MAGIC # 📝 Metadata Execution Logging — Record SDP Stage Outcome
# MAGIC **Generated:** {ts}
# MAGIC
# MAGIC Called by the orchestrator AFTER the Spark Declarative Pipeline finishes.
# MAGIC Insert-only: appends one `dlt_bronze_silver` run record per group to
# MAGIC `wf_run_history_log`. `wf_job_metadata` / `wf_pipeline_metadata` are
# MAGIC never updated from a run.
# MAGIC ---

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📋 Widget Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "{catalog}", "Metadata Catalog")
dbutils.widgets.text("schema", "{schema}", "Metadata Schema")
dbutils.widgets.text("results_json", "[]", "Extract results JSON")
dbutils.widgets.text("groups_json", "[]", "Group IDs JSON")
dbutils.widgets.text("orchestrator_status", "COMPLETED", "Orchestrator status")
dbutils.widgets.text("pipeline_id", "", "SDP pipeline_id")
dbutils.widgets.text("dlt_status", "", "SDP dlt_status")

import json, uuid

CATALOG     = dbutils.widgets.get("catalog").strip()
SCHEMA      = dbutils.widgets.get("schema").strip()
ORCH_STATUS = dbutils.widgets.get("orchestrator_status").strip()
PIPELINE_ID = dbutils.widgets.get("pipeline_id").strip()
DLT_STATUS  = dbutils.widgets.get("dlt_status").strip()
try:
    _NB_PATH = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
except Exception:
    _NB_PATH = "<path unavailable>"
print(f"📝 Execution-log notebook: {{_NB_PATH}}")

try:
    RESULTS = json.loads(dbutils.widgets.get("results_json") or "[]")
except Exception:
    RESULTS = []
try:
    GROUPS = [g for g in json.loads(dbutils.widgets.get("groups_json") or "[]") if g]
except Exception:
    GROUPS = []

# SDP stage outcome derived from the pipeline status the orchestrator observed.
_st = "success" if DLT_STATUS == "COMPLETED" else "failed"
_total_rows = sum(int(r.get("rows", 0) or 0) for r in RESULTS if isinstance(r, dict))
print(f"📝 Logging SDP stage: status={{_st}} groups={{len(GROUPS)}} rows={{_total_rows}} pipeline={{PIPELINE_ID}}")

# COMMAND ----------

# MAGIC %run ./_Meta_CommonFunctions

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🗄️ Record Run History

# COMMAND ----------

job_tbl     = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata"
pipe_tbl    = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_pipeline_metadata"
run_log_tbl = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_run_history_log"  # append-only -- wf_run_history itself is a view over this

inserted_runs = 0

if not GROUPS:
    print("⚠️ No group_ids provided — nothing to log")
else:
    _in = ", ".join(_esc(g) for g in GROUPS)

    # Insert-only: one dlt_bronze_silver run record per group's job. The job
    # and pipeline metadata rows are read here, never updated.
    try:
        _err = None if _st == "success" else f"SDP pipeline {{DLT_STATUS}}"
        _jobs = spark.sql(f"""
            SELECT job_id, job_name, full_table, load_type, watermark_column
            FROM {{job_tbl}}
            WHERE stage = 'dlt_bronze_silver' AND group_id IN ({{_in}})
        """).collect()
        for _j in _jobs:
            _rid = uuid.uuid4().hex[:12]
            spark.sql(f"""
                INSERT INTO {{run_log_tbl}}
                (run_id, job_id, job_name, stage, full_table, load_type, watermark_column,
                 status, started_at, completed_at, rows_processed, error_message,
                 dlt_status, dlt_pipeline_id, logged_at)
                VALUES (
                    {{_esc(_rid)}}, {{_esc(_j['job_id'])}}, {{_esc(_j['job_name'])}}, 'dlt_bronze_silver',
                    {{_esc(_j['full_table'])}}, {{_esc(_j['load_type'])}}, {{_esc(_j['watermark_column'])}},
                    {{_esc(_st)}}, current_timestamp(), current_timestamp(), {{_total_rows}},
                    {{_esc(_err)}}, {{_esc(DLT_STATUS)}}, {{_esc(PIPELINE_ID)}}, current_timestamp()
                )
            """)
            inserted_runs += 1
        print(f"  ✅ wf_run_history: inserted {{inserted_runs}} dlt_bronze_silver run record(s)")
    except Exception as e:
        print(f"  ⚠️ wf_run_history insert failed: {{e}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔎 Post-Run Duplicate-Group Check

# COMMAND ----------

_dup_warn = []
try:
    _dups = spark.sql(f"""
        SELECT full_table, COUNT(DISTINCT group_id) AS n
        FROM {{pipe_tbl}}
        WHERE full_table IS NOT NULL AND lower(coalesce(status,'')) <> 'superseded'
        GROUP BY full_table HAVING COUNT(DISTINCT group_id) > 1
    """).collect()
    _dup_warn = [f"{{_d['full_table']}} ({{_d['n']}} groups)" for _d in _dups]
    if _dup_warn:
        print(f"⚠️ Duplicate pipeline groups still present: {{', '.join(_dup_warn)}}")
        print("   Re-run the orchestrator (pre-flight dedup) or 03_Meta_Validate to resolve.")
    else:
        print("✅ No duplicate pipeline groups")
except Exception as e:
    print(f"⚠️ Duplicate check skipped: {{e}}")

# COMMAND ----------

dbutils.notebook.exit(json.dumps({{
    "status":            "COMPLETED",
    "final_status":      _st,
    "inserted_runs":     inserted_runs,
    "duplicate_warnings": _dup_warn,
}}))
'''


def _gen_dlt_pipeline(catalog, schema, landing_path, ts):
    return f'''# Databricks notebook source
# MAGIC %md
# MAGIC # ⚡ Metadata-Driven Spark Declarative Pipeline — Bronze & Silver
# MAGIC **Generated:** {ts}
# MAGIC
# MAGIC Lakeflow Spark Declarative Pipelines pipeline that dynamically discovers tables from
# MAGIC `wf_job_metadata` and creates Bronze + Silver layers with:
# MAGIC - **Auto Loader** (`cloudFiles`) for streaming Bronze ingestion
# MAGIC - **Expectations** for data quality enforcement
# MAGIC - Automatic dependency resolution (Silver reads from Bronze)
# MAGIC - Schema evolution & auto-optimize
# MAGIC
# MAGIC **Configuration** (set in Spark Declarative Pipeline settings):
# MAGIC | Key | Description |
# MAGIC |-----|-------------|
# MAGIC | `pipeline.catalog` | Unity Catalog for metadata tables |
# MAGIC | `pipeline.schema` | Schema for metadata tables |
# MAGIC | `pipeline.landing_path` | Base landing zone path |
# MAGIC | `pipeline.group_id` | Pipeline group filter (blank = all) |
# MAGIC ---

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
import json

# Current-state rule shared with _Meta_CommonFunctions (this pipeline
# notebook cannot %run it): latest full snapshot onward, newest row per key.
{_CURRENT_STATE_SRC}

# ─── Pipeline configuration (injected via Spark Declarative Pipeline settings) ──────
# Note: The Spark Declarative Pipeline spec's catalog/schema controls where tables are created.
# meta_catalog/meta_schema point to where wf_job_metadata lives (may differ).
META_CATALOG = spark.conf.get("pipeline.meta_catalog", "{catalog}")
META_SCHEMA  = spark.conf.get("pipeline.meta_schema", "{schema}")
LANDING_PATH = spark.conf.get("pipeline.landing_path", "{landing_path}")
GROUP_ID     = spark.conf.get("pipeline.group_id", "")
# Direct Publishing Mode (serverless): publish each layer to its OWN catalog
# with clean, un-prefixed, lowercase table names via fully-qualified names.
# Bronze -> BRONZE_CATALOG, Silver -> SILVER_CATALOG. No prefix, no relocation.
BRONZE_CATALOG = spark.conf.get("pipeline.bronze_catalog", "").strip()
SILVER_CATALOG = spark.conf.get("pipeline.silver_catalog", "").strip() or BRONZE_CATALOG
TARGET_SCHEMA  = spark.conf.get("pipeline.target_schema", "").strip() or META_SCHEMA
try:
    _NB_PATH = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
except Exception:
    _NB_PATH = "<path unavailable>"
print(f"📓 SDP pipeline notebook: {{_NB_PATH}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔍 Discover Tables from Job Metadata

# COMMAND ----------

job_tbl = f"`{{META_CATALOG}}`.`{{META_SCHEMA}}`.wf_job_metadata"

# Pipeline REUSE per catalog.schema: this single pipeline owns EVERY enabled
# table that targets its bronze catalog + schema (not just one group), so
# multiple groups sharing a schema no longer spawn competing pipelines that
# fight over table ownership. Dedup by table_name across groups.
_all_rows = [r.asDict() for r in spark.sql(f"""
    SELECT DISTINCT table_name, full_table, target_config, load_type, group_id,
           source_config, watermark_column
    FROM {{job_tbl}}
    WHERE stage IN ('landing_to_bronze', 'bronze_to_silver', 'dlt_bronze_silver')
      AND (enabled = true OR enabled IS NULL)
""").collect()]

def _targets_this_pipeline(_tc_json):
    try:
        _tc = json.loads(_tc_json or "{{}}")
    except Exception:
        return False
    _bc = (_tc.get("bronze_catalog") or "").strip()
    _ts = (_tc.get("target_schema") or "").strip() or META_SCHEMA
    if BRONZE_CATALOG and _bc and _bc != BRONZE_CATALOG:
        return False
    return (not TARGET_SCHEMA) or (_ts == TARGET_SCHEMA)

# "group" scope = one pipeline per table (its own job and compute); the
# shared per-schema pipeline (scope unset) keeps processing every table.
PIPELINE_SCOPE = spark.conf.get("pipeline.scope", "").strip().lower()
_seen = set()
all_dlt_jobs = []
for _j in _all_rows:
    if PIPELINE_SCOPE == "group" and _j.get("group_id") != GROUP_ID:
        continue
    # A group-scoped pipeline was built from its group's own targets, so only
    # the shared per-schema pipeline needs the target match.
    if PIPELINE_SCOPE != "group" and not _targets_this_pipeline(_j.get("target_config")):
        continue
    _tn = (_j.get("table_name") or "").lower()
    if not _tn or _tn in _seen:
        continue
    _seen.add(_tn)
    all_dlt_jobs.append(_j)

# Both bronze and silver use the same job list
bronze_jobs = all_dlt_jobs
silver_jobs = all_dlt_jobs

print(f"⚡ DLT — Bronze tables: {{len(bronze_jobs)}}, Silver tables: {{len(silver_jobs)}}")

if not bronze_jobs:
    print("⚠️ WARNING: No tables found in wf_job_metadata for SDP processing!")
    print(f"   Checked stages: landing_to_bronze, bronze_to_silver, dlt_bronze_silver")
    print(f"   Metadata table: {{job_tbl}}")
    # Show what stages DO exist
    _existing = [r[0] for r in spark.sql(f"SELECT DISTINCT stage FROM {{job_tbl}}").collect()]
    print(f"   Existing stages in metadata: {{_existing}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🥉 Bronze Layer — Auto Loader + Expectations
# MAGIC
# MAGIC Each source table gets a **streaming table** that ingests new Parquet
# MAGIC files via Auto Loader with schema evolution.

# COMMAND ----------

def _make_bronze(job):
    """Factory: register a DLT streaming table for one Bronze source."""
    tbl   = job["table_name"]
    full  = job["full_table"]
    # Always use LANDING_PATH (from pipeline config) — it matches the path
    # used by the extract notebook.  Never construct a per-table Volumes path
    # here because the extract may write to an ABFSS path or a different
    # volume schema (e.g. hr vs dbo).
    src   = f"{{LANDING_PATH}}/{{tbl}}"
    # Clean, un-prefixed, lowercase name published DIRECTLY to the bronze catalog
    # via a fully-qualified name (Direct Publishing Mode). No bronze_/silver_
    # prefix and no post-run relocation.
    bronze_full = f"{{BRONZE_CATALOG}}.{{TARGET_SCHEMA}}.{{tbl.lower()}}"

    # No manual delta.autoOptimize.*/pipelines.autoOptimize.managed properties
    # here -- enable Predictive Optimization on the {{BRONZE_CATALOG}} catalog
    # instead (ALTER CATALOG ... SET PREDICTIVE OPTIMIZATION ENABLED). It
    # supersedes manual auto-optimize, adapts per-table instead of using one
    # fixed setting for every table, and also covers OPTIMIZE/VACUUM/ANALYZE
    # that autoOptimize alone never did.
    @dlt.table(
        name=bronze_full,
        comment=f"Bronze — raw ingestion of {{full}} via Auto Loader",
        table_properties={{
            "quality": "bronze",
            # Landing is cleaned after each successful load, so a full refresh
            # (which clears a streaming table and re-reads its source files)
            # would wipe Bronze. Bronze is the system of record: never reset.
            "pipelines.reset.allowed": "false",
            # Explicit retention (not engine defaults): 90 days of history
            # and 30 days of time travel for audit, RESTORE and VACUUM.
            "delta.logRetentionDuration": "interval 90 days",
            "delta.deletedFileRetentionDuration": "interval 30 days",
        }},
    )
    @dlt.expect_or_drop("dq01_valid_landing_ts",   "__landing_ts IS NOT NULL")
    @dlt.expect("dq02_has_source_system",            "__source_system IS NOT NULL")
    @dlt.expect("dq03_has_batch_id",                 "__batch_id IS NOT NULL")
    @dlt.expect("dq04_fresh_data",                   "__landing_ts >= current_timestamp() - INTERVAL 7 DAYS")
    @dlt.expect("dq05_not_all_null",                 "NOT(__landing_ts IS NULL AND __source_system IS NULL AND __batch_id IS NULL)")
    def _inner():
        return (
            spark.readStream
                .format("cloudFiles")
                .option("cloudFiles.format", "parquet")
                .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
                .load(src)
                .withColumn("__bronze_ts",      F.current_timestamp())
                .withColumn("__source_table",   F.lit(full))
                .withColumn("__is_quarantined", F.lit(False))
        )

if not bronze_jobs:
    print("⚠️ No tables found in wf_job_metadata for Spark Declarative Pipeline.")
    print(f"   Checked stages: landing_to_bronze, bronze_to_silver, dlt_bronze_silver")
    print(f"   Metadata table: {{job_tbl}}")

# Check landing paths before registering tables — skip tables whose
# landing directory does not exist or is empty.  This prevents the
# CF_EMPTY_DIR_FOR_SCHEMA_INFERENCE error that kills the whole pipeline.
# NOTE: dbutils.fs.ls() is BLOCKED inside Spark Declarative Pipelines (PY4J_BLOCKED_API).
# Use spark.read.format("parquet") instead — it is DLT-compatible.
# FIX 4: defensive foreign-ownership guard. Best-effort — if a target table
# already exists and is owned by a DIFFERENT pipeline, skip it instead of
# fighting over ownership. Returns False on ANY uncertainty so it never wrongly
# skips a table that should be built.
try:
    _SELF_PID = spark.conf.get("pipelines.id", "")
except Exception:
    _SELF_PID = ""

def _foreign_owned(_fqn):
    try:
        if not spark.catalog.tableExists(_fqn):
            return False
        _props = {{r[0].strip().lower(): (r[1] or "") for r in spark.sql(f"DESCRIBE EXTENDED {{_fqn}}").collect()}}
        _owner = _props.get("pipelines.pipelineid", "") or _props.get("pipeline id", "")
        return bool(_owner) and _owner != _SELF_PID
    except Exception:
        return False

_bronze_registered = []
for _j in bronze_jobs:
    _btbl = f"{{BRONZE_CATALOG}}.{{TARGET_SCHEMA}}.{{_j['table_name'].lower()}}"
    if _foreign_owned(_btbl):
        print(f"  ⏭️ Skipping bronze {{_j['table_name']}} — {{_btbl}} is owned by another pipeline")
        continue
    _landing = f"{{LANDING_PATH}}/{{_j['table_name']}}"
    try:
        _check = spark.read.format("parquet").load(_landing).limit(1).count()
        # 0 rows + an existing Bronze table = landing was cleaned after a
        # successful load: keep the table defined (active); no new rows to read.
        if _check > 0 or spark.catalog.tableExists(_btbl):
            _make_bronze(_j)
            _bronze_registered.append(_j["table_name"])
            print(f"  ✅ Registered bronze: {{_j['table_name']}}")
        else:
            print(f"  ⏭️ Skipping {{_j['table_name']}}: landing path is empty")
    except Exception as _ls_err:
        _err_msg = str(_ls_err).lower()
        if "path does not exist" in _err_msg or "filenotfoundexception" in _err_msg or "is not a delta table" in _err_msg or "unable to infer schema" in _err_msg:
            print(f"  ⏭️ Skipping {{_j['table_name']}}: landing path not found ({{_landing}})")
        else:
            raise   # surface credential / permission errors

if not _bronze_registered:
    raise ValueError(
        "No tables have data in the landing zone. "
        "Run extracts first to populate landing data before triggering DLT."
    )

print(f"\\n⚡ Registered {{len(_bronze_registered)}}/{{len(bronze_jobs)}} bronze tables")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🥈 Silver Layer — Quality Enforcement & Cleansing
# MAGIC
# MAGIC Each Silver table reads from its Bronze counterpart via `dlt.read()`,
# MAGIC applies deduplication, string trimming, and quality expectations.

# COMMAND ----------

def _make_silver(job):
    """Factory: register a DLT materialized view for one Silver table."""
    tbl         = job["table_name"]
    full        = job["full_table"]
    tcfg        = json.loads(job.get("target_config") or "{{}}")
    b_cat       = tcfg.get("bronze_catalog", "")
    s_cat       = tcfg.get("silver_catalog", "")
    t_sch       = tcfg.get("target_schema", "")
    # Clean, un-prefixed lowercase names. Silver publishes to its OWN catalog
    # (SILVER_CATALOG); when silver and bronze share a catalog we keep a
    # silver_ prefix to avoid a same-name collision, otherwise the name is exact.
    bronze_name = f"{{BRONZE_CATALOG}}.{{TARGET_SCHEMA}}.{{tbl.lower()}}"
    if SILVER_CATALOG and SILVER_CATALOG != BRONZE_CATALOG:
        silver_full = f"{{SILVER_CATALOG}}.{{TARGET_SCHEMA}}.{{tbl.lower()}}"
    else:
        silver_full = f"{{BRONZE_CATALOG}}.{{TARGET_SCHEMA}}.silver_{{tbl.lower()}}"

    # Same reasoning as the Bronze table above -- rely on Predictive
    # Optimization enabled on the {{SILVER_CATALOG}} catalog instead of a
    # fixed manual autoOptimize setting.
    @dlt.table(
        name=silver_full,
        comment=f"Silver — cleansed & validated {{full}}",
        table_properties={{
            "quality": "silver",
            # Explicit retention: 30 days of history, 7 days of time travel.
            "delta.logRetentionDuration": "interval 30 days",
            "delta.deletedFileRetentionDuration": "interval 7 days",
        }},
    )
    @dlt.expect_or_drop("dq01_valid_bronze_ts",    "__bronze_ts IS NOT NULL")
    @dlt.expect("dq02_has_source_table",            "__source_table IS NOT NULL")
    @dlt.expect("dq03_bronze_freshness",            "__bronze_ts >= current_timestamp() - INTERVAL 7 DAYS")
    @dlt.expect("dq04_no_empty_source",             "length(trim(coalesce(__source_table, ''))) > 0")
    def _inner():
        # Within-pipeline dependency: dlt.read resolves the bronze table this
        # same pipeline just built (fully-qualified in Direct Publishing Mode).
        df = dlt.read(bronze_name)

        # Filter quarantined rows before dropping the flag column
        df = df.filter(F.col("__is_quarantined") == False)

        # Trim all string columns (skip audit cols)
        trimmed = df
        for c in df.schema:
            if c.dataType.simpleString() == "string" and not c.name.startswith("__"):
                trimmed = trimmed.withColumn(c.name, F.trim(F.col(c.name)))

        # Real per-row DQ status — warn when any data column is null
        _data_cols = [c.name for c in trimmed.schema if not c.name.startswith("__")]
        if _data_cols:
            _any_null = F.col(_data_cols[0]).isNull()
            for _dc in _data_cols[1:]:
                _any_null = _any_null | F.col(_dc).isNull()
            _dq_status = F.when(_any_null, F.lit("warn")).otherwise(F.lit("passed"))
        else:
            _dq_status = F.lit("passed")

        # Silver = current state, not the Bronze history: rows from the latest
        # full snapshot onward, newest version per primary key (exact duplicate
        # rows when the table has no key). A plain dropDuplicates() here kept
        # every reloaded copy, because each batch's audit columns differ.
        current = _current_state(trimmed, _job_primary_keys(job), job.get("watermark_column") or "")

        return (
            current
                .drop("__is_quarantined")
                .withColumn("__silver_ts",  F.current_timestamp())
                .withColumn("__dq_status",  _dq_status)
        )

# Only create silver tables for tables that have bronze registered
# (i.e. tables that had landing data)
for _j in silver_jobs:
    if _j["table_name"] in _bronze_registered:
        if SILVER_CATALOG and SILVER_CATALOG != BRONZE_CATALOG:
            _stbl = f"{{SILVER_CATALOG}}.{{TARGET_SCHEMA}}.{{_j['table_name'].lower()}}"
        else:
            _stbl = f"{{BRONZE_CATALOG}}.{{TARGET_SCHEMA}}.silver_{{_j['table_name'].lower()}}"
        if _foreign_owned(_stbl):
            print(f"  ⏭️ Skipping silver {{_j['table_name']}} — {{_stbl}} is owned by another pipeline")
            continue
        _make_silver(_j)
    else:
        print(f"  ⏭️ Skipping silver for {{_j['table_name']}}: no bronze table registered")

print(f"⚡ Registered {{len(_bronze_registered)}} silver tables")
'''


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  6. DLT ORCHESTRATOR
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _gen_orchestrator_dlt(catalog, schema, landing_path, workspace_path, ts):
    return f'''# Databricks notebook source
# MAGIC %md
# MAGIC # 🎯 Metadata-Driven SDP Orchestrator
# MAGIC **Generated:** {ts}
# MAGIC
# MAGIC Two-phase execution:
# MAGIC 1. **Extract** — each table runs as its own Databricks job run (isolated serverless compute)
# MAGIC 2. **Spark Declarative Pipeline** — Bronze + Silver via Lakeflow Spark Declarative Pipelines REST API
# MAGIC
# MAGIC The orchestrator auto-creates the Spark Declarative Pipeline on first run,
# MAGIC then triggers pipeline updates for subsequent runs.
# MAGIC ---

# COMMAND ----------

# MAGIC %run ./_Meta_CommonFunctions

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📋 Widget Configuration

# COMMAND ----------

dbutils.widgets.text("group_id", "", "Pipeline Group ID (blank = run all)")
dbutils.widgets.text("load_type", "", "Load Type Override (full/incremental)")
dbutils.widgets.text("password_b64", "", "Source DB Password (base64)")
dbutils.widgets.text("catalog", "{catalog}", "Metadata Catalog")
dbutils.widgets.text("schema", "{schema}", "Metadata Schema")
dbutils.widgets.text("landing_path", "{landing_path}", "Landing Base Path")
dbutils.widgets.text("workspace_path", "{workspace_path}", "Notebook Workspace Path")
dbutils.widgets.text("volumes_catalog", "", "Volumes Catalog (dev_volumes)")
dbutils.widgets.text("bronze_catalog", "", "Bronze Catalog")
dbutils.widgets.text("silver_catalog", "", "Silver Catalog")
dbutils.widgets.text("target_schema", "", "Target Schema (hr)")
dbutils.widgets.text("child_jobs", "", "Stage Job IDs (JSON, set by the app)")

_init_child_runner(dbutils.widgets.get("child_jobs").strip())

GROUP_ID       = dbutils.widgets.get("group_id").strip()
LOAD_OVERRIDE  = dbutils.widgets.get("load_type").strip()
PASSWORD_B64   = dbutils.widgets.get("password_b64").strip()
CATALOG        = dbutils.widgets.get("catalog").strip()
SCHEMA         = dbutils.widgets.get("schema").strip()
LANDING_PATH   = dbutils.widgets.get("landing_path").strip()
WORKSPACE_PATH = dbutils.widgets.get("workspace_path").strip()
_VOLUMES_CAT   = dbutils.widgets.get("volumes_catalog").strip()
_BRONZE_CAT    = dbutils.widgets.get("bronze_catalog").strip()
_SILVER_CAT    = dbutils.widgets.get("silver_catalog").strip()
_TARGET_SCHEMA = dbutils.widgets.get("target_schema").strip()

# Multi-catalog: override landing path with UC Volumes (must match extract notebook)
if _VOLUMES_CAT and _TARGET_SCHEMA:
    LANDING_PATH = f"/Volumes/{{_VOLUMES_CAT}}/{{_TARGET_SCHEMA}}/landing"
    print(f"📦 Multi-catalog: Landing → UC Volumes: {{LANDING_PATH}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔐 Workspace Context for REST API

# COMMAND ----------

import json, uuid, time, requests
from datetime import datetime

# Obtain host & token from the running notebook context
# Use safe fallbacks that work on both classic clusters and serverless
ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()

# Host — try spark conf first (works everywhere), then context API
try:
    HOST = "https://" + spark.conf.get("spark.databricks.workspaceUrl")
except Exception:
    try:
        HOST = "https://" + ctx.browserHostName().get()
    except Exception:
        HOST = "https://" + ctx.tags().apply("browserHostName")

# Token — context API with safe .getOrElse fallback
try:
    TOKEN = ctx.apiToken().getOrElse(None)
    if not TOKEN:
        TOKEN = ctx.apiToken().get()
except Exception:
    TOKEN = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()

assert TOKEN, "❌ Could not obtain API token from notebook context — check cluster permissions"
_hdrs = {{"Authorization": f"Bearer {{TOKEN}}", "Content-Type": "application/json"}}

print(f"🔗 Workspace: {{HOST}}")

# ── Show this orchestrator's own path + the workspace path every sub-notebook
#    (extract / SDP pipeline / reconciliation) resolves from, so each run makes
#    the exact notebook path it uses visible in the driver logs. ──
try:
    _NB_PATH = ctx.notebookPath().get()
except Exception:
    _NB_PATH = "<path unavailable>"
print(f"📓 Orchestrator notebook: {{_NB_PATH}}")
print(f"📁 Workspace path (all sub-notebooks resolve from here): {{WORKSPACE_PATH}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🧹 Pre-Flight — Deduplicate Pipeline Groups

# COMMAND ----------

# The same source table can be created in more than one pipeline group, which
# then spawns multiple SDP pipelines that all try to own the same streaming
# table -> "Table X is already managed by pipeline Y". Auto-resolve by keeping
# only the most-recently-updated group per table and disabling the older ones.
_job_tbl  = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata"
_pipe_tbl = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_pipeline_metadata"
_q = lambda v: str(v).replace("'", "''")

_dups = spark.sql(f"""
    SELECT full_table, COUNT(DISTINCT group_id) AS n_groups, collect_set(group_id) AS group_ids
    FROM {{_pipe_tbl}}
    WHERE full_table IS NOT NULL AND lower(coalesce(status,'')) <> 'superseded'
    GROUP BY full_table
    HAVING COUNT(DISTINCT group_id) > 1
""").collect()

if _dups:
    print(f"⚠️ {{len(_dups)}} source table(s) exist in multiple pipeline groups — auto-resolving (keep most recent):")
    for _d in _dups:
        _ft = _d["full_table"]
        print(f"  • {{_ft}}: groups {{list(_d['group_ids'])}}")
        _keep = spark.sql(
            f"SELECT group_id FROM {{_pipe_tbl}} WHERE full_table = '{{_q(_ft)}}' "
            f"ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST LIMIT 1"
        ).first()
        _keep_gid = _keep["group_id"] if _keep else None
        if not _keep_gid:
            continue
        try:
            spark.sql(f"UPDATE {{_job_tbl}} SET enabled = false, updated_at = current_timestamp() "
                      f"WHERE full_table = '{{_q(_ft)}}' AND group_id <> '{{_q(_keep_gid)}}'")
            spark.sql(f"UPDATE {{_pipe_tbl}} SET status = 'superseded', updated_at = current_timestamp() "
                      f"WHERE full_table = '{{_q(_ft)}}' AND group_id <> '{{_q(_keep_gid)}}'")
            print(f"    ✅ Kept group {{_keep_gid}}; disabled older duplicate group(s)")
        except Exception as _de:
            print(f"    ⚠️ Could not auto-resolve {{_ft}}: {{_de}}")

    _still = spark.sql(f"""
        SELECT full_table, COUNT(DISTINCT group_id) AS n
        FROM {{_pipe_tbl}}
        WHERE full_table IS NOT NULL AND lower(coalesce(status,'')) <> 'superseded'
        GROUP BY full_table HAVING COUNT(DISTINCT group_id) > 1
    """).collect()
    if _still:
        # A user's accidental duplicate must NOT hard-fail the whole run. The
        # per-schema SDP pipeline dedups by table_name downstream (one pipeline
        # per catalog.schema), so a lingering duplicate group is harmless. Force
        # a deterministic keep-one resolution, then CONTINUE with a clear notice.
        _dup_names = []
        for _r in _still:
            _ft2 = _r["full_table"]
            _dup_names.append(f"{{_ft2}} ({{_r['n']}} groups)")
            try:
                _keep2 = spark.sql(
                    f"SELECT group_id FROM {{_pipe_tbl}} WHERE full_table = '{{_q(_ft2)}}' "
                    f"AND lower(coalesce(status,'')) <> 'superseded' "
                    f"ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST, group_id DESC LIMIT 1"
                ).first()
                _kg = _keep2["group_id"] if _keep2 else None
                if _kg:
                    spark.sql(f"UPDATE {{_job_tbl}} SET enabled = false, updated_at = current_timestamp() "
                              f"WHERE full_table = '{{_q(_ft2)}}' AND group_id <> '{{_q(_kg)}}'")
                    spark.sql(f"UPDATE {{_pipe_tbl}} SET status = 'superseded', updated_at = current_timestamp() "
                              f"WHERE full_table = '{{_q(_ft2)}}' AND group_id <> '{{_q(_kg)}}'")
            except Exception as _fe:
                print(f"    ⚠️ Forced dedup of {{_ft2}} could not fully persist: {{_fe}}")
        print(f"⚠️ Duplicate pipeline groups auto-resolved (kept most recent per table): {{'; '.join(_dup_names)}}")
        try:
            displayHTML(
                "<div style='padding:12px 14px;border-left:4px solid #f59e0b;"
                "background:#fff8e1;border-radius:6px;font-size:13px;'>"
                "&#9888;&#65039; <b>Duplicate pipeline groups were detected and auto-resolved.</b><br>"
                "The most-recently-updated group per source table was kept; older duplicate "
                "group(s) were superseded and their jobs disabled. The run is continuing "
                "normally.<br><span style='color:#8a6d1a;'>Tables: " + ", ".join(_dup_names) + "</span>"
                "</div>"
            )
        except Exception:
            pass
    else:
        print("✅ Duplicate groups resolved — one active group per source table")
else:
    print("✅ No duplicate pipeline groups")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🔍 Discover Extract Jobs

# COMMAND ----------

job_tbl     = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata"
run_tbl     = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_run_history"      # READ from this (the latest-per-run_id view)
run_log_tbl = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_run_history_log"  # WRITE to this (append-only)
pipe_tbl    = f"`{{CATALOG}}`.`{{SCHEMA}}`.wf_pipeline_metadata"

if GROUP_ID:
    groups_df = spark.sql(f"SELECT * FROM {{pipe_tbl}} WHERE group_id = '{{GROUP_ID}}'")
else:
    groups_df = spark.sql(f"SELECT * FROM {{pipe_tbl}}")

groups = [r.asDict() for r in groups_df.collect()]
print(f"📋 Pipeline groups to run: {{len(groups)}}")

# Collect extract jobs across all selected groups
extract_jobs = []
for g in groups:
    gid = g["group_id"]
    jobs = spark.sql(f"""
        SELECT * FROM {{job_tbl}}
        WHERE group_id = '{{gid}}' AND stage = 'extract'
          AND (enabled = true OR enabled IS NULL)
        ORDER BY job_order ASC
    """).collect()
    extract_jobs.extend([r.asDict() for r in jobs])

print(f"📋 Extract jobs: {{len(extract_jobs)}}")

# Nothing to extract is a failure, not a silent "COMPLETED" with 0 rows.
if not extract_jobs:
    raise RuntimeError(
        f"No enabled extract jobs found in {{job_tbl}} for "
        + (f"pipeline group {{GROUP_ID}}" if GROUP_ID else "any pipeline group")
        + " — nothing to run. The pipeline is missing from the Databricks metadata tables "
        "(or all of its jobs are disabled). Re-create the pipeline in Migration Studio and run it again."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📥 Phase 1 — Run Extract Notebooks

# COMMAND ----------

extract_nb = f"{{WORKSPACE_PATH}}/01_Meta_Extract"
print(f"🐥 Extract notebook: {{extract_nb}}")
extract_results = [None] * len(extract_jobs)

from concurrent.futures import ThreadPoolExecutor, as_completed

# ── Skip extracts that already succeeded recently ──────────────────
# When run_pipeline_group() triggers Extract (job 1) first and then
# this orchestrator (job 2), the extract is already done.  Re-running
# it wastes time and fails on large tables.  Check wf_run_history for
# a successful extract for each table within the last 4 hours.
_already_extracted = set()
try:
    _recent = spark.sql(f"""
        SELECT DISTINCT full_table
        FROM {{run_tbl}}
        WHERE stage = 'extract'
          AND status = 'success'
          AND started_at >= current_timestamp() - INTERVAL 4 HOURS
    """).collect()
    _already_extracted = set(r[0] for r in _recent if r[0])
    if _already_extracted:
        print(f"⏭️ {{len(_already_extracted)}} table(s) already extracted in last 4h — will skip")
except Exception:
    pass

def _run_extract(idx, job):
    """Run a single extract notebook — designed for parallel execution."""
    job_id    = job["job_id"]
    run_id    = uuid.uuid4().hex[:12]
    load_type = LOAD_OVERRIDE or job.get("load_type") or "full"
    full_table = job.get("full_table", "")

    # Skip if extract already succeeded recently
    if full_table in _already_extracted:
        print(f"  ⏭️ {{job['job_name']}}: extract already succeeded recently — skipping")
        return idx, {{"job": job["job_name"], "status": "OK", "rows": 0, "run_id": run_id, "skipped": True}}

    # Create run record
    try:
        spark.sql(f"""
            INSERT INTO {{run_log_tbl}} (run_id, job_id, job_name, stage, full_table,
                load_type, watermark_column, status, started_at, logged_at)
            VALUES ('{{run_id}}', '{{job_id}}', '{{job["job_name"]}}', 'extract',
                '{{job["full_table"]}}', '{{load_type}}',
                '{{job.get("watermark_column","")}}', 'running', current_timestamp(), current_timestamp())
        """)
    except Exception:
        pass

    try:
        result_json = _run_child_notebook(extract_nb, 3600, {{
            "job_id": job_id, "run_id": run_id,
            "load_type": load_type, "password_b64": PASSWORD_B64,
            "catalog": CATALOG, "schema": SCHEMA, "landing_path": LANDING_PATH,
        }}, label=full_table,
            target=_target_label(job, CATALOG, SCHEMA, "dlt", _BRONZE_CAT, _SILVER_CAT, _TARGET_SCHEMA))
        result = json.loads(result_json) if result_json else {{}}
        status = result.get("status", "UNKNOWN")
        rows   = result.get("rows", 0)
        if status in ("FAILED", "ERROR"):
            return idx, {{"job": job["job_name"], "status": "FAILED", "error": result.get("error",""), "run_id": run_id}}
        else:
            return idx, {{"job": job["job_name"], "status": "OK", "rows": rows, "run_id": run_id}}
    except Exception as e:
        return idx, {{"job": job["job_name"], "status": "FAILED", "error": (lambda _m: _m[_m.rfind("Caused by:"):] if "Caused by:" in _m else _m)(str(e))[:2000], "run_id": run_id}}

# Run all extracts in parallel (up to 4 concurrent)
_max_workers = min(4, len(extract_jobs)) if extract_jobs else 1
print(f"🚀 Running {{len(extract_jobs)}} extracts in parallel (max {{_max_workers}} workers)")
with ThreadPoolExecutor(max_workers=_max_workers) as pool:
    futures = {{pool.submit(_run_extract, i, j): i for i, j in enumerate(extract_jobs)}}
    for future in as_completed(futures):
        idx, result_entry = future.result()
        extract_results[idx] = result_entry
        emoji = "✅" if result_entry["status"] == "OK" else "❌"
        rows_info = f": {{result_entry.get('rows',0):,}} rows" if result_entry["status"] == "OK" else f": {{result_entry.get('error','')}}"
        print(f"  {{emoji}} {{result_entry['job']}}{{rows_info}}")

extract_ok   = len([r for r in extract_results if r["status"] == "OK"])
extract_fail = len([r for r in extract_results if r["status"] == "FAILED"])
# Any SDP update created after this moment will pick up this run's landing files.
_EXTRACT_DONE_MS = int(time.time() * 1000)
if extract_fail:
    print(f"\\n⚠️ {{extract_fail}} extract(s) failed — Spark Declarative Pipeline will process remaining tables")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚡ Phase 2 — Create / Update Spark Declarative Pipeline

# COMMAND ----------

DLT_NB   = f"{{WORKSPACE_PATH}}/02_Meta_SDP_Pipeline"
print(f"⚡ SDP pipeline notebook: {{DLT_NB}}")

# ── Determine DLT output catalog/schema ──────────────────────────
# Use explicit widget parameters first (most reliable), then fall back
# to wf_job_metadata target_config, then to metadata catalog.
if _BRONZE_CAT:
    DLT_CATALOG = _BRONZE_CAT
    DLT_SCHEMA  = _TARGET_SCHEMA or SCHEMA
    print(f"📦 Using explicit bronze_catalog widget: {{DLT_CATALOG}}.{{DLT_SCHEMA}}")
else:
    # Fallback: read from wf_job_metadata target_config
    try:
        _first_target = spark.sql(f"""
            SELECT target_config FROM `{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata
            WHERE target_config IS NOT NULL AND LENGTH(TRIM(target_config)) > 2
            LIMIT 1
        """).first()
        if _first_target:
            _tcfg = json.loads(_first_target[0] or "{{}}")
            DLT_CATALOG = _tcfg.get("bronze_catalog", "")
            DLT_SCHEMA  = _tcfg.get("target_schema", "")
        else:
            DLT_CATALOG = ""
            DLT_SCHEMA  = ""
    except Exception:
        DLT_CATALOG = ""
        DLT_SCHEMA  = ""

# Safety: never use the metadata catalog for DLT data tables
if DLT_CATALOG == CATALOG and _BRONZE_CAT:
    DLT_CATALOG = _BRONZE_CAT
if DLT_SCHEMA == SCHEMA and _TARGET_SCHEMA:
    DLT_SCHEMA = _TARGET_SCHEMA

# ── FAIL-FAST: DLT MUST have a valid catalog \u2500\u2500
if not DLT_CATALOG or DLT_CATALOG == CATALOG:
    raise ValueError(
        f"FATAL: bronze_catalog is empty or same as metadata catalog ({{CATALOG}}). "
        "Cannot run Spark Declarative Pipeline without explicit bronze_catalog. "
        "Re-create the pipeline group with bronze/silver catalogs set."
    )
if not DLT_SCHEMA:
    DLT_SCHEMA = "hr"
    print(f"⚠️ DLT_SCHEMA was empty, defaulting to 'hr'")

# Pipeline REUSE: name by target catalog.schema (NOT per group) so multiple
# groups sharing a schema reuse ONE pipeline instead of spawning competing
# pipelines that fight over the same streaming table's ownership.
import re as _re_name
_safe_name = lambda s: _re_name.sub(r'[^A-Za-z0-9_]', '_', str(s or ''))
DLT_NAME = f"Migration Studio - 02 SDP Bronze & Silver ({{DLT_CATALOG}}.{{DLT_SCHEMA}})"
# Pre-naming-standard name. A pipeline found under it is RENAMED IN PLACE
# (same pipeline_id) -- never recreated or treated as stale, because deleting
# an SDP pipeline drops the Bronze/Silver tables it owns.
LEGACY_DLT_NAME = f"MetadataPipeline_{{_safe_name(DLT_CATALOG)}}_{{_safe_name(DLT_SCHEMA)}}"
_OUR_DLT_NAMES = (DLT_NAME, LEGACY_DLT_NAME)
print(f"⚡ Shared SDP pipeline (one per catalog.schema): {{DLT_NAME}}")

# Ensure the DLT output schema exists
try:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{{DLT_CATALOG}}`.`{{DLT_SCHEMA}}`")
    print(f"✅ Ensured schema exists: {{DLT_CATALOG}}.{{DLT_SCHEMA}}")
except Exception as schema_err:
    print(f"⚠️ Could not create schema {{DLT_CATALOG}}.{{DLT_SCHEMA}}: {{schema_err}}")

# Direct Publishing Mode also writes silver directly to the silver catalog —
# make sure that schema exists too.
if _SILVER_CAT and _SILVER_CAT != DLT_CATALOG:
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{{_SILVER_CAT}}`.`{{DLT_SCHEMA}}`")
        print(f"✅ Ensured silver schema exists: {{_SILVER_CAT}}.{{DLT_SCHEMA}}")
    except Exception as _ssch_err:
        print(f"⚠️ Could not create silver schema {{_SILVER_CAT}}.{{DLT_SCHEMA}}: {{_ssch_err}}")

print(f"📦 DLT output target: {{DLT_CATALOG}}.{{DLT_SCHEMA}}")
print(f"📋 Metadata source:   {{CATALOG}}.{{SCHEMA}}")

pipeline_cfg = {{
    "pipeline.meta_catalog":  CATALOG,
    "pipeline.meta_schema":   SCHEMA,
    "pipeline.landing_path":  LANDING_PATH,
    "pipeline.group_id":      GROUP_ID,
    # Direct Publishing Mode targets — the SDP notebook publishes bronze/silver
    # directly to these catalogs with clean, un-prefixed lowercase names.
    "pipeline.bronze_catalog": DLT_CATALOG,
    "pipeline.silver_catalog": _SILVER_CAT or DLT_CATALOG,
    "pipeline.target_schema":  DLT_SCHEMA,
    # Allow this pipeline to (re)claim tables previously written by another DLT
    # pipeline. Required when switching from single-catalog to multi-catalog
    # (bronze.hr.* + silver.hr.*) publishing layout.
    "pipelines.tableManagedByMultiplePipelinesCheck.enabled": "false",
}}

pipeline_spec = {{
    "name":          DLT_NAME,
    "catalog":       DLT_CATALOG,
    "schema":        DLT_SCHEMA,
    "configuration": pipeline_cfg,
    "libraries":     [{{"notebook": {{"path": DLT_NB}}}}],
    "continuous":    False,
    "development":   True,
    "channel":       "CURRENT",
    "serverless":    True,
}}

# ── Collect active group_ids from wf_job_metadata ──
_active_groups = set()
try:
    _ag_rows = spark.sql(f"SELECT DISTINCT group_id FROM {{job_tbl}} WHERE group_id IS NOT NULL").collect()
    _active_groups = set(r[0] for r in _ag_rows if r[0])
except Exception:
    pass
print(f"📋 Active group_ids in metadata: {{len(_active_groups)}}")

# ── Clean up stale Spark Declarative Pipelines for same catalog.schema ──
# A stale pipeline is one whose group_id is no longer in wf_job_metadata.
# This prevents "Table already managed by another pipeline" errors.

# ── Step 1: Find existing pipeline by name (fast, reliable) ──────
existing = None

# Use filter param to search by name directly (avoids pagination issues).
# Current name first, then the legacy name.
for _nm in _OUR_DLT_NAMES:
    _search_resp = requests.get(
        f"{{HOST}}/api/2.0/pipelines",
        params={{"filter": f"name LIKE '{{_nm}}'", "max_results": 10}},
        headers=_hdrs,
    )
    if _search_resp.ok:
        for p in _search_resp.json().get("statuses", []):
            if p.get("name") == _nm:
                existing = {{"pipeline_id": p["pipeline_id"], "name": p["name"]}}
                break
    if existing:
        break

# Fallback: paginate through all pipelines if filter didn't work
if not existing:
    _next_token = None
    _searched_all = False
    while not _searched_all:
        _params = {{"max_results": 100}}
        if _next_token:
            _params["page_token"] = _next_token
        _lr = requests.get(f"{{HOST}}/api/2.0/pipelines", params=_params, headers=_hdrs)
        if not _lr.ok:
            break
        _lr_json = _lr.json()
        for p in _lr_json.get("statuses", []):
            if p.get("name") in _OUR_DLT_NAMES:
                existing = {{"pipeline_id": p["pipeline_id"], "name": p["name"]}}
                _searched_all = True
                break
        _next_token = _lr_json.get("next_page_token")
        if not _next_token:
            _searched_all = True

# ── Step 2: Clean up stale pipelines for same catalog.schema ─────
# Only do this on the first page of results (best-effort cleanup)
_first_page = requests.get(
    f"{{HOST}}/api/2.0/pipelines",
    params={{"max_results": 100}},
    headers=_hdrs,
)
_all_pipelines = _first_page.json().get("statuses", []) if _first_page.ok else []
_stale_ids = []

for p in _all_pipelines:
    pid = p.get("pipeline_id", "")
    pname = p.get("name", "")
    if pname in _OUR_DLT_NAMES or (existing and pid == existing["pipeline_id"]):
        continue  # this is ours (current or pre-rename name), not stale
    try:
        pd = requests.get(f"{{HOST}}/api/2.0/pipelines/{{pid}}", headers=_hdrs)
        if not pd.ok:
            continue
        pspec = pd.json().get("spec", {{}})
        pcfg  = pspec.get("configuration", {{}})
        p_cat = pspec.get("catalog", "")
        p_sch = pspec.get("schema", "")
        p_gid = pcfg.get("pipeline.group_id", "")

        # Only consider pipelines targeting OUR catalog.schema
        if p_cat != DLT_CATALOG or p_sch != DLT_SCHEMA:
            continue

        # Pipeline reuse: ANY other pipeline targeting this catalog.schema is a
        # legacy per-group MetadataPipeline_<gid> now superseded by the single
        # shared per-schema pipeline (DLT_NAME) — mark it stale so its table
        # ownership is released and the shared pipeline can (re)claim the tables.
        _stale_ids.append((pid, pname, p_gid))
    except Exception:
        pass

# Delete stale pipelines so their table ownership is released
for _s_pid, _s_name, _s_gid in _stale_ids:
    print(f"🗑️ Deleting legacy per-group pipeline '{{_s_name}}' ({{_s_pid}}) — superseded by shared {{DLT_NAME}}")
    try:
        requests.delete(f"{{HOST}}/api/2.0/pipelines/{{_s_pid}}", headers=_hdrs)
        print(f"   ✅ Deleted")
    except Exception as del_err:
        print(f"   ⚠️ Delete failed: {{del_err}}")

# ── Step 3: Create or update the pipeline ────────────────────────
if existing:
    pipeline_id = existing["pipeline_id"]
    print(f"📦 Existing Spark Declarative Pipeline: {{DLT_NAME}} ({{pipeline_id}})")
    # Verify it still exists (may be stale)
    verify_r = requests.get(f"{{HOST}}/api/2.0/pipelines/{{pipeline_id}}", headers=_hdrs)
    if verify_r.status_code == 404:
        print(f"⚠️ Pipeline {{pipeline_id}} no longer exists — will recreate.")
        existing = None
    else:
        # Update pipeline config (also renames a legacy-named pipeline in place)
        _put = requests.put(
            f"{{HOST}}/api/2.0/pipelines/{{pipeline_id}}",
            json=pipeline_spec,
            headers=_hdrs,
        )
        if existing["name"] != DLT_NAME:
            if _put.ok:
                print(f"🏷️ Renamed SDP pipeline '{{existing['name']}}' → '{{DLT_NAME}}' (same pipeline, tables untouched)")
            else:
                print(f"⚠️ Could not rename SDP pipeline (HTTP {{_put.status_code}}) — keeping '{{existing['name']}}'")
                DLT_NAME = existing["name"]
                pipeline_spec["name"] = DLT_NAME
                requests.put(f"{{HOST}}/api/2.0/pipelines/{{pipeline_id}}", json=pipeline_spec, headers=_hdrs)

if not existing:
    print(f"📦 Creating Spark Declarative Pipeline: {{DLT_NAME}}")
    cr = requests.post(f"{{HOST}}/api/2.0/pipelines", json=pipeline_spec, headers=_hdrs)
    if cr.status_code == 400 and "name" in cr.text.lower():
        print(f"⚠️ Pipeline name rejected ({{cr.text[:200]}}) — using '{{LEGACY_DLT_NAME}}'")
        DLT_NAME = LEGACY_DLT_NAME
        pipeline_spec["name"] = DLT_NAME
        cr = requests.post(f"{{HOST}}/api/2.0/pipelines", json=pipeline_spec, headers=_hdrs)
    # Handle 409 (pipeline already exists but wasn't found in listing)
    if cr.status_code == 409:
        print("⚠️ 409 Conflict — pipeline already exists. Searching by name…")
        # Re-search with filter
        _retry_search = requests.get(
            f"{{HOST}}/api/2.0/pipelines",
            params={{"filter": f"name LIKE '{{DLT_NAME}}'", "max_results": 10}},
            headers=_hdrs,
        )
        _found = False
        if _retry_search.ok:
            for p in _retry_search.json().get("statuses", []):
                if p.get("name") in _OUR_DLT_NAMES:
                    pipeline_id = p["pipeline_id"]
                    print(f"✅ Found existing pipeline: {{pipeline_id}} — updating config")
                    requests.put(
                        f"{{HOST}}/api/2.0/pipelines/{{pipeline_id}}",
                        json=pipeline_spec,
                        headers=_hdrs,
                    )
                    _found = True
                    break
        if not _found:
            # Last resort: list ALL pipelines with pagination
            _nt = None
            while not _found:
                _pp = {{"max_results": 100}}
                if _nt:
                    _pp["page_token"] = _nt
                _pr = requests.get(f"{{HOST}}/api/2.0/pipelines", params=_pp, headers=_hdrs)
                if not _pr.ok:
                    break
                _prj = _pr.json()
                for p in _prj.get("statuses", []):
                    if p.get("name") in _OUR_DLT_NAMES:
                        pipeline_id = p["pipeline_id"]
                        print(f"✅ Found existing pipeline (page scan): {{pipeline_id}}")
                        requests.put(
                            f"{{HOST}}/api/2.0/pipelines/{{pipeline_id}}",
                            json=pipeline_spec,
                            headers=_hdrs,
                        )
                        _found = True
                        break
                _nt = _prj.get("next_page_token")
                if not _nt:
                    break
            if not _found:
                raise Exception(f"409 Conflict creating pipeline '{{DLT_NAME}}' but could not find existing pipeline. Delete manually in Databricks UI.")
    else:
        cr.raise_for_status()
        pipeline_id = cr.json()["pipeline_id"]
        print(f"✅ Created Spark Declarative Pipeline: {{pipeline_id}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🧹 Pre-DLT: Drop non-DLT managed tables that would collide

# COMMAND ----------

# DLT creates streaming tables named bronze_<tbl> and silver_<tbl>.
# If regular MANAGED tables with those names already exist (e.g. from
# a CTAS restore or manual creation), DLT will fail with:
# "Could not materialize ... because a MANAGED table already exists".
# We detect and drop those here so DLT can recreate them as streaming tables.
#
# Query the SAME stages the DLT notebook uses to discover tables.

_dlt_job_names = set()
for _j in extract_jobs:
    _tname = _j.get("table_name") or _j.get("job_name", "").split(".")[-1]
    if _tname:
        _dlt_job_names.add(_tname)

# Also query DLT-specific stages to catch tables not in extract_jobs
try:
    _gf2 = f"AND group_id = '{{GROUP_ID}}'" if GROUP_ID else ""
    _dlt_stage_rows = spark.sql(f"""
        SELECT DISTINCT table_name FROM `{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata
        WHERE stage IN ('landing_to_bronze', 'bronze_to_silver', 'dlt_bronze_silver')
          AND (enabled = true OR enabled IS NULL)
          {{_gf2}}
    """).collect()
    for _r in _dlt_stage_rows:
        if _r[0]:
            _dlt_job_names.add(_r[0])
except Exception:
    pass

_SILVER_CATALOG_ORCH = _SILVER_CAT or DLT_CATALOG
_dlt_tables = []
for _tname in _dlt_job_names:
    _tl = _tname.lower()
    # Clean, un-prefixed names the SDP notebook now publishes: bronze in the
    # bronze catalog, silver in the silver catalog.
    _dlt_tables.append(f"`{{DLT_CATALOG}}`.`{{DLT_SCHEMA}}`.`{{_tl}}`")
    if _SILVER_CATALOG_ORCH != DLT_CATALOG:
        _dlt_tables.append(f"`{{_SILVER_CATALOG_ORCH}}`.`{{DLT_SCHEMA}}`.`{{_tl}}`")
    else:
        _dlt_tables.append(f"`{{DLT_CATALOG}}`.`{{DLT_SCHEMA}}`.`silver_{{_tl}}`")

print(f"🔍 Collision check: {{len(_dlt_job_names)}} table names → {{len(_dlt_tables)}} DLT targets")

_dropped_pre = 0
for _fqn in _dlt_tables:
    try:
        _info = spark.sql(f"DESCRIBE EXTENDED {{_fqn}}")
        _type_row = [r for r in _info.collect() if r[0].strip().lower() == "type"]
        _tbl_type = _type_row[0][1].strip().upper() if _type_row else ""
        # Only drop if it's a plain MANAGED table, NOT a streaming table (DLT-owned)
        if _tbl_type == "MANAGED" or _tbl_type == "":
            # Check if it's actually a DLT streaming table by looking for pipeline_id
            _prop_rows = {{r[0].strip().lower(): r[1] for r in _info.collect()}}
            if "pipelines.pipelineid" not in _prop_rows:
                spark.sql(f"DROP TABLE IF EXISTS {{_fqn}}")
                print(f"  🧹 Dropped pre-existing non-DLT table: {{_fqn}}")
                _dropped_pre += 1
    except Exception:
        pass  # Table doesn't exist — fine

if _dropped_pre:
    print(f"🧹 Dropped {{_dropped_pre}} pre-existing non-DLT tables to avoid collisions")
else:
    print(f"✅ No pre-existing table collisions found")

# FIX 2: drop legacy PREFIXED orphan streaming tables. Under Direct Publishing
# Mode the pipeline publishes UN-prefixed tables, so any leftover `bronze_<t>` /
# `silver_<t>` here is an orphan from a now-deleted legacy per-group pipeline
# (deleted in the stale-cleanup above). Drop them so they don't sit next to the
# clean un-prefixed tables.
_orphan_names = []
for _tname in _dlt_job_names:
    _tl = _tname.lower()
    _orphan_names.append(f"{{DLT_CATALOG}}.{{DLT_SCHEMA}}.bronze_{{_tl}}")
    _orphan_names.append(f"{{DLT_CATALOG}}.{{DLT_SCHEMA}}.silver_{{_tl}}")
    _orphan_names.append(f"{{_SILVER_CATALOG_ORCH}}.{{DLT_SCHEMA}}.silver_{{_tl}}")
_dropped_orphan = 0
for _on in set(_orphan_names):
    try:
        if spark.catalog.tableExists(_on):
            _p = _on.split(".")
            spark.sql(f"DROP TABLE IF EXISTS `{{_p[0]}}`.`{{_p[1]}}`.`{{_p[2]}}`")
            print(f"  🧹 Dropped legacy prefixed orphan: {{_on}}")
            _dropped_orphan += 1
    except Exception:
        pass
if _dropped_orphan:
    print(f"🧹 Dropped {{_dropped_orphan}} legacy prefixed orphan table(s)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🚀 Trigger Spark Declarative Pipeline Update

# COMMAND ----------

full_refresh = LOAD_OVERRIDE.lower() == "full" if LOAD_OVERRIDE else False
# Only force full_refresh if we dropped pre-existing colliding tables
_force_full = full_refresh or _dropped_pre > 0
if _force_full and not full_refresh:
    print(f"🔄 Forcing full_refresh because {{_dropped_pre}} colliding non-DLT tables were dropped")
print(f"🚀 Triggering DLT update (full_refresh={{_force_full}})…")

# Verify pipeline exists before triggering
verify_before = requests.get(f"{{HOST}}/api/2.0/pipelines/{{pipeline_id}}", headers=_hdrs)
if verify_before.status_code == 404:
    raise Exception(f"Spark Declarative Pipeline {{pipeline_id}} not found (404). It may have been deleted. Please re-run to recreate.")
verify_before.raise_for_status()

# Several orchestrators share this pipeline (one per catalog.schema) and can
# run at the same time. NEVER stop another run's update -- that canceled the
# concurrent runs and reported them FAILED although their tables were loaded.
# Join an in-flight update that started after this run's extracts finished
# (it picks up our landing files); otherwise wait for it, then start our own.
_ACTIVE_UPDATE_STATES = {{"QUEUED", "CREATED", "WAITING_FOR_RESOURCES", "INITIALIZING", "RESETTING",
                         "SETTING_UP_TABLES", "RUNNING", "STOPPING"}}
_JOIN_AFTER_MS = _EXTRACT_DONE_MS + 10000  # margin for driver vs control-plane clock skew

def _inflight_update():
    try:
        _r = requests.get(f"{{HOST}}/api/2.0/pipelines/{{pipeline_id}}/updates",
                          params={{"max_results": 10}}, headers=_hdrs)
        if _r.ok:
            for _u in _r.json().get("updates", []):
                if _u.get("state") in _ACTIVE_UPDATE_STATES:
                    return _u
    except Exception as _ie:
        print(f"  ⚠️ Could not list pipeline updates: {{_ie}}")
    return None

update_id, _joined_update = "", False
_busy_deadline = time.time() + 60 * 60
while not update_id:
    if time.time() > _busy_deadline:
        raise Exception(f"Spark Declarative Pipeline {{pipeline_id}} stayed busy for 60 min. Another run's "
                        "update was NOT stopped — check the pipeline in the Databricks UI and re-run.")
    _u = _inflight_update()
    if _u and not _force_full and int(_u.get("creation_time", 0) or 0) >= _JOIN_AFTER_MS:
        update_id, _joined_update = _u["update_id"], True
        print(f"🤝 Joining in-flight pipeline update {{update_id}} — it started after this run's extracts, "
              "so it includes this run's tables")
        break
    if _u:
        print(f"⏳ Pipeline busy with update {{_u.get('update_id')}} ({{_u.get('state')}}) — waiting for it to finish…")
        time.sleep(15)
        continue
    trigger_resp = requests.post(
        f"{{HOST}}/api/2.0/pipelines/{{pipeline_id}}/updates",
        json={{"full_refresh": _force_full}},
        headers=_hdrs,
    )
    if trigger_resp.status_code == 409:
        # Another run started an update between our check and our trigger — re-check (likely join it).
        time.sleep(5)
        continue
    trigger_resp.raise_for_status()
    update_id = trigger_resp.json().get("update_id", "")
print(f"📋 Update ID: {{update_id}}" + (" (joined)" if _joined_update else ""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⏳ Poll for DLT Completion

# COMMAND ----------

terminal_states = {{"COMPLETED", "FAILED", "CANCELED"}}
dlt_status  = "WAITING"
poll_count  = 0
MAX_POLLS   = 360   # 360 × 10s = 60 min max
POLL_INTERVAL = 10  # seconds between polls
consecutive_404 = 0
MAX_404 = 3         # Give up after 3 consecutive 404s (pipeline does not exist)

print(f"🔗 Spark Declarative Pipeline URL: {{HOST}}/#joblist/pipelines/{{pipeline_id}}")

while dlt_status not in terminal_states and poll_count < MAX_POLLS:
    time.sleep(POLL_INTERVAL)
    poll_count += 1
    try:
        pr = requests.get(f"{{HOST}}/api/2.0/pipelines/{{pipeline_id}}/updates/{{update_id}}", headers=_hdrs)
        if pr.status_code == 404:
            consecutive_404 += 1
            print(f"  ⚠️ Pipeline not found (404) — attempt {{consecutive_404}}/{{MAX_404}}")
            if consecutive_404 >= MAX_404:
                print(f"  ❌ Pipeline {{pipeline_id}} does not exist. Stopping poll.")
                dlt_status = "FAILED"
                break
            continue
        consecutive_404 = 0
        pr.raise_for_status()
        update_state = pr.json().get("update", {{}}).get("state", "")
        if update_state in terminal_states:
            dlt_status = update_state
        if poll_count % 3 == 0:
            elapsed = poll_count * POLL_INTERVAL
            print(f"  ⏳ DLT status: {{update_state or 'UNKNOWN'}} ({{elapsed}}s)")
    except Exception as e:
        print(f"  ⚠️ Poll error: {{e}}")

if poll_count >= MAX_POLLS and dlt_status not in terminal_states:
    dlt_status = "TIMEOUT"
print(f"\\n⚡ Spark Declarative Pipeline finished: {{dlt_status}}")

# Fetch error details if DLT failed
if dlt_status == "FAILED":
    print("\\n❌ Spark Declarative Pipeline FAILED — fetching diagnostics...")

    # 1. Fetch update-level cause (most useful)
    if update_id:
        try:
            upd_resp = requests.get(
                f"{{HOST}}/api/2.0/pipelines/{{pipeline_id}}/updates/{{update_id}}",
                headers=_hdrs,
            )
            if upd_resp.ok:
                upd = upd_resp.json().get("update", {{}})
                cause = upd.get("cause", "")
                if cause:
                    print(f"\\n📋 Update Cause: {{cause}}")
                # Check for cluster/compute errors
                cluster_id = upd.get("cluster_id", "")
                if cluster_id:
                    print(f"   Cluster: {{cluster_id}}")
        except Exception:
            pass

    # 2. Fetch pipeline events (errors, flow progress)
    try:
        ev_resp = requests.get(
            f"{{HOST}}/api/2.0/pipelines/{{pipeline_id}}/events",
            params={{"max_results": 50, "order_by": "timestamp desc"}},
            headers=_hdrs,
        )
        ev_resp.raise_for_status()
        events = ev_resp.json().get("events", [])

        # Filter for actual error events (not generic update_progress)
        error_events = [
            e for e in events
            if (e.get("level") == "ERROR" and e.get("event_type") != "update_progress")
            or (e.get("event_type") == "flow_progress" and "ERROR" in json.dumps(e.get("details", {{}})))
        ]

        if error_events:
            print("\\n❌ DLT Error Events:")
            for ev in error_events[:10]:
                etype = ev.get("event_type", "")
                msg = ev.get("message", "")
                details = ev.get("details", {{}})
                # Extract nested error messages from details
                if not msg and isinstance(details, dict):
                    msg = details.get("cause", "") or details.get("reason", "") or json.dumps(details)
                print(f"  • [{{etype}}] {{msg[:500]}}")
        else:
            # Fallback: show ALL recent events for debugging
            print("\\n⚠️ No specific error events — showing recent pipeline events:")
            for ev in events[:8]:
                etype = ev.get("event_type", "")
                msg = ev.get("message", "")
                lvl = ev.get("level", "")
                print(f"  • [{{lvl}}/{{etype}}] {{msg[:300]}}")
    except Exception as ev_err:
        print(f"\\n⚠️ Could not fetch DLT events: {{ev_err}}")

    print(f"\\n🔗 Check SDP UI: {{HOST}}/#joblist/pipelines/{{pipeline_id}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## � Phase 2b — Log SDP Data-Quality Metrics
# MAGIC SDP enforces quality via `@dlt.expect*` and records results in the
# MAGIC pipeline event log (NOT a table). Read that event log and write one
# MAGIC row per table/layer into the central `dataquality.dq_metrics` table so
# MAGIC the Data Quality dashboard has real numbers for SDP runs.

# COMMAND ----------

if dlt_status == "COMPLETED":
    try:
        _dq_tbl = f"`{{CATALOG}}`.`dataquality`.`dq_metrics`"
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{{CATALOG}}`.`dataquality`")
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {{_dq_tbl}} (
                run_id STRING, job_id STRING, table_name STRING, layer STRING,
                input_rows BIGINT, output_rows BIGINT, rejected_rows BIGINT,
                null_rows BIGINT, dupe_rows BIGINT, quarantined_rows BIGINT,
                schema_drift BOOLEAN, dq_checks_passed INT, dq_checks_total INT,
                dq_score DOUBLE, checked_at TIMESTAMP
            ) USING DELTA
        """)

        # 1. Tables that ran in THIS group (from the metadata).
        _gfdq = f"AND group_id = '{{GROUP_ID}}'" if GROUP_ID else ""
        _dq_tables = [r[0] for r in spark.sql(f"""
            SELECT DISTINCT table_name FROM `{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata
            WHERE stage IN ('landing_to_bronze','bronze_to_silver','dlt_bronze_silver')
              AND (enabled = true OR enabled IS NULL) {{_gfdq}}
        """).collect() if r[0]]

        # 2. Best-effort: expectation pass/fail per (table, layer) from the SDP
        #    event log — enriches the real row-counts below when available.
        _exp_by = {{}}
        try:
            _evs = []
            _pg = None
            for _ in range(12):
                _pm = {{"max_results": 250, "order_by": "timestamp desc"}}
                if _pg:
                    _pm["page_token"] = _pg
                _rr = requests.get(f"{{HOST}}/api/2.0/pipelines/{{pipeline_id}}/events", params=_pm, headers=_hdrs)
                if not _rr.ok:
                    break
                _jj = _rr.json()
                _evs.extend(_jj.get("events", []))
                _pg = _jj.get("next_page_token")
                if not _pg:
                    break
            for _e in _evs:
                if _e.get("event_type") != "flow_progress":
                    continue
                _fp = (_e.get("details", {{}}) or {{}}).get("flow_progress", {{}}) or {{}}
                if _fp.get("status") != "COMPLETED":
                    continue
                _dsn = (_e.get("origin", {{}}) or {{}}).get("flow_name") or (_e.get("origin", {{}}) or {{}}).get("dataset_name") or ""
                _dsl = str(_dsn).split(".")[-1].lower()
                _lyr = "silver" if ("silver" in str(_dsn).lower()) else "bronze"
                for _px in ("bronze_", "silver_"):
                    if _dsl.startswith(_px):
                        _dsl = _dsl[len(_px):]
                        break
                _key = (_dsl, _lyr)
                if _key in _exp_by:
                    continue
                _dq = _fp.get("data_quality", {{}}) or {{}}
                _exps = _dq.get("expectations", []) or []
                _exp_by[_key] = {{
                    "passed":  sum(int(x.get("passed_records", 0) or 0) for x in _exps),
                    "failed":  sum(int(x.get("failed_records", 0) or 0) for x in _exps),
                    "dropped": int(_dq.get("dropped_records", 0) or 0),
                    "ctot":    len(_exps),
                    "cpass":   sum(1 for x in _exps if int(x.get("failed_records", 0) or 0) == 0),
                }}
        except Exception as _ee:
            print(f"ℹ️ Event-log enrichment skipped: {{_ee}}")

        # 3. One row per table per layer, counting the actually-published tables.
        _rid = update_id or uuid.uuid4().hex[:12]
        _q2 = lambda v: str(v).replace("'", "''")
        _bcat = DLT_CATALOG
        _scat = _SILVER_CAT or DLT_CATALOG
        _dq_written = 0
        for _t in _dq_tables:
            _tl = str(_t).lower()
            _bfqn = f"`{{_bcat}}`.`{{DLT_SCHEMA}}`.`{{_tl}}`"
            _sfqn = (f"`{{_scat}}`.`{{DLT_SCHEMA}}`.`{{_tl}}`" if _scat != _bcat
                     else f"`{{_bcat}}`.`{{DLT_SCHEMA}}`.`silver_{{_tl}}`")
            for _lyr, _fqn in (("bronze", _bfqn), ("silver", _sfqn)):
                try:
                    _cnt = int(spark.sql(f"SELECT COUNT(*) AS c FROM {{_fqn}}").first()["c"])
                except Exception:
                    continue  # table not published (e.g. a failed table) — skip
                _ex = _exp_by.get((_tl, _lyr), {{}})
                _passed = _ex.get("passed", 0); _failed = _ex.get("failed", 0)
                _dropped = _ex.get("dropped", 0)
                _ctot = _ex.get("ctot", 0); _cpass = _ex.get("cpass", 0)
                _score = round(_passed / (_passed + _failed) * 100, 1) if (_passed + _failed) > 0 else 100.0
                spark.sql(f"""
                    INSERT INTO {{_dq_tbl}} VALUES (
                        '{{_q2(_rid)}}', '{{_q2(GROUP_ID)}}', '{{_q2(_t)}}', '{{_lyr}}',
                        {{_cnt + _dropped}}, {{_cnt}}, {{_dropped}},
                        0, 0, {{_dropped}},
                        false, {{_cpass}}, {{_ctot}},
                        {{_score}}, current_timestamp()
                    )
                """)
                _dq_written += 1
        print(f"📊 Logged {{_dq_written}} data-quality metric row(s) to {{_dq_tbl}}")
    except Exception as _dqe:
        print(f"⚠️ Could not log SDP DQ metrics (non-blocking): {{_dqe}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## �🔄 Phase 3 — Silver Published Directly (relocation now a safe no-op)

# COMMAND ----------

silver_relocated = 0
silver_failed    = 0
silver_errors    = []

if dlt_status == "COMPLETED":
    # Determine the silver catalog AND schema — use explicit widget first
    SILVER_CATALOG = _SILVER_CAT
    SILVER_SCHEMA  = _TARGET_SCHEMA or DLT_SCHEMA
    if not SILVER_CATALOG:
        # Fallback: read from wf_job_metadata target_config
        try:
            _tgt_row = spark.sql(f"""
                SELECT target_config FROM `{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata
                WHERE target_config IS NOT NULL AND LENGTH(TRIM(target_config)) > 2
                  AND target_config LIKE '%silver_catalog%'
                LIMIT 1
            """).first()
            if _tgt_row:
                _tgt = json.loads(_tgt_row[0] or "{{}}")
                SILVER_CATALOG = _tgt.get("silver_catalog", "")
                SILVER_SCHEMA  = _tgt.get("target_schema", "") or DLT_SCHEMA
        except Exception:
            pass

    if not SILVER_CATALOG:
        raise ValueError(
            "FATAL: silver_catalog is empty — cannot relocate silver tables. "
            "Re-create the pipeline group with bronze/silver catalogs set."
        )

    if SILVER_CATALOG and SILVER_CATALOG != DLT_CATALOG:
        print(f"🔄 Relocating silver tables: {{DLT_CATALOG}}.{{DLT_SCHEMA}} → {{SILVER_CATALOG}}.{{SILVER_SCHEMA}}")
        print(f"📦 Bronze tables (DLT-managed) stay in: {{DLT_CATALOG}}.{{DLT_SCHEMA}}")
        print(f"📦 Spark Declarative Pipeline '{{DLT_NAME}}' ({{pipeline_id}}) is preserved — NOT deleted")

        # Ensure silver schema exists
        try:
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{{SILVER_CATALOG}}`.`{{SILVER_SCHEMA}}`")
        except Exception as se:
            print(f"⚠️ Could not create schema {{SILVER_CATALOG}}.{{SILVER_SCHEMA}}: {{se}}")

        # Discover silver tables in the DLT catalog, but ONLY those that belong
        # to THIS run's group. Otherwise a single-table run relocates every
        # silver_* table accumulated in the shared bronze schema — coupling
        # unrelated tables and causing the cross-run collisions we saw.
        _grp_table_names = set()
        try:
            _gf3 = f"AND group_id = '{{GROUP_ID}}'" if GROUP_ID else ""
            _grp_rows = spark.sql(f"""
                SELECT DISTINCT table_name FROM `{{CATALOG}}`.`{{SCHEMA}}`.wf_job_metadata
                WHERE stage IN ('landing_to_bronze','bronze_to_silver','dlt_bronze_silver')
                  AND (enabled = true OR enabled IS NULL) {{_gf3}}
            """).collect()
            _grp_table_names = {{r[0].lower() for r in _grp_rows if r[0]}}
        except Exception:
            pass

        silver_tables = []
        try:
            _all_tables = [r[1] for r in spark.sql(f"""
                SHOW TABLES IN `{{DLT_CATALOG}}`.`{{DLT_SCHEMA}}`
            """).collect()]
            silver_tables = [t for t in _all_tables if t.startswith("silver_")]
            # Scope to this group's tables (GROUP_ID blank = run-all = keep all).
            if _grp_table_names:
                silver_tables = [t for t in silver_tables if t[7:].lower() in _grp_table_names]
        except Exception:
            pass

        print(f"📋 Found {{len(silver_tables)}} silver tables to relocate (scoped to this run's group)")

        # ── Copy silver tables to silver catalog via CTAS ──
        # The Spark Declarative Pipeline creates silver tables as materialized views in DLT_CATALOG.
        # We copy them to the silver catalog. Bronze DLT streaming tables are untouched.
        # Strip "silver_" prefix so the destination table has a clean name
        # (e.g. silver.hr.DimDate instead of silver.hr.silver_DimDate).
        import time as _time
        for stbl in silver_tables:
            # Strip prefix for clean destination name
            clean_name = stbl[7:] if stbl.startswith("silver_") else stbl
            src_full = f"`{{DLT_CATALOG}}`.`{{DLT_SCHEMA}}`.`{{stbl}}`"
            dst_full = f"`{{SILVER_CATALOG}}`.`{{SILVER_SCHEMA}}`.`{{clean_name}}`"
            print(f"  📋 {{src_full}} → {{dst_full}}")
            try:
                spark.sql(f"SELECT 1 FROM {{src_full}} LIMIT 1")
            except Exception as src_err:
                if "TABLE_OR_VIEW_NOT_FOUND" in str(src_err):
                    print(f"    ⏭️ Source table not found — skipping {{stbl}}")
                    continue
                print(f"    ⚠️ Source table unreadable: {{src_err}}")

            try:
                # Atomic + idempotent: CREATE OR REPLACE avoids the
                # DROP→sleep→CREATE race where a concurrent orchestrator run
                # (or a re-run) creates the destination between our DROP and
                # our CREATE, raising TABLE_OR_VIEW_ALREADY_EXISTS. It also
                # cleanly overwrites a stale copy left by an earlier partial run.
                spark.sql(f"CREATE OR REPLACE TABLE {{dst_full}} AS SELECT * FROM {{src_full}}")
                silver_relocated += 1
                print(f"    ✅ Relocated {{stbl}}")
            except Exception as rel_err:
                silver_failed += 1
                silver_errors.append(f"{{clean_name}}: {{str(rel_err)[:300]}}")
                print(f"    ❌ Failed to relocate {{stbl}}: {{rel_err}}")

        print(f"\\n📦 Silver relocation: {{silver_relocated}} ok / {{silver_failed}} failed")
        print(f"📦 Bronze tables: untouched (DLT streaming tables preserved)")
        print(f"📦 Spark Declarative Pipeline: preserved ({{pipeline_id}})")
    else:
        if not SILVER_CATALOG:
            print("ℹ️ No silver_catalog in target_config — silver tables remain in DLT catalog")
        else:
            print(f"ℹ️ Silver catalog same as DLT catalog ({{SILVER_CATALOG}}) — no relocation needed")
else:
    print("⏭️ Skipping silver relocation — Spark Declarative Pipeline did not complete successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Phase 4 — Run Reconciliation

# COMMAND ----------

recon_status = "SKIPPED"
if dlt_status == "COMPLETED" and extract_results:
    try:
        recon_nb = f"{{WORKSPACE_PATH}}/04_Meta_Reconciliation"
        print(f"📊 Reconciliation notebook: {{recon_nb}}")
        recon_ok_count = 0
        recon_fail_count = 0

        # Run reconciliation for each successfully extracted job
        for job_idx, job in enumerate(extract_jobs):
            if extract_results[job_idx]["status"] != "OK":
                continue
            try:
                jid   = job["job_id"]
                rid   = extract_results[job_idx].get("run_id", "")
                print(f"  📊 Reconciling: {{job['job_name']}}")
                _recon_json = _run_child_notebook(recon_nb, 1800, {{
                    "job_id": jid, "run_id": rid,
                    "password_b64": PASSWORD_B64,
                    "catalog": CATALOG, "schema": SCHEMA,
                    "landing_path": LANDING_PATH,
                }}, label=job.get("full_table", ""),
                    target=_target_label(job, CATALOG, SCHEMA, "dlt", _BRONZE_CAT, _SILVER_CAT, _TARGET_SCHEMA))
                # Reconciliation reports failure in its exit JSON (the run itself
                # still ends cleanly), so the result must be read, not assumed ok.
                try:
                    _recon_res = json.loads(_recon_json) if _recon_json else {{}}
                except Exception:
                    _recon_res = {{}}
                if str(_recon_res.get("status", "")).upper() in ("FAILED", "ERROR"):
                    recon_fail_count += 1
                    print(f"    ❌ Recon failed for {{job['job_name']}}: {{str(_recon_res.get('error', ''))[:300]}}")
                else:
                    recon_ok_count += 1
            except Exception as rj_err:
                recon_fail_count += 1
                print(f"    ⚠️ Recon failed for {{job['job_name']}}: {{rj_err}}")

        recon_status = f"{{recon_ok_count}} ok / {{recon_fail_count}} failed"
        print(f"  ✅ Reconciliation: {{recon_status}}")
    except Exception as recon_err:
        recon_status = "FAILED"
        print(f"  ❌ Reconciliation failed: {{recon_err}}")
else:
    print("⏭️ Skipping reconciliation — Spark Declarative Pipeline did not complete successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📝 Phase 5 — Run Execution Logging

# COMMAND ----------

log_status = "SKIPPED"
if dlt_status == "COMPLETED":
    try:
        log_nb = f"{{WORKSPACE_PATH}}/05_Meta_ExecutionLog"
        print(f"📝 Execution-log notebook: {{log_nb}}")
        # Stays in-process: lightweight bookkeeping over this run's own results,
        # and results_json can exceed the Jobs API's 10 KB parameter limit.
        dbutils.notebook.run(log_nb, 1800, {{
            "catalog": CATALOG, "schema": SCHEMA,
            "results_json": json.dumps(extract_results),
            "groups_json": json.dumps([g.get("group_id", "") for g in groups]),
            "orchestrator_status": "COMPLETED" if not extract_fail else "PARTIAL",
            "pipeline_id": pipeline_id,
            "dlt_status": dlt_status,
        }})
        log_status = "COMPLETED"
    except Exception as e:
        log_status = f"FAILED: {{e}}"
        print(f"  ⚠️ Execution logging failed: {{e}}")
else:
    print("⏭️ Skipping execution logging — Spark Declarative Pipeline did not complete successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🧹 Phase 6 — Clean Up Landing

# COMMAND ----------

# Bronze has loaded this run's files once the pipeline update completed (this
# run's own update, or one it joined that started after its extracts), so the
# landing Parquet for THIS run's successfully extracted tables is no longer needed.
landing_cleaned = 0
if dlt_status == "COMPLETED":
    for _idx, _job in enumerate(extract_jobs):
        if extract_results[_idx] and extract_results[_idx].get("status") == "OK":
            landing_cleaned += 1 if _clear_landing(_job, LANDING_PATH) else 0
else:
    print("⏭️ Landing kept — the pipeline update did not complete, so Bronze may still need these files")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 📊 Orchestration Summary

# COMMAND ----------

total_rows = sum(r.get("rows", 0) for r in extract_results)

print(f"\\n{{'='*60}}")
print(f"📊 DLT ORCHESTRATION COMPLETE")
print(f"{{'='*60}}")
print(f"  📥 Extracts        : {{extract_ok}} ok / {{extract_fail}} failed")
print(f"  ⚡ Spark Declarative Pipeline    : {{dlt_status}}")
print(f"  🔄 Silver Relocated: {{silver_relocated}} ok / {{silver_failed}} failed")
print(f"  📊 Reconciliation  : {{recon_status}}")
print(f"  📝 Execution Log   : {{log_status}}")
print(f"  📊 Rows (JDBC)     : {{total_rows:,}}")
print(f"  🔗 Pipeline ID     : {{pipeline_id}}")

_overall = "COMPLETED"
if extract_fail or silver_failed:
    _overall = "PARTIAL"
if dlt_status != "COMPLETED":
    _overall = "FAILED"

exit_payload = json.dumps({{
    "status":          _overall,
    "extract_ok":      extract_ok,
    "extract_failed":  extract_fail,
    "dlt_status":      dlt_status,
    "silver_relocated": silver_relocated,
    "silver_failed":   silver_failed,
    "silver_errors":   silver_errors[:20],
    "recon_status":    recon_status,
    "log_status":      log_status,
    "pipeline_id":     pipeline_id,
    "total_rows":      total_rows,
}})

# A run with any failed stage must show FAILED in the Jobs UI, not green. The
# result JSON rides along in the error so the app still sees per-stage detail.
if _overall != "COMPLETED":
    _failed = [f"{{r['job']}}: {{str(r.get('error', ''))[:150]}}" for r in extract_results
               if r and r.get("status") == "FAILED"]
    _brief = json.dumps({{k: json.loads(exit_payload)[k] for k in
                         ("status", "extract_ok", "extract_failed", "dlt_status", "silver_failed", "pipeline_id")}})
    raise RuntimeError(
        f"Pipeline run {{_overall}}: extracts {{extract_ok}} ok / {{extract_fail}} failed, SDP {{dlt_status}}, "
        f"silver {{silver_failed}} failed" + (". Failed: " + "; ".join(_failed[:3]) if _failed else "")
        + f" MIGRATION_STUDIO_RESULT={{_brief}}")
dbutils.notebook.exit(exit_payload)
'''
