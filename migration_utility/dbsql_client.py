"""Databricks SQL connection manager for Delta table persistence.

Provides a thread-safe connection pool to a Serverless SQL Warehouse
via the databricks-sql-connector, with automatic OAuth passthrough
when running inside a Databricks App.
"""

import atexit
import os
import threading
from log_config import get_logger

logger = get_logger(__name__)

_local = threading.local()
_init_lock = threading.Lock()
_tables_initialised = False
_discovered_warehouse_id = None
_open_connections = []
_connections_lock = threading.Lock()


def close_all_connections():
    """Close every open connection.

    The connector segfaults during interpreter shutdown if connections are left
    to the garbage collector, so they are closed while the runtime is healthy.
    """
    with _connections_lock:
        connections, _open_connections[:] = list(_open_connections), []
    for conn in connections:
        try:
            conn.close()
        except Exception:
            pass
    _local.conn = None


atexit.register(close_all_connections)


def _auto_discover_warehouse_id():
    """Find a SQL warehouse in the workspace when none is configured via env vars."""
    global _discovered_warehouse_id
    if _discovered_warehouse_id is not None:
        return _discovered_warehouse_id
    try:
        from databricks.sdk import WorkspaceClient
        # Try with the stored PAT first (deploy user has warehouse access),
        # fall back to default SP credentials if no PAT is available.
        host = os.environ.get("DATABRICKS_HOST", "").rstrip("/")
        if host and not host.startswith("http"):
            host = "https://" + host
        token = None
        try:
            from secrets_helper import get_databricks_token
            token = get_databricks_token()
        except Exception:
            pass
        if host and token:
            w = WorkspaceClient(host=host, token=token)
        else:
            w = WorkspaceClient()
        warehouses = list(w.warehouses.list())
        running = next((wh for wh in warehouses
                        if "RUNNING" in str(getattr(wh.state, "value", wh.state)).upper()), None)
        chosen = running or (warehouses[0] if warehouses else None)
        if chosen:
            _discovered_warehouse_id = chosen.id
            logger.info("Auto-discovered SQL warehouse: %s (%s)", chosen.name, chosen.id)
            return chosen.id
    except Exception as e:
        logger.warning("SQL warehouse auto-discovery failed: %s", e)
    _discovered_warehouse_id = ""
    return ""


def _get_config():
    """Read SQL warehouse config from environment, auto-discovering if needed."""
    warehouse_id = os.environ.get("DATABRICKS_SQL_WAREHOUSE_ID", "")
    if not warehouse_id:
        warehouse_id = _auto_discover_warehouse_id()
    return {
        "server_hostname": os.environ.get("DATABRICKS_SERVER_HOSTNAME", os.environ.get("DATABRICKS_HOST", "")),
        "http_path": os.environ.get("DATABRICKS_HTTP_PATH", ""),
        "warehouse_id": warehouse_id,
        "catalog": os.environ.get("DATABRICKS_CATALOG", "admin_source"),
        "schema": os.environ.get("DATABRICKS_SCHEMA", "migration_app"),
    }


def get_catalog_schema() -> tuple[str, str]:
    """Return (catalog, schema) for this app's own tables (user_roles,
    audit_log, job_schedules, migration_jobs, dm_models, doc_qa_chunks*).

    Prefers the "Metadata Catalog" a user configures at runtime in Settings
    (config_cache's metadata_catalog) over the static DATABRICKS_CATALOG env
    var baked into app.yml at deploy time, so choosing a different catalog to
    test against relocates this app's own tables there too, without a
    redeploy.

    The SCHEMA is always the fixed name "migration_app" -- deliberately NOT
    config_cache's metadata_schema. metadata_schema is workflow_manager.py's
    own setting for where the wf_*/reconciliation pipeline-metadata tables
    live (e.g. "configtables", user-renameable via Create MetadataFlow), and
    is a completely different concern: this app's own admin tables (roles,
    audit log, job/model persistence) must never collide with whatever the
    user names that schema, so they get a stable, non-configurable home of
    their own inside the same catalog.

    app_config itself is the one exception: it's what makes the dynamic
    catalog value discoverable in the first place, so its own location has
    to stay anchored to the static env vars (see config_cache.py's _fqn()).
    """
    cfg = _get_config()
    try:
        from config_cache import get_config as _get_app_config
        dyn = _get_app_config() or {}
        catalog = dyn.get("metadata_catalog") or cfg["catalog"]
        return catalog, "migration_app"
    except Exception:
        return cfg["catalog"], "migration_app"


def get_connection():
    """Return a thread-local Databricks SQL connection.

    Auto-reconnects on failure.  Auth is handled by the Databricks SDK
    credential provider (OAuth token passthrough in Databricks Apps).
    """
    if hasattr(_local, "conn") and _local.conn is not None:
        try:
            _local.conn.cursor().execute("SELECT 1")
            return _local.conn
        except Exception:
            try:
                _local.conn.close()
            except Exception:
                pass
            with _connections_lock:
                if _local.conn in _open_connections:
                    _open_connections.remove(_local.conn)
            _local.conn = None

    cfg = _get_config()
    server = cfg["server_hostname"]
    http_path = cfg["http_path"]

    if not server or not http_path:
        if cfg["warehouse_id"]:
            server = server or os.environ.get("DATABRICKS_HOST", "").replace("https://", "").rstrip("/")
            http_path = f"/sql/1.0/warehouses/{cfg['warehouse_id']}"
        else:
            raise RuntimeError(
                "Databricks SQL not configured. Set DATABRICKS_SERVER_HOSTNAME + DATABRICKS_HTTP_PATH "
                "or DATABRICKS_HOST + DATABRICKS_SQL_WAREHOUSE_ID."
            )

    from databricks import sql as dbsql
    from secrets_helper import get_databricks_token as _get_token

    token = _get_token()
    connect_kwargs = {
        "server_hostname": server,
        "http_path": http_path,
        "catalog": cfg["catalog"],
        "schema": cfg["schema"],
    }
    if token:
        connect_kwargs["access_token"] = token
    else:
        # When running on Databricks Apps without a stored PAT,
        # omit access_token so the connector uses the built-in M2M OAuth
        # (DATABRICKS_CLIENT_ID + DATABRICKS_CLIENT_SECRET from env).
        logger.info("No PAT available — using app SP M2M OAuth for SQL connection")

    try:
        conn = dbsql.connect(**connect_kwargs)
    except Exception as e:
        _local.conn = None
        raise RuntimeError(f"Databricks SQL connection to {server} failed: {e}") from e
    _local.conn = conn
    with _connections_lock:
        _open_connections.append(conn)
    logger.info("Databricks SQL connection established: %s", server)
    return _local.conn


def close_thread_connection():
    """Close this thread's connection, if any. Short-lived worker threads (a
    ThreadPoolExecutor inside one request) call this so they don't leave an
    open warehouse session behind."""
    conn = getattr(_local, "conn", None)
    if conn is None:
        return
    _local.conn = None
    with _connections_lock:
        if conn in _open_connections:
            _open_connections.remove(conn)
    try:
        conn.close()
    except Exception:
        pass


def execute_query(sql: str, params: dict | None = None) -> list[dict]:
    """Execute a SELECT and return rows as list of dicts."""
    conn = get_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(sql, params)
        columns = [desc[0] for desc in cursor.description] if cursor.description else []
        return [dict(zip(columns, row)) for row in cursor.fetchall()]
    finally:
        cursor.close()


def execute_write(sql: str, params: dict | None = None) -> int:
    """Execute an INSERT/UPDATE/DELETE/MERGE and return affected row count."""
    conn = get_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(sql, params)
        return cursor.rowcount if cursor.rowcount is not None else 0
    finally:
        cursor.close()


def execute_many(sql: str, param_list: list[dict]) -> int:
    """Execute a parameterised statement for each param dict."""
    conn = get_connection()
    cursor = conn.cursor()
    total = 0
    try:
        for params in param_list:
            cursor.execute(sql, params)
            total += cursor.rowcount if cursor.rowcount else 0
        return total
    finally:
        cursor.close()


def reset_tables_initialised():
    """Force the next ensure_tables() call to actually run its DDL again.

    Needed after the "Metadata Catalog"/"Metadata Schema" setting changes:
    ensure_tables() only runs once per process by default, so switching to
    a different catalog to test against wouldn't otherwise replicate this
    app's tables there until the process happened to restart.
    """
    global _tables_initialised
    _tables_initialised = False


def ensure_tables():
    """Create app persistence Delta tables if they don't exist (idempotent)."""
    global _tables_initialised
    if _tables_initialised:
        return

    with _init_lock:
        if _tables_initialised:
            return

        catalog, schema = get_catalog_schema()
        # app_config's own table always stays at the static env-var location
        # (see get_catalog_schema()'s docstring) -- it's what makes the
        # dynamic catalog/schema above discoverable, so it can't move with it.
        _static_cfg = _get_config()
        app_cfg_catalog, app_cfg_schema = _static_cfg["catalog"], _static_cfg["schema"]

        # `CREATE CATALOG IF NOT EXISTS <name>` fails with
        # [INVALID_STATE] "Metastore storage root URL does not exist..."
        # on this metastore's default-storage config EVEN WHEN the catalog
        # already exists -- the SQL-level "IF NOT EXISTS" short-circuit
        # doesn't save it. Check existence via the SDK (a clean lookup with
        # no storage-root side effects) and only attempt creation when a
        # catalog is genuinely missing; never run the raw CREATE CATALOG
        # statement. This mirrors deploy/init_app_tables.py, which hits the
        # same metastore during deploy with the deploy identity's creds.
        for cat in {catalog, app_cfg_catalog}:
            try:
                from databricks.sdk import WorkspaceClient
                w = WorkspaceClient()
                try:
                    w.catalogs.get(cat)
                except Exception:
                    try:
                        w.catalogs.create(name=cat)
                        logger.info("Created catalog '%s'", cat)
                    except Exception as exc1:
                        # No default storage root on this metastore -- a bare
                        # CREATE CATALOG fails here too. Piggyback on any
                        # external location already registered in this
                        # workspace (e.g. bronze/silver root from the Infra
                        # Setup tool); Unity Catalog only requires the
                        # storage_root to fall under a registered location's
                        # URL, not that the catalog have its own dedicated one.
                        created = False
                        try:
                            locations = list(w.external_locations.list())
                        except Exception:
                            locations = []
                        for loc in locations:
                            try:
                                w.catalogs.create(name=cat, storage_root=f"{loc.url.rstrip('/')}/{cat}")
                                logger.info("Created catalog '%s' under external location '%s'", cat, loc.name)
                                created = True
                                break
                            except Exception:
                                continue
                        if not created:
                            logger.warning(
                                "Could not create catalog '%s' (non-blocking, %d external "
                                "location(s) checked) -- a metastore admin likely needs to "
                                "create it manually with an explicit managed location: %s",
                                cat, len(locations), exc1,
                            )
            except Exception as exc:
                logger.warning("Could not check/create catalog '%s' via SDK: %s", cat, exc)

        # Best-effort self-grant before attempting the DDL below. This can
        # only succeed if the identity running THIS process (the app's own
        # M2M SP, or whatever PAT is in the databricks-token secret) already
        # has authority to grant (catalog owner / MANAGE) -- usually only
        # deploy/init_app_tables.py's elevated deploy identity truly has
        # that, so this is a bonus safety net, not the primary fix, for the
        # exact silent failure mode this whole function is prone to: every
        # CREATE TABLE below fails one-by-one, caught by a bare except and
        # only ever logged (never surfaced to the user), leaving an empty
        # schema that looks identical to "never ran" from the UI.
        for _cat, _sch in {(catalog, schema), (app_cfg_catalog, app_cfg_schema)}:
            try:
                ensure_catalog_access(_cat, _sch)
            except Exception:
                pass

        ddl_statements = [
            f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}",
            f"CREATE SCHEMA IF NOT EXISTS {app_cfg_catalog}.{app_cfg_schema}",
            f"""CREATE TABLE IF NOT EXISTS {catalog}.{schema}.migration_jobs (
                job_id STRING NOT NULL,
                payload STRING NOT NULL,
                updated_by STRING,
                updated_at TIMESTAMP DEFAULT current_timestamp()
            ) USING DELTA
            TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', 'delta.feature.allowColumnDefaults' = 'supported')""",

            f"""CREATE TABLE IF NOT EXISTS {catalog}.{schema}.dm_models (
                model_id STRING NOT NULL,
                payload STRING NOT NULL,
                updated_by STRING,
                updated_at TIMESTAMP DEFAULT current_timestamp()
            ) USING DELTA
            TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')""",

            f"""CREATE TABLE IF NOT EXISTS {app_cfg_catalog}.{app_cfg_schema}.app_config (
                config_key STRING NOT NULL,
                config_value STRING,
                updated_by STRING,
                updated_at TIMESTAMP DEFAULT current_timestamp()
            ) USING DELTA
            TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')""",

            f"""CREATE TABLE IF NOT EXISTS {catalog}.{schema}.audit_log (
                event_id STRING NOT NULL,
                user_email STRING,
                user_name STRING,
                action STRING,
                resource_type STRING,
                resource_id STRING,
                details_json STRING,
                ip_address STRING,
                response_status INT,
                created_at TIMESTAMP DEFAULT current_timestamp()
            ) USING DELTA
            TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days', 'delta.feature.allowColumnDefaults' = 'supported',
                           'delta.appendOnly' = 'true')""",

            # Audit rows must never be edited or deleted. appendOnly makes Delta
            # reject UPDATE/DELETE/MERGE on the table; ALTER covers tables
            # created before this property was added (idempotent).
            f"""ALTER TABLE {catalog}.{schema}.audit_log SET TBLPROPERTIES ('delta.appendOnly' = 'true')""",

            f"""CREATE TABLE IF NOT EXISTS {catalog}.{schema}.job_schedules (
                schedule_id STRING NOT NULL,
                schedule_data STRING NOT NULL,
                is_active BOOLEAN DEFAULT true,
                created_by STRING,
                updated_at TIMESTAMP DEFAULT current_timestamp()
            ) USING DELTA
            TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')""",

            f"""CREATE TABLE IF NOT EXISTS {catalog}.{schema}.user_roles (
                user_email STRING NOT NULL,
                role STRING NOT NULL,
                display_name STRING,
                assigned_by STRING,
                updated_at TIMESTAMP DEFAULT current_timestamp()
            ) USING DELTA
            TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')""",
        ]

        conn = get_connection()
        cursor = conn.cursor()
        _ddl_failures = []
        try:
            for ddl in ddl_statements:
                try:
                    cursor.execute(ddl)
                except Exception as exc:
                    # A genuinely-benign "already exists" (idempotent re-run)
                    # looks identical, in a bare except, to a permission
                    # failure that means the table was NEVER created --
                    # log the real distinction at ERROR so it's at least
                    # findable in the app's server logs instead of
                    # invisible, since nothing in the UI surfaces this.
                    if "already exists" in str(exc).lower():
                        logger.info("DDL skipped (already exists): %s", ddl[:80])
                    else:
                        _ddl_failures.append((ddl[:80], str(exc)))
                        logger.error("DDL FAILED (table will be missing): %s — %s", ddl[:80], exc)
        finally:
            cursor.close()

        if _ddl_failures:
            # Don't mark this "done" -- ensure_tables() is a cheap once-per-
            # process gate (see _tables_initialised check at the top), and
            # if it silently claimed success while tables never actually got
            # created (the exact bug this logging is meant to catch), every
            # later request would skip retrying forever for the rest of
            # this worker's lifetime. Leaving it False means the next call
            # (e.g. the next request that touches these tables) tries again
            # -- self-healing if the SP grant lands in the meantime.
            logger.error(
                "ensure_tables(): %d of %d statement(s) failed in %s.%s / %s.%s -- "
                "will retry on next call instead of marking initialised",
                len(_ddl_failures), len(ddl_statements), catalog, schema, app_cfg_catalog, app_cfg_schema,
            )
            return

        _tables_initialised = True

        logger.info("App Delta tables ensured in %s.%s", catalog, schema)


def ensure_catalog_access(catalog: str, schema: str = "", principal: str = "") -> dict:
    """Best-effort self-grant of USE CATALOG (+ schema/table privileges) on
    a catalog this app needs to read/write, to the current identity.

    Every "USE CATALOG on catalog X" error the app has hit came from a user
    picking a new catalog name to test with in Settings/Pipeline Studio
    (Metadata Catalog, or a medallion layer's target catalog) that nobody
    had explicitly granted access to yet. This automates the GRANT instead
    of requiring it to be run by hand every time a new catalog is tried.

    This can only ever succeed if the identity actually executing the
    GRANT already has sufficient authority to grant it (catalog owner,
    MANAGE privilege, or account admin) -- that's Unity Catalog's own
    security model and there's no way around it from application code.
    Best-effort and non-raising: failures are returned in the result dict
    so callers can surface the real reason instead of the caller crashing.
    """
    if not catalog:
        return {"success": False, "error": "no catalog given"}
    if not principal:
        try:
            from databricks.sdk import WorkspaceClient
            principal = WorkspaceClient().current_user.me().user_name
        except Exception as exc:
            return {"success": False, "error": f"Could not resolve current identity: {exc}"}

    statements = [f"GRANT USE CATALOG ON CATALOG `{catalog}` TO `{principal}`"]
    if schema:
        statements.append(
            f"GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA `{catalog}`.`{schema}` TO `{principal}`"
        )
    else:
        statements.append(f"GRANT CREATE SCHEMA ON CATALOG `{catalog}` TO `{principal}`")

    errors = []
    for stmt in statements:
        try:
            execute_write(stmt)
        except Exception as exc:
            errors.append(f"{stmt} -> {exc}")

    if errors:
        logger.warning("ensure_catalog_access could not grant on %s.%s for %s: %s", catalog, schema, principal, errors)
        return {"success": False, "error": "; ".join(errors), "principal": principal, "catalog": catalog, "schema": schema}
    logger.info("Granted %s access on %s.%s", principal, catalog, schema)
    return {"success": True, "principal": principal, "catalog": catalog, "schema": schema}
