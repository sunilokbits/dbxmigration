"""Oracle and Teradata source connectors.

One module for both so every screen (Settings test, Discovery, Schema compare,
Data profile, Pipeline Studio table lists, Run & compare, Extract notebooks)
talks to them the same way:

  Oracle    python-oracledb in thin mode (no Instant Client needed);
            JDBC oracle.jdbc.OracleDriver in Databricks jobs.
  Teradata  teradatasql (the Teradata SQL Driver for Python);
            JDBC com.teradata.jdbc.TeraDriver in Databricks jobs.

Connection fields reuse the ones every database source has:
  server    Oracle: host[:port] (or a full EZConnect "host:port/service" /
            TNS descriptor "(DESCRIPTION=...)").  Teradata: host[:port].
  database  Oracle: service name.  Teradata: default database (optional).
  username / password  as for every source; the password never leaves the
            secret scope except as the driver's connect argument.

Teradata has no schemas: a Teradata "database" is what the app calls a schema.
"""
from __future__ import annotations

import re

from log_config import get_logger

logger = get_logger(__name__)

ORACLE, TERADATA = "oracle", "teradata"
SUPPORTED = (ORACLE, TERADATA)
LABEL = {ORACLE: "Oracle", TERADATA: "Teradata"}
DEFAULT_PORT = {ORACLE: 1521, TERADATA: 1025}

JDBC_DRIVER = {ORACLE: "oracle.jdbc.OracleDriver", TERADATA: "com.teradata.jdbc.TeraDriver"}
# Maven coordinates of the JDBC drivers. Databricks Runtime ships neither, so
# the job cluster that runs Extract / Reconciliation installs them.
JDBC_MAVEN = {ORACLE: "com.oracle.database.jdbc:ojdbc8:23.26.4.0.0",
              TERADATA: "com.teradata.jdbc:terajdbc:20.00.00.65"}
PYTHON_PACKAGE = {ORACLE: "oracledb", TERADATA: "teradatasql"}

# Schemas / databases that belong to the database itself, never migrated.
ORACLE_SYSTEM_SCHEMAS = (
    "SYS", "SYSTEM", "OUTLN", "DBSNMP", "APPQOSSYS", "AUDSYS", "CTXSYS", "DVSYS", "DVF", "GSMADMIN_INTERNAL",
    "LBACSYS", "MDSYS", "OJVMSYS", "OLAPSYS", "ORDDATA", "ORDPLUGINS", "ORDSYS", "SI_INFORMTN_SCHEMA",
    "WMSYS", "XDB", "ANONYMOUS", "XS$NULL", "REMOTE_SCHEDULER_AGENT", "DBSFWUSER", "GGSYS", "GSMCATUSER",
    "GSMUSER", "SYSBACKUP", "SYSDG", "SYSKM", "SYSRAC", "SYS$UMF", "DIP", "MDDATA", "ORACLE_OCM",
    "SPATIAL_CSW_ADMIN_USR", "APEX_PUBLIC_USER", "FLOWS_FILES", "PUBLIC",
)
TERADATA_SYSTEM_DATABASES = (
    "DBC", "SYSLIB", "SYSUDTLIB", "SYSSPATIAL", "SYSBAR", "SYSJDBC", "SYSXML", "SYSUIF", "SYSADMIN",
    "SYSTEMFE", "SYS_CALENDAR", "TD_SYSFNLIB", "TD_SYSXML", "TD_SYSGPL", "TD_SERVER_DB", "TDSTATS",
    "TDQCD", "TDWM", "TDMAPS", "TD_ANALYTICS_DB", "SQLJ", "LOCKLOGSHREDDER", "EXTERNAL_AP", "DEFAULT",
    "ALL", "PUBLIC", "CRASHDUMPS", "DBCMNGR", "SYSTEMUDTLIB", "TDBCMGMT", "TD_METRIC_SVC", "TDAAS_DB",
    "TDAAS_MAINT", "TD_SYSCONTAINERS", "TDMONITOR",
)

# Teradata DBC.ColumnsV.ColumnType codes -> type names
TERADATA_TYPES = {
    "I": "INTEGER", "I1": "BYTEINT", "I2": "SMALLINT", "I8": "BIGINT", "F": "FLOAT", "D": "DECIMAL",
    "N": "NUMBER", "DA": "DATE", "AT": "TIME", "TS": "TIMESTAMP", "TZ": "TIME WITH TIME ZONE",
    "SZ": "TIMESTAMP WITH TIME ZONE", "CF": "CHAR", "CV": "VARCHAR", "CO": "CLOB", "BF": "BYTE",
    "BV": "VARBYTE", "BO": "BLOB", "JN": "JSON", "XM": "XML", "PD": "PERIOD(DATE)", "PS": "PERIOD(TIMESTAMP)",
    "PT": "PERIOD(TIME)", "YR": "INTERVAL YEAR", "MO": "INTERVAL MONTH", "DY": "INTERVAL DAY",
    "HR": "INTERVAL HOUR", "MI": "INTERVAL MINUTE", "SC": "INTERVAL SECOND", "UT": "UDT", "A1": "ARRAY",
    "AN": "ARRAY", "DH": "INTERVAL DAY TO HOUR", "DM": "INTERVAL DAY TO MINUTE", "DS": "INTERVAL DAY TO SECOND",
    "HM": "INTERVAL HOUR TO MINUTE", "HS": "INTERVAL HOUR TO SECOND", "MS": "INTERVAL MINUTE TO SECOND",
    "YM": "INTERVAL YEAR TO MONTH", "++": "TD_ANYTYPE",
}
ORACLE_NUMERIC_TYPES = ("NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE", "INTEGER", "DECIMAL")
TERADATA_NUMERIC_CODES = ("I", "I1", "I2", "I8", "F", "D", "N")


class UnsupportedSourceError(ValueError):
    """Raised for a feature that is not available for Oracle / Teradata yet."""


def is_rdbms(source_type: str) -> bool:
    return (source_type or "").strip().lower() in SUPPORTED


def _check(source_type: str) -> str:
    st = (source_type or "").strip().lower()
    if st not in SUPPORTED:
        raise UnsupportedSourceError(f"'{source_type}' is not an Oracle or Teradata source.")
    return st


def not_supported(source_type: str, feature: str) -> str:
    """Message for a feature this app doesn't offer for Oracle / Teradata yet."""
    return f"{feature} is not supported for {LABEL.get(source_type, source_type)} sources yet."


# ── identifiers, binds and row limits ────────────────────────────────────────

_SIMPLE_IDENT = re.compile(r"^[A-Za-z_][\w$#]*$")


def quote_ident(name: str) -> str:
    """Double-quoted identifier (both databases). Oracle stores unquoted names in
    upper case, so the exact catalogue name must be quoted as-is."""
    return '"' + str(name).replace('"', '""') + '"'


def qualify(schema: str, name: str) -> str:
    return f"{quote_ident(schema)}.{quote_ident(name)}" if schema else quote_ident(name)


def bind_style(source_type: str, stmt: str) -> str:
    """Statements are written with '?' placeholders. python-oracledb wants :1, :2, ...;
    teradatasql takes '?' (qmark) as-is. '?' inside string literals is left alone."""
    st = _check(source_type)
    if st == TERADATA:
        return stmt
    out, n, in_str = [], 0, False
    for ch in stmt:
        if ch == "'":
            in_str = not in_str
        if ch == "?" and not in_str:
            n += 1
            out.append(f":{n}")
        else:
            out.append(ch)
    return "".join(out)


def limit_rows(source_type: str, select_sql: str, n: int) -> str:
    """Row-limited SELECT: Oracle 12c+ FETCH FIRST n ROWS ONLY, Teradata TOP n."""
    st = _check(source_type)
    n = int(n)
    sql = select_sql.strip().rstrip(";")
    if st == ORACLE:
        return f"SELECT * FROM ({sql}) FETCH FIRST {n} ROWS ONLY"
    m = re.match(r"(?is)^\s*(SELECT|SEL)\s+(DISTINCT\s+)?", sql)
    if m and not re.match(r"(?is)^\s*(SELECT|SEL)\s+(DISTINCT\s+)?TOP\s", sql):
        return f"SELECT {m.group(2) or ''}TOP {n} " + sql[m.end():]
    return f"SELECT TOP {n} * FROM ({sql}) AS t"


def probe_query(source_type: str, column_expr: str, table_fq: str) -> str:
    """Most frequent non-NULL value of an expression (Run & compare parameter sampling)."""
    st = _check(source_type)
    base = (f"SELECT {column_expr} AS v FROM {table_fq} WHERE {column_expr} IS NOT NULL "
            f"GROUP BY {column_expr} ORDER BY COUNT(*) DESC")
    if st == ORACLE:
        return base + " FETCH FIRST 1 ROWS ONLY"
    return base.replace("SELECT ", "SELECT TOP 1 ", 1)


# ── connections ──────────────────────────────────────────────────────────────

def split_host_port(server: str, source_type: str) -> tuple[str, int]:
    st = _check(source_type)
    s = (server or "").strip()
    if ":" in s and "/" not in s and "(" not in s:
        host, _, port = s.rpartition(":")
        try:
            return host, int(port)
        except ValueError:
            return s, DEFAULT_PORT[st]
    return s, DEFAULT_PORT[st]


ORACLE_TCPS_PORT = 2484          # conventional Oracle TLS listener port (Autonomous DB, FreeSQL, ...)


def oracle_address(server: str, database: str = "") -> tuple[str, str, int, str]:
    """Parse an Oracle server field into (protocol, host, port, service).

    Accepts host, host:port, host:port/service and an optional tcp:// or
    tcps:// prefix. Without a prefix, port 2484 means TCPS (TLS) — a plain
    TCP connect to a TLS listener is reset by the server (DPY-4011)."""
    s = (server or "").strip()
    proto = ""
    low = s.lower()
    for p in ("tcps://", "tcp://"):
        if low.startswith(p):
            proto, s = p[:-3], s[len(p):]
            break
    hostport, _, service = s.partition("/")
    host, port = split_host_port(hostport, ORACLE)
    if not proto:
        proto = "tcps" if port == ORACLE_TCPS_PORT else "tcp"
    return proto, host, port, (service or database or "").strip()


def oracle_has_service(server: str, database: str = "") -> bool:
    s = (server or "").strip()
    return s.startswith("(") or bool(oracle_address(s, database)[3])


def oracle_dsn(server: str, database: str) -> str:
    """EZConnect(-Plus) DSN: host:port/service, or tcps://host:port/service for
    TLS listeners. A TNS descriptor '(DESCRIPTION=...)' is used as-is."""
    s = (server or "").strip()
    if s.startswith("("):
        return s
    proto, host, port, service = oracle_address(s, database)
    prefix = "tcps://" if proto == "tcps" else ""
    return f"{prefix}{host}:{port}/{service}"


def get_connection(source_type: str, server: str, username: str, password: str,
                   database: str = "", timeout: int = 30, query_timeout: int | None = None, **extra):
    """Driver connection for an Oracle / Teradata source. `extra` may carry
    Teradata 'logmech' (TD2, LDAP, ...)."""
    st = _check(source_type)
    if not (server or "").strip():
        raise ValueError(f"Server / host is required for {LABEL[st]}.")
    if st == ORACLE:
        if not oracle_has_service(server, database):
            raise ValueError("Service name (Database field) is required for Oracle.")
        import oracledb                                   # thin mode: pure Python, no client libraries
        conn = oracledb.connect(user=username, password=password, dsn=oracle_dsn(server, database),
                                tcp_connect_timeout=float(timeout),
                                # shared / cloud listeners (FreeSQL, ADB) reset some connects: retry
                                retry_count=3, retry_delay=2)
        if query_timeout:
            try:
                conn.call_timeout = int(query_timeout) * 1000   # milliseconds
            except Exception:
                pass
        return conn
    import teradatasql
    host, port = split_host_port(server, TERADATA)
    params = {"host": host, "user": username, "password": password, "dbs_port": str(port),
              "connect_timeout": str(int(timeout) * 1000), "tmode": "DEFAULT"}
    if (database or "").strip():
        params["database"] = database.strip()
    if query_timeout:
        params["request_timeout"] = str(int(query_timeout))
    if extra.get("logmech"):
        params["logmech"] = str(extra["logmech"])
    return teradatasql.connect(**params)


def connect_cfg(cfg: dict, password: str, timeout: int = 30, query_timeout: int | None = None):
    """get_connection from a saved source config dict."""
    return get_connection((cfg or {}).get("source_type", ""), (cfg or {}).get("server", ""),
                          (cfg or {}).get("username", ""), password, database=(cfg or {}).get("database", ""),
                          timeout=timeout, query_timeout=query_timeout, logmech=(cfg or {}).get("logmech", ""))


def _close(conn):
    try:
        conn.close()
    except Exception:
        pass


def _hint(st: str, msg: str) -> str:
    low = msg.lower()
    if st == ORACLE:
        if "ora-01017" in low or "invalid username/password" in low:
            return " — Username/password rejected by Oracle."
        if "ora-12514" in low or "dpy-6001" in low or "service" in low and "not" in low:
            return " — Service name not known to the listener. Check the Database (service name) field."
        if "dpy-4011" in low or "connection reset" in low or "closed the connection" in low:
            return (" — The listener closed the connection. If it is a TLS (TCPS) listener, use "
                    "tcps://host:port (port 2484 is treated as TCPS automatically); also check "
                    "firewall / allow-listing of this app's outbound IP.")
        if "dpy-6005" in low or "timed out" in low or "timeout" in low or "refused" in low:
            return " — Cannot reach the Oracle listener. Check host/port and firewall / allow-listing."
    else:
        if "8017" in low or "user, password" in low or "logon" in low and "invalid" in low:
            return " — Username/password rejected by Teradata."
        if "timeout" in low or "refused" in low or "cannot connect" in low or "unreachable" in low:
            return " — Cannot reach Teradata. Check host/port (default 1025) and firewall / allow-listing."
    if "no module named" in low:
        return f" — Install the {PYTHON_PACKAGE[st]} package (requirements.txt)."
    return ""


def test_connection(source_type: str, server: str, username: str, password: str,
                    database: str = "", **extra) -> dict:
    st = _check(source_type)
    try:
        conn = get_connection(st, server, username, password, database=database, timeout=20, **extra)
    except Exception as e:
        msg = str(e)
        logger.error("%s connection test failed: %s", LABEL[st], msg[:300])
        return {"success": False, "error": msg + _hint(st, msg)}
    try:
        cur = conn.cursor()
        version = ""
        try:
            if st == ORACLE:
                cur.execute("SELECT banner FROM v$version WHERE ROWNUM = 1")
            else:
                cur.execute("SELECT InfoData FROM DBC.DBCInfoV WHERE InfoKey = 'VERSION'")
            row = cur.fetchone()
            version = str(row[0]) if row else ""
        except Exception:
            # v$version needs SELECT_CATALOG_ROLE; a plain query proves the login
            cur.execute("SELECT 1 FROM DUAL" if st == ORACLE else "SELECT 1")
            cur.fetchone()
            version = getattr(conn, "version", "") or "Connected"
        prefix = "" if st == ORACLE or version.lower().startswith("teradata") else "Teradata "
        return {"success": True, "server_version": prefix + str(version), "method": PYTHON_PACKAGE[st]}
    except Exception as e:
        msg = str(e)
        return {"success": False, "error": msg + _hint(st, msg)}
    finally:
        _close(conn)


# ── catalogue queries ────────────────────────────────────────────────────────

def _in_list(values) -> str:
    return ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)


def _owner_filter(st: str, column: str, schema_filter: str = "", default_db: str = "") -> str:
    """WHERE fragment restricting the schema (Oracle owner / Teradata database)."""
    if schema_filter:
        return f"{column} = '{schema_filter.replace(chr(39), chr(39) * 2)}'"
    if st == TERADATA and default_db:
        return f"{column} = '{default_db.replace(chr(39), chr(39) * 2)}'"
    system = ORACLE_SYSTEM_SCHEMAS if st == ORACLE else TERADATA_SYSTEM_DATABASES
    return f"{column} NOT IN ({_in_list(system)})"


def list_schemas(source_type: str, conn) -> list[str]:
    st = _check(source_type)
    cur = conn.cursor()
    if st == ORACLE:
        try:
            cur.execute("SELECT username FROM all_users WHERE oracle_maintained = 'N' ORDER BY username")
        except Exception:
            cur.execute(f"SELECT username FROM all_users WHERE username NOT IN ({_in_list(ORACLE_SYSTEM_SCHEMAS)}) "
                        "ORDER BY username")
    else:
        cur.execute("SELECT TRIM(DatabaseName) FROM DBC.DatabasesV WHERE DBKind IN ('D', 'U') "
                    f"AND DatabaseName NOT IN ({_in_list(TERADATA_SYSTEM_DATABASES)}) ORDER BY 1")
    return [r[0] for r in cur.fetchall()]


def list_tables(source_type: str, conn, schema_filter: str = "", default_db: str = "") -> list[dict]:
    """[{schema, table, full_name, col_count, row_estimate}] for base tables."""
    st = _check(source_type)
    cur = conn.cursor()
    if st == ORACLE:
        cur.execute(f"""
            SELECT t.owner, t.table_name, NVL(t.num_rows, 0),
                   (SELECT COUNT(*) FROM all_tab_columns c WHERE c.owner = t.owner AND c.table_name = t.table_name)
            FROM all_tables t
            WHERE {_owner_filter(st, 't.owner', schema_filter)}
              AND t.nested = 'NO' AND t.secondary = 'N' AND t.table_name NOT LIKE 'BIN$%'
            ORDER BY t.owner, t.table_name""")
        rows = cur.fetchall()
    else:
        cur.execute(f"""
            SELECT TRIM(t.DatabaseName), TRIM(t.TableName),
                   (SELECT COUNT(*) FROM DBC.ColumnsV c
                     WHERE c.DatabaseName = t.DatabaseName AND c.TableName = t.TableName)
            FROM DBC.TablesV t
            WHERE t.TableKind IN ('T', 'O') AND {_owner_filter(st, 't.DatabaseName', schema_filter, default_db)}
            ORDER BY 1, 2""")
        base = cur.fetchall()
        counts = teradata_row_counts(conn, schema_filter or default_db)
        rows = [(r[0], r[1], counts.get(f"{r[0]}.{r[1]}".lower(), 0), r[2]) for r in base]
    return [{"schema": r[0], "table": r[1], "full_name": f"{r[0]}.{r[1]}",
             "row_estimate": int(r[2] or 0), "col_count": int(r[3] or 0)} for r in rows]


def teradata_row_counts(conn, database: str = "") -> dict:
    """{"db.table": rows} from collected statistics (DBC.TableStatsV); best effort."""
    out = {}
    try:
        cur = conn.cursor()
        where = f"AND DatabaseName = '{database.replace(chr(39), chr(39) * 2)}'" if database else ""
        cur.execute("SELECT TRIM(DatabaseName), TRIM(TableName), MAX(RowCount) FROM DBC.TableStatsV "
                    f"WHERE IndexNumber = 1 {where} GROUP BY 1, 2")
        for r in cur.fetchall():
            out[f"{r[0]}.{r[1]}".lower()] = int(r[2] or 0)
    except Exception as e:
        logger.info("Teradata row counts skipped: %s", str(e)[:200])
    return out


def _type_name(st: str, dtype, length, precision, scale) -> str:
    if st == TERADATA:
        code = str(dtype or "").strip().upper()
        name = TERADATA_TYPES.get(code, code or "UNKNOWN")
        if code in ("CF", "CV", "BF", "BV") and length:
            return f"{name}({int(length)})"
        if code in ("D", "N") and precision:
            return f"{name}({int(precision)},{int(scale or 0)})"
        return name
    name = str(dtype or "").upper()
    if name in ("VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "RAW") and length:
        return f"{name}({int(length)})"
    if name == "NUMBER" and precision is not None:
        return f"NUMBER({int(precision)},{int(scale or 0)})"
    return name


def table_columns(source_type: str, conn, schema: str = "", table: str = "", schema_filter: str = "",
                  default_db: str = "") -> dict:
    """{"schema.table" (lower): [{column, data_type, is_nullable, precision, scale, max_length, ordinal,
    numeric}]}. One table (schema + table) or every table in the schema filter."""
    st = _check(source_type)
    cur = conn.cursor()
    if st == ORACLE:
        where = (f"c.owner = :1 AND c.table_name = :2" if table else _owner_filter(st, "c.owner", schema_filter))
        sql = f"""SELECT c.owner, c.table_name, c.column_name, c.data_type, c.data_length, c.data_precision,
                         c.data_scale, c.nullable, c.column_id
                  FROM all_tab_columns c WHERE {where} ORDER BY c.owner, c.table_name, c.column_id"""
        cur.execute(sql, [schema, table]) if table else cur.execute(sql)
    else:
        where = ("c.DatabaseName = ? AND c.TableName = ?" if table
                 else _owner_filter(st, "c.DatabaseName", schema_filter, default_db))
        sql = f"""SELECT TRIM(c.DatabaseName), TRIM(c.TableName), TRIM(c.ColumnName), TRIM(c.ColumnType),
                         c.ColumnLength, c.DecimalTotalDigits, c.DecimalFractionalDigits, c.Nullable, c.ColumnId
                  FROM DBC.ColumnsV c WHERE {where} ORDER BY 1, 2, c.ColumnId"""
        cur.execute(sql, [schema, table]) if table else cur.execute(sql)
    out: dict = {}
    for r in cur.fetchall():
        dtype = r[3]
        numeric = (str(dtype or "").strip().upper() in TERADATA_NUMERIC_CODES if st == TERADATA
                   else str(dtype or "").upper() in ORACLE_NUMERIC_TYPES)
        out.setdefault(f"{r[0]}.{r[1]}".lower(), []).append({
            "schema": r[0], "table": r[1], "column": r[2],
            "data_type": _type_name(st, dtype, r[4], r[5], r[6]),
            "is_nullable": str(r[7] or "").upper() in ("Y", "YES"),
            "max_length": r[4], "precision": r[5], "scale": r[6], "ordinal": r[8], "numeric": numeric,
        })
    return out


def row_count(source_type: str, conn, schema: str, table: str) -> int:
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {qualify(schema, table)}")
    row = cur.fetchone()
    return int(row[0] or 0) if row else 0


# ── code objects ─────────────────────────────────────────────────────────────

_MEMBER = re.compile(r"(?im)^[ \t]*(PROCEDURE|FUNCTION)\s+(\"?[\w$#]+\"?)")


def split_oracle_package(owner: str, package: str, body: str) -> list[dict]:
    """Members of a PACKAGE BODY as stand-alone CREATE OR REPLACE PROCEDURE /
    FUNCTION objects named owner.package.member, so each converts on its own.
    Package-level declarations are kept in a comment on each member."""
    text = (body or "").replace("\t", "    ")
    starts = [m for m in _MEMBER.finditer(text)]
    if not starts:
        return []
    # Members sit at the package's own indentation; deeper ones are local
    # subprograms declared inside a member and stay part of it.
    indent = lambda m: len(m.group(0)) - len(m.group(0).lstrip(" "))
    top = min(indent(m) for m in starts)
    starts = [m for m in starts if indent(m) == top]
    preamble = text[:starts[0].start()]
    preamble = re.sub(r"(?is)^\s*(?:CREATE\s+(?:OR\s+REPLACE\s+)?)?PACKAGE\s+BODY\s+[\w.\"$#]+\s+(?:IS|AS)\s*", "",
                      preamble).strip()
    members = []
    for i, m in enumerate(starts):
        end = starts[i + 1].start() if i + 1 < len(starts) else len(text)
        chunk = text[m.start():end].rstrip()
        if i + 1 == len(starts):            # drop the package's own END [name];
            chunk = re.sub(r"(?is)\bEND\s+(?:\"?" + re.escape(package) + r"\"?\s*)?;\s*/?\s*$", "", chunk).rstrip()
            if not re.search(r"(?i)\bEND\b[^;]*;\s*$", chunk):
                chunk += "\nEND;"
        # forward declarations (no IS/AS body) are not members
        head = chunk.split(";", 1)[0]
        if not re.search(r"(?i)\b(IS|AS)\b", head):
            continue
        kind = m.group(1).upper()
        name = m.group(2).strip('"')
        note = (f"-- Member of package {owner}.{package}. Package-level declarations:\n"
                + "\n".join("-- " + ln for ln in preamble.splitlines() if ln.strip()) + "\n") if preamble else ""
        members.append({"kind": "stored_procedure" if kind == "PROCEDURE" else "udf",
                        "name": f"{owner}.{package}.{name}",
                        "code": note + "CREATE OR REPLACE " + chunk.lstrip() + "\n"})
    return members


def _oracle_code_objects(conn, schema_filter: str = "") -> list[tuple[str, str, str]]:
    """[(object_type, "owner.name", code)] for procedures, functions, package members and views."""
    cur = conn.cursor()
    owner_where = _owner_filter(ORACLE, "owner", schema_filter)
    objs = []
    # ALL_PROCEDURES lists what exists; ALL_SOURCE holds the text.
    cur.execute(f"""SELECT owner, name, type, text FROM all_source
                    WHERE type IN ('PROCEDURE', 'FUNCTION', 'PACKAGE BODY') AND {owner_where}
                    ORDER BY owner, name, type, line""")
    sources: dict = {}
    order = []
    for owner, name, typ, text in cur.fetchall():
        key = (owner, name, typ)
        if key not in sources:
            sources[key] = []
            order.append(key)
        sources[key].append(text or "")
    for owner, name, typ in order:
        code = "".join(sources[(owner, name, typ)])
        if typ == "PACKAGE BODY":
            for mem in split_oracle_package(owner, name, code):
                objs.append((mem["kind"], mem["name"], mem["code"]))
            continue
        kind = "stored_procedure" if typ == "PROCEDURE" else "udf"
        objs.append((kind, f"{owner}.{name}", "CREATE OR REPLACE " + code.lstrip()))
    cur.execute(f"SELECT owner, view_name, text FROM all_views WHERE {owner_where} ORDER BY owner, view_name")
    for owner, name, text in cur.fetchall():
        objs.append(("view", f"{owner}.{name}",
                     f"CREATE OR REPLACE VIEW {qualify(owner, name)} AS\n{(text or '').strip()}"))
    return objs


def _teradata_show(cur, kind: str, db: str, name: str) -> str:
    try:
        cur.execute(f"SHOW {kind} {qualify(db, name)}")
        parts = []
        while True:
            for r in cur.fetchall():
                parts.append(str(r[0] or ""))
            if not cur.nextset():
                break
        return "\n".join(parts).replace("\r", "\n")
    except Exception as e:
        logger.info("SHOW %s %s.%s failed: %s", kind, db, name, str(e)[:160])
        return ""


def _teradata_code_objects(conn, schema_filter: str = "", default_db: str = "") -> list[tuple[str, str, str]]:
    """[(object_type, "db.name", code)] for views, procedures, macros and functions."""
    cur = conn.cursor()
    cur.execute(f"""SELECT TRIM(DatabaseName), TRIM(TableName), TableKind, RequestText FROM DBC.TablesV
                    WHERE TableKind IN ('V', 'P', 'E', 'M', 'F', 'R', 'A')
                      AND {_owner_filter(TERADATA, 'DatabaseName', schema_filter, default_db)}
                    ORDER BY 1, 2""")
    rows = cur.fetchall()
    objs = []
    for db, name, kind, text in rows:
        kind = (kind or "").strip().upper()
        if kind == "V":
            code = _teradata_show(cur, "VIEW", db, name) or (text or "")
            objs.append(("view", f"{db}.{name}", code))
        elif kind in ("P", "E"):
            code = _teradata_show(cur, "PROCEDURE", db, name) or (text or "")
            objs.append(("stored_procedure", f"{db}.{name}", code))
        elif kind == "M":
            # Macros: parameterised SQL run with EXEC — migrated like a procedure
            code = _teradata_show(cur, "MACRO", db, name) or (text or "")
            objs.append(("stored_procedure", f"{db}.{name}", code))
        else:
            code = _teradata_show(cur, "FUNCTION", db, name) or (text or "")
            objs.append(("udf", f"{db}.{name}", code))
    return objs


def code_objects(source_type: str, conn, schema_filter: str = "", default_db: str = ""):
    st = _check(source_type)
    if st == ORACLE:
        return _oracle_code_objects(conn, schema_filter)
    return _teradata_code_objects(conn, schema_filter, default_db)


_ORACLE_DEP_TYPE = {"PROCEDURE": "P", "PACKAGE": "P", "PACKAGE BODY": "P", "FUNCTION": "FN",
                    "TABLE": "U", "VIEW": "V", "SYNONYM": "SN", "SEQUENCE": "SO", "TYPE": "TT"}


def dependencies(source_type: str, conn, schema_filter: str = "") -> dict:
    """{"owner.name" (lower): [live dependency dicts]} — the shape dependency_analysis
    reads (server/database/schema/name/type/exists). Oracle only (ALL_DEPENDENCIES);
    Teradata has no catalogue view, so its dependencies come from parsing the SQL."""
    st = _check(source_type)
    if st != ORACLE:
        return {}
    cur = conn.cursor()
    cur.execute(f"""SELECT owner, name, type, referenced_owner, referenced_name, referenced_type,
                           referenced_link_name
                    FROM all_dependencies
                    WHERE {_owner_filter(ORACLE, 'owner', schema_filter)}
                      AND referenced_owner NOT IN ('SYS', 'PUBLIC', 'SYSTEM')
                      AND type IN ('PROCEDURE', 'FUNCTION', 'PACKAGE BODY', 'VIEW', 'TRIGGER')""")
    out: dict = {}
    for owner, name, typ, r_owner, r_name, r_type, r_link in cur.fetchall():
        out.setdefault(f"{owner}.{name}".lower(), []).append({
            "server": r_link or "", "database": "", "schema": r_owner or "", "name": r_name,
            "type": _ORACLE_DEP_TYPE.get((r_type or "").upper(), ""), "exists": None})
    return out


def foreign_keys(source_type: str, conn, schema_filter: str = "", default_db: str = "") -> dict:
    """{"schema.table" (lower): ["parent_schema.parent_table", ...]}."""
    st = _check(source_type)
    cur = conn.cursor()
    out: dict = {}
    try:
        if st == ORACLE:
            cur.execute(f"""SELECT c.owner, c.table_name, p.owner, p.table_name
                            FROM all_constraints c
                            JOIN all_constraints p ON p.owner = c.r_owner AND p.constraint_name = c.r_constraint_name
                            WHERE c.constraint_type = 'R' AND {_owner_filter(st, 'c.owner', schema_filter)}""")
        else:
            cur.execute(f"""SELECT TRIM(ChildDB), TRIM(ChildTable), TRIM(ParentDB), TRIM(ParentTable)
                            FROM DBC.All_RI_ChildrenV
                            WHERE {_owner_filter(st, 'ChildDB', schema_filter, default_db)}""")
        for r in cur.fetchall():
            parent = f"{r[2]}.{r[3]}"
            lst = out.setdefault(f"{r[0]}.{r[1]}".lower(), [])
            if parent not in lst:
                lst.append(parent)
    except Exception as e:
        logger.info("%s foreign-key lookup skipped: %s", LABEL[st], str(e)[:200])
    return out


def load_objects(source_type: str, server: str, username: str, password: str, database: str = "",
                 schema_filter: str = "", **extra) -> dict:
    """Procedures, views and functions for the Convert screen, grouped like the other sources."""
    st = _check(source_type)
    try:
        conn = get_connection(st, server, username, password, database=database, timeout=30, **extra)
    except Exception as e:
        msg = str(e)
        return {"success": False, "error": msg + _hint(st, msg)}
    grouped = {"stored_procedure": [], "view": [], "udf": []}
    desc = {"stored_procedure": "Stored procedure", "view": "SQL View", "udf": "User-defined function"}
    try:
        for kind, key, code in code_objects(st, conn, schema_filter, database if st == TERADATA else ""):
            grouped[kind].append({"key": key, "name": key.split(".")[-1], "description": desc[kind],
                                  "code": code, "object_type": kind, "source_type": st})
        total = sum(len(v) for v in grouped.values())
        return {"success": True, "grouped": grouped, "total": total, "source_type": st, "database": database}
    except Exception as e:
        logger.exception("Failed to load %s objects", LABEL[st])
        return {"success": False, "error": str(e)}
    finally:
        _close(conn)


# ── Databricks-side JDBC ─────────────────────────────────────────────────────

def jdbc_url(source_type: str, server: str, database: str = "", **extra) -> str:
    st = _check(source_type)
    if st == ORACLE:
        s = (server or "").strip()
        if s.startswith("("):
            return f"jdbc:oracle:thin:@{s}"
        proto, host, port, service = oracle_address(s, database)
        if proto == "tcps":
            return f"jdbc:oracle:thin:@tcps://{host}:{port}/{service}"
        return f"jdbc:oracle:thin:@//{host}:{port}/{service}"
    host, port = split_host_port(server, TERADATA)
    parts = [f"DBS_PORT={port}", "CHARSET=UTF8"]
    if (database or "").strip():
        parts.append(f"DATABASE={database.strip()}")
    if extra.get("logmech"):
        parts.append(f"LOGMECH={extra['logmech']}")
    return f"jdbc:teradata://{host}/" + ",".join(parts)


# Oracle session formats so a watermark string like '2024-01-31 10:00:00' compares
# with DATE / TIMESTAMP columns the same on every database (no NLS surprises).
ORACLE_SESSION_INIT = ("BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_DATE_FORMAT = ''YYYY-MM-DD HH24:MI:SS'''; "
                       "EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_TIMESTAMP_FORMAT = ''YYYY-MM-DD HH24:MI:SS.FF'''; END;")


def jdbc_options(source_type: str, cfg: dict, password_placeholder: str = "<password>") -> dict:
    """Spark JDBC reader options (format("jdbc")) for the source. The password is a
    placeholder: notebooks fill it from the job parameter, never from this dict."""
    st = _check(source_type)
    opts = {"url": jdbc_url(st, cfg.get("server", ""), cfg.get("database", ""), logmech=cfg.get("logmech", "")),
            "driver": JDBC_DRIVER[st], "user": cfg.get("username", ""), "password": password_placeholder,
            "fetchsize": "10000"}
    if st == ORACLE:
        opts["sessionInitStatement"] = ORACLE_SESSION_INIT
        opts["oracle.jdbc.mapDateToTimestamp"] = "true"     # Oracle DATE carries a time of day
    return opts


# Metadata tables in Unity Catalog can carry the catalogManaged (catalog commits)
# Delta feature, readable only on DBR 16.4+; 15.4 fails with
# DELTA_UNSUPPORTED_FEATURES_FOR_READ. Default to 17.3 LTS, or the workspace's
# newest LTS runtime when it can be listed.
DEFAULT_JDBC_SPARK_VERSION = "17.3.x-scala2.13"
MIN_JDBC_RUNTIME = (16, 4)


def runtime_tuple(key: str):
    m = re.match(r"^(\d+)\.(\d+)\.x-", key or "")
    return (int(m.group(1)), int(m.group(2))) if m else None


def pick_lts_spark_version(versions) -> str:
    """Newest standard LTS runtime key from /api/2.0/clusters/spark-versions
    (no ML / GPU / Photon / aarch64 variants), or "" when none qualifies."""
    best, best_v = "", None
    for v in versions or []:
        key, name = (v or {}).get("key", ""), (v or {}).get("name", "")
        if "LTS" not in name or not re.match(r"^\d+\.\d+\.x-scala[\d.]+$", key):
            continue
        t = runtime_tuple(key)
        if t and t >= MIN_JDBC_RUNTIME and (best_v is None or t > best_v):
            best, best_v = key, t
    return best


def job_cluster_spec(host: str = "", node_type: str = "", spark_version: str = "") -> dict:
    """Classic single-node job cluster for JDBC tasks. Serverless compute only
    allows the vendor connectors (sqlserver, snowflake, ...) and no Maven JARs,
    so Oracle / Teradata reads need classic compute."""
    h = (host or "").lower()
    default_node = ("Standard_D4ds_v5" if "azuredatabricks" in h else
                    "n2-standard-4" if "gcp.databricks" in h else "m5d.xlarge")
    return {"spark_version": spark_version or DEFAULT_JDBC_SPARK_VERSION,
            "node_type_id": node_type or default_node,
            "num_workers": 0,
            "data_security_mode": "SINGLE_USER",
            "spark_conf": {"spark.databricks.cluster.profile": "singleNode", "spark.master": "local[*, 4]"},
            "custom_tags": {"ResourceClass": "SingleNode", "application": "migration-studio"}}


def maven_library(source_type: str) -> dict:
    return {"maven": {"coordinates": JDBC_MAVEN[_check(source_type)]}}
