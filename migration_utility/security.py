"""Shared security guards used by the API routes.

Three things live here so every route applies them the same way:

* Role policy: which app role a request needs (Viewer < Developer < Admin).
  routes/auth.py's login_required calls ``required_role()`` on every request,
  so a route cannot forget to check the role.
* Stored-secret policy: the PAT / source passwords in the secret scope are
  only ever sent to the host they were saved for. A request that names a
  different host must bring its own credentials.
* Read-only SQL check for SQL typed by users or written by the AI assistant.
"""
from __future__ import annotations

import ipaddress
import os
import re
import socket
from urllib.parse import urlparse

# ── Roles ─────────────────────────────────────────────────────────────────────

ROLE_RANK = {"Viewer": 0, "Developer": 1, "Admin": 2}

_MUTATING_METHODS = {"POST", "PUT", "PATCH", "DELETE"}

# Admin-only regardless of method: workspace configuration, secrets,
# infrastructure provisioning, user management, metadata wipes.
_ADMIN_PATHS = (
    "/api/v1/admin/",
    "/api/v1/settings/secrets",
    "/api/v1/settings/clean-metadata",
    "/api/v1/deploy-infra-stream",
)
_ADMIN_WRITE_PATHS: tuple[str, ...] = ()

# Settings keys a Developer may change through POST /deploy-config (Pipeline
# Studio saves the source and the medallion layer mapping there). Everything
# else -- workspace host, tokens, Azure / DevOps / infrastructure settings --
# is Admin-only, because the stored secrets follow the saved hosts.
DEVELOPER_CONFIG_KEYS = {"source", "selected_setting", "existing_setting",
                         "metadata_catalog", "metadata_schema"}


def protected_config_changes(incoming: dict, existing: dict) -> list[str]:
    """Top-level settings keys a non-Admin request is trying to change."""
    from secrets_helper import is_masked
    changed = []
    for key, value in (incoming or {}).items():
        if key in DEVELOPER_CONFIG_KEYS:
            continue
        if isinstance(value, str) and is_masked(value):
            continue
        old = (existing or {}).get(key)
        if key == "databricks_host":
            if host_key(value) == host_key(old):
                continue
        elif value == old or (value in ("", None) and old in ("", None)):
            continue
        changed.append(key)
    return sorted(changed)


def source_server_change_needs_password(incoming_src: dict | None, existing_src: dict | None) -> bool:
    """True when a save points the saved source at a different server without
    typing its password (the stored password would otherwise follow it)."""
    from secrets_helper import is_masked
    if not isinstance(incoming_src, dict):
        return False
    existing_src = existing_src if isinstance(existing_src, dict) else {}
    new_srv = {_norm_server(incoming_src.get(k)) for k in _SERVER_KEYS} - {""}
    old_srv = {_norm_server(existing_src.get(k)) for k in _SERVER_KEYS} - {""}
    if not new_srv or new_srv <= old_srv:
        return False
    pw = incoming_src.get("password") or ""
    return not pw or is_masked(pw)

# POST endpoints that only read or test something and change nothing, so a
# Viewer may call them. Everything else that mutates needs Developer.
_VIEWER_POST_ALLOW = (
    "/api/v1/auth/",
    "/api/v1/audit/events",          # user/severity are set server-side
    "/api/v1/genie/start",
    "/api/v1/genie/message",
    "/api/v1/genie/fm/chat",
    "/api/v1/finops/estimate",
    "/api/v1/finops/ask",
    "/api/v1/dq/summary",
    "/api/v1/recon/data",
    "/api/v1/schema/compare/results",
    "/api/v1/datamodel/pr-status",
    "/api/v1/notebooks/validate/execute/status",
    "/api/v1/unity-catalog/tables",
    "/api/v1/workflow/list-tables",
    "/api/v1/migrate/list-tables",
    "/api/v1/migrate/describe-table",
    "/api/v1/migrate/warehouses",
)


def role_at_least(role: str | None, needed: str) -> bool:
    return ROLE_RANK.get(role or "", -1) >= ROLE_RANK[needed]


def required_role(path: str, method: str) -> str:
    """Minimum app role needed for ``method path``."""
    method = (method or "GET").upper()
    if any(path.startswith(p) for p in _ADMIN_PATHS):
        return "Admin"
    if method in _MUTATING_METHODS:
        if any(path.startswith(p) for p in _ADMIN_WRITE_PATHS):
            return "Admin"
        if any(path.startswith(p) for p in _VIEWER_POST_ALLOW):
            return "Viewer"
        return "Developer"
    return "Viewer"


# ── Stored secrets only go to the saved host ─────────────────────────────────

def host_key(host: str | None) -> str:
    """Lower-case hostname (no scheme, path or default port) for comparison."""
    host = (host or "").strip()
    if not host:
        return ""
    if "://" not in host:
        host = "https://" + host
    try:
        parsed = urlparse(host)
    except ValueError:
        return ""
    name = (parsed.hostname or "").lower().rstrip(".")
    if parsed.port and parsed.port != 443:
        return f"{name}:{parsed.port}"
    return name


def trusted_databricks_hosts() -> set[str]:
    """The workspace this app runs in plus the host saved in Settings."""
    hosts = {host_key(os.environ.get("DATABRICKS_HOST", ""))}
    try:
        from config_cache import get_config
        hosts.add(host_key((get_config() or {}).get("databricks_host", "")))
    except Exception:
        pass
    hosts.discard("")
    return hosts


def may_use_stored_secret(host: str | None) -> bool:
    return bool(host_key(host)) and host_key(host) in trusted_databricks_hosts()


def is_safe_outbound_url(url: str | None) -> tuple[bool, str]:
    """https only, and the host must not resolve to a private/internal address."""
    url = (url or "").strip()
    if not url:
        return False, "URL is required"
    try:
        parsed = urlparse(url if "://" in url else "https://" + url)
    except ValueError:
        return False, "Invalid URL"
    if parsed.scheme != "https":
        return False, "Only https:// URLs are allowed"
    name = parsed.hostname
    if not name:
        return False, "Invalid URL"
    try:
        infos = socket.getaddrinfo(name, parsed.port or 443, proto=socket.IPPROTO_TCP)
    except OSError:
        return False, f"Cannot resolve host {name}"
    for info in infos:
        try:
            ip = ipaddress.ip_address(info[4][0])
        except ValueError:
            return False, "Invalid address"
        if (ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved
                or ip.is_multicast or ip.is_unspecified):
            return False, f"Host {name} resolves to an internal address"
    return True, ""


STORED_SECRET_HOST_ERROR = (
    "Saved credentials can only be used with the saved Databricks workspace. "
    "Enter a token to test a different workspace."
)


def resolve_databricks_credentials(host: str | None, token: str | None,
                                   default_host: str = "") -> tuple[str, str, str]:
    """Return ``(host, token, error)`` for a Databricks call made on a request.

    * No host in the request -> the saved/default host.
    * Token typed in the request -> used as-is, but the host must be a public
      https address (no SSRF into internal networks).
    * Token empty or masked -> the stored PAT, only if the host is the saved one.
    """
    from config_cache import normalize_host, get_databricks_token
    from secrets_helper import is_masked

    host = normalize_host(host or default_host or "")
    token = (token or "").strip()
    if not host:
        return "", "", "Databricks host is required"
    if token and not is_masked(token):
        if not may_use_stored_secret(host):
            ok, why = is_safe_outbound_url(host)
            if not ok:
                return "", "", why
        return host, token, ""
    if not may_use_stored_secret(host):
        return "", "", STORED_SECRET_HOST_ERROR
    return host, get_databricks_token() or "", ""


# ── Read-only SQL ─────────────────────────────────────────────────────────────

_READ_START = {"SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "VALUES", "LIST"}
# Statements must start with a read keyword, so only words that could smuggle
# a write into a read-looking statement (e.g. ``WITH x AS (...) INSERT ...``)
# need scanning for. Function names such as replace() stay allowed.
_WRITE_WORDS = {
    "INSERT", "UPDATE", "DELETE", "MERGE", "DROP", "CREATE", "ALTER", "TRUNCATE",
    "GRANT", "REVOKE", "COPY", "OPTIMIZE", "VACUUM", "RESTORE", "REFRESH", "CALL",
    "CACHE", "UNCACHE", "MSCK", "UNDROP",
}
# String literals, quoted identifiers and comments, in that order.
_SQL_TOKEN_RE = re.compile(
    r"'(?:[^'\\]|\\.|'')*'"
    r'|"(?:[^"\\]|\\.|"")*"'
    r"|`(?:[^`]|``)*`"
    r"|--[^\n]*"
    r"|/\*.*?\*/",
    re.S,
)


def is_read_only_sql(sql: str | None) -> tuple[bool, str]:
    """Allow a single read-only statement; reject anything that can write.

    Comments, string literals and quoted identifiers are removed before the
    check, so neither a leading comment nor a CTE can hide a write.
    """
    text = _SQL_TOKEN_RE.sub(" ", sql or "")
    if "/*" in text or "'" in text or '"' in text or "`" in text:
        return False, "Unterminated comment or quote in SQL"
    text = text.strip().rstrip(";").strip()
    if not text:
        return False, "SQL is empty"
    if ";" in text:
        return False, "Only one SQL statement can be run at a time"
    words = re.findall(r"[A-Za-z_][A-Za-z0-9_]*", text)
    if not words or words[0].upper() not in _READ_START:
        return False, "Only read-only queries (SELECT, WITH, SHOW, DESCRIBE, EXPLAIN) can be run here"
    blocked = sorted({w.upper() for w in words} & _WRITE_WORDS)
    if blocked:
        return False, f"Read-only queries only: {', '.join(blocked)} is not allowed"
    return True, ""


# ── Per-request stored-credential helpers ────────────────────────────────────

def stored_databricks_token_for(host: str | None) -> str:
    """The stored PAT, but only for the saved workspace.

    An empty host means the caller falls back to the saved host itself, so
    the stored token is fine there. Any other host gets "" (the request must
    then bring its own token)."""
    from config_cache import get_databricks_token
    if not (host or "").strip() or may_use_stored_secret(host):
        return get_databricks_token() or ""
    return ""


_SERVER_KEYS = ("server", "host", "account", "account_url", "base_url", "instance_url", "endpoint")


def _norm_server(value: str | None) -> str:
    v = (value or "").strip().lower()
    if v.startswith("tcp:"):
        v = v[4:]
    if "://" in v:
        v = v.split("://", 1)[1]
    v = v.split("/", 1)[0].split(",", 1)[0]
    if v.endswith(":1433") or v.endswith(":443"):
        v = v.rsplit(":", 1)[0]
    return v


def saved_source_servers() -> set[str]:
    try:
        from config_cache import get_config
        src = (get_config() or {}).get("source") or {}
    except Exception:
        return set()
    if not isinstance(src, dict):
        return set()
    return {s for s in (_norm_server(src.get(k)) for k in _SERVER_KEYS) if s}


def may_use_stored_source_password(server: str | None) -> bool:
    return not (server or "").strip() or _norm_server(server) in saved_source_servers()


def stored_source_password_for(server: str | None, source_type: str = "") -> str:
    """The stored source password, but only for the source server saved in
    Settings (or when no server is given and the saved one is used)."""
    if not may_use_stored_source_password(server):
        return ""
    from config_cache import get_source_password
    return get_source_password(source_type=source_type)


# ── SQL quoting ───────────────────────────────────────────────────────────────
# Databricks SQL treats backslash as an escape character inside string
# literals, so doubling single quotes alone is not enough: "\'" ends the
# literal. These helpers are the one place SQL text gets quoted.

def dbsql_literal(value) -> str:
    """A Databricks SQL string literal (or NULL)."""
    if value is None:
        return "NULL"
    s = str(value).replace("\x00", "")
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def dbsql_like_contains(value) -> str:
    """A LIKE pattern literal matching values that contain ``value`` verbatim."""
    s = str(value or "").replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return dbsql_literal("%" + s + "%")


def bq(name) -> str:
    """Backtick-quoted Databricks identifier."""
    return "`" + str(name or "").replace("`", "``") + "`"


def bracket_ident(name) -> str:
    """[bracket]-quoted T-SQL identifier."""
    return "[" + str(name or "").replace("]", "]]") + "]"


def dquote_ident(name) -> str:
    """"double-quoted" identifier (Snowflake, Redshift, Postgres)."""
    return '"' + str(name or "").replace('"', '""') + '"'


_SOURCE_NAME_RE = re.compile(r"^[A-Za-z0-9_$#@\-]{1,128}$")


def safe_source_name(value, what: str = "name") -> str:
    """Database / schema names that get placed into source-system SQL.

    Letters, digits and _ $ # @ - only: no quotes, spaces, dots, semicolons
    or brackets, so the value can never change the statement around it."""
    v = (value or "").strip()
    if v and not _SOURCE_NAME_RE.match(v):
        raise ValueError(f"Invalid {what} '{value}': use letters, digits and _ $ # @ - only")
    return v


def source_literal(value) -> str:
    """'quoted' literal for source systems (T-SQL / Snowflake / Postgres):
    single quotes doubled, NULs removed. Use it for values that already
    passed safe_source_name (Snowflake also treats backslash as an escape)."""
    if value is None:
        return "NULL"
    s = str(value).replace("\x00", "")
    return "'" + s.replace("'", "''") + "'"


# ── CSRF ──────────────────────────────────────────────────────────────────────
CSRF_HEADER = "X-Requested-With"
CSRF_VALUE = "MigrationStudio"


def csrf_error(method: str, path: str, headers, host: str) -> str:
    """Why a state-changing API request looks cross-site ("" when it's fine).

    static/csrf.js adds the custom header to every same-origin request; a
    cross-site form or fetch can't add it without a CORS preflight, which this
    app never grants. An Origin header, when present, must match this host.
    """
    if (method or "").upper() not in _MUTATING_METHODS or not path.startswith("/api/"):
        return ""
    if headers.get(CSRF_HEADER) != CSRF_VALUE:
        return "Missing request header"
    origin = headers.get("Origin")
    if origin and origin != "null":
        allowed = {host_key(host), host_key(headers.get("X-Forwarded-Host", ""))} - {""}
        if host_key(origin) not in allowed:
            return "Cross-origin request"
    elif origin == "null":
        return "Cross-origin request"
    return ""


# ── Model serving endpoints ───────────────────────────────────────────────────
# Only the endpoints declared as resources in app.yml (the app's service
# principal gets CAN_QUERY on exactly those). A request can't point the app's
# credentials at any other serving endpoint in the workspace.
DEFAULT_MODEL_ENDPOINTS = {
    "databricks-claude-opus-4-6", "databricks-claude-opus-4-7", "databricks-claude-opus-4-8",
    "databricks-claude-opus-5", "databricks-claude-sonnet-5", "databricks-claude-haiku-4-5",
    "databricks-gte-large-en",
}


def allowed_model_endpoints() -> set[str]:
    """app.yml endpoints + ALLOWED_MODEL_ENDPOINTS + READY Databricks pay-per-token chat
    endpoints of this workspace (``databricks-*``), so newly released models work too.
    Customer-provisioned endpoints still have to be listed explicitly."""
    extra = {e.strip() for e in os.environ.get("ALLOWED_MODEL_ENDPOINTS", "").split(",") if e.strip()}
    try:
        from model_gateway import dynamic_allowed
        live = dynamic_allowed()
    except Exception:
        live = set()
    return DEFAULT_MODEL_ENDPOINTS | extra | live


def check_model_endpoint(name: str | None) -> str:
    """Return the endpoint name, or raise ValueError if it isn't allowed."""
    n = (name or "").strip()
    if n not in allowed_model_endpoints():
        raise ValueError(f"Model endpoint '{n[:80]}' is not enabled for this app. "
                         "Add it to app.yml resources and ALLOWED_MODEL_ENDPOINTS.")
    return n


# ── SQL on behalf of the signed-in user (opt-in) ─────────────────────────────

def sql_user_token() -> str:
    """The signed-in user's own token for running their SQL, when enabled.

    Opt-in with SQL_RUN_AS_USER=true. It needs Databricks Apps user
    authorization with the ``sql`` scope (``user_api_scopes: [sql]`` on the
    app), so the proxy forwards a token that can run statements. Unity Catalog
    then applies the user's own permissions instead of the app's.
    """
    if os.environ.get("SQL_RUN_AS_USER", "").strip().lower() != "true":
        return ""
    try:
        from flask import request
        return (request.headers.get("x-forwarded-access-token") or "").strip()
    except RuntimeError:
        return ""


def app_workspace_host() -> str:
    from config_cache import normalize_host
    return normalize_host(os.environ.get("DATABRICKS_HOST", ""))


# ---------------------------------------------------------------------------
# Runtime detection
# ---------------------------------------------------------------------------

def on_databricks_apps() -> bool:
    """True inside Databricks Apps, which always injects these variables.

    RUNNING_ON_DBX_APPS is deliberately not used: the local launch config sets
    it too, so it cannot tell a laptop from the deployed app.
    """
    return bool(os.environ.get("DATABRICKS_APP_NAME") or os.environ.get("DATABRICKS_APP_PORT"))


# ---------------------------------------------------------------------------
# Landing path policy -- landing data must stay inside Unity Catalog
# ---------------------------------------------------------------------------

LANDING_PATH_HELP = ("Use a Unity Catalog volume such as /Volumes/<catalog>/<schema>/landing "
                     "(or a UC external location URL).")


def default_landing_path() -> str:
    """Landing path to use when a request doesn't give one.

    LANDING_PATH env, then the saved config's volume_path. Never a DBFS mount.
    """
    path = (os.environ.get("LANDING_PATH") or "").strip()
    if not path:
        try:
            from config_cache import get_config
            path = str((get_config() or {}).get("volume_path") or "").strip()
        except Exception:
            path = ""
    return path


def check_landing_path(path: str) -> str:
    """Return `path` if Unity Catalog governs it, else raise ValueError.

    DBFS mounts (/mnt/...) and DBFS root paths (dbfs:/..., /dbfs/...) sit
    outside Unity Catalog: no grants, no lineage, no audit.
    """
    p = (path or "").strip()
    if not p:
        raise ValueError("A landing path is required. " + LANDING_PATH_HELP)
    low = p.lower()
    if low == "/mnt" or low.startswith(("/mnt/", "dbfs:", "/dbfs")):
        raise ValueError(f"Landing path '{p}' is a DBFS location outside Unity Catalog. " + LANDING_PATH_HELP)
    return p
