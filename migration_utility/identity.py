"""Databricks App user identity — extracts authenticated user from proxy headers / SDK."""

import threading
import time
import os
from flask import request, g
from log_config import get_logger

logger = get_logger(__name__)

_USER_CACHE: dict[str, dict] = {}
# Short on purpose: a role change or removal must take effect quickly. Each
# gunicorn worker has its own cache, so clearing it from User Management only
# reaches one worker; the TTL bounds how long the others keep the old role.
_CACHE_TTL = 60  # seconds
_cache_lock = threading.Lock()

# Databricks workspace groups → app roles
# Never add "users" here: every workspace member is in it, which made
# everyone an Admin. Unassigned users are Viewers (read-only) until an Admin
# gives them a role in User Management or adds them to one of these groups.
_ADMIN_GROUPS = {"admins", "account_admin", "migration-studio-admins"}
_DEVELOPER_GROUPS = {"migration-studio-developers"}

# Optional operator override: force these emails to Admin regardless of
# workspace group membership or whatever is stored in user_roles. Recovery
# lever for when nobody can reach User Management to fix a bad assignment.
_FORCED_ADMIN_EMAILS = {
    e.strip().lower() for e in os.environ.get("APP_ADMIN_EMAILS", "").split(",") if e.strip()
}

_workspace_client = None
_ws_lock = threading.Lock()


def _get_workspace_client():
    """Lazy-init a WorkspaceClient (auto-authenticates inside Databricks Apps)."""
    global _workspace_client
    if _workspace_client is not None:
        return _workspace_client
    with _ws_lock:
        if _workspace_client is not None:
            return _workspace_client
        try:
            from databricks.sdk import WorkspaceClient
            _workspace_client = WorkspaceClient()
            return _workspace_client
        except Exception as exc:
            logger.warning("Could not initialise WorkspaceClient: %s", exc)
            return None


def _resolve_role(groups: list[str]) -> str:
    """Map Databricks workspace group membership to app role."""
    group_set = {g.lower() for g in groups}
    if group_set & _ADMIN_GROUPS:
        return "Admin"
    if group_set & _DEVELOPER_GROUPS:
        return "Developer"
    return "Viewer"


def _apply_stored_role(user: dict) -> dict:
    """Override the group-guessed role with an explicit assignment from the
    user_roles table, if one exists.

    Without this, the User Management page's role assignments were a
    no-op: admin.py writes to user_roles, but nothing ever read it back
    here, so granting someone Admin/Developer there had zero effect on
    what login_required actually let them do — the role always came from
    guessing Databricks workspace group membership instead. An explicit
    assignment now takes priority over that guess.

    Also bootstraps the very first person to open a freshly deployed app
    (any workspace: dev/staging/a new client) as Admin. Without this, a
    brand-new deploy has an empty user_roles table, so whoever opens
    Settings first is stuck on whatever _resolve_role() guessed from
    workspace group membership (often Viewer, e.g. when the proxy doesn't
    forward group claims) with no in-app way to promote themselves — User
    Management itself requires Admin to use. This makes the first login
    ever self-heal into an Admin instead of requiring a metastore/DBA to
    hand-insert a user_roles row out of band.
    """
    email = (user.get("email") or "").lower()
    if email in _FORCED_ADMIN_EMAILS:
        user["role"] = "Admin"
        return user
    try:
        from dbsql_client import execute_query, execute_write, get_catalog_schema
        catalog, schema = get_catalog_schema()
        table = f"`{catalog}`.`{schema}`.user_roles"
        rows = execute_query(
            f"SELECT role FROM {table} WHERE user_email = %(email)s",
            {"email": user["email"]},
        )
        if rows:
            user["role"] = rows[0]["role"]
        else:
            # Bootstrap only when no operator admin is configured: with
            # APP_ADMIN_EMAILS set, the first random visitor must not get Admin.
            any_row = [1] if _FORCED_ADMIN_EMAILS else execute_query(f"SELECT 1 AS x FROM {table} LIMIT 1")
            if not any_row:
                execute_write(
                    f"""INSERT INTO {table}
                        (user_email, role, display_name, assigned_by, updated_at)
                        VALUES (%(email)s, 'Admin', %(dn)s, 'system-bootstrap', current_timestamp())""",
                    {"email": user["email"], "dn": user.get("display_name") or user["email"]},
                )
                user["role"] = "Admin"
                logger.info("Bootstrapped first login '%s' as Admin (user_roles was empty)", user["email"])
    except Exception:
        pass  # table may not exist yet (e.g. fresh dev deploy) — keep the group-guessed role
    return user


def _fetch_user_from_sdk() -> dict | None:
    """Use the Databricks SDK to get the current user's identity.

    Prefers the user's own access token (forwarded by the Apps proxy)
    so we get the real user, not the app service principal.
    """
    user_token = request.headers.get("x-forwarded-access-token")
    if user_token:
        try:
            from databricks.sdk import WorkspaceClient
            user_ws = WorkspaceClient(
                host=os.environ.get("DATABRICKS_HOST", ""),
                token=user_token,
            )
            me = user_ws.current_user.me()
            groups = [g.display for g in (me.groups or []) if g.display]
            return {
                "email": me.user_name or (me.emails[0].value if me.emails else ""),
                "display_name": me.display_name or me.user_name or "",
                "user_id": me.id or "",
                "user_name": me.user_name or "",
                "groups": groups,
                "role": _resolve_role(groups),
            }
        except Exception as exc:
            logger.warning("User-token SDK current_user.me() failed: %s", exc)

    # Inside Databricks Apps the default SDK client authenticates as the app's
    # service principal, so its current_user is never the person making the
    # request. Without a forwarded user, there is no user: never fall back.
    from security import on_databricks_apps
    if on_databricks_apps():
        return None

    # Local development only: the default client is the developer's own
    # CLI profile / PAT, so current_user is that developer.
    ws = _get_workspace_client()
    if ws is None:
        return None
    try:
        me = ws.current_user.me()
        # A service principal (e.g. a CI profile) is not a person.
        if "@" not in (me.user_name or "") or (me.display_name and "app-" in me.display_name):
            logger.info("SDK returned a service principal identity — skipping")
            return None
        groups = [g.display for g in (me.groups or []) if g.display]
        return {
            "email": me.user_name or (me.emails[0].value if me.emails else ""),
            "display_name": me.display_name or me.user_name or "",
            "user_id": me.id or "",
            "user_name": me.user_name or "",
            "groups": groups,
            "role": _resolve_role(groups),
        }
    except Exception as exc:
        logger.warning("SDK current_user.me() failed: %s", exc)
        return None


def _extract_from_headers() -> dict | None:
    """Extract user identity from Databricks Apps proxy headers."""
    email = (
        request.headers.get("X-Forwarded-Email")
        or request.headers.get("X-Forwarded-User")
        or request.headers.get("X-Forwarded-Preferred-Username")
    )
    if not email:
        return None

    display_name = (
        request.headers.get("X-Forwarded-Name")
        or request.headers.get("X-Forwarded-Display-Name")
        or email.split("@")[0].replace(".", " ").title()
    )

    return {
        "email": email,
        "display_name": display_name,
        "user_id": request.headers.get("X-Forwarded-User-Id", ""),
        "user_name": email,
        "groups": [],
        "role": "Viewer",
    }


def _enrich_with_groups(user: dict) -> dict:
    """If groups are empty (header-only path), fetch using the user's own token."""
    if user.get("groups"):
        return user
    # Use the user's own access token (forwarded by the Databricks Apps proxy)
    # to get their real identity and groups. The SP-authenticated client would
    # return the service principal's name/groups instead.
    user_token = request.headers.get("x-forwarded-access-token")
    if user_token:
        try:
            from databricks.sdk import WorkspaceClient
            user_ws = WorkspaceClient(
                host=os.environ.get("DATABRICKS_HOST", ""),
                token=user_token,
            )
            me = user_ws.current_user.me()
            groups = [g.display for g in (me.groups or []) if g.display]
            user["groups"] = groups
            user["role"] = _resolve_role(groups)
            if me.display_name:
                user["display_name"] = me.display_name
        except Exception:
            pass
    else:
        # No user token available - use SP client for groups only, do NOT
        # overwrite display_name (SP client returns "app-XXXX" as name).
        ws = _get_workspace_client()
        if ws is None:
            return user
        try:
            me = ws.current_user.me()
            groups = [g.display for g in (me.groups or []) if g.display]
            user["groups"] = groups
            user["role"] = _resolve_role(groups)
            # Intentionally NOT overwriting display_name here
        except Exception:
            pass
    return user


def get_current_user() -> dict | None:
    """Return the authenticated user dict, or None if not authenticated.

    Checks cache first, then proxy headers, then SDK.
    """
    if hasattr(g, "_dbx_user") and g._dbx_user:
        return g._dbx_user

    # Try headers first (fastest path)
    user = _extract_from_headers()
    if user:
        cache_key = user["email"]
        with _cache_lock:
            cached = _USER_CACHE.get(cache_key)
            if cached and (time.time() - cached["_ts"]) < _CACHE_TTL:
                g._dbx_user = cached
                return cached

        user = _enrich_with_groups(user)
        user = _apply_stored_role(user)
        user["_ts"] = time.time()
        with _cache_lock:
            _USER_CACHE[cache_key] = user
        g._dbx_user = user
        return user

    # Fallback: SDK (works inside Databricks Apps even without headers)
    user = _fetch_user_from_sdk()
    if user:
        user = _apply_stored_role(user)
        user["_ts"] = time.time()
        with _cache_lock:
            _USER_CACHE[user["email"]] = user
        g._dbx_user = user
        return user

    # Local development fallback -- never inside Databricks Apps, where an
    # unauthenticated request must not silently become this Admin user.
    dev_user = os.environ.get("DEV_USER_EMAIL")
    from security import on_databricks_apps
    if dev_user and not on_databricks_apps():
        user = {
            "email": dev_user,
            "display_name": os.environ.get("DEV_USER_NAME", dev_user.split("@")[0]),
            "user_id": "local-dev",
            "user_name": dev_user,
            "groups": ["admins"],
            "role": "Admin",
            "_ts": time.time(),
        }
        g._dbx_user = user
        return user

    return None


def clear_user_cache(email: str | None = None):
    """Clear cached user info. If email is None, clear all."""
    with _cache_lock:
        if email:
            target = email.strip().lower()
            for key in [k for k in _USER_CACHE if k.lower() == target]:
                _USER_CACHE.pop(key, None)
        else:
            _USER_CACHE.clear()
