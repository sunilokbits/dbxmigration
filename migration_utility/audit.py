"""Audit trail — logs every mutating API call to a Delta table.

Usage:
    from audit import log_action, register_audit_hooks

    # In app.py:
    register_audit_hooks(app)

    # Explicit logging in routes:
    log_action("pipeline_created", "pipeline", pipeline_id, {"tables": 5})
"""

import json
import threading
import time
import uuid
from flask import Flask, request, g
from log_config import get_logger
from dbsql_client import execute_write, execute_many, get_catalog_schema

logger = get_logger(__name__)

_BUFFER: list[dict] = []
_BUFFER_LOCK = threading.Lock()
_FLUSH_SIZE = 20
_FLUSH_INTERVAL = 10  # seconds
_last_flush = time.time()

_MUTATING_METHODS = {"POST", "PUT", "PATCH", "DELETE"}


def _fqn() -> str:
    catalog, schema = get_catalog_schema()
    return f"{catalog}.{schema}.audit_log"


def log_action(action: str, resource_type: str = "", resource_id: str = "",
               details: dict | None = None, user: dict | None = None):
    """Queue an audit event for batch writing to Delta."""
    if user is None:
        try:
            user = getattr(g, "user", None) or {}
        except RuntimeError:
            user = {}

    event = {
        "event_id": str(uuid.uuid4()),
        "user_email": user.get("email", "system"),
        "user_name": user.get("display_name", ""),
        "action": action,
        "resource_type": resource_type,
        "resource_id": str(resource_id) if resource_id else "",
        "details_json": json.dumps(details, default=str) if details else "{}",
        "ip_address": _get_client_ip(),
        "response_status": 0,
    }

    with _BUFFER_LOCK:
        _BUFFER.append(event)
        if len(_BUFFER) >= _FLUSH_SIZE:
            _flush_buffer()


def _get_client_ip() -> str:
    try:
        return request.headers.get("X-Forwarded-For", request.remote_addr or "")
    except RuntimeError:
        return ""


def _flush_buffer():
    """Write buffered events to Delta (called with lock held)."""
    global _last_flush
    if not _BUFFER:
        return

    events = list(_BUFFER)
    _BUFFER.clear()
    _last_flush = time.time()

    threading.Thread(target=_write_events, args=(events,), daemon=True).start()


_MAX_ATTEMPTS = 3        # tries per event before it goes to the fallback log
_MAX_REQUEUE = 2000      # cap on events held for retry


def _write_events(events: list[dict]):
    """Background write of audit events to Delta table.

    Events that fail are put back in the buffer and retried on a later flush.
    After _MAX_ATTEMPTS they are written to the server log as one JSON line
    each (prefix AUDIT_FALLBACK) so the record is never silently dropped.
    """
    failed: list[dict] = []
    error = None
    try:
        fqn = _fqn()
    except Exception as exc:
        fqn, error, failed = None, exc, list(events)
    if fqn:
        for i, event in enumerate(events):
            try:
                execute_write(
                    f"""INSERT INTO {fqn}
                        (event_id, user_email, user_name, action, resource_type, resource_id, details_json, ip_address, response_status, created_at)
                        VALUES (%(event_id)s, %(user_email)s, %(user_name)s, %(action)s, %(resource_type)s, %(resource_id)s, %(details_json)s, %(ip_address)s, %(response_status)s, current_timestamp())""",
                    {k: v for k, v in event.items() if not k.startswith("_")},
                )
            except Exception as exc:
                error = exc
                failed = list(events[i:])  # this one and the rest; earlier ones are written
                break
    if not failed:
        return
    retry, give_up = [], []
    for ev in failed:
        ev["_attempts"] = ev.get("_attempts", 0) + 1
        (give_up if ev["_attempts"] >= _MAX_ATTEMPTS else retry).append(ev)
    for ev in give_up:
        logger.error("AUDIT_FALLBACK %s", json.dumps({k: v for k, v in ev.items() if not k.startswith("_")}, default=str))
    if retry:
        with _BUFFER_LOCK:
            room = max(0, _MAX_REQUEUE - len(_BUFFER))
            for ev in retry[room:]:
                logger.error("AUDIT_FALLBACK %s", json.dumps({k: v for k, v in ev.items() if not k.startswith("_")}, default=str))
            _BUFFER[:0] = retry[:room]
    logger.warning("Audit write failed (%d event(s) queued for retry, %d logged as AUDIT_FALLBACK): %s",
                   min(len(retry), _MAX_REQUEUE), len(give_up), error)


def register_audit_hooks(app: Flask):
    """Register Flask hooks for automatic audit logging on mutating requests."""

    @app.after_request
    def _audit_after_request(response):
        if request.method not in _MUTATING_METHODS:
            return response
        if request.path.startswith("/static/") or request.path in ("/health", "/favicon.ico"):
            return response

        user = getattr(g, "user", None) or {}
        event = {
            "event_id": str(uuid.uuid4()),
            "user_email": user.get("email", "anonymous"),
            "user_name": user.get("display_name", ""),
            "action": f"{request.method} {request.path}",
            "resource_type": "api",
            "resource_id": request.path,
            "details_json": json.dumps({
                "method": request.method,
                "path": request.path,
                "status": response.status_code,
            }),
            "ip_address": request.headers.get("X-Forwarded-For", request.remote_addr or ""),
            "response_status": response.status_code,
        }

        with _BUFFER_LOCK:
            _BUFFER.append(event)
            if len(_BUFFER) >= _FLUSH_SIZE or (time.time() - _last_flush) > _FLUSH_INTERVAL:
                _flush_buffer()

        return response

    @app.teardown_appcontext
    def _flush_on_teardown(exc):
        with _BUFFER_LOCK:
            if _BUFFER:
                _flush_buffer()
