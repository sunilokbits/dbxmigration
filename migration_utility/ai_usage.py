"""AI usage meter — token counts of the app's own Foundation Model calls.

Every model call the app makes (AI convert, Validate review, Genie FM chat,
FinOps chat) reports the ``usage`` block of the serving response here. Rows
are kept in memory and appended in small batches, from a background thread,
to ``<metadata_catalog>.<metadata_schema>.wf_ai_usage_log`` so the FinOps page
can show *measured* token counts per feature. Cost is tokens x an editable
price per 1M tokens (the price is an assumption; the tokens are measured).

Best effort by design: a failed write is logged and dropped, never raised
into the caller's request. Set ``MIGRATION_STUDIO_AI_USAGE_PERSIST=0`` to keep
usage in memory only (unit tests do this).
"""
from __future__ import annotations

import datetime as _dt
import os
import re
import threading
import time

from log_config import get_logger

logger = get_logger(__name__)

TABLE = "wf_ai_usage_log"
FEATURES = {
    "ai_convert": "AI SQL → PySpark conversion",
    "validate_review": "AI validation review",
    "genie_chat": "Genie / model chat",
    "finops_chat": "FinOps chat",
}

_lock = threading.Lock()
_pending: list[dict] = []
_since = _dt.datetime.now(_dt.timezone.utc).replace(microsecond=0, tzinfo=None)
_totals: dict[tuple, dict] = {}          # (feature, model) -> {calls, prompt, completion}
_flusher: threading.Thread | None = None
_table_ready: set = set()
_FLUSH_EVERY = 20
_MAX_PENDING = 2000
_SAFE = re.compile(r"[^A-Za-z0-9_.:/\- ]")


def _persist_enabled() -> bool:
    return os.environ.get("MIGRATION_STUDIO_AI_USAGE_PERSIST", "1") not in ("0", "false", "no")


def _tokens(usage) -> tuple[int, int]:
    u = usage if isinstance(usage, dict) else {}
    if "usage" in u and isinstance(u["usage"], dict):        # a whole serving response was passed
        u = u["usage"]

    def n(*keys):
        for k in keys:
            try:
                v = int(u.get(k) or 0)
            except (TypeError, ValueError):
                v = 0
            if v:
                return max(0, v)
        return 0
    return n("prompt_tokens", "input_tokens"), n("completion_tokens", "output_tokens")


def record(feature: str, model: str, usage=None) -> None:
    """Record one successful model call. Never raises."""
    try:
        feature = feature if feature in FEATURES else "other"
        model = _SAFE.sub("", str(model or "unknown"))[:120] or "unknown"
        p, c = _tokens(usage)
        with _lock:
            t = _totals.setdefault((feature, model), {"calls": 0, "prompt_tokens": 0, "completion_tokens": 0})
            t["calls"] += 1
            t["prompt_tokens"] += p
            t["completion_tokens"] += c
            if _persist_enabled() and len(_pending) < _MAX_PENDING:
                _pending.append({"ts": _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                                 "feature": feature, "model": model, "p": p, "c": c})
        if _persist_enabled():
            _ensure_flusher()
    except Exception as e:          # pragma: no cover - defensive
        logger.debug("ai_usage.record failed: %s", e)


def in_memory() -> dict:
    """Usage seen by this app process since it started (fallback when the log table is unreadable)."""
    with _lock:
        rows = [{"feature": f, "model": m, **v} for (f, m), v in _totals.items()]
    return {"since": _since.isoformat() + "Z", "rows": rows}


def reset_for_tests() -> None:
    with _lock:
        _pending.clear()
        _totals.clear()


# ── persistence ───────────────────────────────────────────────────────────────

def ddl(catalog: str, schema: str) -> str:
    return (f"CREATE TABLE IF NOT EXISTS `{catalog}`.`{schema}`.`{TABLE}` ("
            "ts TIMESTAMP, feature STRING, model STRING, prompt_tokens BIGINT, completion_tokens BIGINT) "
            "USING DELTA COMMENT 'Migration Studio: token usage of the app''s own Foundation Model calls (append-only)'")


def insert_sql(catalog: str, schema: str, rows: list[dict]) -> str:
    vals = ", ".join(
        f"(TIMESTAMP'{r['ts']}', '{_SAFE.sub('', r['feature'])}', '{_SAFE.sub('', r['model'])}', {int(r['p'])}, {int(r['c'])})"
        for r in rows)
    return f"INSERT INTO `{catalog}`.`{schema}`.`{TABLE}` (ts, feature, model, prompt_tokens, completion_tokens) VALUES {vals}"


def _ensure_flusher() -> None:
    global _flusher
    if _flusher and _flusher.is_alive():
        return
    with _lock:
        if _flusher and _flusher.is_alive():
            return
        _flusher = threading.Thread(target=_loop, name="ai-usage-flush", daemon=True)
        _flusher.start()


def _loop() -> None:
    while True:
        time.sleep(_FLUSH_EVERY)
        try:
            flush()
        except Exception as e:
            logger.info("AI usage flush failed (dropped batch): %s", str(e)[:200])


def flush() -> int:
    """Write pending rows to the log table. Returns the number of rows written."""
    with _lock:
        batch = _pending[:200]
        del _pending[:200]
    if not batch:
        return 0
    from config_cache import get_config, get_databricks_token
    from unity_catalog_executor import UnityCatalogExecutor
    from routes.reports import _uc_run_statement
    cfg = get_config()
    host = (cfg.get("databricks_host") or "").rstrip("/")
    token = get_databricks_token()
    cat = cfg.get("metadata_catalog", "admin_source") or "admin_source"
    sch = cfg.get("metadata_schema", "configtables") or "configtables"
    if not host or not token or not re.match(r"^[A-Za-z0-9_\-]+$", cat + sch):
        return 0
    uc = UnityCatalogExecutor(host, token, cat, sch)
    whs = uc.list_warehouses().get("warehouses", [])
    wh = next((w["id"] for w in whs if w.get("state") == "RUNNING"), None) or (whs[0].get("id") if whs else None)
    if not wh:
        return 0
    if (cat, sch) not in _table_ready:
        _uc_run_statement(uc, ddl(cat, sch), wh)
        _table_ready.add((cat, sch))
    _uc_run_statement(uc, insert_sql(cat, sch, batch), wh)
    return len(batch)
