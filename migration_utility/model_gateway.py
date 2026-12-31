"""One place to call Databricks model serving for every AI feature.

* Which models are allowed: the endpoints declared in app.yml / security.py,
  ALLOWED_MODEL_ENDPOINTS, and any READY Databricks pay-per-token chat
  endpoint (``databricks-*``) in this workspace — so a newly released model
  (e.g. Claude Opus 5.5) works without a code change.
* Which credential: the app service principal first (granted CAN_QUERY on the
  app.yml endpoints), then the stored workspace token (whose owner usually can
  query the workspace's pay-per-token endpoints).
* Parameter quirks: retries without ``temperature``/``top_p`` when a model
  rejects them.
* Fallback: if the chosen model can't be called (no permission, not found,
  rate limited, unavailable), answers with the next best available model and
  says which one was used.
"""

from __future__ import annotations

import re
import threading
import time

import requests
from urllib.parse import quote

_CACHE: dict = {"at": 0.0, "eps": None}
_LOCK = threading.Lock()
_TTL = 300
_EMBED_RX = re.compile(r"(?i)(gte|bge|embed|e5-|rerank)")


_RATE_RETRIES = 5


def _rate_wait(n: int, retry_after=None) -> float:
    """Seconds to wait before retry n after an HTTP 429 (honours Retry-After, max 20 s)."""
    try:
        if retry_after:
            return min(20.0, max(0.5, float(retry_after)))
    except (TypeError, ValueError):
        pass
    import random
    return min(20.0, 2.0 * (2 ** (n - 1)) + random.uniform(0, 1.0))


class ModelError(RuntimeError):
    def __init__(self, msg, status=502, attempts=None):
        super().__init__(msg)
        self.status = status
        self.attempts = attempts or []


def _host() -> str:
    try:
        from config_cache import get_config
        return (get_config().get("databricks_host") or "").strip().rstrip("/")
    except Exception:
        return ""


def _tokens() -> list[str]:
    out = []
    try:
        from config_cache import get_serving_endpoint_token
        t = get_serving_endpoint_token()
        if t:
            out.append(t)
    except Exception:
        pass
    try:
        from config_cache import get_databricks_token
        t = get_databricks_token()
        if t and t not in out:
            out.append(t)
    except Exception:
        pass
    return out


def display_name(name: str) -> str:
    """databricks-claude-opus-5-5 -> Claude Opus 5.5; databricks-meta-llama-3-3-70b-instruct -> Meta Llama 3.3 70b Instruct."""
    n = re.sub(r"^databricks-", "", name or "")
    parts = n.split("-")
    out, nums = [], []
    for p in parts:
        if p.isdigit() and len(p) <= 2:
            nums.append(p)
            continue
        if nums:
            out.append(".".join(nums))
            nums = []
        out.append(p.upper() if p in ("gpt", "oss", "llm") else p.capitalize())
    if nums:
        out.append(".".join(nums))
    return " ".join(out) or name


def live_endpoints(force: bool = False) -> list[dict]:
    """READY serving endpoints of this workspace (cached 5 min): [{name, task, chat}]."""
    with _LOCK:
        if not force and _CACHE["eps"] is not None and time.time() - _CACHE["at"] < _TTL:
            return _CACHE["eps"]
    host, eps = _host(), []
    for tok in _tokens():
        try:
            r = requests.get(f"{host}/api/2.0/serving-endpoints", headers={"Authorization": f"Bearer {tok}"},
                             timeout=10)
            if r.status_code != 200:
                continue
            for ep in r.json().get("endpoints", []):
                if (ep.get("state") or {}).get("ready") != "READY":
                    continue
                name, task = ep.get("name", ""), (ep.get("task") or "")
                chat = ("chat" in task) if task else not _EMBED_RX.search(name)
                eps.append({"name": name, "task": task, "chat": chat})
            break
        except Exception:
            continue
    with _LOCK:
        _CACHE.update(at=time.time(), eps=eps)
    return eps


def dynamic_allowed() -> set[str]:
    """Pay-per-token Databricks chat endpoints that are READY in this workspace."""
    try:
        return {e["name"] for e in live_endpoints() if e["chat"] and e["name"].startswith("databricks-")}
    except Exception:
        return set()


def _rank(name: str) -> tuple:
    """Preference for fallback: Claude Opus (newest first) > Sonnet > other Claude > others."""
    n = name.lower()
    ver = [int(x) for x in re.findall(r"-(\d{1,2})(?=-|$)", n)]
    fam = 0 if "opus" in n else 1 if "sonnet" in n else 2 if "claude" in n else 3
    ver = (ver + [0, 0, 0])[:3]
    return (fam, [-v for v in ver])


def chat_models() -> list[dict]:
    """Models to offer in pickers: allowed + chat-capable; live READY ones first."""
    from security import allowed_model_endpoints
    allowed = allowed_model_endpoints()
    live = {e["name"]: e for e in live_endpoints()}
    names = [n for n in allowed if not _EMBED_RX.search(n)]
    if live:
        ready = [n for n in names if n in live and live[n]["chat"]]
        names = ready or names
    names.sort(key=_rank)
    return [{"name": n, "display_name": display_name(n), "type": "pay-per-token" if n.startswith("databricks-")
             else "provisioned", "state": "Ready" if (not live or n in live) else "Unknown"} for n in names]


def _fallbacks(requested: str) -> list[str]:
    from security import allowed_model_endpoints
    live = {e["name"] for e in live_endpoints() if e["chat"]}
    pool = [n for n in allowed_model_endpoints() if n != requested and not _EMBED_RX.search(n)
            and (not live or n in live)]
    req_fam = _rank(requested)[0]
    pool.sort(key=lambda n: (_rank(n)[0] != req_fam, _rank(n)))
    return pool[:4]


def text_of(resp: dict) -> str:
    """Assistant text from an OpenAI-style response; handles content-block lists (reasoning models)."""
    choices = (resp or {}).get("choices") or []
    c = choices[0].get("message", {}).get("content", "") if choices else ""
    if isinstance(c, list):
        texts = [b.get("text", "") for b in c if isinstance(b, dict) and b.get("type") in ("text", None)]
        return "".join(t for t in texts if t).strip()
    return "" if c is None else str(c)


def _drop_bad_params(payload: dict, body: str) -> dict | None:
    low = (body or "").lower()
    bad = [k for k in ("temperature", "top_p", "top_k", "stop") if k in payload and k in low]
    if not bad:
        return None
    return {k: v for k, v in payload.items() if k not in bad}


def invoke(endpoint: str, payload: dict, feature: str = "ai", timeout: int = 120, fallback: bool = True) -> dict:
    """Call ``endpoint`` (or a fallback). Returns {resp, text, endpoint, requested, note, usage}."""
    from security import check_model_endpoint
    requested = check_model_endpoint(endpoint)
    host, tokens = _host(), _tokens()
    if not host or not tokens:
        raise ModelError("Databricks host/token not configured for model serving.", 400)
    order = [requested] + (_fallbacks(requested) if fallback else [])
    attempts = []
    for ep in order:
        for tok in tokens:
            body = dict(payload)
            busy = 0
            for _ in range(2 + _RATE_RETRIES):
                try:
                    r = requests.post(f"{host}/serving-endpoints/{quote(ep, safe='')}/invocations", json=body,
                                      headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
                                      timeout=(5, timeout), allow_redirects=False)
                except requests.exceptions.Timeout:
                    attempts.append((ep, "timeout"))
                    break
                except Exception as e:
                    attempts.append((ep, str(e)[:120]))
                    break
                if r.status_code == 200:
                    resp = r.json()
                    try:
                        import ai_usage
                        ai_usage.record(feature, ep, resp.get("usage"))
                    except Exception:
                        pass
                    note = ""
                    if ep != requested:
                        why = attempts[0][1].split(":")[0] if attempts else "unavailable"
                        note = (f"{display_name(requested)} could not be used ({why}); answered with "
                                f"{display_name(ep)}. Grant the app CAN_QUERY on {requested} (or add it to "
                                f"app.yml resources) to use it directly.")
                    return {"resp": resp, "text": text_of(resp), "endpoint": ep, "requested": requested,
                            "note": note, "usage": resp.get("usage") or {}}
                if r.status_code == 429 and busy < _RATE_RETRIES:
                    # parallel conversions can briefly exceed the endpoint's rate
                    # limit: wait and retry the same model before falling back
                    busy += 1
                    time.sleep(_rate_wait(busy, r.headers.get("Retry-After")))
                    continue
                if r.status_code == 400:
                    trimmed = _drop_bad_params(body, r.text)
                    if trimmed is not None:
                        body = trimmed
                        continue
                attempts.append((ep, f"HTTP {r.status_code}: {r.text[:160]}"))
                break
            else:
                continue
            # auth/permission/not-found -> try next token, then next endpoint
            if attempts and attempts[-1][0] == ep and attempts[-1][1].startswith(("HTTP 401", "HTTP 403", "HTTP 404")):
                continue
            break
    status = 429 if any("HTTP 429" in a[1] for a in attempts) else 502
    try:
        from log_config import get_logger
        get_logger(__name__).warning("Model serving failed: %s", "; ".join(f"{a[0]}: {a[1]}" for a in attempts)[:800])
    except Exception:
        pass
    brief = "; ".join(f"{a[0]} → {a[1].split(':')[0]}" for a in attempts[:5])
    raise ModelError(f"No model could answer ({brief})", status, attempts)
