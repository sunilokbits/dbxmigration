"""Convert blueprint — SP/View/UDF listing and PySpark conversion."""
import json
import os
import re
import tempfile
import threading
import time
import uuid

from flask import Blueprint, request, jsonify

from .auth import login_required
from log_config import get_logger
from stored_procedures import STORED_PROCEDURES, ALL_OBJECTS
from sp_converter import get_pyspark_code, get_combined_pyspark_code, get_separate_pyspark_codes
from ai_converter import ai_convert

logger = get_logger(__name__)
convert_bp = Blueprint("convert", __name__, url_prefix="/api/v1")


@convert_bp.route("/stored-procedures", methods=["GET"])
@login_required
def list_stored_procedures():
    procedures = [
        {"name": sp["name"], "description": sp["description"]}
        for sp in STORED_PROCEDURES.values()
    ]
    return jsonify({"success": True, "procedures": procedures})


@convert_bp.route("/sp-code/<sp_name>", methods=["GET"])
@login_required
def get_sp_code(sp_name):
    sp = STORED_PROCEDURES.get(sp_name)
    if not sp:
        return jsonify({"success": False, "error": f"SP '{sp_name}' not found"}), 404
    return jsonify({
        "success": True, "name": sp["name"],
        "description": sp["description"], "code": sp["code"].strip()
    })


@convert_bp.route("/convert", methods=["POST"])
@login_required
def convert_to_pyspark():
    try:
        data = request.get_json()
        sp_name = data.get("sp_name", "").strip()
        if not sp_name:
            return jsonify({"success": False, "error": "sp_name is required"}), 400
        return jsonify(get_pyspark_code(sp_name))
    except Exception as e:
        logger.exception("Conversion failed for SP '%s'", sp_name)
        return jsonify({"success": False, "error": str(e)}), 500


@convert_bp.route("/all-objects", methods=["GET"])
@login_required
def list_all_objects():
    grouped = {"stored_procedure": [], "view": [], "udf": []}
    for key, obj in ALL_OBJECTS.items():
        otype = obj.get("object_type", "stored_procedure")
        grouped[otype].append({
            "key": key, "name": obj.get("name", key),
            "description": obj.get("description", ""),
            "object_type": otype
        })
    return jsonify({"success": True, "grouped": grouped, "total": len(ALL_OBJECTS)})


@convert_bp.route("/object-code/<obj_name>", methods=["GET"])
@login_required
def get_object_code(obj_name):
    obj = ALL_OBJECTS.get(obj_name)
    if not obj:
        return jsonify({"success": False, "error": f"Object '{obj_name}' not found"}), 404
    return jsonify({
        "success": True, "name": obj.get("name", obj_name),
        "description": obj.get("description", ""),
        "object_type": obj.get("object_type", ""),
        "code": obj.get("code", "").strip()
    })


@convert_bp.route("/convert-multi", methods=["POST"])
@login_required
def convert_multi():
    try:
        data = request.get_json()
        object_names = data.get("object_names", [])
        if not object_names:
            return jsonify({"success": False, "error": "object_names list is required"}), 400
        return jsonify(get_combined_pyspark_code(object_names))
    except Exception as e:
        logger.exception("Multi-convert failed")
        return jsonify({"success": False, "error": str(e)}), 500


@convert_bp.route("/convert-separate", methods=["POST"])
@login_required
def convert_separate():
    try:
        data = request.get_json()
        object_names = data.get("object_names", [])
        objects_with_code = data.get("objects_with_code", {})
        if not object_names:
            return jsonify({"success": False, "error": "object_names list is required"}), 400
        # objects loaded from a Snowflake source are converted as Snowflake SQL
        from .validate import _source_type, _stype_for
        configured = (data.get("source_type") or "").strip().lower() or _source_type()
        if configured and isinstance(objects_with_code, dict):
            for key, o in objects_with_code.items():
                if isinstance(o, dict) and not o.get("source_type"):
                    o["source_type"] = _stype_for(key, o.get("code", ""), configured)
        return jsonify(get_separate_pyspark_codes(object_names, objects_with_code))
    except Exception as e:
        logger.exception("Separate-convert failed")
        return jsonify({"success": False, "error": str(e)}), 500


def _ai_convert_request(data: dict):
    """(result, http_status) for one AI conversion request body."""
    obj_name = (data.get("name") or "").strip()
    model = (data.get("model") or "databricks-claude-opus-4-7").strip()
    if not obj_name:
        return {"success": False, "error": "name is required"}, 400
    obj = ALL_OBJECTS.get(obj_name)
    if obj:
        sql_code = obj.get("code", "")
        object_type = obj.get("object_type", "stored_procedure")
    else:
        sql_code = (data.get("code") or "").strip()
        object_type = (data.get("object_type") or "stored_procedure").strip()
    if not sql_code:
        return {"success": False, "error": "No SQL code found for '" + obj_name + "'"}, 404
    from .validate import _source_type
    stype = (data.get("source_type") or "").strip().lower() or ("" if obj else _source_type())
    return ai_convert(obj_name, object_type, sql_code, model=model, source_type=stype), 200


# ── Background conversion jobs ───────────────────────────────────────────────
# A long object (whole source, up to 32k output tokens + continuations) can take longer
# than the Databricks Apps proxy keeps a request open, and the browser then got an HTML
# error page instead of the notebook. Jobs run in a thread; the browser polls. Results
# are files so every gunicorn worker (separate processes) can answer the poll.
_JOB_DIR = os.path.join(tempfile.gettempdir(), "ms_ai_convert_jobs")
_JOB_ID = re.compile(r"^[0-9a-f]{32}$")
_JOB_TTL = 3 * 3600


def _job_path(job_id: str, kind: str) -> str:
    return os.path.join(_JOB_DIR, f"{job_id}.{kind}")


def _write_json(path: str, obj: dict):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f)
    os.replace(tmp, path)


def _sweep_jobs():
    try:
        now = time.time()
        for fn in os.listdir(_JOB_DIR):
            fp = os.path.join(_JOB_DIR, fn)
            if now - os.path.getmtime(fp) > _JOB_TTL:
                os.remove(fp)
    except OSError:
        pass


def _run_job(job_id: str, data: dict, owner: str):
    try:
        result, _status = _ai_convert_request(data)
    except Exception as e:  # never leave a job without an answer
        logger.exception("AI convert job failed")
        result = {"success": False, "error": str(e)[:500]}
    result["_owner"] = owner
    try:
        _write_json(_job_path(job_id, "json"), result)
    finally:
        try:
            os.remove(_job_path(job_id, "pending"))
        except OSError:
            pass


def _owner() -> str:
    from flask import session
    return str(session.get("user") or "")


@convert_bp.route("/convert/ai-convert/start", methods=["POST"])
@login_required
def ai_convert_start():
    data = request.get_json(force=True) or {}
    if not (data.get("name") or "").strip():
        return jsonify({"success": False, "error": "name is required"}), 400
    os.makedirs(_JOB_DIR, exist_ok=True)
    _sweep_jobs()
    job_id = uuid.uuid4().hex
    owner = _owner()
    _write_json(_job_path(job_id, "pending"), {"owner": owner, "name": data.get("name"), "at": time.time()})
    threading.Thread(target=_run_job, args=(job_id, dict(data), owner), daemon=True,
                     name=f"ai-convert-{job_id[:8]}").start()
    return jsonify({"success": True, "job_id": job_id})


@convert_bp.route("/convert/ai-convert/status", methods=["POST"])
@login_required
def ai_convert_status():
    job_id = str((request.get_json(force=True) or {}).get("job_id") or "")
    if not _JOB_ID.match(job_id):
        return jsonify({"success": False, "error": "invalid job_id"}), 400
    done = _job_path(job_id, "json")
    if os.path.exists(done):
        with open(done, encoding="utf-8") as f:
            result = json.load(f)
        if result.pop("_owner", "") != _owner():
            return jsonify({"success": False, "error": "unknown job"}), 404
        return jsonify({"success": True, "done": True, "result": result})
    pend = _job_path(job_id, "pending")
    if os.path.exists(pend):
        try:
            with open(pend, encoding="utf-8") as f:
                meta = json.load(f)
        except (OSError, ValueError):
            meta = {}
        if meta.get("owner", "") != _owner():
            return jsonify({"success": False, "error": "unknown job"}), 404
        if time.time() - float(meta.get("at") or time.time()) > 1800:
            return jsonify({"success": True, "done": True,
                            "result": {"success": False, "error": "Conversion did not finish in 30 minutes."}})
        return jsonify({"success": True, "done": False})
    # Neither file: the app restarted (deploy) while the job ran.
    return jsonify({"success": True, "done": True,
                    "result": {"success": False, "error": "The conversion was interrupted (app restarted) — retry."}})


@convert_bp.route("/convert/ai-convert", methods=["POST"])
@login_required
def ai_convert_endpoint():
    """AI-powered SQL to PySpark conversion using LLM."""
    data = None
    try:
        data = request.get_json()
        obj_name = (data.get("name") or "").strip()
        model = (data.get("model") or "databricks-claude-opus-4-7").strip()
        if not obj_name:
            return jsonify({"success": False, "error": "name is required"}), 400

        # Get SQL code from ALL_OBJECTS
        obj = ALL_OBJECTS.get(obj_name)
        sql_code = ""
        object_type = "stored_procedure"
        if obj:
            sql_code = obj.get("code", "")
            object_type = obj.get("object_type", "stored_procedure")
        else:
            sql_code = (data.get("code") or "").strip()
            object_type = (data.get("object_type") or "stored_procedure").strip()

        if not sql_code:
            return jsonify({"success": False, "error": "No SQL code found for '" + obj_name + "'"}), 404

        from .validate import _source_type
        stype = (data.get("source_type") or "").strip().lower() or ("" if obj else _source_type())
        result = ai_convert(obj_name, object_type, sql_code, model=model, source_type=stype)
        return jsonify(result)
    except Exception as e:
        logger.exception("AI convert failed")
        return jsonify({"success": False, "error": str(e)}), 500
