"""Settings API — Catalog/Schema listing and access validation for ExistingSetting."""
import json
import time
from functools import wraps

from flask import Blueprint, jsonify, request, session, Response
from .auth import login_required
from security import bq
from config_cache import get_config, get_databricks_token, normalize_host
from log_config import get_logger

logger = get_logger(__name__)
settings_bp = Blueprint("settings", __name__, url_prefix="/api/v1")


def _admin_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if session.get("role") != "Admin":
            return jsonify({"success": False, "error": "Admin access required"}), 403
        return f(*args, **kwargs)
    return decorated


# The only secret keys this app ever reads (see secrets_helper.py:
# _SOURCE_PASSWORD_SECRET_KEYS, get_databricks_token, get_devops_token).
# A whitelist so this endpoint can never be used to write an arbitrary
# key into the secret scope.
ALLOWED_SECRET_KEYS = {
    "databricks-token": "Databricks PAT used for API/SQL calls",
    "devops-pat": "Azure DevOps PAT",
    "source-sql-password": "SQL Server source password",
    "source-azuresql-password": "Azure SQL source password",
    "source-snowflake-password": "Snowflake source password",
    "source-bigquery-password": "BigQuery source password",
    "source-redshift-password": "Redshift source password",
    "source-oracle-password": "Oracle source password",
    "source-teradata-password": "Teradata source password",
    "source-synapse-password": "Synapse source password",
    "source-sharepoint-password": "SharePoint source password",
    "source-api-password": "Generic API source password",
}
# One separate secret per enterprise source system (see source_registry).
from source_registry import all_secret_keys as _registry_secret_keys
for _k, _desc in _registry_secret_keys().items():
    ALLOWED_SECRET_KEYS.setdefault(_k, _desc)


@settings_bp.route("/deploy-config", methods=["GET"])
@login_required
def get_deploy_config():
    """Return the config for Settings page pre-fill, with secrets masked.

    The returned password/token fields are never the real value -- only
    MASKED_VALUE when one is actually set. This matters because the
    frontend pre-fills form fields directly from this response
    (G('srcPass').value = src.password), and routes/source.py trusts
    whatever comes back in that field over the real stored secret unless
    it looks masked or empty. Returning the raw value here previously
    meant re-submitting an unchanged field would silently re-use a stale
    plaintext value instead of falling back to the governed secret.
    """
    import copy
    from secrets_helper import MASKED_VALUE, get_secret
    from source_registry import oauth_client_secret_key

    try:
        cfg = copy.deepcopy(get_config())
        if cfg.get("source", {}).get("password"):
            cfg["source"]["password"] = MASKED_VALUE
        src = cfg.get("source") or {}
        _sk = oauth_client_secret_key(src.get("source_type", ""))
        if _sk and src.get("api_auth_type") == "oauth2":
            # Client ID comes straight from the saved config; the secret is only masked.
            src["password"] = MASKED_VALUE if get_secret(_sk) else ""
        if cfg.get("databricks_token"):
            cfg["databricks_token"] = MASKED_VALUE
        if cfg.get("devops_pat"):
            cfg["devops_pat"] = MASKED_VALUE
        if cfg.get("azure_client_secret"):
            cfg["azure_client_secret"] = MASKED_VALUE
        return jsonify({"success": True, "config": cfg})
    except Exception as e:
        logger.error("Failed to load config: %s", e)
        return jsonify({"success": False, "error": str(e)})


@settings_bp.route("/deploy-config", methods=["POST"])
@login_required
def save_deploy_config():
    """Save config from Settings page.

    The frontend round-trips whatever get_deploy_config() returned, so any
    password/token field the user didn't retype still contains MASKED_VALUE.
    Persisting that literal string would clobber the real value already in
    Delta -- restore the previous cached value for any field that still
    looks masked instead of overwriting it.

    Conversely, when a field DOES contain a real, freshly-typed value, write
    it to the governed Databricks secret scope (set_source_password /
    set_databricks_token / set_devops_token were previously defined but never
    called from anywhere -- meaning nothing typed into this page ever reached
    the secret store, only the plaintext Delta config). Once stored as a
    secret, drop the plaintext copy from what gets saved to Delta so it isn't
    kept in two places.
    """
    try:
        from config_cache import save_config, get_config
        from secrets_helper import is_masked, set_source_password, set_databricks_token, set_devops_token, set_secret
        from source_registry import oauth_client_secret_key
        data = request.get_json(force=True)

        existing = get_config()
        existing_source = existing.get("source", {}) if isinstance(existing.get("source"), dict) else {}

        # Developers (Pipeline Studio) may save the source and layer mapping;
        # hosts, tokens and Azure/DevOps/infra settings stay Admin-only.
        if session.get("role") != "Admin":
            from security import protected_config_changes, source_server_change_needs_password
            blocked = protected_config_changes(data, existing)
            if blocked:
                return jsonify({"success": False,
                                "error": "Admin role required to change: " + ", ".join(blocked)}), 403
            if source_server_change_needs_password(data.get("source"), existing_source):
                return jsonify({"success": False,
                                "error": "Enter the source password when pointing the source at a different server."}), 403

        _src = data.get("source") if isinstance(data.get("source"), dict) else None
        _sk = oauth_client_secret_key(_src.get("source_type", "")) if _src else None
        if _sk and _src.get("api_auth_type") == "oauth2":
            # Client ID stays in the config (username); only the client secret is a secret.
            _csec = _src.get("password", "")
            if _csec and not is_masked(_csec):
                set_secret(_sk, _csec)
            _src["password"] = ""
        elif _src is not None:
            pw = _src.get("password", "")
            if is_masked(pw):
                _src["password"] = existing_source.get("password", "")
            elif pw:
                source_type = _src.get("source_type", "sqlserver")
                if set_source_password(pw, source_type=source_type):
                    _src["password"] = ""

        tok = data.get("databricks_token", "")
        if is_masked(tok):
            data["databricks_token"] = existing.get("databricks_token", "")
        elif tok:
            if set_databricks_token(tok):
                data["databricks_token"] = ""

        pat = data.get("devops_pat", "")
        if is_masked(pat):
            data["devops_pat"] = existing.get("devops_pat", "")
        elif pat:
            if set_devops_token(pat):
                data["devops_pat"] = ""

        # The GET masks the Azure client secret; an untouched field comes back
        # masked and must keep the saved value instead of storing the mask.
        if is_masked(data.get("azure_client_secret", "")):
            data["azure_client_secret"] = existing.get("azure_client_secret", "")

        # A blank Metadata Catalog/Schema in this save means "field wasn't
        # touched" (e.g. it was set from a different page like Pipeline
        # Studio's Create MetadataFlow, which never populated this page's
        # own input), not "clear it" -- an empty value here would otherwise
        # silently overwrite whatever catalog/schema is actually configured,
        # since save_config() merges every key it's given verbatim.
        if not data.get("metadata_catalog") and existing.get("metadata_catalog"):
            data["metadata_catalog"] = existing["metadata_catalog"]
        if not data.get("metadata_schema") and existing.get("metadata_schema"):
            data["metadata_schema"] = existing["metadata_schema"]

        # Same "blank means untouched, not clear" guard for the medallion
        # layer mapping (landing/bronze/silver/reconciliation/loggingdetails
        # catalog+schema). Two different pages collect this into the same
        # existing_setting.medallion_layer_mapping key from two different
        # sets of DOM fields (Pipeline Studio's wfLayer* vs this page's
        # cfgEx*) -- saving from whichever one wasn't populated in the
        # current session would otherwise submit all-blank layers and wipe
        # out catalogs actually configured via the other page.
        # "reconciliation"/"loggingdetails" are no longer real layers --
        # reconciliation now lives in the same catalog.schema as the
        # metadata tables (workflow_manager._recon_fqn), and the Logging
        # layer / ExecutionLog table was removed entirely. The frontend no
        # longer sends either one, but a workspace saved before that change
        # can still have them sitting in existing_mapping -- and the
        # set-union merge below would otherwise carry them forward on every
        # save forever (nothing ever explicitly clears a key the incoming
        # request just doesn't send), which is exactly what kept granting
        # UC access to "dbx_reconciliation"/"dbx_logging" catalogs that no
        # longer conceptually exist. Purge them here so one save cleans up
        # the stale state for good.
        _stale_layers = ("reconciliation", "loggingdetails")
        existing_mapping = {
            k: v for k, v in ((existing.get("existing_setting") or {}).get("medallion_layer_mapping") or {}).items()
            if k not in _stale_layers
        }
        if isinstance(data.get("existing_setting"), dict):
            incoming_mapping = {
                k: v for k, v in (data["existing_setting"].get("medallion_layer_mapping") or {}).items()
                if k not in _stale_layers
            }
            merged_mapping = {}
            for layer_name in set(existing_mapping) | set(incoming_mapping):
                existing_layer = existing_mapping.get(layer_name) or {}
                incoming_layer = incoming_mapping.get(layer_name) or {}
                merged_layer = dict(existing_layer)
                for field in ("catalog", "schema", "storage_account", "container", "base_path"):
                    if incoming_layer.get(field):
                        merged_layer[field] = incoming_layer[field]
                merged_mapping[layer_name] = merged_layer
            data["existing_setting"]["medallion_layer_mapping"] = merged_mapping

        # If the Metadata Catalog/Schema is changing, replicate this app's own
        # tables (user_roles, audit_log, job_schedules, migration_jobs,
        # dm_models, doc_qa_chunks*) into the new location right away instead
        # of waiting for a process restart to pick it up.
        _new_meta_cat = data.get("metadata_catalog", "")
        _new_meta_sch = data.get("metadata_schema", "")
        _meta_changed = (
            (_new_meta_cat and _new_meta_cat != existing.get("metadata_catalog", "")) or
            (_new_meta_sch and _new_meta_sch != existing.get("metadata_schema", ""))
        )

        # Collect every catalog/schema referenced anywhere in this save --
        # the Metadata Catalog, and each medallion layer's target catalog
        # from Pipeline Studio's "Layer -> Catalog.Schema Mapping" (landing,
        # bronze, silver, reconciliation, loggingdetails) -- so a self-grant
        # attempt runs for whichever ones the user just typed a new catalog
        # name into, instead of only the Metadata Catalog.
        def _is_real_catalog_name(name: str) -> bool:
            # A handful of dropdown placeholders in index.html shipped without
            # an explicit value="" on their <option> (e.g. the Reconciliation/
            # Loggingdetails layer catalog selects), so an unselected <select>'s
            # .value defaulted to its own placeholder TEXT ("— select catalog
            # —") instead of "". That leaked straight into medallion_layer_
            # mapping and triggered a nonsense auto-grant attempt on a catalog
            # named "— select catalog —". Fixed at the source in index.html/
            # main.js, but guard here too against any other dropdown with the
            # same bug.
            n = (name or "").strip()
            return bool(n) and "select catalog" not in n.lower() and "—" not in n

        _catalogs_to_grant = {}
        if _new_meta_cat and _is_real_catalog_name(_new_meta_cat):
            _catalogs_to_grant[(_new_meta_cat, _new_meta_sch)] = "metadata_catalog"
        _layer_mapping = (data.get("existing_setting") or {}).get("medallion_layer_mapping") or {}
        for _layer_name, _layer_cfg in _layer_mapping.items():
            if isinstance(_layer_cfg, dict) and _is_real_catalog_name(_layer_cfg.get("catalog", "")):
                _catalogs_to_grant.setdefault(
                    (_layer_cfg["catalog"], _layer_cfg.get("schema", "")), f"layer:{_layer_name}"
                )

        save_result = save_config(data)

        if _meta_changed:
            try:
                from dbsql_client import reset_tables_initialised, ensure_tables
                reset_tables_initialised()
                ensure_tables()
                logger.info("Replicated app tables into new metadata catalog/schema: %s.%s", _new_meta_cat, _new_meta_sch)
            except Exception as exc:
                logger.warning("Could not replicate app tables into %s.%s: %s", _new_meta_cat, _new_meta_sch, exc)

        grant_results = []
        if _catalogs_to_grant:
            from dbsql_client import ensure_catalog_access
            for (_cat, _sch), _label in _catalogs_to_grant.items():
                res = ensure_catalog_access(_cat, _sch)
                res["for"] = _label
                grant_results.append(res)
                if not res.get("success"):
                    logger.warning("Auto-grant failed for %s (%s.%s): %s", _label, _cat, _sch, res.get("error"))

        if not save_result.get("durable"):
            return jsonify({
                "success": True,
                "durable": False,
                "grants": grant_results,
                "warning": (
                    "Saved locally only — could not reach the Databricks SQL Warehouse "
                    "to persist this to the config table, so these settings will be "
                    f"lost on the next deploy ({save_result.get('error') or 'unknown error'}). "
                    "Retry once the warehouse is reachable."
                ),
            })
        return jsonify({"success": True, "durable": True, "grants": grant_results})
    except Exception as e:
        logger.error("Failed to save config: %s", e)
        return jsonify({"success": False, "error": str(e)})


@settings_bp.route("/deploy-infra-stream", methods=["GET"])
@login_required
@_admin_required
def deploy_infra_stream():
    """SSE stream that runs AutoInfraCreation.run_all_streaming() against the
    saved deployconfig.json and pushes one 'step'/'done' event per line.
    """
    from AutoInfraCreation import CONFIG as INFRA_DEFAULTS, run_all_streaming

    cfg = dict(INFRA_DEFAULTS)
    cfg.update(get_config() or {})
    cfg["databricks_token"] = get_databricks_token()
    # "create" provisions Azure resources (needs a Service Principal);
    # "existing" skips straight to the PAT-only Unity Catalog steps.
    mode = (request.args.get("mode") or cfg.get("infra_mode") or "existing").strip().lower()
    cfg["infra_mode"] = mode if mode in ("create", "existing") else "existing"
    # GET requests are not covered by the automatic audit hook; this one can
    # create (and recreate) catalogs, so record it explicitly.
    from audit import log_action
    log_action("infra_deploy_started", "infrastructure", cfg.get("catalog_name", "") or "",
               {"mode": cfg["infra_mode"]})

    def generate():
        try:
            for event in run_all_streaming(cfg):
                yield f"data: {json.dumps(event)}\n\n"
        except Exception as e:
            logger.error("deploy-infra-stream failed: %s", e)
            yield "data: " + json.dumps({
                "event": "done", "success": False,
                "summary": f"Deployment failed: {e}",
            }) + "\n\n"

    return Response(generate(), mimetype="text/event-stream", headers={
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
    })


@settings_bp.route("/test-databricks", methods=["POST"])
@login_required
def test_databricks_conn():
    """Test Databricks workspace connectivity."""
    try:
        import requests as req
        body = request.get_json(force=True)
        # A masked/empty token means "use the saved one" -- allowed only for
        # the saved workspace host, never for a host named in the request.
        from security import resolve_databricks_credentials
        host, token, err = resolve_databricks_credentials(
            body.get("databricks_host"), body.get("databricks_token"))
        if err:
            return jsonify({"success": False, "error": err})
        if not host or not token:
            return jsonify({"success": False, "error": "Host and token required"})
        # Test by calling clusters/list (lightweight)
        resp = req.get(
            f"{host}/api/2.0/clusters/list",
            headers={"Authorization": f"Bearer {token}"},
            params={"page_size": 1},
            timeout=15
        )
        if resp.status_code == 200:
            data = resp.json()
            cluster_count = len(data.get("clusters", []))
            return jsonify({"success": True, "message": f"Connected. {cluster_count} cluster(s) found.",
                           "host": host, "clusters": cluster_count})
        elif resp.status_code == 401:
            return jsonify({"success": False, "error": "Authentication failed (401). Check PAT token."})
        elif resp.status_code == 403:
            return jsonify({"success": False, "error": "Forbidden (403). Token may lack permissions."})
        else:
            return jsonify({"success": False, "error": f"HTTP {resp.status_code}: {resp.text[:200]}"})
    except req.exceptions.Timeout:
        return jsonify({"success": False, "error": "Connection timed out. Check host URL."})
    except req.exceptions.ConnectionError as e:
        return jsonify({"success": False, "error": f"Connection error: {str(e)[:100]}"})
    except Exception as e:
        logger.error("Test Databricks connection failed: %s", e)
        return jsonify({"success": False, "error": str(e)[:200]})


@settings_bp.route("/test-storage-credential", methods=["POST"])
@login_required
def test_storage_credential():
    """Look up a Unity Catalog storage credential and validate it can reach ADLS."""
    import json as _json
    try:
        import requests as req
        from secrets_helper import is_masked

        body = request.get_json(force=True)
        host = normalize_host(body.get("databricks_host") or "")
        token = body.get("databricks_token") or ""
        cred_name = (body.get("storage_credential_name") or "").strip()
        test_url = (body.get("test_url") or "").strip()
        auth_mode = (body.get("auth_mode") or "pat").strip().lower()

        cfg = get_config()
        if not host:
            host = cfg.get("databricks_host") or ""
        if not host:
            return jsonify({"success": False, "error": "Databricks host is required"})
        if not cred_name:
            return jsonify({"success": False, "error": "Storage Credential Name (or Access Connector Name) is required"})
        if auth_mode not in ("pat", "service_principal"):
            return jsonify({"success": False, "error": "auth_mode must be 'pat' or 'service_principal'"})
        from security import may_use_stored_secret, is_safe_outbound_url, STORED_SECRET_HOST_ERROR
        host_is_saved = may_use_stored_secret(host)
        if not host_is_saved:
            _ok, _why = is_safe_outbound_url(host)
            if not _ok:
                return jsonify({"success": False, "error": _why})

        if auth_mode == "service_principal":
            tenant_id = (body.get("azure_tenant_id") or cfg.get("azure_tenant_id") or "").strip()
            client_id = (body.get("azure_client_id") or cfg.get("azure_client_id") or "").strip()
            typed_secret = (body.get("azure_client_secret") or "").strip()
            if is_masked(typed_secret):
                typed_secret = ""
            if not typed_secret and not host_is_saved:
                return jsonify({"success": False, "error": STORED_SECRET_HOST_ERROR})
            client_secret = (typed_secret or cfg.get("azure_client_secret") or "").strip()
            missing = [
                name for name, value in [
                    ("Tenant ID", tenant_id),
                    ("Client ID", client_id),
                    ("Client Secret", client_secret),
                ] if not value
            ]
            if missing:
                return jsonify({"success": False, "error": "Missing required fields for Service Principal mode: " + ", ".join(missing)})
            from azure.identity import ClientSecretCredential
            dbx_scope = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default"
            aad_token = ClientSecretCredential(
                tenant_id=tenant_id,
                client_id=client_id,
                client_secret=client_secret,
            ).get_token(dbx_scope).token
            headers = {"Authorization": f"Bearer {aad_token}"}
        else:
            if not token or is_masked(token):
                if not host_is_saved:
                    return jsonify({"success": False, "error": STORED_SECRET_HOST_ERROR})
                token = get_databricks_token()
            if not token:
                return jsonify({"success": False, "error": "PAT token is required for PAT auth mode"})
            headers = {"Authorization": f"Bearer {token}"}

        # 1) Does the credential exist?
        get_resp = req.get(
            f"{host}/api/2.1/unity-catalog/storage-credentials/{cred_name}",
            headers=headers,
            timeout=20,
        )
        if get_resp.status_code == 404:
            return jsonify({"success": False, "error": f"Storage credential '{cred_name}' not found in Unity Catalog."})
        if get_resp.status_code != 200:
            return jsonify({
                "success": False,
                "error": f"Failed to look up credential (HTTP {get_resp.status_code}): {get_resp.text[:200]}",
                "auth_mode": auth_mode,
            })
        cred = get_resp.json()
        credential_id = cred.get("id", "")
        owner = cred.get("owner", "")
        access_connector_id = (cred.get("azure_managed_identity") or {}).get("access_connector_id", "")

        # 2) Does an external location already cover the test URL?
        external_location = ""
        if test_url:
            try:
                loc_resp = req.get(
                    f"{host}/api/2.1/unity-catalog/external-locations",
                    headers=headers,
                    timeout=20,
                )
                if loc_resp.status_code == 200:
                    for loc in loc_resp.json().get("external_locations", []):
                        loc_url = (loc.get("url") or "").rstrip("/")
                        if loc_url and test_url.rstrip("/").startswith(loc_url):
                            external_location = loc.get("name", "")
                            break
            except Exception:
                pass  # non-fatal — external location coverage is informational only

        # 3) Validate the credential can actually reach storage.
        if not access_connector_id:
            return jsonify({
                "success": False,
                "error": "Credential has no Azure managed identity / access connector attached.",
                "credential_id": credential_id,
                "owner": owner,
                "auth_mode": auth_mode,
            })
        validate_resp = req.patch(
            f"{host}/api/2.1/unity-catalog/storage-credentials/{cred_name}",
            headers=headers,
            timeout=45,
            json={
                "azure_managed_identity": {"access_connector_id": access_connector_id},
                "skip_validation": False,
                "force": True,
            },
        )
        if validate_resp.status_code == 200:
            return jsonify({
                "success": True,
                "message": "Credential can access storage",
                "credential_name": cred_name,
                "credential_id": credential_id,
                "owner": owner,
                "access_connector_id": access_connector_id,
                "external_location": external_location,
                "validation": {"passed": True, "overlap": bool(external_location), "url": test_url},
                "auth_mode": auth_mode,
            })
        try:
            verr = validate_resp.json()
        except Exception:
            verr = {"message": validate_resp.text[:300]}
        err_msg = verr.get("message") or _json.dumps(verr)[:300]
        return jsonify({
            "success": False,
            "error": "Storage access validation failed. If connector/permissions were just updated, wait 5-10 minutes and retry.",
            "detail": err_msg[:300],
            "credential_id": credential_id,
            "owner": owner,
            "access_connector_id": access_connector_id,
            "auth_mode": auth_mode,
        })
    except req.exceptions.Timeout:
        return jsonify({"success": False, "error": "Connection timed out. Check host URL."})
    except req.exceptions.ConnectionError as e:
        return jsonify({"success": False, "error": f"Connection error: {str(e)[:100]}"})
    except Exception as e:
        logger.error("Test storage credential failed: %s", e, exc_info=True)
        return jsonify({"success": False, "error": str(e)[:200]})


def _configured_catalog_names(cfg):
    """Catalog names this app provisions, from the saved deploy config.

    Reconciliation is no longer its own catalog -- it always lives in a
    fixed `reconciliation` schema under metadata_catalog (already covered
    below), and the Logging layer / ExecutionLog table was removed
    entirely.
    """
    names = set(cfg.get("catalogs") or {})
    for key in ("metadata_catalog", "volume_catalog"):
        names.add((cfg.get(key) or "").strip())
    return {name for name in names if name and name not in ("system", "__databricks_internal")}


@settings_bp.route("/settings/catalogs", methods=["GET"])
@login_required
def list_catalogs():
    """List catalogs accessible to the current user/SP via SQL."""
    cfg = get_config()
    dbx_host = cfg.get("databricks_host", "").rstrip("/")
    dbx_token = get_databricks_token()
    # Catalogs this app provisions must stay selectable even when SHOW CATALOGS
    # omits them (propagation delay) or no warehouse is reachable.
    configured = _configured_catalog_names(cfg)
    if not dbx_host or not dbx_token:
        return jsonify({"success": bool(configured), "catalogs": sorted(configured),
                        "error": "" if configured else "Databricks not configured."})
    try:
        from unity_catalog_executor import UnityCatalogExecutor
        meta_cat = cfg.get("metadata_catalog", "admin_source") or "admin_source"
        meta_sch = cfg.get("metadata_schema", "configtables") or "configtables"
        uc = UnityCatalogExecutor(dbx_host, dbx_token, meta_cat, meta_sch)
        wh_resp = uc.list_warehouses()
        warehouses = wh_resp.get("warehouses", [])
        wh_id = next((w["id"] for w in warehouses if w.get("state") == "RUNNING"), None)
        if not wh_id and warehouses:
            wh_id = warehouses[0].get("id")
        if not wh_id:
            logger.error("No SQL Warehouse found for catalog listing")
            return jsonify({"success": bool(configured), "catalogs": sorted(configured),
                            "error": "" if configured else "No SQL Warehouse available."})
        logger.info("Listing catalogs via warehouse %s", wh_id)
        result = uc._execute_statement("SHOW CATALOGS", wh_id, wait_timeout="30s")
        if result.get("error"):
            logger.error("SHOW CATALOGS failed: %s", result["error"])
            return jsonify({"success": bool(configured), "catalogs": sorted(configured),
                            "error": "" if configured else result["error"]})
        status = result.get("status", {}).get("state", "")
        if status not in ("SUCCEEDED", "CLOSED", ""):
            logger.error("SHOW CATALOGS state: %s", status)
            return jsonify({"success": bool(configured), "catalogs": sorted(configured),
                            "error": "" if configured else f"Query state: {status}"})
        data_array = result.get("result", {}).get("data_array", [])
        catalogs = [row[0] for row in data_array if row and row[0]]
        catalogs = set(catalogs) | configured
        catalogs = {c for c in catalogs if c not in ("system", "__databricks_internal")}
        logger.info("Catalogs listed: %d found", len(catalogs))
        return jsonify({"success": True, "catalogs": sorted(catalogs)})
    except Exception as e:
        logger.error("Failed to list catalogs: %s", e, exc_info=True)
        return jsonify({"success": bool(configured), "catalogs": sorted(configured),
                        "error": "" if configured else str(e)[:200]})


@settings_bp.route("/settings/schemas", methods=["GET"])
@login_required
def list_schemas():
    """List schemas in a catalog via SQL."""
    catalog = request.args.get("catalog", "")
    if not catalog:
        return jsonify({"success": False, "schemas": [], "error": "catalog parameter required."})
    cfg = get_config()
    dbx_host = cfg.get("databricks_host", "").rstrip("/")
    dbx_token = get_databricks_token()
    if not dbx_host or not dbx_token:
        return jsonify({"success": False, "schemas": [], "error": "Databricks not configured."})
    try:
        from unity_catalog_executor import UnityCatalogExecutor
        uc = UnityCatalogExecutor(dbx_host, dbx_token, catalog, "default")
        wh_resp = uc.list_warehouses()
        warehouses = wh_resp.get("warehouses", [])
        wh_id = next((w["id"] for w in warehouses if w.get("state") == "RUNNING"), None)
        if not wh_id and warehouses:
            wh_id = warehouses[0].get("id")
        if not wh_id:
            return jsonify({"success": False, "schemas": [], "error": "No SQL Warehouse available."})
        result = uc._execute_statement(f"SHOW SCHEMAS IN {bq(catalog)}", wh_id, wait_timeout="30s")
        if result.get("error"):
            return jsonify({"success": False, "schemas": [], "error": result["error"]})
        data_array = result.get("result", {}).get("data_array", [])
        schemas = [row[0] for row in data_array if row and row[0]]
        schemas = [s for s in schemas if s not in ("information_schema",)]
        return jsonify({"success": True, "schemas": sorted(schemas)})
    except Exception as e:
        logger.error("Failed to list schemas for %s: %s", catalog, e)
        return jsonify({"success": False, "schemas": [], "error": str(e)})


@settings_bp.route("/settings/validate-access", methods=["POST"])
@login_required
def validate_access():
    """Validate access for a medallion layer configuration."""
    body = request.get_json(force=True)
    layer = body.get("layer", "")
    catalog = body.get("catalog", "")
    schema = body.get("schema", "")
    storage_account = body.get("storage_account", "")
    container = body.get("container", "")
    base_path = body.get("base_path", "")

    if not catalog or not schema or not storage_account or not container:
        return jsonify({"success": True, "valid": False, "error": "Missing required fields"})

    cfg = get_config()
    dbx_host = cfg.get("databricks_host", "").rstrip("/")
    dbx_token = get_databricks_token()
    if not dbx_host or not dbx_token:
        return jsonify({"success": True, "valid": False, "error": "Databricks not configured."})

    errors = []
    import requests as req

    # 1. Validate catalog access
    try:
        resp = req.get(
            f"{dbx_host}/api/2.1/unity-catalog/catalogs/{catalog}",
            headers={"Authorization": f"Bearer {dbx_token}"},
            timeout=15
        )
        if resp.status_code != 200:
            errors.append(f"Catalog '{catalog}' not accessible (HTTP {resp.status_code})")
    except Exception as e:
        errors.append(f"Catalog check failed: {e}")

    # 2. Validate schema access
    try:
        resp = req.get(
            f"{dbx_host}/api/2.1/unity-catalog/schemas/{catalog}.{schema}",
            headers={"Authorization": f"Bearer {dbx_token}"},
            timeout=15
        )
        if resp.status_code != 200:
            errors.append(f"Schema '{catalog}.{schema}' not accessible (HTTP {resp.status_code})")
    except Exception as e:
        errors.append(f"Schema check failed: {e}")

    # 3. Validate storage path (construct ABFSS path and check via DBFS/Files API)
    abfss_path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/{base_path}" if base_path else f"abfss://{container}@{storage_account}.dfs.core.windows.net"
    try:
        # Use SQL Statement API to test path access
        from unity_catalog_executor import UnityCatalogExecutor
        uc = UnityCatalogExecutor(dbx_host, dbx_token, catalog, schema)
        wh_resp = uc.list_warehouses()
        warehouses = wh_resp.get("warehouses", [])
        wh_id = next((w["id"] for w in warehouses if w.get("state") == "RUNNING"), None)
        if not wh_id and warehouses:
            wh_id = warehouses[0].get("id")
        if wh_id:
            test_sql = f"LIST \'{abfss_path}\'"
            result = uc._execute_statement(test_sql, wh_id, wait_timeout="15s")
            status_state = result.get("status", {}).get("state", "")
            if status_state in ("FAILED",):
                err_msg = result.get("status", {}).get("error", {}).get("message", "")
                if "ACCESS_DENIED" in err_msg.upper() or "FORBIDDEN" in err_msg.upper():
                    errors.append(f"Storage path access denied: {abfss_path}")
                # If it's just "path not found" that's OK — it will be created
        else:
            # No warehouse available — skip storage validation, just validate catalog/schema
            pass
    except Exception as e:
        # Storage validation is best-effort; catalog/schema validation is critical
        logger.warning("Storage path validation skipped: %s", e)

    if errors:
        return jsonify({"success": True, "valid": False, "error": "; ".join(errors)})

    return jsonify({"success": True, "valid": True, "layer": layer, "message": f"All checks passed for {layer}"})


@settings_bp.route("/settings/secrets", methods=["GET"])
@login_required
@_admin_required
def list_secret_status():
    """Return whether each known secret key is configured — never the value itself."""
    from secrets_helper import _get_ws_client, is_masked, _SECRET_SCOPE

    ws = _get_ws_client()
    existing = {}
    if ws is not None:
        try:
            for meta in ws.secrets.list_secrets(scope=_SECRET_SCOPE):
                existing[meta.key] = meta.last_updated_timestamp
        except Exception as e:
            logger.warning("Could not list secrets in scope %s: %s", _SECRET_SCOPE, e)

    from secrets_helper import get_secret
    keys = []
    for key, description in ALLOWED_SECRET_KEYS.items():
        current = get_secret(key) if key in existing else ""
        keys.append({
            "key": key,
            "description": description,
            "configured": key in existing and current and not is_masked(current),
            "last_updated": existing.get(key),
        })
    return jsonify({"success": True, "scope": _SECRET_SCOPE, "keys": keys})


@settings_bp.route("/settings/secrets", methods=["POST"])
@login_required
@_admin_required
def update_secret():
    """Update one secret's value. Admin-only, audited, whitelisted keys only."""
    from secrets_helper import store_secret, is_masked, _SECRET_SCOPE
    from audit import log_action

    data = request.get_json(force=True) or {}
    key = data.get("key", "")
    value = data.get("value", "")

    if key not in ALLOWED_SECRET_KEYS:
        return jsonify({"success": False, "error": f"Unknown secret key: {key}"}), 400
    if not value or is_masked(value):
        return jsonify({"success": False, "error": "A real, non-empty value is required"}), 400

    ok, where, err = store_secret(key, value)
    # Never log the secret value itself — only that this key was changed and by whom.
    log_action("update_secret", resource_type="secret", resource_id=key,
               details={"description": ALLOWED_SECRET_KEYS[key], "stored": where or "failed"})

    if not ok:
        msg = f"Could not save '{key}' to secret scope '{_SECRET_SCOPE}': {err}"
        if "PERMISSION" in err.upper() or "403" in err:
            msg += (f" — the app's service principal needs WRITE on scope '{_SECRET_SCOPE}'. Redeploy the "
                    f"bundle (the app's secret resources grant WRITE) or ask a workspace admin to run: "
                    f"databricks secrets put-acl {_SECRET_SCOPE} <app-service-principal-client-id> WRITE")
        return jsonify({"success": False, "error": msg}), 502
    note = "" if where == "databricks" else " (local dev: kept in memory only, not written to Databricks)"
    return jsonify({"success": True, "stored": where, "message": f"'{key}' updated{note}"})


@settings_bp.route("/settings/clean-metadata", methods=["POST"])
@login_required
@_admin_required
def clean_metadata():
    """Reset this app's own workflow-tracking state — NOT your real data.

    Scoped narrowly to the wf_* tables workflow_manager.py owns (pipeline/
    job/run/watermark/source/scheduler tracking) plus their orphaned DLT
    pipelines and landing-zone files. Deliberately does NOT touch bronze/
    silver Delta tables or drop any catalog/schema — those hold real
    migrated data, and dropping them is a much larger, separate action
    than clearing out stale test pipelines/jobs cluttering Reports,
    Progress Tracker, Job Manager and Pipeline Studio.
    """
    from audit import log_action
    import workflow_manager as wfm

    data = request.get_json(force=True) or {}
    clean_tables = bool(data.get("clean_tables", True))
    clean_adls = bool(data.get("clean_adls", True))
    if not clean_tables and not clean_adls:
        return jsonify({"success": False, "error": "Select at least one option"}), 400

    log = []
    archived = []
    landing_dirs = set()

    if clean_adls:
        # Collect landing-zone volume paths from target_config BEFORE the
        # metadata rows describing them are cleared below.
        try:
            rows = wfm._exec_sql(
                f"SELECT DISTINCT target_config FROM {wfm._fqn(wfm.TBL_JOBS)} WHERE target_config IS NOT NULL"
            )
            data_array = rows.get("result", {}).get("data_array", [])
            for row in data_array:
                try:
                    tc = json.loads(row[0] or "{}")
                except (json.JSONDecodeError, TypeError):
                    continue
                vol_cat, tgt_sch = tc.get("volumes_catalog"), tc.get("target_schema")
                if vol_cat and tgt_sch:
                    landing_dirs.add(f"/Volumes/{vol_cat}/{tgt_sch}/landing")
        except Exception as exc:
            log.append(f"Could not enumerate landing paths (non-blocking): {exc}")

    if clean_tables:
        # TBL_RUNS is a view now -- clear the physical append-only log table
        # it's built on (TBL_RUNS_LOG) instead; DELETE FROM a view isn't
        # supported. TBL_WATERMARKS no longer exists (see workflow_manager.py).
        #
        # The history tables are the run audit trail: snapshot each one into
        # a timestamped archive table first, and keep it if that fails.
        history = (wfm.TBL_JOBS_HISTORY, wfm.TBL_RUNS_LOG, wfm.TBL_SCH_HISTORY)
        stamp = time.strftime("%Y%m%d_%H%M%S", time.gmtime())
        for tbl in (wfm.TBL_PIPELINES, wfm.TBL_JOBS, wfm.TBL_JOBS_HISTORY, wfm.TBL_RUNS_LOG,
                    wfm.TBL_SOURCES, wfm.TBL_SCH_CONFIG, wfm.TBL_SCH_HISTORY):
            if tbl in history:
                archive = f"{tbl}_archive_{stamp}"
                res = wfm._exec_sql(f"CREATE TABLE {wfm._fqn(archive)} AS SELECT * FROM {wfm._fqn(tbl)}")
                state = ((res or {}).get("status") or {}).get("state", "")
                if (res or {}).get("error") or state != "SUCCEEDED":
                    err = (res or {}).get("error") or (((res or {}).get("status") or {}).get("error") or {}).get("message") or state
                    log.append(f"Kept {tbl}: could not archive it first ({err})")
                    continue
                archived.append(archive)
                log.append(f"Archived {tbl} -> {archive}")
            try:
                wfm._exec_sql(f"DELETE FROM {wfm._fqn(tbl)}")
                log.append(f"Cleared {tbl}")
            except Exception as exc:
                log.append(f"Could not clear {tbl}: {exc}")

        try:
            group_ids = list(wfm.PIPELINE_GROUPS.keys())
            wfm._delete_dlt_pipelines_for_groups(group_ids)
            if group_ids:
                log.append(f"Deleted DLT pipeline(s) for {len(group_ids)} cleared group(s)")
        except Exception as exc:
            log.append(f"Could not delete DLT pipelines (non-blocking): {exc}")

        with wfm._lock:
            wfm.PIPELINE_GROUPS.clear()
            wfm.JOB_REGISTRY.clear()
            wfm.JOB_RUNS.clear()
            wfm.WATERMARKS.clear()
        log.append("Cleared in-memory job/pipeline registries")

    if clean_adls and landing_dirs:
        try:
            from databricks.sdk import WorkspaceClient
            w = WorkspaceClient()

            def _rm_recursive(path):
                for entry in list(w.files.list_directory_contents(path)):
                    if entry.is_directory:
                        _rm_recursive(entry.path)
                    else:
                        w.files.delete(entry.path)
                w.files.delete_directory(path)

            for d in sorted(landing_dirs):
                try:
                    _rm_recursive(d)
                    log.append(f"Deleted landing files under {d}")
                except Exception as exc:
                    log.append(f"Could not delete {d} (non-blocking): {exc}")
        except Exception as exc:
            log.append(f"ADLS cleanup skipped — could not reach Databricks: {exc}")
    elif clean_adls:
        log.append("No landing paths found to clean")

    log_action("clean_metadata", resource_type="workflow_metadata", resource_id="",
               details={"clean_tables": clean_tables, "clean_adls": clean_adls, "archived": archived})
    return jsonify({"success": True, "log": log, "summary": f"{len(log)} step(s) completed"})
