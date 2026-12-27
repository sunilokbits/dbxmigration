#!/usr/bin/env python3
"""Republish the metadata pipeline notebooks after an app deploy (CI step).

`databricks bundle deploy` + `apps deploy` ship the app code only. The
notebooks the per-table jobs actually run (01_Meta_Extract,
02_Meta_SDP_Pipeline, 04_Meta_Reconciliation, ...) live in a workspace folder
and were only ever written by the app's "Deploy notebooks" action -- so a
merged fix to metadata_notebooks.py never reached the jobs until someone
clicked it. This step closes that gap on every deploy.

It only REFRESHES an existing deployment, with the same settings:
  * folder:  NOTEBOOKS_WORKSPACE_PATH (default /Shared/DBX/MetadataPipeline)
  * mode:    SDP if 02_Meta_SDP_Pipeline is there, standard if 02_Meta_Bronze
             is (both when both are)
  * catalog / schema / landing path: read back from the deployed
             04_Meta_Reconciliation widget defaults (override with
             METADATA_CATALOG / METADATA_SCHEMA / LANDING_PATH)
A workspace that has never had notebooks deployed is left alone: the first
deployment (choosing catalog, mode, ...) is still done from the app.

Env: DATABRICKS_HOST, DATABRICKS_TOKEN.
"""

import base64
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "migration_utility"))

HOST = (os.environ.get("DATABRICKS_HOST") or "").rstrip("/")
TOKEN = os.environ.get("DATABRICKS_TOKEN") or ""
FOLDER = (os.environ.get("NOTEBOOKS_WORKSPACE_PATH") or "/Shared/DBX/MetadataPipeline").rstrip("/")


def _api(method, path, params=None, body=None):
    url = f"{HOST}{path}"
    if params:
        url += "?" + urllib.parse.urlencode(params)
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={
        "Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise RuntimeError(f"{method} {path} -> HTTP {e.code}: {e.read()[:300]!r}") from e


def deployed_notebooks():
    listing = _api("GET", "/api/2.0/workspace/list", {"path": FOLDER})
    if listing is None:
        return set()
    return {o["path"].rsplit("/", 1)[-1] for o in listing.get("objects", [])}


def deployed_settings():
    """catalog / schema / landing_path the folder was deployed with."""
    out = {}
    exp = _api("GET", "/api/2.0/workspace/export",
               {"path": f"{FOLDER}/04_Meta_Reconciliation", "format": "SOURCE"})
    if exp and exp.get("content"):
        src = base64.b64decode(exp["content"]).decode("utf-8", "replace")
        for key in ("catalog", "schema", "landing_path"):
            m = re.search(r'dbutils\.widgets\.text\("%s",\s*"([^"]*)"' % key, src)
            if m:
                out[key] = m.group(1)
    for key, env in (("catalog", "METADATA_CATALOG"), ("schema", "METADATA_SCHEMA"),
                     ("landing_path", "LANDING_PATH")):
        if os.environ.get(env):
            out[key] = os.environ[env]
    return out


def modes_for(names):
    modes = []
    if "02_Meta_Bronze" in names or "03_Meta_Silver" in names:
        modes.append("standard")
    if "02_Meta_SDP_Pipeline" in names:
        modes.append("dlt")          # last: SDP wins where both modes share a notebook
    return modes


def build(settings, modes):
    from metadata_notebooks import generate_metadata_notebooks
    notebooks = {}
    for mode in modes:
        res = generate_metadata_notebooks(
            catalog=settings["catalog"], schema=settings["schema"],
            landing_path=settings["landing_path"], workspace_path=FOLDER, pipeline_mode=mode)
        if not res.get("success"):
            raise RuntimeError(f"Notebook generation ({mode}) failed: {res.get('error')}")
        for nb in res["notebooks"]:
            notebooks[nb["name"]] = nb["code"]
    return notebooks


def main():
    if not HOST or not TOKEN:
        print("DATABRICKS_HOST / DATABRICKS_TOKEN not set -- skipping notebook publish")
        return 0
    names = deployed_notebooks()
    modes = modes_for(names)
    if not modes:
        print(f"No metadata notebooks deployed at {FOLDER} yet -- deploy them once from the app; nothing to refresh")
        return 0
    settings = deployed_settings()
    missing = [k for k in ("catalog", "schema", "landing_path") if not settings.get(k)]
    if missing:
        print(f"::error::Could not determine {missing} for {FOLDER}; set METADATA_CATALOG / METADATA_SCHEMA / LANDING_PATH")
        return 1
    print(f"Refreshing {FOLDER} (mode: {', '.join(modes)}; catalog={settings['catalog']}, "
          f"schema={settings['schema']}, landing={settings['landing_path']})")
    for name, code in build(settings, modes).items():
        _api("POST", "/api/2.0/workspace/import", body={
            "path": f"{FOLDER}/{name}", "format": "SOURCE", "language": "PYTHON", "overwrite": True,
            "content": base64.b64encode(code.encode("utf-8")).decode("ascii")})
        print(f"  published {FOLDER}/{name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
