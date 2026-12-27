"""CI republishes the metadata notebooks after every app deploy, in place,
with the settings and pipeline mode the workspace folder already uses."""

import base64
import importlib.util
import os
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "migration_utility"))

_spec = importlib.util.spec_from_file_location("publish_nb", os.path.join(ROOT, "deploy", "publish_metadata_notebooks.py"))
pub = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pub)

from metadata_notebooks import generate_metadata_notebooks

FOLDER = "/Shared/DBX/MetadataPipeline"


def _deployed(mode="dlt"):
    nbs = generate_metadata_notebooks("dbx_admin_source", "configtables",
                                      "/Volumes/dbx_volumes/azuresql/landing", FOLDER, mode)["notebooks"]
    return {n["name"]: n["code"] for n in nbs}


class TestPublish(unittest.TestCase):
    def setUp(self):
        self.ws = _deployed("dlt")
        self.imported = {}

        def api(method, path, params=None, body=None):
            if path == "/api/2.0/workspace/list":
                return {"objects": [{"path": f"{FOLDER}/{n}"} for n in self.ws]}
            if path == "/api/2.0/workspace/export":
                name = params["path"].rsplit("/", 1)[-1]
                return {"content": base64.b64encode(self.ws[name].encode()).decode()} if name in self.ws else None
            if path == "/api/2.0/workspace/import":
                self.imported[body["path"]] = base64.b64decode(body["content"]).decode()
                return {}
            raise AssertionError(path)

        patches = [mock.patch.object(pub, "_api", side_effect=api), mock.patch.object(pub, "HOST", "https://h"),
                   mock.patch.object(pub, "TOKEN", "t"), mock.patch.object(pub, "FOLDER", FOLDER)]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def test_mode_detection(self):
        self.assertEqual(pub.modes_for({"02_Meta_SDP_Pipeline"}), ["dlt"])
        self.assertEqual(pub.modes_for({"02_Meta_Bronze", "03_Meta_Silver"}), ["standard"])
        self.assertEqual(pub.modes_for({"02_Meta_Bronze", "02_Meta_SDP_Pipeline"}), ["standard", "dlt"])
        self.assertEqual(pub.modes_for(set()), [])

    def test_reads_back_deployed_settings(self):
        self.assertEqual(pub.deployed_settings(), {"catalog": "dbx_admin_source", "schema": "configtables",
                                                   "landing_path": "/Volumes/dbx_volumes/azuresql/landing"})

    def test_refreshes_every_sdp_notebook_in_place(self):
        self.assertEqual(pub.main(), 0)
        self.assertEqual(set(self.imported), {f"{FOLDER}/{n}" for n in self.ws})
        self.assertIn("def _current_state(", self.imported[f"{FOLDER}/_Meta_CommonFunctions"])
        self.assertIn("DELETE FROM", self.imported[f"{FOLDER}/01_Meta_Extract"])

    def test_untouched_when_never_deployed(self):
        self.ws = {}
        self.assertEqual(pub.main(), 0)
        self.assertEqual(self.imported, {})


if __name__ == "__main__":
    unittest.main()
