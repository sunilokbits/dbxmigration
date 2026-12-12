"""Unit tests must never open real Databricks SQL connections.

CI sets DATABRICKS_* secrets, so audit/persistence writes would otherwise dial
the workspace. A failed connect leaves a Connection whose __del__ raises, which
crashes the interpreter at shutdown (segfault, exit 139).

Only the SQL-warehouse settings are cleared: DATABRICKS_HOST/TOKEN stay, because
identity.py needs them to resolve the caller (without them every route 401s).
"""

import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# workflow_manager restores its metadata connection on demand; in tests that
# would reach the real workspace whenever CI's DATABRICKS_* secrets are set.
os.environ["MIGRATION_STUDIO_NO_LAZY_METADATA_INIT"] = "1"
# The AI usage meter (ai_usage.py) must not start its Delta writer thread in tests.
os.environ["MIGRATION_STUDIO_AI_USAGE_PERSIST"] = "0"

import dbsql_client

# The browser UI sends the CSRF header on every same-origin request
# (static/csrf.js); Flask test clients behave the same unless a test sets the
# header itself (e.g. to check that a request without it is blocked).
from flask.testing import FlaskClient
from werkzeug.datastructures import Headers

_orig_client_open = FlaskClient.open


def _open_with_csrf_header(self, *args, **kwargs):
    headers = Headers(kwargs.get("headers") or {})
    if "X-Requested-With" not in headers:
        headers["X-Requested-With"] = "MigrationStudio"
    kwargs["headers"] = headers
    return _orig_client_open(self, *args, **kwargs)


FlaskClient.open = _open_with_csrf_header

_SQL_WAREHOUSE_ENV = (
    "DATABRICKS_SERVER_HOSTNAME",
    "DATABRICKS_HTTP_PATH",
    "DATABRICKS_SQL_WAREHOUSE_ID",
)


@pytest.fixture(autouse=True, scope="session")
def _isolate_databricks_connections():
    saved = {name: os.environ.pop(name, None) for name in _SQL_WAREHOUSE_ENV}
    # Empty string short-circuits warehouse auto-discovery without a network
    # call, so get_connection raises before databricks.sql.connect is reached.
    dbsql_client._discovered_warehouse_id = ""
    try:
        yield
    finally:
        dbsql_client.close_all_connections()
        for name, value in saved.items():
            if value is not None:
                os.environ[name] = value
