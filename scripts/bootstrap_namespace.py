"""Create the evaluation namespace using Databricks SQL before DAB deployment.

Uses the existing authenticated CLI only as a transport to the SQL Statement
Execution API; no Unity Catalog create commands or additional SDK are needed.
"""
import json
import os
import re
import subprocess
import sys
import time

API = "/api/2.0/sql/statements"


def cli_json(*args):
    command = ["databricks"]
    profile = os.environ.get("DATABRICKS_CONFIG_PROFILE")
    if profile:
        command += ["--profile", profile]
    result = subprocess.run(command + list(args) + ["--output", "json"],
                            check=True, capture_output=True, text=True, timeout=90)
    return json.loads(result.stdout)


def execute_sql(statement, warehouse_id):
    print(f"SQL> {statement}", flush=True)
    deadline = time.monotonic() + 600
    payload = {"warehouse_id": warehouse_id, "statement": statement,
               "wait_timeout": "30s", "on_wait_timeout": "CONTINUE",
               "disposition": "INLINE", "format": "JSON_ARRAY"}
    response = cli_json("api", "post", API, "--json", json.dumps(payload))
    statement_id = response.get("statement_id")
    while True:
        status = response.get("status") or {}
        state = status.get("state")
        if state == "SUCCEEDED":
            return response
        if state not in ("PENDING", "RUNNING"):
            error = status.get("error") or {}
            raise RuntimeError(f"SQL statement {statement_id} ended with {state}: "
                               f"{error.get('error_code', '')} {error.get('message', '')}")
        if not statement_id:
            raise RuntimeError("SQL API did not return a statement ID")
        if time.monotonic() >= deadline:
            raise RuntimeError(f"SQL statement {statement_id} did not finish in 10 minutes; "
                               "check its status in Query History before retrying.")
        time.sleep(5)
        response = cli_json("api", "get", f"{API}/{statement_id}")


def identifier(name):
    value = os.environ.get(f"BUNDLE_VAR_{name}", "")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Set BUNDLE_VAR_{name} to a simple SQL identifier")
    return value


def verify_empty(namespace, warehouse_id):
    response = execute_sql(f"SHOW TABLES IN {namespace}", warehouse_id)
    manifest = response.get("manifest") or {}
    result = response.get("result") or {}
    count = manifest.get("total_row_count")
    rows = result.get("data_array")
    if count is not None:
        empty = int(count) == 0 and not rows
    else:
        empty = rows == [] and not result.get("next_chunk_internal_link") and result.get("next_chunk_index") is None
    if manifest.get("truncated") or result.get("next_chunk_internal_link") or result.get("next_chunk_index") is not None or not empty:
        raise RuntimeError(f"Schema {namespace} is not empty or emptiness could not be verified. "
                           "Use fresh dedicated schemas; see README.md for recovery.")
    print(f"Verified no visible tables/views in {namespace}", flush=True)


def main():
    catalog, schema, demo = (identifier(k) for k in ("catalog", "schema", "demo_schema"))
    if schema.lower() == demo.lower():
        raise ValueError("Monitoring and demo schemas must differ")
    warehouse_id = os.environ.get("BUNDLE_VAR_warehouse_id", "").strip()
    if not warehouse_id:
        raise ValueError("Set BUNDLE_VAR_warehouse_id to an existing SQL warehouse")
    catalog = f"`{catalog}`"
    namespaces = [f"{catalog}.`{name}`" for name in (schema, demo)]
    execute_sql(f"CREATE CATALOG IF NOT EXISTS {catalog}", warehouse_id)
    for namespace in namespaces:
        execute_sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}", warehouse_id)
    # Like the previous CLI list guard, this only checks objects visible to the
    # installing identity; use dedicated schemas with full visibility.
    for namespace in namespaces:
        verify_empty(namespace, warehouse_id)
    print("Evaluation namespace is ready.", flush=True)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as exc:
        print(f"Namespace bootstrap failed (CLI exit {exc.returncode}): "
              f"{exc.stderr.strip() or exc.stdout.strip()}", file=sys.stderr)
        sys.exit(1)
    except (ValueError, RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
        print(f"Namespace bootstrap failed: {exc}", file=sys.stderr)
        sys.exit(1)
