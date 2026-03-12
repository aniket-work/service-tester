"""
Fake Data Platform Server
Simulates: S3/IBM COS, Snowflake, HashiCorp Vault
Mongo: use mongomock patch in Python, or mongo-java-server for Scala

Usage:
    python fake_server.py
    # Or with explicit ports (e.g. from run_local_test.sh):
    FAKE_S3_PORT=5001 FAKE_SF_PORT=8081 FAKE_VAULT_PORT=8201 python fake_server.py

Ports default to 5000, 8080, 8200 or from env FAKE_S3_PORT, FAKE_SF_PORT, FAKE_VAULT_PORT.
If defaults are in use, use the env vars or run via run_local_test.sh (picks free ports).
"""

import os
import socket
import threading
import subprocess
import time
import sys
from flask import Flask, jsonify, request

# ----------------------------
# Find a free port from start (inclusive) upward
# ----------------------------
def find_free_port(start: int, max_tries: int = 50) -> int:
    for p in range(start, start + max_tries):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.bind(("127.0.0.1", p))
                return p
        except OSError:
            continue
    raise RuntimeError(f"No free port in range {start}..{start + max_tries - 1}")

def port_from_env(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is not None:
        return int(raw)
    try:
        return find_free_port(default)
    except RuntimeError:
        return default  # fallback to default even if in use (caller may fail later)

# ----------------------------
# CONFIG — use env or pick free port
# ----------------------------
S3_PORT        = port_from_env("FAKE_S3_PORT", 5000)
SNOWFLAKE_PORT = port_from_env("FAKE_SF_PORT", 8080)
VAULT_PORT     = port_from_env("FAKE_VAULT_PORT", 8200)

VAULT_SECRETS = {
    "myapp/db":        {"password": "fake123", "user": "fake_user"},
    "another/secret":  {"token": "token456"},
}

# ----------------------------
# S3 / IBM COS (Moto)
# FIXED: moto 5.x removed per-service argument — moto_server now serves all services
# ----------------------------
def start_s3():
    print(f"[S3]    Starting Moto S3 server on port {S3_PORT}...")
    env = os.environ.copy()
    env["AWS_ACCESS_KEY_ID"] = "fake"
    env["AWS_SECRET_ACCESS_KEY"] = "fake"
    # Path-style (localhost/bucket) requires this for Moto 5.x
    env["S3_IGNORE_SUBDOMAIN_BUCKETNAME"] = "true"
    env["MOTO_S3_IGNORE_SUBDOMAIN_BUCKETNAME"] = "true"
    # So Moto dispatches to S3 and uses path-style for this host
    env["MOTO_S3_CUSTOM_ENDPOINTS"] = f"http://127.0.0.1:{S3_PORT},http://localhost:{S3_PORT}"
    proc = subprocess.Popen(
        [sys.executable, "-m", "moto.server", "-p", str(S3_PORT)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=env,
    )
    time.sleep(2)
    if proc.poll() is not None:
        print("[S3]    FAILED to start")
    else:
        print(f"[S3]    Ready at http://localhost:{S3_PORT}")

# ----------------------------
# Snowflake (fakesnow server mode)
# FIXED: start_snowflake_server() does not exist — use subprocess CLI
# ----------------------------
def start_snowflake():
    print(f"[SF]    Starting fakesnow server on port {SNOWFLAKE_PORT}...")
    proc = subprocess.Popen(
        [sys.executable, "-m", "fakesnow", "-s", "-p", str(SNOWFLAKE_PORT)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL
    )
    time.sleep(3)
    if proc.poll() is not None:
        print("[SF]    FAILED to start")
    else:
        print(f"[SF]    Ready at http://localhost:{SNOWFLAKE_PORT}")

# ----------------------------
# HashiCorp Vault (Flask HTTP mock)
# Real hvac SDK connects to this unchanged
# ----------------------------
def start_vault():
    app = Flask("vault")
    log = app.logger

    @app.route("/v1/secret/data/<path:key>", methods=["GET"])
    def get_secret(key):
        secret = VAULT_SECRETS.get(key, {})
        if not secret:
            return jsonify({"errors": ["secret not found"]}), 404
        return jsonify({"data": {"data": secret}})

    @app.route("/v1/auth/token/lookup-self", methods=["GET"])
    def auth():
        return jsonify({"data": {"id": "root", "policies": ["root"]}})

    @app.route("/v1/sys/health", methods=["GET"])
    def health():
        return jsonify({"initialized": True, "sealed": False, "standby": False})

    import logging
    log = logging.getLogger("werkzeug")
    log.setLevel(logging.ERROR)  # suppress request logs

    print(f"[Vault] Starting Vault mock on port {VAULT_PORT}...")
    app.run(port=VAULT_PORT, use_reloader=False)

# ----------------------------
# MongoDB note
# For Python ETL: mongomock patches pymongo in-process (no server needed)
# For Scala ETL:  use mongo-java-server (JVM) — cannot be started from Python
# ----------------------------
def print_mongo_instructions():
    print("[Mongo] mongomock is in-process only — no server started.")
    print("[Mongo] For Python: add 'import mongomock; pymongo.MongoClient = mongomock.MongoClient' to your entry point.")
    print("[Mongo] For Scala:  use mongo-java-server — add to build.sbt:")
    print('          "de.bwaldvogel" % "mongo-java-server" % "1.44.0" % Test')

# ----------------------------
# START ALL
# ----------------------------
if __name__ == "__main__":
    print("=" * 55)
    print("  Fake Data Platform — Local ETL Testing Environment")
    print("=" * 55)

    print_mongo_instructions()
    print()

    threading.Thread(target=start_s3,        daemon=True).start()
    threading.Thread(target=start_snowflake, daemon=True).start()

    # Vault blocks (Flask), so run last on main-adjacent thread
    vault_thread = threading.Thread(target=start_vault, daemon=True)
    vault_thread.start()

    time.sleep(5)
    print()
    print("=" * 55)
    print("  All services started:")
    print(f"  S3/IBM COS  → http://localhost:{S3_PORT}")
    print(f"  Snowflake   → http://localhost:{SNOWFLAKE_PORT}")
    print(f"  Vault       → http://localhost:{VAULT_PORT}")
    print()
    print("  Spark S3A config:")
    print(f'    spark.hadoop.fs.s3a.endpoint = http://localhost:{S3_PORT}')
    print(f'    spark.hadoop.fs.s3a.access.key = fake')
    print(f'    spark.hadoop.fs.s3a.secret.key = fake')
    print(f'    spark.hadoop.fs.s3a.path.style.access = true')
    print()
    print("  Snowflake connector config:")
    print(f'    host=127.0.0.1, port={SNOWFLAKE_PORT}, protocol=http')
    print(f'    user=fake, password=snow, account=fakesnow')
    print()
    print("  Vault config:")
    print(f'    VAULT_ADDR=http://localhost:{VAULT_PORT}')
    print(f'    VAULT_TOKEN=root')
    print("=" * 55)
    print("  Press Ctrl+C to stop all services")
    print("=" * 55)

    threading.Event().wait()
