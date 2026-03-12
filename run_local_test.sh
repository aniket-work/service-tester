#!/usr/bin/env bash
# Run the full local ETL test: find free ports, start fake services, run Spark ETL test.
set -e
cd "$(dirname "$0")"

echo "=== Finding free ports ==="
PORTS=$(python3 -c "
import socket
def free_port(start, max_tries=60):
    for p in range(start, start + max_tries):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.bind(('127.0.0.1', p))
                return p
        except OSError:
            continue
    raise SystemExit('No free port in range')
print(free_port(5000), free_port(8080), free_port(8200), free_port(27018))
")
read -r FAKE_S3_PORT FAKE_SF_PORT FAKE_VAULT_PORT MONGO_PORT <<< "$PORTS"
export FAKE_S3_PORT FAKE_SF_PORT FAKE_VAULT_PORT
export S3_PORT=$FAKE_S3_PORT SNOWFLAKE_PORT=$FAKE_SF_PORT VAULT_PORT=$FAKE_VAULT_PORT MONGO_PORT=$MONGO_PORT
echo "  S3=$FAKE_S3_PORT  Snowflake=$FAKE_SF_PORT  Vault=$FAKE_VAULT_PORT  Mongo=$MONGO_PORT"

echo "=== Installing Python deps (if needed) ==="
pip install -q -r requirements.txt

echo "=== Starting fake services in background ==="
python3 fake_server.py &
FAKE_PID=$!
# Give Moto, fakesnow, Vault time to start
sleep 10
if ! kill -0 $FAKE_PID 2>/dev/null; then
  echo "Fake server exited. Check logs above."
  exit 1
fi
echo "Fake server PID $FAKE_PID"

echo "=== Running Spark ETL test ==="
cd spark-etl-test
sbt run
RESULT=$?
cd ..

echo "=== Stopping fake services ==="
kill $FAKE_PID 2>/dev/null || true
exit $RESULT
