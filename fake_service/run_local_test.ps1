# Run the full local ETL test on Windows: find free ports, start fake services, run Spark ETL test.
# Usage: .\run_local_test.ps1
# Requires: Python, pip, sbt (and Java for sbt)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host "=== Finding free ports ==="
$portScript = @"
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
"@
$python = if (Get-Command python -ErrorAction SilentlyContinue) { "python" } else { "python3" }
$portsLine = & $python -c $portScript
$ports = $portsLine.Trim().Split()
$FAKE_S3_PORT = $ports[0]
$FAKE_SF_PORT = $ports[1]
$FAKE_VAULT_PORT = $ports[2]
$MONGO_PORT = $ports[3]

$env:FAKE_S3_PORT = $FAKE_S3_PORT
$env:FAKE_SF_PORT = $FAKE_SF_PORT
$env:FAKE_VAULT_PORT = $FAKE_VAULT_PORT
$env:S3_PORT = $FAKE_S3_PORT
$env:SNOWFLAKE_PORT = $FAKE_SF_PORT
$env:VAULT_PORT = $FAKE_VAULT_PORT
$env:MONGO_PORT = $MONGO_PORT
Write-Host "  S3=$FAKE_S3_PORT  Snowflake=$FAKE_SF_PORT  Vault=$FAKE_VAULT_PORT  Mongo=$MONGO_PORT"

Write-Host "=== Installing Python deps (if needed) ==="
& pip install -q -r requirements.txt

Write-Host "=== Starting fake services in background ==="
$fakeProc = Start-Process -FilePath $python -ArgumentList "fake_server.py" -WorkingDirectory $PSScriptRoot -PassThru -WindowStyle Hidden
Start-Sleep -Seconds 10
if ($fakeProc.HasExited) {
    throw "Fake server exited. Check that Python and dependencies are installed."
}
Write-Host "Fake server PID $($fakeProc.Id)"

Write-Host "=== Running Spark ETL test ==="
Push-Location spark-etl-test
try {
    & sbt run
    $result = $LASTEXITCODE
} finally {
    Pop-Location
}

Write-Host "=== Stopping fake services ==="
Stop-Process -Id $fakeProc.Id -Force -ErrorAction SilentlyContinue

exit $result
