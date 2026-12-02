# Prefect Flow Retry Lab

An independent study of Prefect task retries and flow cancellation using synthetic failures and an in-process ASGI app. The tests exercise task and flow engines, the orchestration client, and local state transitions with temporary SQLite databases. The app opens no listening port.

The dependency reference is [PrefectHQ/prefect at `599697348089e83823cb4ef63ff219c53eefec22`](https://github.com/PrefectHQ/prefect/tree/599697348089e83823cb4ef63ff219c53eefec22), licensed under [Apache-2.0](https://github.com/PrefectHQ/prefect/blob/599697348089e83823cb4ef63ff219c53eefec22/LICENSE). The historical run used a source-built package reported as `3.9.1.dev8`. That version string alone cannot identify the source revision. Prefect is installed separately.

## Run locally

Use Python 3.12 and Git. Prepare dependencies with network access, then run the tests in a disposable offline environment. From the lab directory in PowerShell:

```powershell
git clone https://github.com/PrefectHQ/prefect.git prefect-reference
git -C prefect-reference checkout --detach 599697348089e83823cb4ef63ff219c53eefec22
python -m venv .venv
.venv/Scripts/python.exe -m pip install pytest ./prefect-reference
```

Before testing, disable external network access for the environment and use a fresh Prefect home with no credentials. These settings are scoped to the PowerShell session.

```powershell
$env:UPSTREAM = (Resolve-Path ./prefect-reference).Path
$env:PREFECT_HOME = Join-Path (Get-Location).Path '.prefect-lab'
$env:PREFECT_API_URL = ''
$env:PREFECT_API_KEY = ''
$env:PREFECT_SERVER_ANALYTICS_ENABLED = 'false'
$env:PREFECT_LOGGING_TO_API_ENABLED = 'false'
$env:PREFECT_SERVER_EPHEMERAL_ENABLED = 'false'
.venv/Scripts/python.exe -m pytest -q test_retry_lab.py
```

The five tests compare three installed engine files to the pinned checkout, check recovery on attempt three and failure on attempt one with retries disabled, and check cancellation during a run and after completion. The historical six-test run used a separate Linux isolation harness. The Windows publication candidate has been checked without Prefect installed, so its runtime results remain unverified.
