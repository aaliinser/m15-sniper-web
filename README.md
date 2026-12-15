# M15 Sniper V3 (owner-only staging)

Clean source snapshot. This branch is not connected to Render and is not a production release. Never commit provider keys or the owner password. `main.py` is the byte-identical V3 engine. The separately authenticated `server:app` runs the dashboard and keeps API credentials off the client.

Build: `pip install -r requirements.txt`. Authorized Render release must use `uvicorn server:app --host 0.0.0.0 --port "$PORT"` with securely configured `TWELVE_DATA_KEYS`, `SNIPER_DASHBOARD_PASSWORD`, and `WEB_CONCURRENCY=1`. Do not run the underlying engine or dashboard entry point directly on a public service.
