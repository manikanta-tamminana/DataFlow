#!/bin/sh
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
exec python3 - "$repo_root" "$@" <<'PY'
from pathlib import Path
import os
import secrets
import sys
import tempfile

root = Path(sys.argv[1])
env_path = root / ".env"
upgrade = sys.argv[2:] == ["--upgrade-existing"]
if sys.argv[2:] not in ([], ["--upgrade-existing"]):
    raise SystemExit("Usage: scripts/init-secrets.sh [--upgrade-existing]")

existing = {}
if env_path.exists():
    if not upgrade:
        raise SystemExit(".env already exists; use --upgrade-existing to merge new role secrets.")
    for line in env_path.read_text().splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        existing[key.strip()] = value.strip()

old_admin_password = existing.get("POSTGRES_ADMIN_PASSWORD") or existing.get("POSTGRES_PASSWORD")
if upgrade and not old_admin_password:
    raise SystemExit("Existing .env needs POSTGRES_PASSWORD (or POSTGRES_ADMIN_PASSWORD) for the current database.")

values = dict(existing)
values.pop("POSTGRES_PASSWORD", None)
values["POSTGRES_ADMIN_PASSWORD"] = old_admin_password or secrets.token_hex(32)
values["DATAFLOW_DB_PASSWORD"] = existing.get("DATAFLOW_DB_PASSWORD") or secrets.token_hex(32)
values["AIRFLOW_DB_PASSWORD"] = existing.get("AIRFLOW_DB_PASSWORD") or secrets.token_hex(32)
values["AIRFLOW_USERNAME"] = existing.get("AIRFLOW_USERNAME") or "dataflow-admin"
values["AIRFLOW_PASSWORD"] = secrets.token_hex(32) if upgrade else (existing.get("AIRFLOW_PASSWORD") or secrets.token_hex(32))
values["ADMIN_TOKEN"] = existing.get("ADMIN_TOKEN") or secrets.token_hex(32)
values.setdefault("DATAFLOW_API_TOKEN", "")
values.setdefault("DATAFLOW_AIRFLOW_RETRY_DELAY_SECONDS", os.environ.get("DATAFLOW_AIRFLOW_RETRY_DELAY_SECONDS", "120"))
values.setdefault("DATAFLOW_AIRFLOW_SCHEDULE", os.environ.get("DATAFLOW_AIRFLOW_SCHEDULE", "@daily"))
values.setdefault("CORS_ORIGINS", "http://localhost:5173,http://localhost:8080")
values.setdefault("APP_ENV", "development")
values.setdefault("REST_ALLOWED_HOSTS", "")

fd, tmp_name = tempfile.mkstemp(prefix=".env.tmp.", dir=root, text=True)
try:
    with os.fdopen(fd, "w") as stream:
        for key, value in values.items():
            stream.write(f"{key}={value}\n")
    os.chmod(tmp_name, 0o600)
    os.replace(tmp_name, env_path)
except Exception:
    os.unlink(tmp_name)
    raise
print("Updated .env with local secrets (mode 600); keep it out of Git.")
PY
