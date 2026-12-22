from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PARSE_ACTION = ROOT / ".github" / "actions" / "parse-league-data" / "action.yml"
YAHOO_REFRESH_WORKFLOW = ROOT / ".github" / "workflows" / "yahoo_incremental_refresh_worker.yml"


def test_shared_yahoo_credential_owner_is_exposed_to_workers():
    """A clone can read another league's credential without claiming ownership of it."""
    action = PARSE_ACTION.read_text(encoding="utf-8")

    assert "credential_database_name:" in action
    assert "credential_owner_db" in action
    assert 'f.write(f"credential_database_name={credential_owner_db}\\n")' in action
    assert "credential_owner_league_name" in action
    assert 'f.write(f"credential_league_name={credential_owner_league_name}\\n")' in action


def test_daily_demo_refresh_reuses_kmffl_oauth_but_publishes_demo_league():
    workflow = YAHOO_REFRESH_WORKFLOW.read_text(encoding="utf-8")

    assert "schedule:" in workflow
    assert "cron:" in workflow
    assert "credential_db_name:" in workflow
    assert "required: false" in workflow
    assert "INPUT_DB_NAME: ${{ github.event_name == 'schedule' && 'demo_league' || inputs.db_name }}" in workflow
    assert "INPUT_CREDENTIAL_DB_NAME: ${{ github.event_name == 'schedule' && 'kmffl' || inputs.credential_db_name || inputs.db_name }}" in workflow
    assert "INPUT_EXECUTE: ${{ github.event_name == 'schedule' && 'true' || inputs.execute }}" in workflow
    assert 'args=(--db "${DB_NAME}" --credential-db "${CREDENTIAL_DB_NAME}"' in workflow
    assert "SYSTEM_DEMO_UPDATE: ${{ github.event_name == 'schedule' && 'true' || 'false' }}" in workflow
    refresh = workflow.split("- name: Refresh Yahoo active season", 1)[1].split("- name:", 1)[0]
    assert "SYSTEM_DEMO_UPDATE:" in workflow
    assert "--scheduled-demo" in refresh
    assert 'if [ "${SYSTEM_DEMO_UPDATE}" = "true" ]; then' in workflow
    assert "args+=(--scheduled-demo)" in workflow
    assert "LEAGUE_UPDATE_REQUIRE_CLAIM: ${{ github.event_name != 'schedule' && inputs.execute && '1' || '0' }}" in workflow
    assert "scheduled_demo:" not in workflow


# --- Behaviour: run the real parse step against a fake credential store -------

import base64
import json
import os
import subprocess
import sys
import textwrap
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

FULL_WORKER = ROOT / ".github" / "workflows" / "yahoo_full_import_worker.yml"


def _parse_step_script() -> str:
    action = PARSE_ACTION.read_text(encoding="utf-8")
    body = action.split("python - <<'PYEOF'\n", 1)[1].split("\n        PYEOF", 1)[0]
    return textwrap.dedent(body)


def _run_parse(tmp_path, league_data: dict, stored_row: dict) -> dict:
    from cryptography.fernet import Fernet

    key = Fernet.generate_key()
    row = dict(stored_row)
    row["encrypted_refresh_token"] = Fernet(key).encrypt(b"refresh-token").decode()
    seen_sql: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802 - http.server API
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen_sql.append(body["sql"])
            payload = json.dumps([row]).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        out = tmp_path / "github_output"
        out.write_text("", encoding="utf-8")
        script = tmp_path / "parse.py"
        script.write_text(_parse_step_script(), encoding="utf-8")
        env = {
            **os.environ,
            "GITHUB_OUTPUT": str(out),
            "DATABASE_SERVER_URL": f"http://127.0.0.1:{server.server_port}",
            "DATABASE_READ_TOKEN": "read-token",
            "CREDENTIAL_ENCRYPTION_KEY": key.decode().rstrip("="),
            "LEAGUE_DATA_B64": base64.b64encode(json.dumps(league_data).encode()).decode(),
            "IMPORT_MODE": "full",
        }
        # cwd has no .github/scripts/resolve_db_name.py, so the step falls back
        # to the sanitized league name for the final database name.
        proc = subprocess.run(
            [sys.executable, str(script)], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60
        )
    finally:
        server.shutdown()
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert seen_sql, "parse step never read the stored credential"
    outputs = dict(line.split("=", 1) for line in out.read_text(encoding="utf-8").splitlines() if "=" in line)
    return outputs


@pytest.mark.parametrize("year", [2011])
def test_clone_import_keeps_owner_league_id_and_name_on_owner_credential(tmp_path, year):
    """A season imported into its own db with another league's login must not
    re-point that login's row at the clone's league (12-22: Gents' row became AFC West)."""
    outputs = _run_parse(
        tmp_path,
        {
            "league_name": "AFC West",
            "season": year,
            "start_year": year,
            "database_name": "afc_west",
            "credential_database_name": "owner_league",
            "league_id": "257.l.411612",
            "use_stored_credentials": True,
            "import_mode": "full",
        },
        {"league_id": "470.l.141138", "league_name": "Owner League", "database_name": "owner_league"},
    )
    assert outputs["database_name"] == "afc_west"
    assert outputs["league_id"] == "257.l.411612"
    assert outputs["credential_database_name"] == "owner_league"
    assert outputs["credential_league_id"] == "470.l.141138"
    assert outputs["credential_league_name"] == "Owner League"


def test_own_import_still_stores_the_imported_league_on_its_credential(tmp_path):
    """Not a clone: the newest league id/name from the payload wins (renewals move it forward)."""
    outputs = _run_parse(
        tmp_path,
        {
            "league_name": "Owner League",
            "season": 2026,
            "start_year": 2012,
            "database_name": "owner_league",
            "league_id": "470.l.141138",
            "use_stored_credentials": True,
            "import_mode": "full",
        },
        {"league_id": "461.l.180188", "league_name": "Old Owner Name", "database_name": "owner_league"},
    )
    assert outputs["database_name"] == "owner_league"
    assert outputs["credential_league_id"] == "470.l.141138"
    assert outputs["credential_league_name"] == "Owner League"


def test_full_worker_stores_credentials_under_owner_league_id():
    worker = FULL_WORKER.read_text(encoding="utf-8")
    for step in ("- name: Store credentials (early)", "- name: Store credentials for weekly updates"):
        block = worker.split(step, 1)[1].split("- name:", 1)[0]
        assert "DATABASE_NAME: ${{ steps.parse.outputs.credential_database_name }}" in block
        assert "LEAGUE_ID: ${{ steps.parse.outputs.credential_league_id }}" in block
        assert "LEAGUE_NAME: ${{ steps.parse.outputs.credential_league_name }}" in block
