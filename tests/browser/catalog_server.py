"""Real Dashboard/Host with checked catalog HTTP replaced only by MockTransport."""

import argparse
import json
import sqlite3
import sys
from pathlib import Path

import httpx2
from memory_server import MemoryModel

from agent_alfred import schema
from agent_alfred.connections import CredentialOverlay
from agent_alfred.custom_catalog import CheckedCatalogTransport
from agent_alfred.model import ScriptedModelFactory
from agent_alfred.runtime.transport import VersionedTransportPool
from agent_alfred.wiring import build_dashboard


def seed_legacy(state):
    """A v19 Run and schema-1 settings, before any endpoint exists."""
    (state / "model_settings.json").write_text(json.dumps({
        "schema_version": 1, "revision": 7,
        "pins": [{"endpoint_id": "opencode-go", "model_id": "deepseek-v4-flash",
                  "price_override": {"output": "0.25"}}],
        "assignments": {"primary": {"endpoint_id": "opencode-go",
                                     "model_id": "deepseek-v4-flash"},
                        "retrieval_gate": None},
    }))
    conn = sqlite3.connect(state / "db.sqlite3")
    migrations = schema.MIGRATIONS
    try:
        schema.MIGRATIONS = migrations[:19]
        schema.migrate(conn)
        schema.insert_accepted_run(
            conn, run_id="pre-endpoint-run", purpose="chat", session_id=None,
            gateway="cli", accepted_at="2026-10-24T00:00:00Z",
        )
        conn.commit()
    finally:
        schema.MIGRATIONS = migrations
        conn.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--threshold", type=int, default=10)
    parser.add_argument("--seed-legacy", action="store_true")
    parser.add_argument("--cli-message")
    args = parser.parse_args()
    if args.seed_legacy:
        seed_legacy(args.state)
        return
    calls, mode = [], ["ready"]

    def catalog(request):
        calls.append(str(request.url))
        assert request.url.raw_path in (b"/tenant%2F/models", b"/prefix/v1/models")
        assert "authorization" not in request.headers
        assert "x-api-key" not in request.headers
        if mode[0] == "fail":
            return httpx2.Response(503, stream=httpx2.ByteStream(b"{}"))
        rows = (
            []
            if mode[0] == "empty"
            else [{"id": "directory/Model", "display_name": "目录候选"}]
        )
        return httpx2.Response(
            200, stream=httpx2.ByteStream(json.dumps({"data": rows}).encode())
        )

    class Factory(ScriptedModelFactory):
        def __init__(self):
            super().__init__(MemoryModel())
            self.transport_pool = VersionedTransportPool(lambda snapshot: snapshot)

        def invalidate_endpoint(self, endpoint_id):
            self.transport_pool.discard(endpoint_id)

        def invalidate_all(self):
            self.transport_pool.discard_all()

    if args.cli_message is not None:
        from agent_alfred.gateway.cli import main as cli_main

        raise SystemExit(cli_main(
            ["--state-dir", str(args.state), "--port", str(args.port),
             "--message", args.cli_message], factory=Factory(),
        ))

    dashboard = build_dashboard(
        state_dir=args.state,
        port=args.port,
        factory=Factory(),
        credentials=CredentialOverlay(
            {}, str(args.state / ".env") if (args.state / ".env").exists() else None
        ),
    )
    try:
        dashboard.start()
        dashboard.host._custom_catalog_transport = CheckedCatalogTransport(
            mock_transport=httpx2.MockTransport(catalog)
        )
        print("ready", flush=True)
        for line in sys.stdin:
            command = line.strip()
            if command == "stop":
                break
            if command.startswith("catalog "):
                mode[0] = command.removeprefix("catalog ")
            elif command.startswith("assert-catalog-count "):
                assert len(calls) == int(
                    command.removeprefix("assert-catalog-count ")
                ), calls
            else:
                raise AssertionError("unknown command")
            print("ok " + command, flush=True)
    finally:
        assert dashboard.close()


if __name__ == "__main__":
    main()
