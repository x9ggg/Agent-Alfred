"""Real Dashboard/Host with checked catalog HTTP replaced only by MockTransport."""

import argparse
import json
import sys
from pathlib import Path

import httpx2
from memory_server import MemoryModel

from agent_alfred.connections import CredentialOverlay
from agent_alfred.custom_catalog import CheckedCatalogTransport
from agent_alfred.model import ScriptedModelFactory
from agent_alfred.runtime.transport import VersionedTransportPool
from agent_alfred.wiring import build_dashboard


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--threshold", type=int, default=10)
    args = parser.parse_args()
    calls, mode = [], ["ready"]

    def catalog(request):
        calls.append(str(request.url))
        assert request.url.raw_path == b"/tenant%2F/models"
        assert (
            "authorization" not in request.headers
            and "x-api-key" not in request.headers
        )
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

    dashboard = build_dashboard(
        state_dir=args.state,
        port=args.port,
        factory=Factory(),
        credentials=CredentialOverlay({}, None),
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
