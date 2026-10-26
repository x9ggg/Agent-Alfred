"""Explicit offline defaults for Host fixtures with model transport pools."""

import httpx2

from agent_alfred.custom_catalog import CheckedCatalogTransport


def use_offline_catalogs(host):
    """Model/auth transports do not isolate either independent catalog path."""

    class OfflineCatalog:
        def get(self, url, *, headers, timeout):
            return {"status": 503, "body": {}}

    host._catalog_transport = OfflineCatalog()
    host._custom_catalog_transport = CheckedCatalogTransport(
        mock_transport=httpx2.MockTransport(lambda request: httpx2.Response(503))
    )
