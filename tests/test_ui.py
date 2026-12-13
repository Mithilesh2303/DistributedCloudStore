import unittest
from unittest.mock import AsyncMock, patch

try:
    from fastapi import HTTPException
    from fastapi.testclient import TestClient
    from client_ui.src.main import ControllerGateway, app

    HAS_FASTAPI = True
except ImportError:
    HAS_FASTAPI = False


@unittest.skipUnless(HAS_FASTAPI, "fastapi/httpx not installed in local Python environment")
class TestControllerGateway(unittest.IsolatedAsyncioTestCase):
    async def test_resolve_prefers_active_controller(self):
        gw = ControllerGateway(
            controller_urls=["http://primary:8000", "http://standby:8000"],
            journal_nodes=[],
        )
        with patch.object(
            gw,
            "probe_controllers",
            AsyncMock(
                return_value=[
                    {"url": "http://primary:8000", "online": False, "role": "OFFLINE", "ha": {}},
                    {"url": "http://standby:8000", "online": True, "role": "ACTIVE", "ha": {}},
                ]
            ),
        ):
            resolved = await gw.resolve_controller(require_active=True)
            self.assertEqual(resolved["url"], "http://standby:8000")
            self.assertEqual(resolved["role"], "ACTIVE")

    async def test_resolve_allows_standby_for_reads_only(self):
        gw = ControllerGateway(
            controller_urls=["http://primary:8000", "http://standby:8000"],
            journal_nodes=[],
        )
        with patch.object(
            gw,
            "probe_controllers",
            AsyncMock(
                return_value=[
                    {"url": "http://primary:8000", "online": False, "role": "OFFLINE", "ha": {}},
                    {"url": "http://standby:8000", "online": True, "role": "STANDBY", "ha": {}},
                ]
            ),
        ):
            read_target = await gw.resolve_controller(require_active=False)
            self.assertEqual(read_target["url"], "http://standby:8000")

            with self.assertRaises(HTTPException) as ctx:
                await gw.resolve_controller(require_active=True)
            self.assertEqual(ctx.exception.status_code, 503)


@unittest.skipUnless(HAS_FASTAPI, "fastapi/httpx not installed in local Python environment")
class TestClientUIEndpoints(unittest.TestCase):
    def test_serves_index_and_static_assets(self):
        with TestClient(app) as client:
            res = client.get("/")
            self.assertEqual(res.status_code, 200)
            self.assertIn("CloudStore", res.text)

            css = client.get("/static/styles.css")
            self.assertEqual(css.status_code, 200)

            js = client.get("/static/app.js")
            self.assertEqual(js.status_code, 200)

            health = client.get("/health")
            self.assertEqual(health.status_code, 200)
            self.assertEqual(health.json()["service"], "client-ui")
