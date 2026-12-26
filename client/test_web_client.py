"""Unit tests for per-browser cookie sessions and ?profile= isolation."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

CLIENT_DIR = Path(__file__).resolve().parent
if str(CLIENT_DIR) not in sys.path:
    sys.path.insert(0, str(CLIENT_DIR))

import web_client  # noqa: E402


class MultiBrowserSessionTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self._orig_path = web_client.app.state.config_path
        self.cfg_path = Path(self._tmp.name) / "node_config.json"
        web_client.app.state.config_path = self.cfg_path

    def tearDown(self) -> None:
        web_client.app.state.config_path = self._orig_path
        self._tmp.cleanup()

    def test_legacy_migration_and_browser_isolation(self) -> None:
        self.cfg_path.write_text(
            json.dumps(
                {
                    "host": "192.168.1.31",
                    "port": 8095,
                    "node_id": "dev_a",
                    "name": "ПК-1",
                    "token": "secret-token-browser-a",
                    "ws_path": "/ws",
                }
            ),
            encoding="utf-8",
        )

        # Browser A gets a cookie and claims the legacy config.
        sid_a, new_a = web_client._resolve_session({}, None, allow_create=True)
        self.assertIsNotNone(new_a)
        cfg_a = web_client._get_or_init_profile(sid_a)
        self.assertEqual(cfg_a["token"], "secret-token-browser-a")
        self.assertEqual(cfg_a["name"], "ПК-1")

        # Browser B gets a different cookie and must NOT inherit Browser A's token.
        sid_b, new_b = web_client._resolve_session({}, None, allow_create=True)
        self.assertIsNotNone(new_b)
        self.assertNotEqual(sid_a, sid_b)
        cfg_b = web_client._get_or_init_profile(sid_b)
        self.assertEqual(cfg_b["token"], "")
        self.assertEqual(cfg_b["host"], "192.168.1.31")
        self.assertEqual(cfg_b["port"], 8095)

        # Save distinct token for Browser B and verify A is untouched.
        cfg_b["name"] = "ПК-2"
        cfg_b["token"] = "secret-token-browser-b"
        web_client._save_profile(sid_b, cfg_b)

        self.assertEqual(web_client._peek_profile(sid_a)["token"], "secret-token-browser-a")
        self.assertEqual(web_client._peek_profile(sid_b)["token"], "secret-token-browser-b")

        # ?profile=2 stays isolated from both cookies.
        prof_key, prof_cookie = web_client._resolve_session({web_client.COOKIE_NAME: sid_a}, "2", allow_create=True)
        self.assertEqual(prof_key, "p:2")
        self.assertIsNone(prof_cookie)
        cfg_p2 = web_client._get_or_init_profile(prof_key)
        self.assertEqual(cfg_p2["token"], "")

        # Resetting Browser B does not affect Browser A.
        reset_b = web_client._reset_profile(sid_b)
        self.assertEqual(reset_b["token"], "")
        self.assertEqual(web_client._peek_profile(sid_b)["token"], "")
        self.assertEqual(web_client._peek_profile(sid_a)["token"], "secret-token-browser-a")


if __name__ == "__main__":
    unittest.main()
