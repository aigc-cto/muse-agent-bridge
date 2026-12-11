"""Terminal cloud-client transport tests (HTTPS direct + SSH legacy)."""
import importlib.util
import os
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
CLIENT = ROOT / "hooks" / "qq-cloud-client.py"


def load_client(env):
    with mock.patch.dict(os.environ, env, clear=False):
        for key in ("QQ_BRIDGE_CLOUD_URL", "QQ_CLOUD_API_BASE"):
            if key not in env:
                os.environ.pop(key, None)
        spec = importlib.util.spec_from_file_location(
            "qq_cloud_client_under_test", CLIENT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module


class CloudClientHttpsTest(unittest.TestCase):
    def test_https_direct_never_starts_ssh(self):
        client = load_client(
            {"QQ_BRIDGE_CLOUD_URL": "https://bridge.example.test/"})
        self.assertTrue(client.DIRECT_MODE)
        with mock.patch.object(client.subprocess, "run") as run:
            self.assertTrue(client.ensure_tunnel())
            run.assert_not_called()

    def test_https_connection_uses_tls_and_prefix(self):
        client = load_client(
            {"QQ_BRIDGE_CLOUD_URL": "https://bridge.example.test/api"})
        fake = mock.Mock()
        with mock.patch.object(
                client.http.client, "HTTPSConnection",
                return_value=fake) as https:
            self.assertIs(client._connection(), fake)
            args, kwargs = https.call_args
            self.assertEqual(args[:2], ("bridge.example.test", 443))
            self.assertIn("context", kwargs)
        self.assertEqual(client._request_path("/v1/health"),
                         "/api/v1/health")

    def test_remote_plain_http_and_url_credentials_rejected(self):
        for url in ("http://bridge.example.test",
                    "https://user:pass@bridge.example.test",
                    "https://bridge.example.test/?token=nope"):
            client = load_client({"QQ_BRIDGE_CLOUD_URL": url})
            with self.assertRaises(RuntimeError):
                client.ensure_tunnel()

    def test_legacy_default_is_ssh_tunnel_endpoint(self):
        client = load_client({})
        self.assertFalse(client.DIRECT_MODE)
        self.assertEqual(client.API_BASE, "http://127.0.0.1:18080")
        self.assertEqual(client._request_path("/v1/health"), "/v1/health")

    def test_waiter_and_poll_default_to_cloud(self):
        wait = (ROOT / "hooks" / "qq-wait-item.py").read_text(
            encoding="utf-8")
        poll = (ROOT / "hooks" / "qq-bridge-poll.py").read_text(
            encoding="utf-8")
        self.assertIn("QQ_BRIDGE_CLOUD_URL", wait)
        self.assertIn(
            'os.environ.get("QQ_BRIDGE_TERMINAL_MODE", "cloud")', wait)
        # Poll defaults cloud via failover mode file (v1.0.31).
        self.assertIn('mode = "cloud"', poll)
        self.assertIn('if mode != "local":', poll)


if __name__ == "__main__":
    unittest.main()
