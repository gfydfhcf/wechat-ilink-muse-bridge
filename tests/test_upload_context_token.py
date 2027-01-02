#!/usr/bin/env python3
"""getuploadurl context_token, configurable upload attempts, and
stage-tagged upload errors.

Media sending fails at two distinct points — the getuploadurl
grant and the CDN POST (issue #20) — so the grant now carries the
per-chat context_token like sendmessage does, the attempt count
is configurable via ILINK_UPLOAD_ATTEMPTS, and a surfaced failure
names its stage (plus the CDN x-error-code when present).

All fixtures use fake data only — no real tokens or owner ids.

Run from the repo root:

    python3 -m unittest discover -s tests -v
    # or: python3 tests/test_upload_context_token.py
"""
import json
import os
import sys
import tempfile
import unittest
import urllib.error
import urllib.request
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
DATA_DIR = tempfile.mkdtemp(prefix="ilink-test-upload-ctx-")
os.environ["ILINK_DATA_DIR"] = DATA_DIR
import ilink  # noqa: E402


class UploadContextTokenTest(unittest.TestCase):
    def setUp(self):
        self._saved = {name: getattr(ilink, name, None)
                       for name in ("BRIDGE", "CONTACTS_FILE")}
        ilink.BRIDGE = DATA_DIR
        ilink.CONTACTS_FILE = os.path.join(DATA_DIR, "contacts.json")
        if os.path.exists(ilink.CONTACTS_FILE):
            os.remove(ilink.CONTACTS_FILE)
        self._orig_urlopen = urllib.request.urlopen
        self.addCleanup(setattr, urllib.request, "urlopen",
                        self._orig_urlopen)
        self._orig_api = ilink.api
        self.addCleanup(setattr, ilink, "api", self._orig_api)
        patcher = mock.patch.object(ilink.time, "sleep", lambda *_a: None)
        patcher.start()
        self.addCleanup(patcher.stop)
        env = mock.patch.dict(os.environ, {}, clear=False)
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("ILINK_UPLOAD_ATTEMPTS", None)

    def tearDown(self):
        for name, value in self._saved.items():
            setattr(ilink, name, value)

    def _fake_upload_resp(self):
        class Resp:
            headers = {"x-encrypted-param": "DLPARAM"}

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        return Resp()

    def _capture_body(self):
        bodies = []

        def fake_api(method, path, body, token=None, timeout=None):
            bodies.append(body)
            return {"upload_param": "P"}

        ilink.api = fake_api
        urllib.request.urlopen = (
            lambda req, timeout=None: self._fake_upload_resp())
        return bodies

    def test_context_token_sent_in_getuploadurl_body(self):
        bodies = self._capture_body()
        ilink._upload_media("u1", b"hello", 4, "tok",
                            context_token="ctx-1")
        self.assertEqual(bodies[0].get("context_token"), "ctx-1")

    def test_context_token_falls_back_to_contacts_cache(self):
        with open(ilink.CONTACTS_FILE, "w") as f:
            json.dump({"u1": {"context_token": "ctx-cached"}}, f)
        bodies = self._capture_body()
        ilink._upload_media("u1", b"hello", 4, "tok")
        self.assertEqual(bodies[0].get("context_token"), "ctx-cached")

    def test_no_context_token_anywhere_omits_field(self):
        bodies = self._capture_body()
        ilink._upload_media("u1", b"hello", 4, "tok")
        self.assertNotIn("context_token", bodies[0])

    def test_default_attempts_is_three(self):
        calls = {"api": 0}

        def fake_api(*args, **kwargs):
            calls["api"] += 1
            raise urllib.error.URLError("boom")

        ilink.api = fake_api
        with self.assertRaises(urllib.error.URLError):
            ilink._upload_media("u1", b"hello", 4, "tok")
        self.assertEqual(calls["api"], 3)

    def test_attempts_env_override_and_clamp(self):
        self.assertEqual(ilink._upload_attempts(), 3)
        os.environ["ILINK_UPLOAD_ATTEMPTS"] = "1"
        self.assertEqual(ilink._upload_attempts(), 1)
        os.environ["ILINK_UPLOAD_ATTEMPTS"] = "99"
        self.assertEqual(ilink._upload_attempts(), 5)
        os.environ["ILINK_UPLOAD_ATTEMPTS"] = "junk"
        self.assertEqual(ilink._upload_attempts(), 3)

    def test_cdn_500_error_names_stage_and_x_error_code(self):
        os.environ["ILINK_UPLOAD_ATTEMPTS"] = "1"
        ilink.api = lambda *a, **k: {"upload_param": "P"}

        def fake_urlopen(req, timeout=None):
            raise urllib.error.HTTPError(
                "https://cdn.example/upload", 500, "Internal Server Error",
                {"x-error-code": "-5104001"}, None)

        urllib.request.urlopen = fake_urlopen
        with self.assertRaises(urllib.error.HTTPError) as cm:
            ilink._upload_media("u1", b"hello", 5, "tok",
                                context_token="ctx-1")
        self.assertIn("cdn_upload", str(cm.exception))
        self.assertIn("-5104001", str(cm.exception))

    def test_getuploadurl_error_names_stage(self):
        os.environ["ILINK_UPLOAD_ATTEMPTS"] = "1"

        def fake_api(*args, **kwargs):
            raise urllib.error.URLError("grant down")

        ilink.api = fake_api
        with self.assertRaises(urllib.error.URLError) as cm:
            ilink._upload_media("u1", b"hello", 4, "tok")
        self.assertIn("getuploadurl", str(cm.exception))


if __name__ == "__main__":
    unittest.main()
