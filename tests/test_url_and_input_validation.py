#!/usr/bin/env python3
"""Tests for dynamic URL allowlisting, redirect validation, query quoting,
and media filename extension sanitization in ilink.py.

Run from the repo root:

    python3 -m unittest discover -s tests -v
    # or: python3 tests/test_url_and_input_validation.py
"""
import base64
import contextlib
import io
import os
import sys
import tempfile
import unittest
import urllib.request
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
DATA_DIR = tempfile.mkdtemp(prefix="ilink-test-urlval-")
os.environ["ILINK_DATA_DIR"] = DATA_DIR
os.environ["ILINK_HOOK_STATE_DIR"] = tempfile.mkdtemp(prefix="ilink-test-state-")
import ilink  # noqa: E402


class UrlAndInputValidationTest(unittest.TestCase):
    def setUp(self):
        ilink.BRIDGE = DATA_DIR
        ilink.MEDIA_DIR = os.path.join(DATA_DIR, "media")
        ilink.SESSION_FILE = os.path.join(DATA_DIR, "session.json")
        os.makedirs(ilink.MEDIA_DIR, exist_ok=True)

    def test_validate_wechat_url_allows_official_https_hosts(self):
        for url in (
            "https://ilinkai.weixin.qq.com/ilink/bot/getupdates",
            "https://novac2c.cdn.weixin.qq.com/c2c/download?encrypted_query_param=abc",
            "https://res.wx.qq.com/path/to/file",
            "https://mmbiz.qpic.cn/mmbiz_png/abc",
        ):
            self.assertEqual(ilink._validate_wechat_url(url), url)

    def test_validate_wechat_url_blocks_untrusted_and_non_https(self):
        for url in (
            "",
            "http://ilinkai.weixin.qq.com/ilink/bot/getupdates",
            "file:///etc/passwd",
            "https://127.0.0.1/secret",
            "https://[::1]/secret",
            "https://169.254.169.254/latest/meta-data/",
            "https://localhost/admin",
            "https://evil.example.com/payload",
            "https://ilinkai.weixin.qq.com.evil.com/payload",
            "https://user:pass@ilinkai.weixin.qq.com/test",
        ):
            with self.subTest(url=url):
                with self.assertRaises(ValueError):
                    ilink._validate_wechat_url(url)

    def test_validate_wechat_url_honors_extra_allowed_hosts_env(self):
        url = "https://cdn.custom.example/file"
        with self.assertRaises(ValueError):
            ilink._validate_wechat_url(url)
        with mock.patch.dict(os.environ, {"ILINK_EXTRA_ALLOWED_HOSTS": "custom.example"}):
            self.assertEqual(ilink._validate_wechat_url(url), url)

    def test_redirect_handler_blocks_cross_domain_redirect(self):
        handler = ilink._SafeWeChatRedirectHandler()
        req = urllib.request.Request("https://novac2c.cdn.weixin.qq.com/c2c/download")
        with self.assertRaises(ValueError):
            handler.redirect_request(
                req, None, 302, "Found", {}, "https://169.254.169.254/latest/meta-data/"
            )

    def test_download_media_blocks_untrusted_full_url(self):
        item = {
            "file_item": {
                "file_name": "doc.txt",
                "media": {
                    "aes_key": base64.b64encode(b"0123456789abcdef").decode("ascii"),
                    "full_url": "https://169.254.169.254/latest/meta-data/",
                },
            }
        }
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            saved = ilink.download_media_item(item, 4)
        self.assertIsNone(saved)
        self.assertIn("blocked url", err.getvalue())

    def test_download_media_sanitizes_file_extension(self):
        key = b"0123456789abcdef"
        ct = ilink._aes_ecb_encrypt(b"sample content", key)

        def fake_get(url, start=0, timeout=60):
            return 200, ct, len(ct), True

        cases = [
            ("report.pdf;rm -rf /", "bin"),
            ("report.pdf;rm -rf", "pdfrmrf"),
            ("bad.a/../../etc/passwd", "bin"),
            ("subdir\\notes.TXT", "txt"),
            ("symbols.!@#$%^&*()", "bin"),
        ]
        with mock.patch.object(ilink, "_http_get_range", fake_get):
            for fname, expected_ext in cases:
                with self.subTest(fname=fname):
                    item = {
                        "file_item": {
                            "file_name": fname,
                            "media": {
                                "aes_key": base64.b64encode(key).decode("ascii"),
                                "full_url": "https://novac2c.cdn.weixin.qq.com/c2c/download?x=1",
                            },
                        }
                    }
                    saved = ilink.download_media_item(item, 4)
                    self.assertIsNotNone(saved)
                    self.assertEqual(os.path.dirname(saved), ilink.MEDIA_DIR)
                    ext = os.path.basename(saved).rsplit(".", 1)[-1]
                    self.assertRegex(ext, r"^[a-z0-9]{1,8}$")
                    self.assertEqual(ext, expected_ext)
                    os.remove(saved)

    def test_follow_login_redirect_blocks_untrusted_and_traversal(self):
        self.assertEqual(ilink._follow_login_redirect("https://evil.example.com/x"), {})
        self.assertEqual(ilink._follow_login_redirect("http://ilinkai.weixin.qq.com/x"), {})
        self.assertEqual(ilink._follow_login_redirect("file:///etc/passwd"), {})
        self.assertEqual(ilink._follow_login_redirect("../../etc/passwd"), {})

    def test_cmd_login_url_encodes_qrcode_and_verify_code(self):
        seen_paths = []
        responses = [
            {"status": "verify_code", "need_verify_code": True},
            {"status": "confirmed", "bot_token": "tok-1"},
        ]

        def fake_api(method, path, body=None, token=None, timeout=None):
            seen_paths.append(path)
            return responses.pop(0)

        old_stdin = sys.stdin
        sys.stdin = io.StringIO("123&extra=1\n")
        try:
            with mock.patch.object(ilink, "api", fake_api), \
                    mock.patch.object(ilink.time, "sleep", lambda *_a: None), \
                    contextlib.redirect_stdout(io.StringIO()):
                rc = ilink.cmd_login("qr&evil=1", wait_secs=10)
        finally:
            sys.stdin = old_stdin
        self.assertEqual(rc, 0)
        self.assertTrue(any("qrcode=qr%26evil%3D1" in p for p in seen_paths))
        self.assertTrue(any("verify_code=123%26extra%3D1" in p for p in seen_paths))


if __name__ == "__main__":
    unittest.main()
