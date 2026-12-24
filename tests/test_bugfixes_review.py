#!/usr/bin/env python3
"""Regression tests for Round 1 review bug fixes.

Covers:
1. Hybrid mode stale ilink-processing.json crash recovery in ilink.py
   + ilink-stuck-recycled handoff & non-aborting log in ilink-watch.sh.
2. seen_corrupt alert + recovery loop in ilink-watch.sh (hybrid + pure-hook).
3. warm-typing 25% expiry blind spot (WARM_TYPING_MIN_AGE_SECS = 150).
4. Cold-start burst double-wake suppression via proc_active() in ilink-watch.sh.
5. ledger_corrupt.json alert/recovery loop in ilink-watch.sh + auto-clear in
   _resolve_send_intent / _mark_send_ledger_sent.
6. cmd_update_to single GitHub Release JSON fetch across all verified files.
7. daemon.py handle_burst(--llm) typing start before llm_reply and stop in finally.
"""
import contextlib
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

try:
    import fcntl
except ImportError:
    fcntl = None

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, ROOT)

DATA_DIR = tempfile.mkdtemp(prefix="ilink-test-bugfixes-")
STATE_DIR = tempfile.mkdtemp(prefix="ilink-test-bugfixes-state-")
os.environ["ILINK_DATA_DIR"] = DATA_DIR
os.environ["ILINK_HOOK_STATE_DIR"] = STATE_DIR

import daemon as ilink_daemon  # noqa: E402
import ilink  # noqa: E402

WATCH_SRC = os.path.join(ROOT, "examples", "muse-hook", "ilink-watch.sh")

PATH_ATTRS = (
    "BRIDGE",
    "SESSION_FILE",
    "CONTACTS_FILE",
    "SEEN_FILE",
    "SEND_AUDIT_FILE",
    "SEND_LEDGER_FILE",
    "SEND_LEDGER_LOCK_FILE",
    "LEDGER_CORRUPT_STATE_FILE",
    "DELIVERY_PENDING_FILE",
    "QUOTE_CACHE_FILE",
    "QUOTE_CACHE_LOCK_FILE",
    "TOKEN_STALE_FILE",
    "MEDIA_DIR",
)


class DaemonStaleProcessingRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ilink-bf-stale-")
        self.bridge = os.path.join(self.dir, "bridge")
        self.state = os.path.join(self.dir, "state")
        os.makedirs(self.bridge)
        os.makedirs(self.state)
        self.saved_paths = {a: getattr(ilink, a) for a in PATH_ATTRS}
        ilink.BRIDGE = self.bridge
        ilink.SESSION_FILE = os.path.join(self.bridge, "session.json")
        ilink.CONTACTS_FILE = os.path.join(self.bridge, "contacts.json")
        ilink.SEEN_FILE = os.path.join(self.bridge, "seen_ids.json")
        ilink.SEND_AUDIT_FILE = os.path.join(self.bridge, "send_audit.jsonl")
        ilink.SEND_LEDGER_FILE = os.path.join(self.bridge, "send_ledger.json")
        ilink.SEND_LEDGER_LOCK_FILE = os.path.join(self.bridge, "send_ledger.lock")
        ilink.LEDGER_CORRUPT_STATE_FILE = os.path.join(self.bridge, "ledger_corrupt.json")
        ilink.DELIVERY_PENDING_FILE = os.path.join(self.bridge, "delivery_pending.json")
        ilink.QUOTE_CACHE_FILE = os.path.join(self.bridge, "quote_cache.json")
        ilink.QUOTE_CACHE_LOCK_FILE = os.path.join(self.bridge, "quote_cache.lock")
        ilink.TOKEN_STALE_FILE = os.path.join(self.bridge, "token_stale.json")
        ilink.MEDIA_DIR = os.path.join(self.bridge, "media")
        os.makedirs(ilink.MEDIA_DIR, exist_ok=True)
        with open(ilink.SESSION_FILE, "w") as f:
            json.dump({"bot_token": "tok", "cursor": "BUF-0"}, f)
        with open(os.path.join(self.bridge, "owner.json"), "w") as f:
            json.dump({"owner_id": "u1", "owner_ids": ["u1"]}, f)
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def tearDown(self):
        for a, v in self.saved_paths.items():
            setattr(ilink, a, v)
        ilink._daemon_stop_requested = False

    def _write_proc(self, msgs=None):
        proc = os.path.join(self.state, "ilink-processing.json")
        with open(proc, "w") as f:
            json.dump({"msgs": msgs if msgs is not None else [{"message_id": 77, "text": "stuck"}]}, f)
        return proc

    def test_recycles_when_ctime_and_mtime_stale_and_pending_empty(self):
        proc = self._write_proc()
        st = os.stat(proc)
        now_s = max(st.st_ctime, st.st_mtime) + 700
        self.assertTrue(ilink._daemon_recycle_stale_processing(self.state, now=now_s))
        self.assertFalse(os.path.exists(proc))
        pending = os.path.join(self.state, "ilink-pending.json")
        with open(pending) as f:
            self.assertEqual(json.load(f)["msgs"][0]["message_id"], 77)
        marker = os.path.join(self.state, ilink.DAEMON_STUCK_RECYCLED_NAME)
        self.assertTrue(os.path.exists(marker))
        with open(marker) as f:
            self.assertEqual(int(f.read().strip()), int(now_s) - ilink.STALE_PROCESSING_SECS)
        log_path = os.path.join(self.state, ilink.DAEMON_LOG_NAME)
        with open(log_path) as f:
            self.assertIn("recovered stale processing file to pending", f.read())

    def test_recycles_over_empty_valid_pending(self):
        proc = self._write_proc()
        pending = os.path.join(self.state, "ilink-pending.json")
        with open(pending, "w") as f:
            json.dump({"msgs": []}, f)
        st = os.stat(proc)
        now_s = max(st.st_ctime, st.st_mtime) + 700
        self.assertTrue(ilink._daemon_recycle_stale_processing(self.state, now=now_s))
        self.assertFalse(os.path.exists(proc))
        with open(pending) as f:
            self.assertEqual(json.load(f)["msgs"][0]["message_id"], 77)

    def test_skips_when_mtime_recent_live_worker_touch(self):
        proc = self._write_proc()
        real_stat = os.stat
        proc_st = real_stat(proc)
        fake_now = proc_st.st_ctime + 700
        # Simulate ctime 700s old, but mtime touched 20s ago by live worker.
        fake_st = mock.Mock(st_ctime=fake_now - 700, st_mtime=fake_now - 20)

        def stat_proc_recent(path, *args, **kwargs):
            if isinstance(path, (str, bytes, os.PathLike)) and os.path.abspath(path) == os.path.abspath(proc):
                return fake_st
            return real_stat(path, *args, **kwargs)

        with mock.patch("ilink.os.stat", side_effect=stat_proc_recent):
            self.assertFalse(ilink._daemon_recycle_stale_processing(self.state, now=fake_now))
        self.assertTrue(os.path.exists(proc))
        self.assertFalse(os.path.exists(os.path.join(self.state, "ilink-pending.json")))
        self.assertFalse(os.path.exists(os.path.join(self.state, ilink.DAEMON_STUCK_RECYCLED_NAME)))

    def test_rolls_back_pending_hardlink_when_unlink_proc_fails(self):
        proc = self._write_proc([{"message_id": 55, "text": "rollback-me"}])
        pending = os.path.join(self.state, "ilink-pending.json")
        st = os.stat(proc)
        now_s = max(st.st_ctime, st.st_mtime) + 700
        real_unlink = os.unlink

        def fail_unlink_proc(path, *args, **kwargs):
            if isinstance(path, (str, bytes, os.PathLike)) and os.path.abspath(path) == os.path.abspath(proc):
                raise PermissionError("cannot unlink proc")
            return real_unlink(path, *args, **kwargs)

        with mock.patch("ilink.os.unlink", side_effect=fail_unlink_proc):
            self.assertFalse(ilink._daemon_recycle_stale_processing(self.state, now=now_s))
        self.assertFalse(os.path.exists(pending))
        self.assertTrue(os.path.exists(proc))
        self.assertFalse(os.path.exists(os.path.join(self.state, ilink.DAEMON_STUCK_RECYCLED_NAME)))

    def test_skips_when_ctime_within_600s(self):
        proc = self._write_proc()
        st = os.stat(proc)
        now_s = st.st_ctime + 500
        self.assertFalse(ilink._daemon_recycle_stale_processing(self.state, now=now_s))
        self.assertTrue(os.path.exists(proc))
        self.assertFalse(os.path.exists(os.path.join(self.state, "ilink-pending.json")))

    def test_skips_when_pending_nonempty(self):
        proc = self._write_proc([{"message_id": 77, "text": "old"}])
        pending = os.path.join(self.state, "ilink-pending.json")
        with open(pending, "w") as f:
            json.dump({"msgs": [{"message_id": 88, "text": "newer"}]}, f)
        st = os.stat(proc)
        now_s = max(st.st_ctime, st.st_mtime) + 700
        self.assertFalse(ilink._daemon_recycle_stale_processing(self.state, now=now_s))
        self.assertTrue(os.path.exists(proc))
        with open(pending) as f:
            self.assertEqual(json.load(f)["msgs"][0]["message_id"], 88)

    def test_cmd_daemon_once_recycles_stale_processing(self):
        proc = self._write_proc([{"message_id": 99, "text": "from-daemon"}])
        real_stat = os.stat
        fake_old = time.time() - 700

        def stat_proc_old(path, *args, **kwargs):
            st = real_stat(path, *args, **kwargs)
            if isinstance(path, (str, bytes, os.PathLike)) and os.path.abspath(path) == os.path.abspath(proc):
                return mock.Mock(st_ctime=fake_old, st_mtime=fake_old)
            return st

        poll_called = []

        def fail_poll():
            poll_called.append(True)
            return "ok", {"msgs": [], "commit": {}}

        stack = contextlib.ExitStack()
        with stack:
            stack.enter_context(mock.patch("ilink.os.stat", side_effect=stat_proc_old))
            stack.enter_context(mock.patch.object(ilink, "_poll_round", side_effect=fail_poll))
            stack.enter_context(mock.patch.object(ilink, "_daemon_fetch_media"))
            if fcntl is None:
                stack.enter_context(
                    mock.patch.object(ilink, "_daemon_acquire_driver_lock",
                                      return_value=io.StringIO()))
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = ilink.cmd_daemon(state_dir=self.state, once=True)

        self.assertEqual(rc, 0, buf.getvalue())
        self.assertEqual(poll_called, [])
        self.assertFalse(os.path.exists(proc))
        with open(os.path.join(self.state, "ilink-pending.json")) as f:
            self.assertEqual(json.load(f)["msgs"][0]["message_id"], 99)
        self.assertTrue(os.path.exists(os.path.join(self.state, ilink.DAEMON_STUCK_RECYCLED_NAME)))


RUNTIME_STUB = """# Faithful test stub: silent() and wake() exit 0 just like real HATCH_HOOK_RUNTIME.
log() { echo "LOG $*" >> "$TRACE_CALLS"; }
silent() { echo "SILENT $*" >> "$TRACE_CALLS"; exit 0; }
wake() { echo "WAKE $1 $2" >> "$TRACE_CALLS"; exit 0; }
"""

FAKE_ILINK = """#!/usr/bin/env python3
import os, sys
trace = os.environ["TRACE_CALLS"]
cmd = sys.argv[1] if len(sys.argv) > 1 else ""
if cmd == "poll":
    print(os.environ.get("FAKE_OUT", ""))
elif cmd == "commit":
    data = sys.stdin.read()
    with open(trace, "a") as f:
        f.write("COMMIT " + data.strip() + "\\n")
    sys.exit(0)
elif cmd in ("typing", "fetch-media", "version-check"):
    sys.exit(0)
"""

EMPTY_POLL = json.dumps({"msgs": [], "commit": {"cursor": "B9", "ids": []}})
ONE_MSG_POLL = json.dumps({
    "msgs": [{"message_id": 101, "from_user_id": "owner1", "text": "hi"}],
    "commit": {"cursor": "B10", "ids": ["101"]},
})


@unittest.skipUnless(
    fcntl is not None and shutil.which("jq") and shutil.which("bash"),
    "needs bash + jq",
)
class HookWatchBugfixShellTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ilink-bf-hook-")
        self.bridge = os.path.join(self.dir, "bridge")
        self.state = os.path.join(self.dir, "state")
        os.makedirs(self.bridge)
        os.makedirs(self.state)
        self.calls = os.path.join(self.dir, "calls.log")
        open(self.calls, "w").close()
        with open(os.path.join(self.bridge, "ilink.py"), "w") as f:
            f.write(FAKE_ILINK)
        with open(os.path.join(self.bridge, "owner.json"), "w") as f:
            json.dump({"owner_id": "owner1"}, f)
        # Seed vc_last to avoid background version-check noise.
        with open(os.path.join(self.bridge, "alert-state.json"), "w") as f:
            json.dump({"vc_last": int(time.time())}, f)
        self.runtime = os.path.join(self.dir, "runtime.sh")
        with open(self.runtime, "w") as f:
            f.write(RUNTIME_STUB)
        with open(WATCH_SRC) as f:
            script = f.read().replace("-cmin +10", "-mmin +10")
        self.script = os.path.join(self.dir, "watch.sh")
        with open(self.script, "w") as f:
            f.write(script)
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def run_hook(self, fake_out=EMPTY_POLL, extra_env=None):
        open(self.calls, "w").close()
        env = dict(os.environ)
        env.update({
            "ILINK_DATA_DIR": self.bridge,
            "ILINK_HOOK_STATE_DIR": self.state,
            "ILINK_HOOK_STATE": self.state,
            "HATCH_HOOK_RUNTIME": self.runtime,
            "HATCH_HOOK_DRY_RUN": "0",
            "TRACE_CALLS": self.calls,
            "FAKE_OUT": fake_out,
        })
        if extra_env:
            env.update(extra_env)
        r = subprocess.run(["bash", self.script], env=env,
                           capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 0, r.stderr)
        with open(self.calls) as f:
            return f.read()

    def _hold_driver_lock(self):
        holder = os.path.join(self.dir, "holder.py")
        with open(holder, "w") as f:
            f.write(
                "import fcntl, sys, time\n"
                "f = open(sys.argv[1], 'a')\n"
                "fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
                "time.sleep(30)\n")
        lock_path = os.path.join(self.state, "ilink-driver.lock")
        proc = subprocess.Popen(
            [sys.executable, holder, lock_path],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(lambda p=proc: (p.kill(), p.wait()))
        deadline = time.time() + 10
        while time.time() < deadline:
            if os.path.exists(lock_path):
                try:
                    with open(lock_path, "a") as probe:
                        fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        fcntl.flock(probe, fcntl.LOCK_UN)
                except BlockingIOError:
                    return proc
            time.sleep(0.05)
        self.fail("driver-lock holder never acquired lock")

    def _write_daemon_status(self, poll_status, error=""):
        open(os.path.join(self.state, "ilink-daemon-heartbeat"), "w").close()
        with open(os.path.join(self.state, "ilink-daemon-status.json"), "w") as f:
            json.dump({"ts": int(time.time()), "poll": poll_status,
                       "msgs": 0, "error": error}, f)

    def _write_pending(self, msg_id=1):
        with open(os.path.join(self.state, "ilink-pending.json"), "w") as f:
            json.dump({"msgs": [{"message_id": msg_id, "from_user_id": "owner1",
                                 "text": "hello"}]}, f)

    def test_consumes_stuck_recycled_marker_and_emits_stuck_alert(self):
        now = int(time.time())
        marker = os.path.join(self.state, "ilink-stuck-recycled")
        with open(marker, "w") as f:
            f.write(str(now - 720))
        self._write_pending(5)
        calls = self.run_hook()
        self.assertFalse(os.path.exists(marker))
        self.assertIn("WAKE pending_wechat_messages", calls)
        self.assertIn('"stuck_alert":true', calls)
        with open(os.path.join(self.bridge, "alert-state.json")) as f:
            st = json.load(f)
        self.assertEqual(st.get("stuck_since"), now - 720)

    def test_mid_script_stale_not_recycled_does_not_abort_daemon_alert_sync(self):
        self._hold_driver_lock()
        self._write_daemon_status("token_expired")
        proc = os.path.join(self.state, "ilink-processing.json")
        with open(proc, "w") as f:
            json.dump({"msgs": [{"message_id": 1}]}, f)
        old = int(time.time()) - 900
        os.utime(proc, (old, old))
        calls = self.run_hook()
        self.assertTrue(os.path.exists(proc))
        self.assertIn("LOG stale processing file not recycled", calls)
        self.assertNotIn("SILENT stale processing file not recycled", calls)
        self.assertIn("WAKE token_expired", calls)

    def test_hybrid_seen_corrupt_wakes_throttles_and_recovers(self):
        self._hold_driver_lock()
        self._write_daemon_status("seen_corrupt", error="bad json")
        calls1 = self.run_hook()
        self.assertIn('WAKE seen_corrupt_failing {"minutes":0}', calls1)
        calls2 = self.run_hook()
        self.assertNotIn("WAKE seen_corrupt_failing", calls2)
        self.assertIn("SILENT seen corrupt error, repeat alert throttled", calls2)
        self._write_daemon_status("ok")
        calls3 = self.run_hook()
        self.assertIn("WAKE recovered", calls3)
        self.assertIn('"kind":"seen_corrupt"', calls3)

    def test_pure_hook_seen_corrupt_wakes_throttles_and_recovers(self):
        calls1 = self.run_hook(fake_out="SEEN_CORRUPT:corrupt seen_ids.json")
        self.assertIn('WAKE seen_corrupt_failing {"minutes":0}', calls1)
        calls2 = self.run_hook(fake_out="SEEN_CORRUPT:corrupt seen_ids.json")
        self.assertNotIn("WAKE seen_corrupt_failing", calls2)
        self.assertIn("SILENT seen corrupt error, repeat alert throttled", calls2)
        calls3 = self.run_hook(fake_out=EMPTY_POLL)
        self.assertIn("WAKE recovered", calls3)
        self.assertIn('"kind":"seen_corrupt"', calls3)

    def test_proc_active_suppresses_double_wake_and_allows_stale_proc(self):
        proc = os.path.join(self.state, "ilink-processing.json")
        with open(proc, "w") as f:
            json.dump({"msgs": [{"message_id": 10}]}, f)
        # Fresh processing (<90s) + pending => suppress double-wake.
        self._write_pending(11)
        calls1 = self.run_hook()
        self.assertNotIn("WAKE", calls1)
        self.assertIn("SILENT worker actively processing", calls1)
        # Fresh processing + warm_alive => warm_alive takes priority.
        now = int(time.time())
        with open(os.path.join(self.state, "ilink-warm.json"), "w") as f:
            json.dump({"heartbeat": now, "until": now + 600}, f)
        calls_warm = self.run_hook()
        self.assertIn("SILENT warm worker on duty", calls_warm)
        os.remove(os.path.join(self.state, "ilink-warm.json"))
        # Fresh processing + fresh poll batch => suppress double-wake.
        os.remove(os.path.join(self.state, "ilink-pending.json"))
        calls_fresh = self.run_hook(fake_out=ONE_MSG_POLL)
        self.assertNotIn("WAKE", calls_fresh)
        self.assertIn("SILENT worker actively processing", calls_fresh)
        # Stale processing (>=90s, <10m so not recycled) + pending => MUST wake (no deadlock).
        old = int(time.time()) - 120
        os.utime(proc, (old, old))
        calls_stale = self.run_hook()
        self.assertIn("WAKE pending_wechat_messages", calls_stale)
        # 0-byte processing file must NOT suppress wakes via proc_active.
        open(proc, "w").close()
        calls_empty_proc = self.run_hook()
        self.assertIn("WAKE pending_wechat_messages", calls_empty_proc)

    def test_proc_active_suppression_does_not_burn_stuck_last_throttle(self):
        now = int(time.time())
        alert_path = os.path.join(self.bridge, "alert-state.json")
        with open(alert_path, "w") as f:
            json.dump({"vc_last": now, "stuck_since": now - 900, "stuck_last": 0}, f)
        proc = os.path.join(self.state, "ilink-processing.json")
        with open(proc, "w") as f:
            json.dump({"msgs": [{"message_id": 30}]}, f)
        self._write_pending(31)
        # Wake suppressed by proc_active => stuck_last must remain 0.
        calls1 = self.run_hook()
        self.assertIn("SILENT worker actively processing", calls1)
        self.assertNotIn("WAKE", calls1)
        with open(alert_path) as f:
            self.assertEqual(json.load(f).get("stuck_last", 0), 0)
        # Once proc ages >= 90s, wake fires and MUST carry stuck_alert.
        os.utime(proc, (now - 120, now - 120))
        calls2 = self.run_hook()
        self.assertIn("WAKE pending_wechat_messages", calls2)
        self.assertIn('"stuck_alert":true', calls2)

    def test_ledger_corrupt_alert_throttle_fallthrough_and_recovery(self):
        lc = os.path.join(self.bridge, "ledger_corrupt.json")
        with open(lc, "w") as f:
            json.dump({"since": int(time.time()), "file": "send_ledger.json"}, f)
        # First detection wakes immediately.
        calls1 = self.run_hook()
        self.assertIn("WAKE ledger_corrupt {}", calls1)
        # Within 1h (throttled), must NOT block pending message wake.
        self._write_pending(22)
        calls2 = self.run_hook()
        self.assertNotIn("WAKE ledger_corrupt", calls2)
        self.assertIn("WAKE pending_wechat_messages", calls2)
        # Removing ledger_corrupt while pending exists must NOT preempt pending wake.
        os.remove(lc)
        calls3 = self.run_hook()
        self.assertIn("WAKE pending_wechat_messages", calls3)
        self.assertNotIn("WAKE recovered", calls3)
        # Valid empty {"msgs": []} pending must NOT block ledger_corrupt recovery.
        with open(os.path.join(self.state, "ilink-pending.json"), "w") as f:
            json.dump({"msgs": []}, f)
        calls4 = self.run_hook()
        self.assertIn("WAKE recovered", calls4)
        self.assertIn('"kind":"ledger_corrupt"', calls4)


class WarmTypingBlindSpotTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ilink-bf-warm-")
        self.saved_paths = {a: getattr(ilink, a) for a in PATH_ATTRS}
        self.saved_api = ilink.api
        ilink.BRIDGE = self.dir
        ilink.SESSION_FILE = os.path.join(self.dir, "session.json")
        ilink.CONTACTS_FILE = os.path.join(self.dir, "contacts.json")
        with open(ilink.SESSION_FILE, "w") as f:
            json.dump({"bot_token": "tok", "cursor": ""}, f)
        with open(os.path.join(self.dir, "owner.json"), "w") as f:
            json.dump({"owner_ids": ["owner-1"]}, f)
        self.calls = 0

        def fake_api(method, path, body=None, token=None, timeout=40):
            if "getconfig" in path:
                self.calls += 1
                return {"ret": 0, "typing_ticket": f"t-{self.calls}"}
            return {"ret": 0}

        ilink.api = fake_api
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def tearDown(self):
        ilink.api = self.saved_api
        for a, v in self.saved_paths.items():
            setattr(ilink, a, v)

    def _run_warm_typing(self, age_secs):
        now = int(time.time())
        with open(ilink.CONTACTS_FILE, "w") as f:
            json.dump({
                "owner-1": {
                    "context_token": "ctx-1",
                    "typing_ticket": "old-ticket",
                    "typing_ticket_at": now - age_secs,
                }
            }, f)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = ilink.cmd_warm_typing()
        return rc, buf.getvalue().strip()

    def test_ticket_aged_160s_is_refreshed(self):
        rc, out = self._run_warm_typing(160)
        self.assertEqual(rc, 0)
        self.assertEqual(out, "WARM_TYPING_OK:1")
        self.assertEqual(self.calls, 1)

    def test_ticket_aged_60s_is_not_refreshed(self):
        rc, out = self._run_warm_typing(60)
        self.assertEqual(rc, 0)
        self.assertEqual(out, "WARM_TYPING_OK:0")
        self.assertEqual(self.calls, 0)


class LedgerCorruptAutoClearTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ilink-bf-ledger-")
        self.saved_paths = {a: getattr(ilink, a) for a in PATH_ATTRS}
        ilink.BRIDGE = self.dir
        ilink.SEND_LEDGER_FILE = os.path.join(self.dir, "send_ledger.json")
        ilink.SEND_LEDGER_LOCK_FILE = os.path.join(self.dir, "send_ledger.lock")
        ilink.SEND_AUDIT_FILE = os.path.join(self.dir, "send_audit.jsonl")
        ilink.LEDGER_CORRUPT_STATE_FILE = os.path.join(self.dir, "ledger_corrupt.json")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def tearDown(self):
        for a, v in self.saved_paths.items():
            setattr(ilink, a, v)

    def test_resolve_send_intent_clears_ledger_corrupt_marker(self):
        with open(ilink.SEND_LEDGER_FILE, "w") as f:
            json.dump({}, f)
        with open(ilink.LEDGER_CORRUPT_STATE_FILE, "w") as f:
            json.dump({"since": 1}, f)
        cid, already = ilink._resolve_send_intent("k1", to="u1", kind="text", text_hash="h1")
        self.assertTrue(cid)
        self.assertFalse(already)
        self.assertFalse(os.path.exists(ilink.LEDGER_CORRUPT_STATE_FILE))

    def test_mark_send_ledger_sent_clears_ledger_corrupt_marker(self):
        with open(ilink.SEND_LEDGER_FILE, "w") as f:
            json.dump({}, f)
        with open(ilink.LEDGER_CORRUPT_STATE_FILE, "w") as f:
            json.dump({"since": 1}, f)
        ilink._mark_send_ledger_sent("k2", "cid-2", to="u1", kind="text", text_hash="h2")
        self.assertFalse(os.path.exists(ilink.LEDGER_CORRUPT_STATE_FILE))

    def test_corrupt_ledger_preserves_marker(self):
        with open(ilink.SEND_LEDGER_FILE, "w") as f:
            f.write("{broken json")
        with open(ilink.LEDGER_CORRUPT_STATE_FILE, "w") as f:
            json.dump({"since": 1}, f)
        with self.assertRaises(ilink.LedgerCorrupt):
            ilink._resolve_send_intent("k3", to="u1", kind="text", text_hash="h3")
        self.assertTrue(os.path.exists(ilink.LEDGER_CORRUPT_STATE_FILE))


class UpdateToSingleReleaseFetchTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="ilink-bf-update-")
        self.saved_bridge = ilink.BRIDGE
        self.saved_version = ilink.VERSION
        self.saved_offer = ilink.UPDATE_OFFER_FILE
        self.saved_manifest = ilink.UPDATE_MANIFEST_FILE
        self.saved_json = ilink._github_get_json
        self.saved_text = ilink._github_get_text
        ilink.BRIDGE = self.dir
        ilink.VERSION = "1.2.0"
        ilink.UPDATE_OFFER_FILE = os.path.join(self.dir, "update_offer.json")
        ilink.UPDATE_MANIFEST_FILE = os.path.join(self.dir, "update_manifest.json")
        self.script = os.path.join(self.dir, "ilink.py")
        with open(self.script, "w") as f:
            f.write('VERSION = "1.2.0"\nprint("old")\n')
        self.hook_dir = os.path.join(self.dir, "hooks")
        os.makedirs(self.hook_dir)
        for name in ("ilink-watch.sh", "ilink-warm-wait.sh", "ilink-dispatch.sh"):
            with open(os.path.join(self.hook_dir, name), "w") as f:
                f.write("#!/usr/bin/env bash\necho old\n")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def tearDown(self):
        ilink.BRIDGE = self.saved_bridge
        ilink.VERSION = self.saved_version
        ilink.UPDATE_OFFER_FILE = self.saved_offer
        ilink.UPDATE_MANIFEST_FILE = self.saved_manifest
        ilink._github_get_json = self.saved_json
        ilink._github_get_text = self.saved_text

    def test_cmd_update_to_fetches_release_json_only_once(self):
        new_ilink = 'VERSION = "1.3.0"\nprint("new")\n'
        new_sh = "#!/usr/bin/env bash\necho new\n"
        new_agents = "# updated contract\n"
        h_ilink = hashlib.sha256(new_ilink.encode("utf-8")).hexdigest()
        h_sh = hashlib.sha256(new_sh.encode("utf-8")).hexdigest()
        h_agents = hashlib.sha256(new_agents.encode("utf-8")).hexdigest()
        release_body = "\n".join([
            f"ilink.py sha256: {h_ilink}",
            f"ilink-watch.sh sha256: {h_sh}",
            f"ilink-warm-wait.sh sha256: {h_sh}",
            f"ilink-dispatch.sh sha256: {h_sh}",
            f"AGENTS.md sha256: {h_agents}",
        ])
        release_fetches = []

        def fake_get_json(url):
            if "compare" in url:
                return {"files": [
                    {"filename": "ilink.py"},
                    {"filename": "examples/muse-hook/ilink-watch.sh"},
                    {"filename": "examples/muse-hook/ilink-warm-wait.sh"},
                    {"filename": "examples/muse-hook/ilink-dispatch.sh"},
                    {"filename": "AGENTS.md"},
                ]}
            if "/releases/tags/" in url:
                release_fetches.append(url)
                return {"body": release_body}
            raise AssertionError(f"unexpected json url: {url}")

        def fake_get_text(url):
            if url.endswith("/ilink.py"):
                return new_ilink
            if url.endswith("/AGENTS.md"):
                return new_agents
            if url.endswith(".sh"):
                return new_sh
            raise AssertionError(f"unexpected text url: {url}")

        ilink._github_get_json = fake_get_json
        ilink._github_get_text = fake_get_text

        buf = io.StringIO()
        with contextlib.ExitStack() as stack:
            if shutil.which("bash") is None:
                stack.enter_context(
                    mock.patch.object(ilink, "_verify_shell_source",
                                      return_value=None))
            stack.enter_context(contextlib.redirect_stdout(buf))
            rc = ilink.cmd_update_to("v1.3.0", hook_dir=self.hook_dir, script_path=self.script)

        self.assertEqual(rc, 0, buf.getvalue())
        self.assertIn("UPDATE_OK:v1.3.0", buf.getvalue())
        self.assertEqual(len(release_fetches), 1, f"expected 1 release fetch, got {release_fetches}")

    def test_release_sha256_none_does_not_refetch(self):
        ilink._github_get_json = mock.Mock(side_effect=AssertionError("should not fetch"))
        self.assertIsNone(ilink._release_sha256("v1.3.0", "ilink.py", release=None))
        self.assertIsNone(ilink._release_ilink_sha256("v1.3.0", release=None))


class DaemonTypingOrderTest(unittest.TestCase):
    def test_typing_start_before_llm_reply_and_stop_after_send(self):
        events = []

        def fake_typing(user, word):
            events.append(f"typing:{word}")

        def fake_llm(user, text):
            events.append("llm_reply")
            return "hello from llm"

        def fake_run(args, **kwargs):
            events.append("send")
            return mock.Mock(returncode=0, stdout="SEND_OK", stderr="")

        msg = [{"from_user_id": "u1", "context_token": "ctx1", "message_id": 123, "text": "ping"}]
        with mock.patch.object(ilink_daemon, "_typing", side_effect=fake_typing), \
             mock.patch.object(ilink_daemon, "llm_reply", side_effect=fake_llm), \
             mock.patch.object(ilink_daemon.subprocess, "run", side_effect=fake_run):
            ilink_daemon.handle_burst(msg, llm=True)

        self.assertEqual(events, ["typing:start", "llm_reply", "send", "typing:stop"])

    def test_typing_stop_called_when_llm_reply_raises(self):
        events = []

        def fake_typing(user, word):
            events.append(f"typing:{word}")

        def failing_llm(user, text):
            events.append("llm_reply")
            raise RuntimeError("llm failed")

        msg = [{"from_user_id": "u1", "context_token": "ctx1", "message_id": 124, "text": "ping"}]
        with mock.patch.object(ilink_daemon, "_typing", side_effect=fake_typing), \
             mock.patch.object(ilink_daemon, "llm_reply", side_effect=failing_llm):
            with self.assertRaisesRegex(RuntimeError, "llm failed"):
                ilink_daemon.handle_burst(msg, llm=True)

        self.assertEqual(events, ["typing:start", "llm_reply", "typing:stop"])


if __name__ == "__main__":
    unittest.main()
