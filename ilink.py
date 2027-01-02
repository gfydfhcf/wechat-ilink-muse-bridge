#!/usr/bin/env python3
"""iLink WeChat bot client (official Tencent protocol, no OpenClaw needed).

Usage:
  ilink.py qrcode              # get login QR, save image, print QR_CODE:<id>
  ilink.py status <qrcode>     # poll scan status once (JSON)
  ilink.py login <qrcode>      # poll until confirmed (up to 300s), save token
  ilink.py bind [seconds] [--force]  # one 10-min owner-binding window (first sender wins + welcome)
                               # --force only: open the window even when owner.json exists but is corrupt
                               # (default refuses with BIND_OWNER_CONFIG_ERROR; inspect/restore first)
  ilink.py poll                # fetch new messages since cursor (JSON; two-phase: see commit)
  ilink.py commit              # commit a poll round (commit block via stdin): cursor + seen ids
  ilink.py daemon [--state-dir DIR] [--once]
                               # hybrid poll daemon: long-poll in-process,
                               # land batches to ilink-pending.json, light
                               # typing, commit the cursor; the hook driver
                               # keeps wake/alert/self-check (see AGENTS.md).
                               # --once runs a single round (smoke tests).
  ilink.py send <to> <ctx> <text> [--key <id>]  # send text reply (use - for stdin)
  ilink.py proactive <to> <text> [--key <id>]   # proactive push via cached context_token
  ilink.py typing <to> <start|stop>  # show/cancel the "typing..." indicator
  ilink.py warm-typing  # refresh cached typing tickets (no indicator shown)
  ilink.py send-image <to> <ctx> <path> [--key <id>]   # reply with an image
  ilink.py send-file <to> <ctx> <path> [--key <id>]    # reply with a file
  ilink.py send-video <to> <ctx> <path> [--key <id>]   # reply with a video
  ilink.py send-voice <to> <ctx> <path> <playtime_ms>   # DISABLED: channel silently drops outbound voice; use send-file (wav)
  ilink.py proactive-image <to> <path>    # proactive image via cached ctx
  ilink.py proactive-file <to> <path>     # proactive file via cached ctx
  ilink.py health [--offline]  # self-check: auth, queue, last poll (exit 0 ok / 1 warn / 2 bad)
  ilink.py smoke-test [--no-send] [--to <owner>]  # end-to-end chain check: login probe, receive readiness, real text+image to owner, ledger (exit 0 ok / 1 fail / 2 warn: probe skipped, chain unproven)
  ilink.py watchdog [--max-age-mins N]  # dead-man's switch: hook heartbeat freshness (exit 0 fresh/recovered/disabled, 1 stale)
  ilink.py rotate-chatlog  # archive past-month chatlog.md lines into chatlog-YYYY-MM.md (exit 0)
  ilink.py rollback [--hook-dir <dir>]  # restore ilink.py (+ hook scripts) from newest .bak-* backup (exit 0 ok / 1 fail)
  ilink.py version-check [--notify]  # compare local VERSION with the latest release tag (exit 0 ok / 1 fail; a failed fetch falls back to the cached tag and says so)
  ilink.py update-to <tag> [--hook-dir <dir>]  # install a release tag: download + verify first, then atomic swap with backups (exit 0 ok / 1 fail)
  ilink.py update-offer-check [owner_id]  # validate the update_offer marker: fresh (24h) + sender is a notified owner (exit 0 valid / 1 invalid; run before installing on a bare 'yes')
  ilink.py stats  # offline snapshot: today's exchanges/sends, ledger, quote cache, media, session, queue (exit 0)
  ilink.py preflight  # pre-login env check: Python, cryptography, network, writable dirs (exit 0 ok / 1 fail)
  ilink.py proactive-video <to> <path>    # proactive video via cached ctx
  ilink.py proactive-voice <to> <path> <playtime_ms>   # DISABLED: channel silently drops outbound voice; use proactive-file (wav)

  --key <id> is an idempotency key (e.g. the batch's first message_id):
  a second invocation with the same key prints SEND_ALREADY_SENT and
  does not call sendmessage again. A keyed send runs under an
  inter-process ledger lock and persists its intent (with a stable
  client_id) BEFORE calling sendmessage; only a confirmed success
  flips the entry to sent, and a retry reuses the same client_id, so
  the server's client_id dedupe covers the send-succeeded-but-
  unconfirmed window too. Legacy ledger entries without a status
  field (result 'ok') still count as sent. Every send attempt is also
  appended to send_audit.jsonl in the data dir (timestamp, direction,
  recipient, client_id, result, error type — never message text or
  tokens). A retry under the same key with different text delivers at
  most the first text — the deduped retry never re-delivers.
"""
import base64
from collections import Counter
import contextlib
from datetime import datetime
import functools
import inspect
import io
import ipaddress
import json
import os
import random
import re
import secrets
import signal
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

try:
    import fcntl
except ImportError:  # Windows has no fcntl: the ledger lock degrades
    fcntl = None  # to a no-op there (single-process use is unaffected).

BASE_URL = "https://ilinkai.weixin.qq.com"
# Data directory (session token, contacts cache, downloaded media).
# Override with the ILINK_DATA_DIR environment variable. Everything in here is
# PRIVATE (the session file is a login credential) — never commit it.
BRIDGE = os.environ.get(
    "ILINK_DATA_DIR",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"),
)


def _tighten_dir(path):
    """Best-effort: a state dir holding credentials must not stay
    group/other-readable. New dirs are created 0700 (see below);
    a pre-existing over-wide dir is chmodded 0700 on startup —
    best-effort only, so a read-only filesystem or an unusual
    deployment never breaks startup (review 2026-12-15, M-03)."""
    try:
        if os.stat(path).st_mode & 0o077:
            os.chmod(path, 0o700)
    except OSError:
        pass


os.makedirs(BRIDGE, mode=0o700, exist_ok=True)
_tighten_dir(BRIDGE)
os.makedirs(os.path.join(BRIDGE, "media"), mode=0o700, exist_ok=True)
_tighten_dir(os.path.join(BRIDGE, "media"))
SESSION_FILE = os.path.join(BRIDGE, "session.json")
CONTACTS_FILE = os.path.join(BRIDGE, "contacts.json")  # from_user_id -> {context_token, updated_at}
CONTACTS_LOCK_FILE = os.path.join(BRIDGE, "contacts.lock")  # inter-process lock for contacts read-modify-write
SEEN_FILE = os.path.join(BRIDGE, "seen_ids.json")  # delivered inbound message_ids (dedupe)
SEND_AUDIT_FILE = os.path.join(BRIDGE, "send_audit.jsonl")  # one JSON line per send attempt
SEND_LEDGER_FILE = os.path.join(BRIDGE, "send_ledger.json")  # idempotency key -> intent / successful send
SEND_LEDGER_LOCK_FILE = os.path.join(BRIDGE, "send_ledger.lock")  # inter-process lock for keyed sends
SEND_AUDIT_CAP = 1000  # audit lines kept; older lines are trimmed on write
SEND_LEDGER_INTENT_TTL = 7 * 86400  # unconfirmed intent entries are kept 7 days, not 24h: a queued send task may resume days later, and a fresh client_id there would defeat the server-side dedupe the intent exists for (review 2026-12-10, round 3)
SEND_LEDGER_SENT_TTL = 30 * 86400  # confirmed sent entries are kept 30 days: a late retry of the same key must still see SEND_ALREADY_SENT instead of re-sending
SEND_LEDGER_UNKNOWN_TTL = 30 * 86400  # 'unknown' entries (sent but never confirmed, or an expired intent whose client_id was reused) are kept 30 days, aligned with sent: inside the window a retry reuses the client_id, past it a fresh one is issued like an expired sent entry (review 2026-12-15, round 4, H-06)
LEDGER_CORRUPT_STATE_FILE = os.path.join(BRIDGE, "ledger_corrupt.json")  # health writes this status bit while the send ledger is corrupt, so the hook/keeper alert chain can see it without parsing health output (round 4, M-13); removed once the ledger loads cleanly again
SEND_APP_ERROR_STREAK_FILE = os.path.join(BRIDGE, "send_app_error_streak.json")  # consecutive app_error audit rows across send invocations (each ilink.py send is its own process); written by _audit_send, never a correctness gate for sending
DOWNLINK_DEAD_STATE_FILE = os.path.join(BRIDGE, "downlink_dead.json")  # alert marker the hook watches while consecutive app_error is at threshold — same shape as LEDGER_CORRUPT_STATE_FILE (issue #23); removed on the next ok
SEND_APP_ERROR_ALERT_THRESHOLD = 5  # consecutive app_error rows before the downlink is treated as dead and the owner is alerted once
DELIVERY_PENDING_FILE = os.path.join(BRIDGE, "delivery_pending.json")  # message_id -> {to, client_id, at, kind}: sent, echo not yet seen
DELIVERY_PENDING_LOCK_FILE = os.path.join(BRIDGE, "delivery_pending.lock")  # inter-process lock for delivery_pending read-modify-write (round 4, M-12)
DELIVERY_ECHO_TIMEOUT = 120  # seconds without an echo before a sent message is reported no_echo
DELIVERY_PENDING_CAP = 200  # entries kept; oldest pruned first on write
QUOTE_CACHE_FILE = os.path.join(BRIDGE, "quote_cache.json")  # msg_id -> quoted original {text, kind, from, at, media_path?}; plus svr_id -> msg_id
QUOTE_CACHE_LOCK_FILE = os.path.join(BRIDGE, "quote_cache.lock")  # inter-process lock for cache read-modify-write
QUOTE_CACHE_TTL = 30 * 86400  # quoted originals older than this are pruned on write (mirrors official text retention)
QUOTE_CACHE_CAP = 10000  # entries kept; oldest pruned first on write (mirrors official per-account cap)
MEDIA_MAX_BYTES = 100 * 1024 * 1024  # media sends refuse above this size:
# the protocol needs the whole file AES-encrypted and uploaded in one
# POST, so a send reads the file fully into memory (plus ciphertext).
# Refusing up front beats letting a huge file exhaust process memory;
# chunked upload would need a protocol change and is out of scope.
# Entry-level fetch passes before a failed media entry's descriptor is
# dropped for good (review 2026-12-10, round 3): each pass itself
# retries the CDN up to 4 times, so a transient outage gets 5 passes
# to recover. Between passes the entry sits in `retry_wait` with a
# backoff (60s x attempts, capped at 5 minutes); fetch-media only
# retries it once the backoff has elapsed.
MEDIA_FETCH_MAX_ATTEMPTS = 5
MEDIA_FETCH_RETRY_BASE_SECS = 60
MEDIA_FETCH_RETRY_MAX_SECS = 300
# Total wall-clock budget for one _http_get_range read loop (review
# 2026-12-15, M-29): the 60s socket timeout only bounds a single
# read(), so a server dribbling 64KiB just under it could otherwise
# stretch one call to hours. Past the deadline the read stops and
# counts as incomplete, so the caller resumes/retries. A single
# blocked read can still overrun the deadline by up to one socket
# timeout. The 300s figure is a code-side bound; the real worst-case
# drip time is still to be measured against a live slow server.
MEDIA_DOWNLOAD_TOTAL_TIMEOUT_SECS = 300
# Downloads share the same cap (M3): an inbound item larger than this
# is refused before its ciphertext can exhaust poll's memory.
MEDIA_DIR = os.path.join(BRIDGE, "media")
CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c"

# MessageItemType: TEXT=1, IMAGE=2, VOICE=3, FILE=4, VIDEO=5
ITEM_TYPE_NAMES = {1: "text", 2: "image", 3: "voice", 4: "file", 5: "video"}
ITEM_KEY = {2: "image_item", 3: "voice_item", 4: "file_item", 5: "video_item"}


def _aes_ecb_decrypt(ciphertext: bytes, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    from cryptography.hazmat.primitives.padding import PKCS7
    cipher = Cipher(algorithms.AES(key), modes.ECB())
    dec = cipher.decryptor()
    padded = dec.update(ciphertext) + dec.finalize()
    unpadder = PKCS7(128).unpadder()
    return unpadder.update(padded) + unpadder.finalize()


def _parse_aes_key(aes_key_b64: str) -> bytes:
    # validate=True: stray characters are rejected instead of silently
    # ignored (review 2026-12-15, L-17). binascii.Error is a ValueError,
    # so callers catch it together with the length error below.
    raw = base64.b64decode(aes_key_b64, validate=True)
    if len(raw) == 16:
        return raw
    if len(raw) == 32:
        try:
            return bytes.fromhex(raw.decode("ascii"))
        except ValueError:
            pass
    raise ValueError(f"bad aes_key length: {len(raw)}")


class _MediaTooLarge(ValueError):
    """A media response grew past the allowed total: abort the
    download instead of buffering it (and retrying it)."""


def _beat(on_progress):
    """Best-effort progress callback (the daemon heartbeat): a slow
    download must not look like a wedged daemon to the hook."""
    if on_progress is not None:
        try:
            on_progress()
        except Exception:
            pass


# Allowed hosts for server-supplied URLs (review 2026-12-15, M-01;
# same scope as PR #12). A URL from the server is never fetched
# unchecked: it could point at file://, an internal address, or a
# third-party host. Only https to these suffixes, no userinfo, no IP
# literal (dotted decimal, hex, or octal), no non-443 port.
_MEDIA_URL_HOSTS = ("weixin.qq.com", "wx.qq.com", "qpic.cn")
# Test-only escape hatch: the media test-suite serves its mock CDN
# from loopback (http://127.0.0.1). Setting this env var to "1" lets
# loopback URLs through so those tests can run; it must NEVER be set
# in a real deployment — production rejects loopback like any other
# non-allowlisted host.
_MEDIA_URL_ALLOW_LOOPBACK_ENV = "ILINK_MEDIA_URL_ALLOW_LOOPBACK"


def _is_ip_literal(host):
    """True for dotted-decimal, single-integer, hex (0x..) and octal
    (leading 0) IP forms — ipaddress alone does not reject the
    hex/octal spellings, and urllib would still resolve them."""
    if not host:
        return True
    try:
        ipaddress.ip_address(host)
        return True
    except ValueError:
        pass
    labels = host.split(".")
    num = re.compile(r"^(0[xX][0-9a-fA-F]+|0[0-7]+|[0-9]+)$")
    if len(labels) == 1:
        return bool(num.match(labels[0]))
    return bool(labels) and all(num.match(l) for l in labels)


def _validate_media_url(url, allowed_hosts=_MEDIA_URL_HOSTS):
    """True when <url> is an https URL on an allowed host. Rejects
    userinfo/@, IP literals, non-443 ports, and any other scheme
    (including file://). <allowed_hosts> are suffixes: both the bare
    domain and any subdomain match. When <allowed_hosts> is None,
    only the structural checks run (https, no userinfo, no IP
    literal, no non-443 port) — used for the server-provided upload
    URL via _validate_upload_url (issue #19)."""
    try:
        from urllib.parse import urlparse
        parsed = urlparse(url)
    except Exception:
        return False
    if parsed.scheme != "https":
        # Loopback test fixture only (see _MEDIA_URL_ALLOW_LOOPBACK_ENV):
        # the mock CDN is plain http on 127.0.0.1.
        if (os.environ.get(_MEDIA_URL_ALLOW_LOOPBACK_ENV) == "1"
                and parsed.scheme == "http"
                and parsed.hostname in ("127.0.0.1", "::1", "localhost")
                and parsed.username is None and parsed.password is None):
            return True
        return False
    if parsed.username is not None or parsed.password is not None:
        return False
    host = (parsed.hostname or "").lower()
    if not host or _is_ip_literal(host):
        return False
    if parsed.port is not None and parsed.port != 443:
        return False
    if os.environ.get(_MEDIA_URL_ALLOW_LOOPBACK_ENV) == "1" and host in (
            "127.0.0.1", "::1", "localhost"):
        return True
    if allowed_hosts is None:
        return True
    return any(host == base or host.endswith("." + base)
               for base in allowed_hosts)


def _validate_upload_url(url):
    """Structural validation for the getuploadurl upload_full_url
    (issue #19). The URL comes from the authenticated iLink server
    over TLS, and its host varies by deployment (this deployment
    gets novac2c.cdn.weixin.qq.com; the #19 reporter gets another
    CDN host), so a host allowlist breaks legitimate uploads — and
    the server no longer returns upload_param either, so there is no
    constructed-URL fallback to fall back on. Only the structural
    checks apply: https, no userinfo, no IP literal, no non-443
    port. The POST body is ciphertext encrypted with a key that
    never goes to the upload host, so a redirected upload cannot
    leak plaintext. Download URLs from message content keep the
    full host allowlist (_validate_media_url) — those are
    attacker-controllable, this one is not."""
    return _validate_media_url(url, allowed_hosts=None)


def _http_get_range(url, start=0, timeout=60, limit=None, on_progress=None,
                    total_timeout=None):
    """GET url, optionally resuming from byte offset `start`.
    Returns (status, data, total_len_or_None, complete_bool). IncompleteRead 被内部消化为 complete=False.
    The body is read in 64KiB chunks; once the accumulated bytes pass
    `limit` (default MEDIA_MAX_BYTES) the read aborts with
    _MediaTooLarge instead of buffering the whole response first — a
    server that lies about Content-Length/total can no longer grow
    the buffer past the cap before the check runs (review 2026-12-10,
    P2). `limit` is per call: a resuming caller passes
    MEDIA_MAX_BYTES minus the bytes it already holds — except when
    the server answers 200 (Range ignored): the response is then the
    whole body, so the cap is recomputed against the full length
    (`limit + start`, i.e. MEDIA_MAX_BYTES) instead of the remaining
    allowance, or a legal file would be killed as "too large" just
    because held + full > cap (review 2026-12-15, H-10). A
    _MediaTooLarge raised here carries its HTTP status as
    `.http_status` so the caller can tell a 200 (retry from scratch)
    from a 206. The read loop also has a total wall-clock deadline
    (`total_timeout`, default MEDIA_DOWNLOAD_TOTAL_TIMEOUT_SECS):
    past it the read stops and counts as incomplete (M-29)."""
    from http.client import IncompleteRead
    req_headers = {"User-Agent": "Mozilla/5.0"}
    if start:
        req_headers["Range"] = f"bytes={start}-"
    req = urllib.request.Request(url, headers=req_headers)
    if total_timeout is None:
        total_timeout = MEDIA_DOWNLOAD_TOTAL_TIMEOUT_SECS
    with urllib.request.urlopen(req, timeout=timeout) as r:
        # Redirects: urllib follows them silently, and a custom
        # opener (per-hop re-validation) would bypass the urlopen
        # seam the tests mock. So the entry points validate the
        # requested URL (see _validate_media_url), and here the
        # FINAL URL — wherever redirects landed — is re-checked
        # before any body byte is accepted. A redirect chain that
        # passes through a disallowed host still issues that one
        # request, but its body is never accepted or decrypted;
        # fully per-hop validation is a known remaining gap.
        final_url = None
        geturl = getattr(r, "geturl", None)
        if callable(geturl):
            try:
                final_url = geturl()
            except Exception:
                final_url = None
        if final_url and final_url != url and not _validate_media_url(final_url):
            raise urllib.error.URLError(
                f"redirect to disallowed URL: {final_url[:120]}")
        status = r.status
        total = None
        cr = r.headers.get("Content-Range")  # e.g. "bytes 100-99183/99184"
        if cr and "/" in cr:
            try:
                total = int(cr.rsplit("/", 1)[1])
            except ValueError:
                pass
        if total is None:
            cl = r.headers.get("Content-Length")
            if cl:
                try:
                    # 206 的 Content-Length 是剩余字节数，200 的是全长
                    total = int(cl) + (start if status == 206 else 0)
                except ValueError:
                    pass
        chunks = []
        got = 0
        cap = MEDIA_MAX_BYTES if limit is None else limit
        if status == 200:
            # Full body, not a resume slice: the cap is the full-file
            # cap, not the leftover allowance (H-10).
            cap = MEDIA_MAX_BYTES if limit is None else limit + start
        complete = True
        last_beat = time.time()
        read_started = time.time()
        try:
            while True:
                chunk = r.read(65536)
                if not chunk:
                    break
                chunks.append(chunk)
                got += len(chunk)
                if time.time() - last_beat >= 10:
                    _beat(on_progress)
                    last_beat = time.time()
                if got > cap:
                    err = _MediaTooLarge(f"{got}>{cap}")
                    err.http_status = status
                    raise err
                if time.time() - read_started >= total_timeout:
                    # Slow drip past the total budget: stop and let
                    # the caller treat this as an incomplete read
                    # (resume/retry), instead of blocking for hours.
                    complete = False
                    break
        except IncompleteRead as e:
            partial = e.partial or b""
            if got + len(partial) > cap:
                err = _MediaTooLarge(f"{got + len(partial)}>{cap}")
                err.http_status = status
                raise err
            chunks.append(partial)
            got += len(partial)
            complete = False
        if total is not None:
            # read(n) returns what is available, so a dropped
            # connection looks like a clean EOF — unlike the old
            # unbounded read(), it does NOT raise IncompleteRead on a
            # short body. The promised length says otherwise: keep
            # the partial bytes for the Range resume, mark incomplete.
            expected = total - start if status == 206 else total
            if got < expected:
                complete = False
        return status, b"".join(chunks), total, complete


def download_media_item(item: dict, item_type: int, on_progress=None):
    """Download + AES-ECB decrypt an IMAGE/VOICE/FILE/VIDEO item.
    Returns (saved_path_or_None, error_code_or_None): the error code
    is one of no_aes_key / bad_aes_key / no_download_url / too_large /
    incomplete / empty / md5_mismatch / length_mismatch /
    disallowed_url / unsupported_type, so the caller can record a specific diagnosis
    instead of a generic "download failed" (review 2026-12-15, M-32).
    A bad aes_key is a descriptor problem, not a download failure,
    and costs no download attempt (L-17). Decryption errors still
    raise: the caller records them from the exception.
    Diagnostics go to stderr only: poll's stdout is a machine-readable JSON
    channel, and any extra line printed there corrupts the whole batch for
    callers (hook jq / daemon json.loads) — regression-tested.
    on_progress, when given, is called between download attempts and
    during long reads so the daemon heartbeat stays fresh (review
    2026-12-10, round 3).
    Integrity (M-31): AES-ECB carries no MAC, so a truncated or
    damaged ciphertext that still unpads cleanly would silently yield
    a corrupt file. When the descriptor carries an md5/length field
    it is checked below (against the plaintext, or the ciphertext
    when the field turns out to describe that instead — the
    descriptor's exact field semantics are still to be confirmed
    against a live server, see the report's section 6 item 9);
    without such a field there is no integrity guarantee — see
    AGENTS.md."""
    key = ITEM_KEY.get(item_type)
    if not key:
        return None, "unsupported_type"
    sub = item.get(key) or {}
    media = sub.get("media") or {}
    aes_key_b64 = media.get("aes_key")
    if not aes_key_b64:
        aes_hex = sub.get("aeskey")
        if aes_hex:
            aes_key_b64 = base64.b64encode(bytes.fromhex(aes_hex)).decode("ascii")
    if not aes_key_b64:
        print(f"MEDIA_ERROR:no aes_key", file=sys.stderr, flush=True)
        return None, "no_aes_key"
    try:
        aes_key = _parse_aes_key(aes_key_b64)
    except ValueError:
        print("MEDIA_ERROR:bad aes_key", file=sys.stderr, flush=True)
        return None, "bad_aes_key"
    full_url = media.get("full_url")
    eqp = media.get("encrypt_query_param")
    if full_url:
        # M-01: a server-supplied URL is never fetched unchecked —
        # file://, internal IPs and off-allowlist hosts are refused
        # here, before any request is issued. The file:// end-to-end
        # chain in the review is blocked at this check; it has NOT
        # been verified live against a real server (needs a sandboxed
        # run with a forged media item).
        if not _validate_media_url(full_url):
            print("MEDIA_ERROR:disallowed download url",
                  file=sys.stderr, flush=True)
            return None, "disallowed_url"
        url = full_url
    elif eqp:
        from urllib.parse import quote
        url = f"{CDN_BASE_URL}/download?encrypted_query_param={quote(eqp, safe='')}"
    else:
        print(f"MEDIA_ERROR:no download url", file=sys.stderr, flush=True)
        return None, "no_download_url"
    ciphertext = b""
    total = None
    last_err = "no attempt"
    complete = False
    no_length_verified = False
    retried_200_too_large = False
    for attempt in range(4):
        try:
            status, chunk, total, complete = _http_get_range(
                url, start=len(ciphertext), timeout=60,
                limit=MEDIA_MAX_BYTES - len(ciphertext),
                on_progress=on_progress)
        except _MediaTooLarge as e:
            # H-10 fallback (the in-loop cap recompute in
            # _http_get_range is the primary fix): a 200 that
            # overran the resume allowance is retried once from
            # scratch with the full-file cap, discarding the held
            # bytes — the 200 body replaces them anyway.
            if (getattr(e, "http_status", None) == 200 and ciphertext
                    and not retried_200_too_large):
                retried_200_too_large = True
                ciphertext = b""
                total = None
                complete = False
                _beat(on_progress)
                continue
            # Fatal, not transient: retrying would re-download the
            # same oversize body. (The total-based checks below stay
            # as a second line of defence.)
            print("MEDIA_ERROR:too large", file=sys.stderr, flush=True)
            return None, "too_large"
        except Exception as e:
            last_err = f"{type(e).__name__}:{str(e)[:100]}"
            _beat(on_progress)
            time.sleep(2 * (attempt + 1))
            continue
        if total is not None and total > MEDIA_MAX_BYTES:
            # M3: the send side refuses above MEDIA_MAX_BYTES; the
            # download side used to have no cap at all. Refuse before
            # any more bytes accumulate.
            print(f"MEDIA_ERROR:too large {total}>{MEDIA_MAX_BYTES}",
                  file=sys.stderr, flush=True)
            return None, "too_large"
        if status == 206 and len(ciphertext):
            ciphertext += chunk
        else:
            if len(ciphertext) and len(chunk) < len(ciphertext):
                # A 200 returning less than already held cannot be
                # the full body: keep the longer held bytes and
                # treat this pass as incomplete so we retry.
                last_err = (f"short 200 "
                            f"{len(chunk)}<{len(ciphertext)}")
                complete = False
                _beat(on_progress)
                time.sleep(2 * (attempt + 1))
                continue
            # 200 或服务器忽略 Range：以本次响应为准（可能是不完整的，靠 complete/total 判断）
            ciphertext = chunk
        if len(ciphertext) > MEDIA_MAX_BYTES:
            # A server that lies about total (or omits it) still
            # cannot grow the buffer past the cap.
            print(f"MEDIA_ERROR:too large {len(ciphertext)}>{MEDIA_MAX_BYTES}",
                  file=sys.stderr, flush=True)
            return None, "too_large"
        last_err = "ok" if complete else f"short read {len(ciphertext)}/{total}"
        if total is not None and len(ciphertext) >= total:
            break
        if complete and ciphertext:
            if total is not None:
                break
            if no_length_verified:
                break
            # M-30: no length header — a clean EOF may be a dropped
            # connection, not a finished file. Verify with one
            # resume probe before calling it done: a 206 returning
            # nothing (or a 200 returning the same full body)
            # confirms completion; anything else keeps retrying.
            no_length_verified = True
            _beat(on_progress)
            time.sleep(2 * (attempt + 1))
            continue
        _beat(on_progress)
        time.sleep(2 * (attempt + 1))
    if total is not None and len(ciphertext) < total:
        print(f"MEDIA_ERROR:incomplete after retries {len(ciphertext)}/{total} last={last_err}", file=sys.stderr, flush=True)
        return None, "incomplete"
    if total is None and not complete:
        # Ran out of attempts without a clean, verified finish
        # (covers the no-length truncation case, where no total can
        # arbitrate completeness).
        print(f"MEDIA_ERROR:incomplete after retries {len(ciphertext)}/{total} last={last_err}", file=sys.stderr, flush=True)
        return None, "incomplete"
    if not ciphertext:
        print(f"MEDIA_ERROR:empty download last={last_err}", file=sys.stderr, flush=True)
        return None, "empty"
    plaintext = _aes_ecb_decrypt(ciphertext, aes_key)
    # M-31: check descriptor integrity fields when present. The
    # field's exact semantics are unconfirmed live (section 6 item
    # 9): it may describe the plaintext or the ciphertext, so a
    # value matching either is accepted; only a 32-hex md5-shaped
    # value is enforced at all, anything else is ignored.
    md5_expected = (media.get("md5") or media.get("file_md5")
                    or media.get("rawfilemd5") or sub.get("md5"))
    if isinstance(md5_expected, str):
        md5_expected = md5_expected.strip()
        if re.fullmatch(r"[0-9a-fA-F]{32}", md5_expected):
            import hashlib
            plain_md5 = hashlib.md5(plaintext).hexdigest()
            cipher_md5 = hashlib.md5(ciphertext).hexdigest()
            if md5_expected.lower() not in (plain_md5, cipher_md5):
                print("MEDIA_ERROR:md5 mismatch",
                      file=sys.stderr, flush=True)
                return None, "md5_mismatch"
    len_expected = (media.get("len") or media.get("file_size")
                    or media.get("size") or media.get("rawsize")
                    or sub.get("len"))
    if len_expected is not None:
        try:
            exp_len = int(len_expected)
        except (TypeError, ValueError):
            exp_len = None
        if exp_len is not None and exp_len not in (len(plaintext),
                                                    len(ciphertext)):
            print(f"MEDIA_ERROR:length mismatch "
                  f"{len(plaintext)}!={exp_len}",
                  file=sys.stderr, flush=True)
            return None, "length_mismatch"
    ext = {2: "jpg", 3: "silk", 4: "bin", 5: "mp4"}.get(item_type, "bin")
    if item_type == 4:
        # M-02: the extension comes from a sender-controlled file
        # name. Only a plain [A-Za-z0-9]{1,8} extension is kept;
        # anything else ("/", ".", over-long, empty) falls back to
        # "bin", so a crafted name can no longer smuggle a path
        # separator into the output filename. Worst case the old
        # code could write one 2-character file into BRIDGE/ — not
        # an arbitrary-file write — and that is now closed too.
        fname = sub.get("file_name") or ""
        raw_ext = fname.rsplit(".", 1)[-1] if "." in fname else ""
        ext = raw_ext if re.fullmatch(r"[A-Za-z0-9]{1,8}", raw_ext) else "bin"
    os.makedirs(MEDIA_DIR, mode=0o700, exist_ok=True)
    _tighten_dir(MEDIA_DIR)
    # L-19: write to a temp file (O_EXCL, 0600 from creation) +
    # fsync + rename, so a kill mid-write leaves no half-written
    # file at the final path and no orphan the batch never
    # references. The final name keeps the M-02 collision re-roll
    # (a fresh random suffix per attempt).
    path = None
    for _ in range(10):
        cand = os.path.join(
            MEDIA_DIR,
            f"{int(time.time())}_{secrets.token_hex(3)}.{ext}")
        tmp = f"{cand}.tmp-{os.getpid()}"
        try:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            continue
        try:
            os.write(fd, plaintext)
            os.fsync(fd)
        except OSError:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        finally:
            os.close(fd)
        # M-02 collision re-roll: os.replace would silently
        # overwrite a same-named earlier file, so link the tmp file
        # into place instead — os.link fails with EEXIST when the
        # candidate already exists, and the loop re-rolls the
        # random suffix (the tmp file is unlinked either way).
        try:
            os.link(tmp, cand)
        except FileExistsError:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            continue
        try:
            os.unlink(tmp)
        except OSError:
            pass
        path = cand
        break
    if path is None:
        print("MEDIA_ERROR:could not allocate output file",
              file=sys.stderr, flush=True)
        return None, "incomplete"
    return path, None


def _resolve_fetch_batch(state_dir):
    """The batch file fetch-media should patch: pending first, else
    processing (the worker may already have claimed it). Returns the
    path, or None when there is no batch at all."""
    for name in ("ilink-pending.json", "ilink-processing.json"):
        path = os.path.join(state_dir, name)
        try:
            if os.path.getsize(path) > 0:
                return path
        except OSError:
            continue
    return None


@contextlib.contextmanager
def _fetch_media_lock(path):
    """Inter-process flock for one fetch-media read-modify-write of a
    batch file (review 2026-12-15, M-33): the daemon (in-process,
    after landing) and the hook (after commit) can otherwise run
    fetch-media on the same batch at once — one side's `ready` write
    is then overwritten by the other's stale `retry_wait` snapshot
    and the downloaded file becomes an orphan. Same shape as the
    quote-cache lock: the lock file sits next to the batch
    (`ilink-fetch-media.lock` in the batch's directory), 0600,
    blocking flock; a lock failure degrades to unlocked with a
    warning rather than failing the fetch. The lock is held for the
    whole read -> download -> atomic-replace cycle, so the
    inode+mtime check below stays a second line of defence, not the
    only one. Whether production ever actually interleaved two
    fetchers is unconfirmed (report section 6 item 10) — this closes
    the hole regardless."""
    lock_path = os.path.join(os.path.dirname(os.path.abspath(path)),
                             "ilink-fetch-media.lock")
    fd = None
    if fcntl is not None:
        try:
            fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
        except Exception as e:
            print(f"WARNING: fetch-media lock unavailable for {path}: "
                  f"{e}; proceeding unlocked", file=sys.stderr, flush=True)
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
            fd = None
    try:
        yield
    finally:
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


def _fetch_media_file(path, heartbeat=None, should_stop=None):
    """Locking wrapper around _fetch_media_file_locked (M-33): the
    whole batch patch runs under the fetch-media flock."""
    with _fetch_media_lock(path):
        return _fetch_media_file_locked(path, heartbeat, should_stop)


def _fetch_media_file_locked(path, heartbeat=None, should_stop=None):
    """Download every still-pending media item in one landed batch
    file, patching the file in place (atomic replace). Returns
    (ready, failed, retrying) counts, or "moved" when the batch was claimed
    (mv pending -> processing) mid-run — the caller re-resolves and
    retries — or None when the file cannot be read as a batch
    (corrupt: left untouched, caller reports).

    Each entry goes pending -> ready (media_path set) or retry_wait /
    failed (media_error set). The raw descriptor is dropped only on
    success or after MEDIA_FETCH_MAX_ATTEMPTS failed passes — a
    transient CDN outage used to cost the descriptor on the first
    failure, leaving no way to retry once the network recovered
    (review 2026-12-10, round 3). A retry_wait entry keeps its
    descriptor plus media_attempts and media_next_retry_at, and is
    only retried once the backoff has elapsed; the worker treats it
    like failed for the reply (the file is not there yet). The worker
    only ever sees ready/retry_wait/failed in the normal case: a
    leftover pending means fetch was killed mid-run (or never ran),
    never "no media".

    The heartbeat callback is threaded into the download itself (not
    just between items): a single item can block up to 4 x 60s across
    retries, which used to let the daemon heartbeat go stale.

    The claim race is closed with an inode+mtime check before the
    atomic replace: if the file moved or changed under us, the write
    is aborted. The stat->replace gap is microseconds; in the worst
    case the replace recreates a pending file the worker already
    claimed, which the next hook round re-wakes — the send ledger
    dedupes the reply, so no duplicate message reaches the user.
    """
    try:
        st = os.stat(path)
        with open(path) as f:
            batch = json.load(f)
    except (OSError, ValueError) as e:
        print(f"FETCH_MEDIA_ERROR:cannot read {path}: {e}",
              file=sys.stderr, flush=True)
        return None
    msgs = batch.get("msgs") if isinstance(batch, dict) else None
    if not isinstance(msgs, list):
        print(f"FETCH_MEDIA_ERROR:{path} is not a batch",
              file=sys.stderr, flush=True)
        return None
    ready = failed = retrying = 0
    changed = False
    now = int(time.time())
    for entry in msgs:
        # Fix4 L-09: check the daemon stop flag before each item —
        # a SIGTERM must not wait out a multi-item download queue
        # (one item alone can already block up to 4 x 60s).
        if should_stop is not None and should_stop():
            break
        if not isinstance(entry, dict):
            continue
        mstatus = entry.get("media_status")
        if mstatus == "pending":
            due = True
        elif mstatus == "retry_wait":
            due = int(entry.get("media_next_retry_at") or 0) <= now
        else:
            continue
        if not due:
            continue
        item = entry.get("media_item")
        t = entry.get("media_type") or 0
        changed = True
        err_code = None
        try:
            res = (download_media_item(item, t, on_progress=heartbeat)
                   if isinstance(item, dict) else None)
            # download_media_item returns (path, error_code); accept
            # a bare path/None too, so older mocks and direct callers
            # keep working (M-32).
            if isinstance(res, tuple):
                p, err_code = res
            else:
                p, err_code = res, None
        except Exception as e:
            p = None
            err_code = str(e)[:100]
        if p:
            entry["media_path"] = p
            entry["media_status"] = "ready"
            entry.pop("media_item", None)
            entry.pop("media_attempts", None)
            entry.pop("media_next_retry_at", None)
            ready += 1
            mid = entry.get("message_id")
            if mid is not None:
                _quote_cache_set_media_path(str(mid), p)
        else:
            attempts = int(entry.get("media_attempts") or 0) + 1
            entry["media_attempts"] = attempts
            # M-32: overwrite every time (not setdefault) with the
            # specific diagnosis from this pass, so a stale generic
            # "download failed" never masks a later, more precise
            # error (no_aes_key / bad_aes_key / too_large /
            # incomplete / ...). An exception's text is already in
            # err_code; a bare-None return falls back to the generic.
            entry["media_error"] = err_code or "download failed"
            if attempts >= MEDIA_FETCH_MAX_ATTEMPTS:
                # Terminal: the descriptor is dropped only now — the
                # CDN had 5 passes x 4 internal tries to recover.
                entry.pop("media_item", None)
                entry.pop("media_next_retry_at", None)
                entry["media_status"] = "failed"
                failed += 1
            else:
                # Keep the descriptor: the network may recover, and a
                # later fetch-media pass retries this entry once the
                # backoff has elapsed. Retries are counted in fetch
                # passes, not individual CDN tries: 5 passes x up to
                # 4 tries each (L-18). The backoff clock is wall
                # clock (time.time): a large jump shifts the retry,
                # accepted risk, see AGENTS.md.
                entry["media_status"] = "retry_wait"
                entry["media_next_retry_at"] = now + min(
                    MEDIA_FETCH_RETRY_MAX_SECS,
                    MEDIA_FETCH_RETRY_BASE_SECS * attempts)
                retrying += 1
        if heartbeat is not None:
            try:
                heartbeat()
            except Exception:
                pass
    if not changed:
        return (0, 0, 0)
    try:
        st2 = os.stat(path)
    except OSError:
        return "moved"
    if (st2.st_ino, st2.st_mtime_ns) != (st.st_ino, st.st_mtime_ns):
        return "moved"
    # Durable write via _atomic_write (flush + fsync + dir fsync):
    # this is the landed batch — a power loss must not lose it while
    # the cursor was already committed (review 2026-12-10, round 3).
    _atomic_write(path, lambda f: json.dump(batch, f, ensure_ascii=False))
    return (ready, failed, retrying)


def cmd_fetch_media(argv=None):
    """Fetch media for one landed batch: `ilink.py fetch-media [file]`.
    With no argument the batch is resolved in the hook state dir
    (pending, else processing). Patches the batch in place, then
    prints one FETCH_MEDIA line. Exit 0 (nothing to do is also 0);
    exit 1 when the batch file is unreadable/corrupt. Retries once
    when the batch was claimed (moved) mid-run."""
    args = list(argv[2:] if argv is not None else sys.argv[2:])
    state_dir = _daemon_state_dir()
    explicit = args[0] if args else None
    for _attempt in range(2):
        path = explicit or _resolve_fetch_batch(state_dir)
        if path is None:
            return 0  # no batch: nothing to fetch
        result = _fetch_media_file(path)
        if result is None:
            return 1
        if result != "moved":
            ready, failed, retrying = result
            if ready or failed or retrying:
                print(f"FETCH_MEDIA:ok ready={ready} failed={failed} "
                      f"retrying={retrying} file={path}")
            return 0
        explicit = None  # moved: re-resolve (pending -> processing)
    return 0


MEDIA_PRUNE_MAX_AGE_DAYS = 30  # align with QUOTE_CACHE_TTL: a quoted
# original expires from the cache after the same window
MEDIA_PRUNE_MAX_TOTAL_BYTES = 500 * 1024 * 1024


def _quote_referenced_media_paths():
    """(absolute paths, basenames) still referenced by the quote cache.
    Pruning must never delete a file a live cache entry points at.
    Raises ValueError when the cache file exists but cannot be read
    or parsed: prune must then refuse to run (fail-closed, review
    2026-12-15, M-34) instead of running with an empty exemption
    set. A missing file is fine (no references). This is stricter
    than _load_quote_cache on purpose — that loader degrades to
    empty for poll/send, where a lost quote is harmless; for prune
    an empty set means deleting live files."""
    try:
        with open(QUOTE_CACHE_FILE) as f:
            data = json.load(f)
    except FileNotFoundError:
        return set(), set()
    except (OSError, ValueError) as e:
        raise ValueError(f"quote cache unreadable: {e}")
    if not isinstance(data, dict):
        raise ValueError("quote cache is not an object")
    by_id = data.get("by_id") if isinstance(data.get("by_id"), dict) else {}
    paths = set()
    for ent in by_id.values():
        p = (ent or {}).get("media_path")
        if p:
            paths.add(os.path.abspath(p))
    return paths, {os.path.basename(p) for p in paths}


def _batch_referenced_media_paths(state_dir):
    """(absolute paths, basenames) referenced by landed batches
    (ilink-pending.json / ilink-processing.json) in the hook state
    dir: a `ready` file the worker has not read yet must survive
    prune just like a quote-cached one (M-34). Raises ValueError
    when a batch file exists but cannot be read or parsed
    (fail-closed: its references are unknown). A missing batch
    file is fine."""
    paths = set()
    for name in ("ilink-pending.json", "ilink-processing.json"):
        p = os.path.join(state_dir, name)
        try:
            with open(p) as f:
                data = json.load(f)
        except FileNotFoundError:
            continue
        except (OSError, ValueError) as e:
            raise ValueError(f"batch {name} unreadable: {e}")
        if not isinstance(data, dict) or not isinstance(data.get("msgs"), list):
            raise ValueError(f"batch {name} is not a batch")
        for ent in data["msgs"]:
            mp = (ent or {}).get("media_path") if isinstance(ent, dict) else None
            if mp:
                paths.add(os.path.abspath(mp))
    return paths, {os.path.basename(p) for p in paths}


def cmd_prune_media(max_age_days=MEDIA_PRUNE_MAX_AGE_DAYS,
                    max_total_bytes=MEDIA_PRUNE_MAX_TOTAL_BYTES,
                    dry_run=False):
    """Delete downloaded media older than max_age_days, then oldest-first
    down to max_total_bytes. Files still referenced by the quote cache
    or by a landed batch (pending/processing) are exempt from both
    passes. Prints PRUNE_OK (or PRUNE_DRY_RUN) deleted=N freed=BYTES
    skipped=M subdirs=S; PRUNE_PARTIAL + exit 1 when some files could
    not be removed (L-24: callers can tell a partial run from a clean
    one). A single unreadable/unremovable file is skipped, never
    fatal. Negative limits are refused (L-19). When the quote cache
    or a landed batch cannot be read, prune refuses entirely
    (PRUNE_ABORTED, exit 1) instead of deleting with an unknown
    exemption set (M-34). Subdirectories are never entered; they are
    only counted in subdirs= (L-19)."""
    if max_age_days < 0 or max_total_bytes < 0:
        print("PRUNE_BAD_ARG:negative --max-age-days/--max-total-mb refused")
        return 2
    now = int(time.time())
    cutoff = now - max_age_days * 86400
    try:
        ref_paths, ref_names = _quote_referenced_media_paths()
        b_paths, b_names = _batch_referenced_media_paths(_daemon_state_dir())
    except ValueError as e:
        print(f"PRUNE_ABORTED:{e}")
        return 1
    ref_paths |= b_paths
    ref_names |= b_names
    try:
        names = os.listdir(MEDIA_DIR)
    except FileNotFoundError:
        print("PRUNE_OK deleted=0 freed=0 skipped=0 subdirs=0")
        return 0
    files = []
    skipped = 0
    subdirs = 0
    for name in names:
        path = os.path.join(MEDIA_DIR, name)
        try:
            st = os.stat(path)
        except OSError:
            skipped += 1
            continue
        if not os.path.isfile(path):
            # A subdirectory (e.g. a file landed there by an old
            # buggy extension, M-02): never entered or deleted,
            # only reported via subdirs=.
            subdirs += 1
            continue
        files.append({"path": path, "mtime": int(st.st_mtime),
                      "size": st.st_size})

    def _exempt(f):
        return (os.path.abspath(f["path"]) in ref_paths
                or os.path.basename(f["path"]) in ref_names)

    def _try_remove(f):
        if dry_run:
            return True
        try:
            os.remove(f["path"])
        except OSError:
            return False
        return True

    deleted = 0
    freed = 0
    kept = []
    for f in files:
        if f["mtime"] < cutoff and not _exempt(f):
            if _try_remove(f):
                deleted += 1
                freed += f["size"]
            else:
                skipped += 1
                kept.append(f)
        else:
            kept.append(f)
    total = sum(f["size"] for f in kept)
    if total > max_total_bytes:
        for f in sorted(kept, key=lambda x: x["mtime"]):
            if total <= max_total_bytes:
                break
            if _exempt(f):
                continue
            if _try_remove(f):
                deleted += 1
                freed += f["size"]
                total -= f["size"]
            else:
                skipped += 1
    print(f"{'PRUNE_DRY_RUN' if dry_run else ('PRUNE_PARTIAL' if skipped > 0 else 'PRUNE_OK')} "
          f"deleted={deleted} freed={freed} skipped={skipped} subdirs={subdirs}")
    return 1 if skipped > 0 else 0


# --- Version check ----------------------------------------------------------
# A deployed bridge notifies its own owner when the repo publishes a new
# release. Release discipline: bump VERSION here BEFORE tagging the
# release — a forgotten bump makes every deployment report itself
# outdated forever, since the check compares this constant with the
# latest release tag.
VERSION = "1.3.4"
# iLink protocol channel version, following upstream
# @tencent-weixin/openclaw-weixin 2.4.10 (2026-10-11). Upstream sends
# its own package version here; this bridge used to hardcode "1.0.2"
# and the server still accepted it, but the declared client is then
# years behind. Bumped 2026-11-23 by user decision.
CHANNEL_VERSION = "2.4.10"
VERSION_CHECK_URL = ("https://api.github.com/repos/gfydfhcf/"
                     "wechat-ilink-muse-bridge/releases/latest")
VERSION_NOTIFY_FILE = os.path.join(BRIDGE, "version_notify.json")


def _parse_version(s):
    """'v1.2.0' -> (1, 2, 0). Unparseable segments become 0; missing
    parts pad to three, so '1.2' compares equal to '1.2.0'. Extra
    segments are kept, so '1.2.3.4' is newer than '1.2.3' (the old
    code truncated to three segments and called them equal). The
    prerelease suffix (after '-') is NOT part of this tuple — see
    _split_version, which _compare_versions uses."""
    s = (s or "").strip().lstrip("vV")
    core = s.split("-", 1)[0]
    parts = []
    for seg in core.split("."):
        try:
            parts.append(int(seg))
        except ValueError:
            parts.append(0)
    while len(parts) < 3:
        parts.append(0)
    return tuple(parts)


def _split_version(s):
    """(numeric_tuple, prerelease_or_None): '1.4.0-rc1' ->
    ((1, 4, 0), 'rc1'); '1.4.0' -> ((1, 4, 0), None)."""
    s = (s or "").strip().lstrip("vV")
    core, sep, pre = s.partition("-")
    return _parse_version(core), (pre or None)


def _compare_prerelease(a, b):
    """Compare two prerelease strings (both non-None), semver-style:
    dot-separated identifiers; numeric identifiers compare
    numerically and sort before alphanumeric ones; alphanumeric
    identifiers compare lexically; a shorter list that is a prefix
    of the longer one sorts first."""
    def _ids(pre):
        out = []
        for part in pre.split("."):
            if part.isdigit():
                out.append((0, int(part), ""))
            else:
                out.append((1, 0, part))
        return out
    return (_ids(a) > _ids(b)) - (_ids(a) < _ids(b))


def _compare_versions(a, b):
    """-1 if a<b, 0 if equal, 1 if a>b. Numeric segments compare
    first; when they tie, a prerelease is LOWER than the same-number
    release ('1.4.0-rc1' < '1.4.0', '1.3.2-beta' < '1.3.2'), so a
    prerelease tag is never mistaken for the formal release."""
    pa, pre_a = _split_version(a)
    pb, pre_b = _split_version(b)
    if pa != pb:
        return (pa > pb) - (pa < pb)
    if pre_a == pre_b:
        return 0
    if pre_a is None:
        return 1  # a is the release, b is a prerelease of the same number
    if pre_b is None:
        return -1
    return _compare_prerelease(pre_a, pre_b)


def _fetch_latest_release():
    """Return (release_dict_or_None, status, retry_after).
    status: 'ok' | 'rate_limited' | 'network_error' | 'bad_response'.
    A 403/429 from the GitHub API is reported as 'rate_limited'
    (with the Retry-After header when the server sent one) instead
    of being lumped with a dead network, so the caller can tell the
    operator 'back off' from 'you are offline'. Never raises: a
    background check must not crash the caller."""
    try:
        req = urllib.request.Request(
            VERSION_CHECK_URL,
            headers={"User-Agent": "wechat-ilink-muse-bridge"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.load(resp)
        if isinstance(data, dict):
            return data, "ok", None
        return None, "bad_response", None
    except urllib.error.HTTPError as e:
        if e.code in (403, 429):
            retry_after = None
            try:
                retry_after = e.headers.get("Retry-After") if e.headers else None
            except Exception:
                retry_after = None
            return None, "rate_limited", retry_after
        return None, "network_error", None
    except Exception:
        return None, "network_error", None


def _update_notify_text(tag, rel):
    """Notification text for a new release: version, a short excerpt of
    the release notes (mechanical truncation to 800 chars, not a
    curated summary), the release page link, and the install/postpone
    question."""
    body = (rel.get("body") or "").strip()
    excerpt = body[:800]
    if len(body) > 800:
        excerpt += "……"
    lines = [f"微信桥有新版了：{tag}（当前 {VERSION}）。"]
    if excerpt:
        lines.append(f"【更新内容】{excerpt}")
    else:
        lines.append("【更新内容】（本次无更新说明）")
    url = rel.get("html_url") or (
        "https://github.com/gfydfhcf/wechat-ilink-muse-bridge"
        f"/releases/tag/{tag}")
    lines.append(f"详情：{url}")
    lines.append("回「安装更新」我就在后台装好告诉你，回「暂时别了」就先不装。")
    return "\n".join(lines)


class VersionNotifyCorrupt(Exception):
    """version_notify.json exists but is unusable. Fail-closed like
    the send ledger: a corrupt subscription file must never read as
    "nobody subscribed", or every release reminder would silently
    stop with no alarm (review 2026-12-15, round 4, M-26)."""


def _load_version_notify():
    """Load version_notify.json: {"subscribed": [owner_ids],
    "notified": {owner_id: tag}}. A missing file reads as empty
    (fresh deploy, nobody subscribed yet). A present-but-corrupt
    file raises VersionNotifyCorrupt — callers must fail the notify
    / subscribe command instead of treating damage as "no
    subscribers".
    NOTE: the pre-subscription shape {"last_notified_tag": ...} is
    deliberately ignored — subscriptions are opt-in from scratch, so
    every owner gets at most one notice per tag after subscribing."""
    try:
        with open(VERSION_NOTIFY_FILE) as f:
            data = json.load(f)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as e:
        raise VersionNotifyCorrupt(
            f"version_notify.json unreadable: {e}")
    if not isinstance(data, dict):
        raise VersionNotifyCorrupt(
            "version_notify.json is not an object")
    return data


def _fsync_dir(dirpath):
    """Best-effort fsync of a directory (persists the rename itself):
    a power loss after os.replace must not lose the new name. Ignores
    failures — on filesystems without directory fsync this degrades
    to a no-op instead of breaking the write."""
    try:
        fd = os.open(dirpath, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _atomic_write(path, writer, mode=0o600):
    """Atomically replace path with writer(f) output.

    The tmp name carries pid + thread id: two writers used to share
    one fixed "<target>.tmp" name, so one's half-written tmp could be
    renamed over the other's finished write, or vanish under it and
    break os.replace with FileNotFoundError. Pid alone is not enough
    — threads of one process share a pid and still collide (caught by
    the concurrent-write regression test). With a unique tmp name
    each replace is still atomic, and the worst case degrades to
    last-writer-wins (acceptable for these state files) instead of a
    torn or missing file. mode=None skips chmod (for files that
    deliberately keep the default mode).

    Durability, not just atomicity (review 2026-12-10, round 3): the
    tmp file is flushed + fsynced before the replace, and the parent
    directory is fsynced after it, so a power loss cannot leave a
    landed batch on disk-but-unwritten while the cursor was already
    committed. The cost is one fsync per write — the daemon writes
    state about once per poll round, which is immaterial here."""
    tmp = f"{path}.tmp-{os.getpid()}-{threading.get_ident()}"
    fd = None
    created = False
    try:
        # M-03: the tmp file used to be created by open(tmp, "w")
        # (0644 under a normal umask) and only chmodded 0600 after
        # the write — every commit left a readable window on the
        # session token, and the predictable name invited symlink
        # following. Now it is created 0600 from the first byte via
        # os.open(O_CREAT|O_EXCL, 0o600): O_EXCL also refuses to
        # follow a pre-planted symlink. mode=None skips chmod (for
        # files that deliberately keep the default mode).
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        created = True
        with os.fdopen(fd, "w") as f:
            fd = None  # fdopen owns the descriptor from here
            writer(f)
            f.flush()
            os.fsync(f.fileno())
        if mode is not None and mode != 0o600:
            os.chmod(tmp, mode)
        os.replace(tmp, path)
        _fsync_dir(os.path.dirname(path) or ".")
    except Exception:
        # L-23: a failed write (disk full, fsync error) used to
        # leave the *.tmp-<pid>-<tid> file behind; unlink it so a
        # full disk does not accumulate one tmp per attempt. Only
        # unlink when we created it (O_EXCL failure means the name
        # was already taken — never delete someone else's file).
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
        if created:
            try:
                os.unlink(tmp)
            except OSError:
                pass
        raise


def _json_file_readable(path):
    """True when the file is missing (fresh deploy) or parses as JSON.
    A present-but-unparseable file is corrupt: read-modify-write
    callers must NOT save over it, or the merge would silently
    destroy the original contents. Same principle as upstream
    2.4.10's pairing fix (never write back on a corrupt read) and
    the send ledger's LedgerCorrupt fail-closed rule — applied here
    to the state files whose loaders degrade to empty instead of
    raising (session, contacts, seen ids, unknown senders). Callers
    skip the save and leave the file in place for operator
    inspection; the load already warned on stderr."""
    if not os.path.exists(path):
        return True
    try:
        with open(path) as f:
            json.load(f)
        return True
    except (OSError, ValueError):
        return False


def _save_version_notify(state):
    """Persist the version-notify state. Returns True on success,
    False on failure (with a stderr warning, so a cron run can see
    it): a lost save means the next run re-notifies, and silently
    swallowing that used to hide it (review 2026-12-15, round 4,
    M-23). Callers decide the exit code; never raise here."""
    try:
        _atomic_write(VERSION_NOTIFY_FILE, lambda f: json.dump(state, f))
        return True
    except Exception as e:
        print(f"WARNING: version_notify save failed: {type(e).__name__}: "
              f"{e}", file=sys.stderr, flush=True)
        return False


SUBSCRIBE_ASK_FILE = os.path.join(BRIDGE, "subscribe_ask.json")
SUBSCRIBE_ASK_TTL = 86400


def _write_subscribe_ask(owner_id):
    """Open the subscribe-question window after the welcome is
    delivered. Best-effort: a failed write just means the worker has
    no window to interpret a bare 'yes' against."""
    try:
        _save_json_atomic(SUBSCRIBE_ASK_FILE,
                          {"owner_id": owner_id,
                           "asked_at": int(time.time())})
    except Exception:
        pass


def _clear_subscribe_ask():
    try:
        os.remove(SUBSCRIBE_ASK_FILE)
    except OSError:
        pass


def cmd_subscribe(owner_id):
    """Opt an owner into release reminders. Idempotent, and clears any
    pending subscribe question (the decision has been made). A corrupt
    subscription file fails the command (never silently rebuild it
    empty), and a failed save fails it too — printing SUBSCRIBED for
    a subscription that did not persist would be a lie."""
    try:
        state = _load_version_notify()
    except VersionNotifyCorrupt as e:
        print(f"SUBSCRIBE_FAILED:corrupt:{e}")
        return 1
    subscribed = state.get("subscribed") or []
    if owner_id not in subscribed:
        subscribed.append(owner_id)
    state["subscribed"] = subscribed
    if not _save_version_notify(state):
        print("SUBSCRIBE_FAILED:save")
        return 1
    _clear_subscribe_ask()
    print(f"SUBSCRIBED:{owner_id}")
    return 0


def cmd_unsubscribe(owner_id):
    """Opt an owner out of release reminders. Idempotent, and clears
    any pending subscribe question. Same fail-closed rules as
    cmd_subscribe: a corrupt file or a failed save fails the
    command instead of printing UNSUBSCRIBED for nothing."""
    try:
        state = _load_version_notify()
    except VersionNotifyCorrupt as e:
        print(f"UNSUBSCRIBE_FAILED:corrupt:{e}")
        return 1
    state["subscribed"] = [o for o in (state.get("subscribed") or [])
                           if o != owner_id]
    if not _save_version_notify(state):
        print("UNSUBSCRIBE_FAILED:save")
        return 1
    _clear_subscribe_ask()
    print(f"UNSUBSCRIBED:{owner_id}")
    return 0


VERSION_CHECK_CACHE_FILE = os.path.join(BRIDGE, "version_check_cache.json")


def _load_version_check_cache():
    """Last successful version-check result, or {} when there is
    none / it is corrupt. Only tag/html_url/body are cached."""
    try:
        with open(VERSION_CHECK_CACHE_FILE) as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_version_check_cache(rel):
    """Best-effort: a failed cache write just means the next failed
    check has nothing to fall back on."""
    try:
        _save_json_atomic(VERSION_CHECK_CACHE_FILE, {
            "tag": rel.get("tag_name"),
            "html_url": rel.get("html_url") or "",
            "body": (rel.get("body") or "")[:4000],
            "checked_at": int(time.time())})
    except Exception:
        pass


def cmd_version_check(notify=False):
    """Compare local VERSION with the upstream latest release tag.
    Prints UP_TO_DATE, UPDATE_AVAILABLE:<tag>, or
    VERSION_CHECK_FAILED:<status> where status distinguishes a
    rate limit ('rate_limited', with a RATE_LIMIT_RETRY_AFTER line
    when the server sent one) from a dead network
    ('network_error') and a malformed response ('bad_response').
    When the fetch fails but a previous successful check was cached,
    the cached tag is used instead and the output says so
    (VERSION_CHECK_FAILED:<status> + VERSION_CHECK_CACHED:<tag>):
    a stale answer, labelled as such, beats no answer for a cron
    that only needs to know 'is there something newer'. With
    --notify and an update available, sends one proactive
    notification to each SUBSCRIBED owner who has a cached
    context_token and was not already notified for this tag.
    Unsubscribed owners are never notified. A failed send is not
    recorded, so the next check retries it (an offline bot's notice is
    deferred, not lost). With --notify, the message also carries a
    release-notes excerpt and the install question, and a successful
    send writes an update_offer marker (tag, owners, time) that the
    worker uses to recognize an affirmative reply as 'install it'."""
    rel, status, retry_after = _fetch_latest_release()
    if rel is not None:
        if rel.get("tag_name"):
            _save_version_check_cache(rel)
        else:
            rel, status = None, "bad_response"
    if rel is None:
        cached = _load_version_check_cache()
        tag = cached.get("tag")
        if not isinstance(tag, str) or not tag:
            print(f"VERSION_CHECK_FAILED:{status}")
            if retry_after is not None:
                print(f"RATE_LIMIT_RETRY_AFTER:{retry_after}")
            return 1
        print(f"VERSION_CHECK_FAILED:{status}")
        if retry_after is not None:
            print(f"RATE_LIMIT_RETRY_AFTER:{retry_after}")
        print(f"VERSION_CHECK_CACHED:{tag}")
        rel = {"tag_name": tag, "body": cached.get("body") or "",
               "html_url": cached.get("html_url") or ""}
    tag = rel.get("tag_name")
    if _compare_versions(VERSION, tag) >= 0:
        print("UP_TO_DATE")
        return 0
    print(f"UPDATE_AVAILABLE:{tag}")
    if not notify:
        return 0
    return _version_notify_locked(tag, rel)


VERSION_NOTIFY_LOCK_FILE = os.path.join(BRIDGE, "version_notify.lock")


def _do_version_notify(tag, rel):
    """Send one proactive update notice to each subscribed owner not
    yet notified for this tag. Callers must hold the version-notify
    lock across this call (see _version_notify_locked): the
    load → send → save sequence is only once-per-owner-per-tag when
    two concurrent runs cannot both observe the same pending set.
    A corrupt subscription file fails the run (never "no
    subscribers"). A partial failure — at least one owner notified,
    at least one failed — returns the failing code and prints
    VERSION_NOTIFY_PARTIAL:<owners>, so a cron run never reports 0
    for a half-delivered round; a failed state save also returns 1
    (the next run re-notifies, which is honest, not silent)."""
    try:
        state = _load_version_notify()
    except VersionNotifyCorrupt as e:
        print(f"VERSION_NOTIFY_FAILED:corrupt:{e}")
        return 1
    subscribed = state.get("subscribed") or []
    notified = state.get("notified") or {}
    if not subscribed:
        print("NO_SUBSCRIBERS")
        return 0  # nobody to notify: quiet success, not a cron failure
    pending = [o for o in subscribed if notified.get(o) != tag]
    if not pending:
        return 0  # everyone already notified for this tag: quiet success
    contacts = load_contacts()
    reachable = [o for o in pending
                 if (contacts.get(o) or {}).get("context_token")]
    if not reachable:
        print("NO_CONTEXT_TOKEN")
        return 1
    sent_any = False
    last_code = 0
    sent_owners = []
    failed_owners = []
    text = _update_notify_text(tag, rel)
    for owner in reachable:
        # Deterministic key (round 4, M-14): a crash between the
        # send and the notified-state save used to re-notify with a
        # fresh client_id; the same key now dedupes the retry.
        code = cmd_proactive(owner, text,
                             key=f"version-notify:{tag}:{owner}")
        if code == 0:
            notified[owner] = tag
            sent_any = True
            sent_owners.append(owner)
        else:
            last_code = code
            failed_owners.append(owner)
    state["subscribed"] = subscribed
    state["notified"] = notified
    state["checked_at"] = int(time.time())
    saved = _save_version_notify(state)
    if sent_any:
        _write_update_offer(tag, sent_owners)
    code = 0
    if failed_owners:
        print(f"VERSION_NOTIFY_PARTIAL:{','.join(failed_owners)}")
        code = last_code or 1
    elif not sent_any:
        code = last_code or 1
    if not saved:
        code = 1
    return code


# Bounded wait for the version-notify / contacts / quote-cache locks
# (review 2026-12-15, round 4, M-44). These used to take a blocking
# LOCK_EX with no timeout, so a holder stuck in a ~120s upload dragged
# every waiter with it — the fix3 checklist's "no unbounded blocking
# point" claim was wrong for these locks. Now every wait is
# LOCK_EX|LOCK_NB with finite retries; a waiter that cannot get the
# lock in LOCK_ACQUIRE_TIMEOUT seconds reports LOCK_TIMEOUT and lets
# its caller decide (fail-closed, or proceed unlocked for the
# best-effort quote cache). The send-ledger lock (M-07) is owned by
# another module and is deliberately NOT converted here.
LOCK_ACQUIRE_TIMEOUT = 30  # seconds
LOCK_ACQUIRE_RETRY_INTERVAL = 0.1  # seconds between non-blocking tries


def _flock_with_timeout(fd, timeout=None):
    """Try LOCK_EX|LOCK_NB until `timeout` seconds elapse (default
    LOCK_ACQUIRE_TIMEOUT). Returns True once the lock is held, False
    on timeout. Any other OSError propagates — the caller's policy
    decides what a real lock error means. time.monotonic (not
    time.time) so a wall-clock jump cannot stretch the wait."""
    if timeout is None:
        timeout = LOCK_ACQUIRE_TIMEOUT
    deadline = time.monotonic() + timeout
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            if time.monotonic() >= deadline:
                return False
            time.sleep(LOCK_ACQUIRE_RETRY_INTERVAL)


def _version_notify_locked(tag, rel):
    """Run _do_version_notify under an inter-process flock so two
    concurrent version-check runs cannot double-send. Fail-closed
    like the send ledger lock: when fcntl exists but the lock cannot
    be taken — open error, or LOCK_TIMEOUT after a bounded wait —
    return 1 WITHOUT sending (the old code fell back to unlocked and
    could double-notify). No fcntl (non-POSIX) still runs unlocked,
    same as the ledger lock there."""
    fd = None
    if fcntl is not None:
        try:
            fd = os.open(VERSION_NOTIFY_LOCK_FILE,
                         os.O_CREAT | os.O_RDWR, 0o600)
        except Exception as e:
            print(f"VERSION_NOTIFY_FAILED:lock:{type(e).__name__}: {e}",
                  file=sys.stderr, flush=True)
            return 1
        if not _flock_with_timeout(fd):
            print("LOCK_TIMEOUT:version-notify", file=sys.stderr, flush=True)
            os.close(fd)
            return 1
    try:
        return _do_version_notify(tag, rel)
    finally:
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


UPDATE_OFFER_FILE = os.path.join(BRIDGE, "update_offer.json")
UPDATE_OFFER_TTL = 86400


def _write_update_offer(tag, owners):
    """Record that these owners were offered this tag, so the worker
    can recognize a fresh affirmative reply as 'install it'.
    Best-effort: a failed write just means no recognition window."""
    try:
        _save_json_atomic(UPDATE_OFFER_FILE,
                          {"tag": tag, "owners": list(owners),
                           "offered_at": int(time.time())})
    except Exception:
        pass


def _clear_update_offer():
    try:
        os.remove(UPDATE_OFFER_FILE)
    except OSError:
        pass


def _load_update_offer():
    """The update_offer marker as a dict, or {} when missing/corrupt.
    The marker is {tag, owners, offered_at}; it is written by
    version-check --notify when an update notice goes out."""
    try:
        with open(UPDATE_OFFER_FILE) as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def cmd_update_offer_check(owner_id=None):
    """Validate the update_offer marker before installing on a bare
    'yes': the offer must exist, carry a well-formed tag, be younger
    than UPDATE_OFFER_TTL (24h), and — when the sender is known —
    name that sender among its owners. Prints UPDATE_OFFER_OK:<tag>
    (exit 0) only when all of that holds; otherwise prints the
    reason (UPDATE_OFFER:none | corrupt | bad_tag | expired:<tag> |
    owner_mismatch) and exits 1. An expired/corrupt/bad-tag marker
    is cleared on the spot so it can never be acted on later; an
    owner mismatch is NOT cleared — the offer may still be valid
    for one of the notified owners. A missing marker file is the
    normal 'no offer was made' state, not an error in the file."""
    marker = _load_update_offer()
    if not marker:
        if os.path.exists(UPDATE_OFFER_FILE):
            _clear_update_offer()
            print("UPDATE_OFFER:corrupt")
        else:
            print("UPDATE_OFFER:none")
        return 1
    tag = marker.get("tag")
    if not isinstance(tag, str) or not UPDATE_TAG_RE.match(tag):
        _clear_update_offer()
        print("UPDATE_OFFER:bad_tag")
        return 1
    try:
        offered_at = int(marker.get("offered_at"))
    except (TypeError, ValueError):
        _clear_update_offer()
        print("UPDATE_OFFER:corrupt")
        return 1
    if int(time.time()) - offered_at > UPDATE_OFFER_TTL:
        _clear_update_offer()
        print(f"UPDATE_OFFER:expired:{tag}")
        return 1
    if owner_id is not None:
        owners = marker.get("owners") or []
        if owner_id not in owners:
            print("UPDATE_OFFER:owner_mismatch")
            return 1
    print(f"UPDATE_OFFER_OK:{tag}")
    return 0


# --- Self-update --------------------------------------------------------------
# update-to installs a RELEASE tag (never main, never an arbitrary URL):
# ilink.py always; hook scripts when --hook-dir names the deployed hook
# directory and the release changed them; AGENTS.md is NEVER applied
# automatically — a changed contract is downloaded to
# BRIDGE/AGENTS.md.new for manual sync, and the post-update message must
# say so (see the worker contract in AGENTS.md). Two phases: download +
# verify everything first, then swap everything (backups kept as
# .bak-<tag>). Any verification failure replaces nothing. State files
# (session, owner, contacts, ledgers, caches) are never touched.
# A deployment's local BRIDGE override is preserved across the swap
# (the release file always carries the repo default); see
# _preserve_bridge.
UPDATE_RAW_BASE = ("https://raw.githubusercontent.com/gfydfhcf/"
                   "wechat-ilink-muse-bridge")
UPDATE_COMPARE_URL = ("https://api.github.com/repos/gfydfhcf/"
                      "wechat-ilink-muse-bridge/compare")
UPDATE_RELEASE_URL = ("https://api.github.com/repos/gfydfhcf/"
                      "wechat-ilink-muse-bridge/releases/tags")
# Tags update-to accepts: vX.Y.Z with an optional prerelease suffix.
# Anything else (spaces, '/', '..', '?#', extra segments, bare 'v')
# is rejected as UPDATE_FAILED:bad_tag before any URL is built.
UPDATE_TAG_RE = re.compile(r"^v?\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$")
# update-to writes one manifest per install: which tag, which files,
# which backup holds the pre-update content and its sha256, so
# rollback can verify the backup it is about to restore.
UPDATE_MANIFEST_FILE = os.path.join(BRIDGE, "update_manifest.json")
UPDATE_BACKUP_KEEP = 10  # .bak-* files kept per target; older pruned


_RELEASE_UNSET = object()


def _release_sha256(head, filename, release=_RELEASE_UNSET):
    """Return the <filename> sha256 published in the release notes
    for <head>, or None when the notes carry none. Same parsing as
    _release_ilink_sha256 (case-insensitive label, last match wins),
    reused so hook scripts and AGENTS.md get the same hash check as
    ilink.py (review 2026-12-15, H-13). When <release> is provided
    (including None), use it directly instead of re-fetching."""
    rel = (_github_get_json(f"{UPDATE_RELEASE_URL}/{head}")
           if release is _RELEASE_UNSET else release)
    body = (rel or {}).get("body") or ""
    found = re.findall(re.escape(filename) + r"\s+sha256:\s*([0-9a-fA-F]{64})",
                       body, re.IGNORECASE)
    if found:
        return found[-1].lower()
    return None


def _release_ilink_sha256(head, release=_RELEASE_UNSET):
    """Return the ilink.py sha256 published in the release notes for
    <head>, or None when the notes carry none. The notes are the only
    channel: the compare API lists changed files but no hashes. A
    line like 'ilink.py sha256: <64 hex>' counts; the label match is
    case-insensitive, and when the notes carry several such lines
    the LAST one wins — the release-notes template puts the current
    version's hash last, so an older hash quoted earlier in a
    changelog must not shadow it."""
    return _release_sha256(head, "ilink.py", release=release)
HOOK_SCRIPT_FILES = ("ilink-watch.sh", "ilink-warm-wait.sh",
                     "ilink-dispatch.sh", "ilink-keeper.sh",
                     "ilink-pending-watchdog.sh")
# Watchdog default: the hook runs every ~5s, so a heartbeat older than
# 30 minutes means ~360 missed runs — a near-zero false-positive
# signal, checked by a 15-minute cron.
WATCHDOG_MAX_AGE_MINS = 30
# Typing-ticket warmup: cached tickets live 9 minutes (540s), and the
# 2-minute dispatcher with a 300s interval runs warm-typing every 6
# minutes (360s). Refreshing once a ticket is older than 2.5 minutes
# (150s) guarantees 150 + 360 = 510s < 540s, closing the 3-minute
# expiry blind spot while still skipping redundant back-to-back calls
# within 2.5 minutes.
WARM_TYPING_MIN_AGE_SECS = 150
# Hybrid poll daemon (`ilink.py daemon`): the daemon owns long-polling
# and landing batches; the hook keeps wake/alert/self-check. The daemon
# writes its own heartbeat (mtime) and a status JSON into the hook
# state dir every round — the hook reads them to decide whether to
# skip polling, and the keeper cron watches the systemd unit.
DAEMON_HEARTBEAT_NAME = "ilink-daemon-heartbeat"
DAEMON_STATUS_NAME = "ilink-daemon-status.json"
DAEMON_LOG_NAME = "ilink-daemon.log"
DAEMON_COMMIT_PENDING_NAME = "ilink-commit-pending.json"
DAEMON_HEARTBEAT_STALE_SECS = 60  # hook: heartbeat older than this = daemon dead/wedged
DAEMON_LOCK_WEDGED_SECS = 120  # hook: driver lock held this long with no
# heartbeat file at all = daemon wedged, not "just started" (fix4 H-09:
# the lock file's mtime is the hold start — the hook must not truncate
# it on open, and the daemon re-stamps it when it acquires the lock)
DAEMON_STATUS_MAX_AGE_SECS = 120  # hook: daemon status older than this
# is stale/unknown, never acted on (fix4 M-17)
DAEMON_PENDING_WAIT_SECS = 2  # poll pause while a batch sits unclaimed
STALE_PROCESSING_SECS = 600  # recycle ilink-processing.json after 10 min without completion
STALE_PROCESSING_TOUCH_GRACE_SECS = 60  # never recycle a processing file touched within 60s
DAEMON_STUCK_RECYCLED_NAME = "ilink-stuck-recycled"  # marker for hook to record stuck_since
DAEMON_TOKEN_EXPIRED_SLEEP_SECS = 60  # wait between rounds when logged out
DAEMON_TOKEN_STALE_SLEEP_SECS = 10  # wait between rounds inside the -14 backoff window
DAEMON_POLL_ERROR_BACKOFF_MAX_SECS = 30
DAEMON_LOG_MAX_LINES = 500
DAEMON_LOCK_RETRIES = 3  # daemon: lock-held start attempts before
# giving up with exit 2 (fix4 M-16: back off and retry, don't exit on
# the first held lock — a hook round can hold it ~19s and a long
# fetch-media round far longer than the 120s wait)
DAEMON_LOCK_RETRY_DELAYS = (2, 5)  # seconds between lock retries
WATCHDOG_OFF_TTL_SECS = 86400  # ilink-watchdog-off expires after 24h
# (fix4 L-13): a forgotten flag must not silence the watchdog forever
WATCHDOG_DAEMON_STALE_SECS = 300  # watchdog: daemon heartbeat older
# than this, with a non-"stopped" daemon status on file, means the
# daemon died without a clean stop (fix4 L-13)
COMMIT_PENDING_STALE_SECS = 600  # health: a staged commit older than this = broken (BAD), not just a warning


# H-13/L-21: GitHub responses are size-capped (streamed, reject
# over the limit) — the old code did an unbounded read()/json.load()
# on a URL whose content the release author controls. Raw files
# (ilink.py, hook scripts, AGENTS.md) cap at 5MB, JSON at 1MB.
_GITHUB_MAX_TEXT_BYTES = 5 * 1024 * 1024
_GITHUB_MAX_JSON_BYTES = 1 * 1024 * 1024


def _github_read_capped(resp, limit):
    """Read at most <limit> bytes from <resp>; None when the body
    is larger (the caller treats it as a failed download)."""
    chunks = []
    got = 0
    while True:
        try:
            chunk = resp.read(65536)
        except TypeError:
            # Minimal response doubles only offer a no-arg read():
            # take one whole-body read, then stop.
            chunk = resp.read()
            if chunk:
                got += len(chunk)
                if got > limit:
                    return None
                chunks.append(chunk)
            break
        if not chunk:
            break
        got += len(chunk)
        if got > limit:
            return None
        chunks.append(chunk)
    return b"".join(chunks)


def _github_get_json(url):
    """GET a GitHub URL and parse JSON, or None on any failure
    (including a body over _GITHUB_MAX_JSON_BYTES)."""
    try:
        req = urllib.request.Request(
            url, headers={"User-Agent": "wechat-ilink-muse-bridge"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = _github_read_capped(resp, _GITHUB_MAX_JSON_BYTES)
            if raw is None:
                return None
            return json.loads(raw.decode("utf-8"))
    except Exception:
        return None


def _github_get_text(url):
    """GET a URL as text, or None on any failure (including a body
    over _GITHUB_MAX_TEXT_BYTES)."""
    try:
        req = urllib.request.Request(
            url, headers={"User-Agent": "wechat-ilink-muse-bridge"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = _github_read_capped(resp, _GITHUB_MAX_TEXT_BYTES)
            if raw is None:
                return None
            return raw.decode("utf-8")
    except Exception:
        return None


def _extract_version(source):
    """VERSION = "..." from ilink.py source, or None."""
    m = re.search(r"^VERSION\s*=\s*\"([^\"]+)\"", source, re.MULTILINE)
    return m.group(1) if m else None


def _verify_python_source(source):
    """Compile check only (no execution). Returns error string or None."""
    try:
        compile(source, "<downloaded>", "exec")
    except Exception as e:
        return str(e)
    return None


def _verify_shell_source(source):
    """bash -n check via a temp file. Returns error string or None."""
    import subprocess
    import tempfile
    try:
        with tempfile.NamedTemporaryFile("w", suffix=".sh",
                                         delete=False) as f:
            f.write(source)
            tmp = f.name
        try:
            r = subprocess.run(["bash", "-n", tmp],
                               capture_output=True, timeout=30)
        finally:
            try:
                os.remove(tmp)
            except OSError:
                pass
        if r.returncode != 0:
            return (r.stderr.decode("utf-8", "replace").strip()
                    or "bash -n failed")
    except Exception as e:
        return str(e)
    return None


def _bridge_block(source):
    """Top-level BRIDGE assignment in <source> as (start, end, text),
    start/end 1-based line numbers (end exclusive), or None when the
    source has no such assignment or does not parse. Found with ast
    so both the single-line production override and the repo's
    multi-line default are extracted exactly. When the file assigns
    BRIDGE more than once at top level the LAST assignment wins (it
    is the value in effect at runtime), and an AnnAssign with a
    value ('BRIDGE: str = ...') counts as an assignment too."""
    import ast
    try:
        tree = ast.parse(source)
    except (SyntaxError, ValueError):
        return None
    found = None
    for node in tree.body:
        target_node = None
        if isinstance(node, ast.Assign):
            for t in node.targets:
                if isinstance(t, ast.Name) and t.id == "BRIDGE":
                    target_node = node
        elif isinstance(node, ast.AnnAssign):
            t = node.target
            if (isinstance(t, ast.Name) and t.id == "BRIDGE"
                    and node.value is not None):
                target_node = node
        if target_node is not None:
            lines = source.splitlines(keepends=True)
            start = target_node.lineno
            end = (target_node.end_lineno or target_node.lineno) + 1
            found = (start, end, "".join(lines[start - 1:end - 1]))
    return found


def _bridge_assignment_present_textually(source):
    """True when <source> textually contains a top-level-looking
    BRIDGE assignment ('BRIDGE = ...' or 'BRIDGE: ... = ...').
    Used only to tell 'no BRIDGE here' apart from 'there is one
    but the file does not parse, so _bridge_block could not read
    it' — the second case must fail closed, never silently install
    the repo default over a deployment override."""
    return re.search(r"(?m)^BRIDGE\s*(?::[^=\n]*)?=", source) is not None


def _preserve_bridge(old_source, new_source):
    """Return (content, preserved, error): <new_source> with its
    BRIDGE assignment replaced by the old file's, when the old file
    carries a BRIDGE assignment that differs from the new file's.
    A missing or unparseable BRIDGE in either file, or identical
    blocks, means 'nothing to preserve' — the new file installs
    as-is. This keeps a deployment's local BRIDGE override (e.g. a
    production path that differs from the repo default) across
    updates; without it update-to would silently install the repo
    default and the bridge would look for its session in the wrong
    directory. A deployment that never customized BRIDGE is
    unaffected. (If the repo itself ever changes its BRIDGE default,
    a deployment keeps its old value until the operator edits it —
    still a working BRIDGE.)
    Fail-closed: when the old file HAS a BRIDGE assignment but the
    new file carries none (renamed, moved into a function, dropped),
    error is 'bridge_missing_in_release' and the update must abort
    instead of installing a file that points at the wrong data
    directory. Likewise when the old file textually assigns BRIDGE
    but does not parse, so the override cannot be extracted safely:
    error is 'bridge_unparseable'. error is None on the success
    paths (preserved or nothing to preserve)."""
    old = _bridge_block(old_source)
    new = _bridge_block(new_source)
    if old is None:
        if _bridge_assignment_present_textually(old_source):
            return new_source, False, "bridge_unparseable"
        return new_source, False, None
    if new is None:
        return new_source, False, "bridge_missing_in_release"
    if old[2] == new[2]:
        return new_source, False, None
    old_text = old[2]
    if not old_text.endswith("\n"):
        old_text += "\n"
    lines = new_source.splitlines(keepends=True)
    start, end = new[0], new[1]
    return ("".join(lines[:start - 1]) + old_text
            + "".join(lines[end - 1:])), True, None


def _collapse_block(block):
    """A BRIDGE block collapsed to one printable line for the
    post-update audit lines (BRIDGE_OLD/BRIDGE_NEW); '-' when the
    file carries no BRIDGE assignment."""
    if block is None:
        return "-"
    return " ".join(block[2].split())[:160]


def _copy_file(src, dst):
    with open(src, "rb") as f_in, open(dst, "wb") as f_out:
        f_out.write(f_in.read())


def _check_contract_without_compare(head, script_path):
    """Compare-API fallback (review 2026-12-15, M-37): the compare
    endpoint is down, so fetch AGENTS.md directly from the release
    and diff it against the local copy next to the running script.
    Returns (contract_line, new_content_or_None):
    - changed -> ("CONTRACT:AGENTS.md.new", content) to be staged
      as BRIDGE/AGENTS.md.new by the caller;
    - unchanged -> ("CONTRACT:unchanged", None);
    - cannot tell (download failed, or no local AGENTS.md to diff
      against) -> ("CONTRACT:unknown:<reason>", None); the caller
      must print the contract-unknown warning into the success
      message, not just a stdout tail line."""
    content = _github_get_text(f"{UPDATE_RAW_BASE}/{head}/AGENTS.md")
    if content is None:
        return "CONTRACT:unknown:download-failed", None
    local = os.path.join(os.path.dirname(os.path.abspath(script_path)),
                         "AGENTS.md")
    try:
        with open(local) as f:
            old = f.read()
    except OSError:
        return "CONTRACT:unknown:no-local-agents-md", None
    if old == content:
        return "CONTRACT:unchanged", None
    return "CONTRACT:AGENTS.md.new", content


def cmd_update_to(tag, hook_dir=None, script_path=None):
    """Install release <tag>. Prints UPDATE_OK:<tag> plus per-file
    lines, or UPDATE_FAILED:<reason> (with ROLLED_BACK when a post-swap
    failure restored the backups — or ROLLBACK_INCOMPLETE when the
    restore itself failed for a file, so a half-restored state is
    never reported as rolled back). UP_TO_DATE when already on the tag;
    refuses older tags (never downgrade) and tags with '/' or '..'.
    script_path defaults to the running script file (tests pass a temp
    path so the repo file is never touched)."""
    tag = (tag or "").strip()
    if not UPDATE_TAG_RE.match(tag):
        print("UPDATE_FAILED:bad_tag")
        return 1
    cmp = _compare_versions(VERSION, tag)
    if cmp >= 0:
        if cmp == 0:
            print("UP_TO_DATE")
            return 0
        print("UPDATE_FAILED:not_newer")
        return 1
    if script_path is None:
        script_path = os.path.abspath(__file__)
    head = tag if tag[:1] in ("v", "V") else "v" + tag
    base = VERSION if VERSION[:1] in ("v", "V") else "v" + VERSION
    compare = _github_get_json(f"{UPDATE_COMPARE_URL}/{base}...{head}")
    changed = set()
    compare_ok = False
    if isinstance(compare, dict) and isinstance(compare.get("files"), list):
        compare_ok = True
        for f in compare["files"]:
            name = f.get("filename")
            if name:
                changed.add(name)
    # Phase 1: download + verify everything.
    plan = []  # (kind, target_path, content)
    src = _github_get_text(f"{UPDATE_RAW_BASE}/{head}/ilink.py")
    if src is None:
        print("UPDATE_FAILED:download")
        return 1
    err = _verify_python_source(src)
    if err:
        print(f"UPDATE_FAILED:verify:ilink.py:{err[:200]}")
        return 1
    file_version = _extract_version(src)
    if file_version is None or _compare_versions(file_version, tag) != 0:
        # Also enforces release discipline: a tag whose ilink.py was
        # not bumped to the tag refuses to install.
        print("UPDATE_FAILED:verify:version_mismatch")
        return 1
    release_meta = _github_get_json(f"{UPDATE_RELEASE_URL}/{head}")
    if release_meta is None:
        # The release metadata could not be fetched at all (network
        # down, proxy missing, API rate-limited): say so instead of
        # hash_missing, which means "fetched the notes but they carry
        # no hash". Conflating the two sent #29 down the wrong path
        # (the notes did publish a hash; the fetch had failed).
        print("UPDATE_FAILED:verify:release_fetch_failed")
        return 1
    published_hash = _release_ilink_sha256(head, release=release_meta)
    if not published_hash:
        # Mandatory since round 3: a release that does not publish a
        # hash refuses to install. Our release process always prints
        # `ilink.py sha256: <sha256sum>` in the notes (see AGENTS.md),
        # so a missing hash means the notes are malformed or the tag
        # was cut by hand — never install unverified code as root.
        print("UPDATE_FAILED:verify:hash_missing")
        return 1
    import hashlib
    actual_hash = hashlib.sha256(src.encode("utf-8")).hexdigest()
    if actual_hash != published_hash:
        print("UPDATE_FAILED:verify:hash_mismatch")
        return 1
    # Preserve a deployment's local BRIDGE override (see
    # _preserve_bridge): the release file always carries the repo
    # default, and installing it verbatim would move the bridge's
    # data directory. The hash above was checked on the pristine
    # download, so re-verify the spliced source before planning it.
    preserved_bridge = False
    try:
        with open(script_path) as f:
            old_src = f.read()
    except OSError:
        old_src = None
    if old_src is not None:
        src, preserved_bridge, bridge_err = _preserve_bridge(old_src, src)
        if bridge_err:
            # Fail-closed (review 2026-12-15, M-38): the deployment
            # has a BRIDGE override the release cannot carry over —
            # installing the repo default would point the bridge at
            # the wrong data directory and look like a lost login.
            print(f"UPDATE_FAILED:verify:{bridge_err}")
            return 1
        if preserved_bridge:
            err = _verify_python_source(src)
            if err:
                print(f"UPDATE_FAILED:verify:ilink.py:{err[:200]}")
                return 1
    plan.append(("ilink.py", script_path, src))
    script_lines = []
    if hook_dir and not compare_ok:
        script_lines.append("SKIPPED:hook-scripts:compare-unavailable")
    elif hook_dir:
        for name in HOOK_SCRIPT_FILES:
            target = os.path.join(hook_dir, name)
            repo_path = f"examples/muse-hook/{name}"
            if repo_path not in changed:
                script_lines.append(f"SKIPPED:{name}:unchanged")
                continue
            if not os.path.isfile(target):
                script_lines.append(f"SKIPPED:{name}:missing")
                continue
            content = _github_get_text(
                f"{UPDATE_RAW_BASE}/{head}/{repo_path}")
            if content is None:
                print("UPDATE_FAILED:download")
                return 1
            err = _verify_shell_source(content)
            if err:
                print(f"UPDATE_FAILED:verify:{name}:{err[:200]}")
                return 1
            plan.append((name, target, content))
    elif compare_ok and any(f"examples/muse-hook/{n}" in changed
                            for n in HOOK_SCRIPT_FILES):
        script_lines.append("SKIPPED:hook-scripts:no-hook-dir")
    contract_line = None
    if compare_ok and "AGENTS.md" in changed:
        content = _github_get_text(f"{UPDATE_RAW_BASE}/{head}/AGENTS.md")
        if content:
            plan.append(("AGENTS.md.new",
                         os.path.join(BRIDGE, "AGENTS.md.new"), content))
            contract_line = "CONTRACT:AGENTS.md.new"
        else:
            # Loud but non-fatal: the contract changed but its new
            # text could not be fetched (a transient failure must not
            # block an otherwise good update), yet the worker must
            # not walk away believing the contract is unchanged.
            print("WARNING: AGENTS.md changed in this release but its "
                  "download failed; contract NOT updated — sync "
                  "AGENTS.md manually", file=sys.stderr, flush=True)
            contract_line = "CONTRACT:AGENTS.md:download-failed"
    elif not compare_ok:
        # Compare API down: do not silently skip the contract check
        # (review 2026-12-15, M-37). Try the direct AGENTS.md diff;
        # when even that cannot tell, the success message below must
        # carry the contract-unknown warning.
        contract_line, agents_content = _check_contract_without_compare(
            head, script_path)
        if agents_content is not None:
            plan.append(("AGENTS.md.new",
                         os.path.join(BRIDGE, "AGENTS.md.new"),
                         agents_content))
    # H-13: hook scripts and AGENTS.md get the same release-notes
    # hash check as ilink.py (same parser, _release_sha256). A
    # published hash that mismatches refuses the update; a missing
    # hash only warns — releases cut before this check publish just
    # the ilink.py hash, and refusing them would break updates that
    # are otherwise verified. The notes and the code share one trust
    # anchor (the GitHub account) either way; see the publisher note
    # in AGENTS.md — there is no signature yet (sigstore/GPG is a
    # documented future direction, not implemented here).
    for kind, target, content in plan:
        if kind in HOOK_SCRIPT_FILES or kind == "AGENTS.md.new":
            label = kind if kind in HOOK_SCRIPT_FILES else "AGENTS.md"
            expected = _release_sha256(head, label, release=release_meta)
            if expected is None:
                print(f"WARNING: no {label} sha256 published in the "
                      "release notes; installing unverified against "
                      "a hash", file=sys.stderr, flush=True)
                continue
            actual = hashlib.sha256(content.encode("utf-8")).hexdigest()
            if actual != expected:
                print(f"UPDATE_FAILED:verify:{label}:hash_mismatch")
                return 1
    # Phase 2: backup + atomic swap, then re-verify from disk.
    backed = []  # (target, backup_path or None, mode or None)
    manifest_entries = []  # (kind, target, backup, sha256 of backup)
    try:
        for kind, target, content in plan:
            try:
                mode = os.stat(target).st_mode & 0o777
            except OSError:
                mode = 0o644
            backup = None
            if os.path.exists(target):
                backup = target + f".bak-{head}"
                with open(target) as f:
                    old_content = f.read()
                # Atomic backup (review 2026-12-15, H-11): never
                # truncate an existing backup in place — write via
                # _atomic_write (tmp + fsync + rename), so a crash
                # mid-backup leaves the previous backup intact.
                # The same helper writes the new file, so the swap
                # gets the fsync treatment too, and its pid+thread
                # tmp name removes the fixed '.tmp-update-<pid>'
                # collision window.
                _atomic_write(backup,
                              lambda f, c=old_content: f.write(c),
                              mode=mode)
                manifest_entries.append({
                    "kind": kind, "target": target, "backup": backup,
                    "sha256": hashlib.sha256(
                        old_content.encode("utf-8")).hexdigest()})
            backed.append((target, backup, mode))
            _atomic_write(target,
                          lambda f, c=content: f.write(c), mode=mode)
        with open(script_path) as f:
            err = _verify_python_source(f.read())
        if err:
            raise RuntimeError(f"post-verify ilink.py: {err}")
        for kind, target, content in plan:
            if kind in HOOK_SCRIPT_FILES:
                with open(target) as f:
                    err = _verify_shell_source(f.read())
                if err:
                    raise RuntimeError(f"post-verify {kind}: {err}")
    except Exception as e:
        failed = []
        for target, backup, mode in backed:
            try:
                if backup:
                    os.replace(backup, target)
                    if mode is not None:
                        try:
                            os.chmod(target, mode)
                        except OSError:
                            pass
                else:
                    os.remove(target)
            except OSError as restore_err:
                failed.append(f"{target}:{restore_err}")
        print(f"UPDATE_FAILED:swap:{e}")
        if failed:
            print(f"ROLLBACK_INCOMPLETE:{';'.join(failed)}")
        else:
            print("ROLLED_BACK")
        return 1
    if manifest_entries:
        try:
            _save_json_atomic(UPDATE_MANIFEST_FILE, {
                "tag": head, "created_at": int(time.time()),
                "files": manifest_entries})
        except Exception as e:
            print(f"WARNING: update manifest not written: {e}",
                  file=sys.stderr, flush=True)
    _clear_update_offer()
    print(f"UPDATE_OK:{head}")
    old_block = _bridge_block(old_src) if old_src is not None else None
    new_block = _bridge_block(src)
    print(f"BRIDGE_OLD:{_collapse_block(old_block)}")
    print(f"BRIDGE_NEW:{_collapse_block(new_block)}")
    if contract_line and contract_line.startswith("CONTRACT:unknown"):
        # Part of the success message itself (M-37): the worker must
        # not walk away believing the contract is unchanged.
        print("WARNING:contract-unknown:compare API unavailable and "
              "AGENTS.md could not be verified; check AGENTS.md "
              "manually after this update")
    for kind, target, content in plan:
        if kind == "AGENTS.md.new":
            continue
        print(f"UPDATED:{kind}")
    if preserved_bridge:
        print("PRESERVED:BRIDGE")
    for line in script_lines:
        print(line)
    if contract_line:
        print(contract_line)
    if not compare_ok:
        print("COMPARE:unavailable")
    for kind, target, content in plan:
        if kind == "AGENTS.md.new":
            continue
        pruned = _prune_backups(target)
        if pruned:
            print(f"PRUNED_BACKUPS:{kind}:{pruned}")
    return 0


def load_contacts():
    if os.path.exists(CONTACTS_FILE):
        try:
            with open(CONTACTS_FILE) as f:
                data = json.load(f)
        except Exception as e:
            # Corrupt cache must not crash the whole command: warn on
            # stderr (poll's stdout is machine-readable JSON) and fall
            # back to an empty cache; the next poll rebuilds it.
            print(f"WARNING: corrupt contacts file {CONTACTS_FILE}: {e}; "
                  "treating as empty", file=sys.stderr, flush=True)
            return {}
        return data if isinstance(data, dict) else {}
    return {}


def save_contacts(c):
    os.makedirs(BRIDGE, exist_ok=True)
    _atomic_write(CONTACTS_FILE, lambda f: json.dump(c, f))


_contacts_lock_state = threading.local()


@contextlib.contextmanager
def _contacts_lock():
    """Inter-process flock for a contacts read-modify-write (load,
    mutate, save as one unit). Three writers share contacts.json —
    poll (context_token refresh), bind (winner's token) and
    _typing_ticket (ticket refresh) — and an unlocked interleaving
    drops the other's update: two processes both load the same old
    dict, each saves only its own change. Same shape as
    _send_ledger_lock (re-entrant in one thread; fail-closed when
    fcntl exists but the lock cannot be taken; a no-op where fcntl
    is unavailable). The wait is bounded (LOCK_EX|LOCK_NB with
    finite retries, LOCK_ACQUIRE_TIMEOUT seconds): a timeout raises
    TimeoutError instead of blocking forever behind a stuck holder
    (review 2026-12-15, round 4, M-44). Readers (send/proactive/warm-typing) need no
    lock: saves are atomic replaces, so they see old-or-new, never
    torn JSON. Do NOT split context_token and typing_ticket into
    separate files: one entry must stay atomic, and the merge below
    is what keeps a ticket refresh from dropping the token (and a
    token refresh from dropping the ticket)."""
    state = _contacts_lock_state
    if getattr(state, "depth", 0) > 0:
        state.depth += 1
        try:
            yield
        finally:
            state.depth -= 1
        return
    fd = None
    if fcntl is not None:
        try:
            fd = os.open(CONTACTS_LOCK_FILE,
                         os.O_CREAT | os.O_RDWR, 0o600)
            if not _flock_with_timeout(fd):
                print("LOCK_TIMEOUT:contacts", file=sys.stderr, flush=True)
                os.close(fd)
                raise TimeoutError("LOCK_TIMEOUT:contacts")
        except TimeoutError:
            raise
        except Exception:
            if fd is not None:
                os.close(fd)
            raise
    state.depth = 1
    try:
        yield
    finally:
        state.depth = 0
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


def _contacts_merge(updates):
    """Atomically merge {user_id: {fields}} into contacts.json under
    the contacts lock (merge, never replace: a ticket refresh must
    not drop the context_token, a token refresh must not drop the
    ticket). Skips the save when the file on disk is corrupt — the
    merged dict would otherwise overwrite every cached token with
    just this round's senders; the tokens refresh on the next inbound
    message and the corrupt file stays for inspection."""
    if not updates:
        return
    with _contacts_lock():
        if not _json_file_readable(CONTACTS_FILE):
            return
        contacts = load_contacts()
        for uid, fields in updates.items():
            contacts.setdefault(str(uid), {}).update(fields)
        save_contacts(contacts)


# --- Quote cache ------------------------------------------------------------
# Why this exists: when the user quotes a message, the server's ref_msg
# carries only the quoted message's id (full quotes) or id plus a
# partial_text fragment (selective quotes) — never the original text.
# Restoring the original therefore needs a local id -> text cache.
# Sources: (1) poll records every inbound owner message and every bot
# message echoed back in getupdates; (2) send/proactive/media record
# their server message_id on confirmed success, so a reply is quotable
# even before the next poll echoes it back.
#
# Deliberately NOT fail-closed like the send ledger: a lost or corrupt
# cache only costs a future quote resolution (the worker sees the new
# text without its quoted original) — it can never cause a duplicate
# send — so a corrupt cache degrades to empty with a stderr warning
# instead of aborting poll or send.

def _load_quote_cache():
    """Return {"by_id": {...}, "by_svr": {...}}. Missing or corrupt
    files read as empty (see above for why this degrades instead of
    failing closed)."""
    try:
        with open(QUOTE_CACHE_FILE) as f:
            data = json.load(f)
    except FileNotFoundError:
        return {"by_id": {}, "by_svr": {}}
    except (OSError, ValueError) as e:
        print(f"WARNING: corrupt quote cache {QUOTE_CACHE_FILE}: {e}; "
              f"treating as empty", file=sys.stderr, flush=True)
        return {"by_id": {}, "by_svr": {}}
    if not isinstance(data, dict):
        print(f"WARNING: quote cache {QUOTE_CACHE_FILE} is not an object; "
              f"treating as empty", file=sys.stderr, flush=True)
        return {"by_id": {}, "by_svr": {}}
    by_id = data.get("by_id") if isinstance(data.get("by_id"), dict) else {}
    by_svr = data.get("by_svr") if isinstance(data.get("by_svr"), dict) else {}
    return {"by_id": by_id, "by_svr": by_svr}


def _trim_quote_cache(cache):
    """Drop expired entries, then oldest-first down to the cap, then
    drop svr mappings that no longer point at a live entry."""
    now = int(time.time())
    by_id = cache["by_id"]
    for mid in [m for m, e in by_id.items()
                if now - int(e.get("at", 0) or 0) > QUOTE_CACHE_TTL]:
        del by_id[mid]
    if len(by_id) > QUOTE_CACHE_CAP:
        ordered = sorted(by_id.items(), key=lambda kv: kv[1].get("at", 0))
        for mid, _ in ordered[:len(by_id) - QUOTE_CACHE_CAP]:
            del by_id[mid]
    cache["by_svr"] = {s: m for s, m in cache["by_svr"].items()
                       if m in by_id}


def _save_quote_cache(cache):
    _trim_quote_cache(cache)
    _atomic_write(QUOTE_CACHE_FILE,
                  lambda f: json.dump(cache, f, ensure_ascii=False))


def _quote_cache_upsert(entries, svr_map=None):
    """Merge entries into the quote cache. Best-effort: never raises,
    so a cache failure cannot change a poll/send outcome. entries maps
    str(msg_id) -> {text, kind, from, at, media_path?}; svr_map maps
    str(svr_id) -> str(msg_id), learned when a ref carries both."""
    if not entries and not svr_map:
        return
    try:
        fd = None
        if fcntl is not None:
            try:
                fd = os.open(QUOTE_CACHE_LOCK_FILE,
                             os.O_CREAT | os.O_RDWR, 0o600)
                if not _flock_with_timeout(fd):
                    # Bounded wait (M-44): a timeout still proceeds
                    # unlocked — the cache policy is best-effort, and
                    # blocking poll/send on a stuck holder would be
                    # worse than a possibly-lost entry — but say so.
                    print("WARNING: quote cache lock timeout "
                          "(LOCK_TIMEOUT:quote-cache); proceeding "
                          "unlocked", file=sys.stderr, flush=True)
                    os.close(fd)
                    fd = None
            except Exception:
                # Proceed unlocked: a lost cache entry is harmless, and
                # blocking poll/send on a lock would be worse.
                if fd is not None:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
                fd = None
        try:
            cache = _load_quote_cache()
            cache["by_id"].update(entries)
            if svr_map:
                cache["by_svr"].update(svr_map)
            _save_quote_cache(cache)
        finally:
            if fd is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                finally:
                    os.close(fd)
    except Exception as e:
        print(f"WARNING: quote cache upsert failed: {e}",
              file=sys.stderr, flush=True)


def _quote_cache_set_media_path(msg_id, path):
    """Patch a downloaded media_path into an existing quote-cache entry
    (fetch-media, after the poll-time entry was written without one).
    Merge, never replace: the entry's text/kind must survive. Best
    effort — a cache failure must not fail the fetch."""
    if not msg_id or not path:
        return
    try:
        fd = None
        if fcntl is not None:
            try:
                fd = os.open(QUOTE_CACHE_LOCK_FILE,
                             os.O_CREAT | os.O_RDWR, 0o600)
                if not _flock_with_timeout(fd):
                    print("WARNING: quote cache lock timeout "
                          "(LOCK_TIMEOUT:quote-cache); proceeding "
                          "unlocked", file=sys.stderr, flush=True)
                    os.close(fd)
                    fd = None
            except Exception:
                if fd is not None:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
                fd = None
        try:
            cache = _load_quote_cache()
            ent = cache["by_id"].get(str(msg_id))
            if ent is not None:
                ent["media_path"] = path
                _save_quote_cache(cache)
        finally:
            if fd is not None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                finally:
                    os.close(fd)
    except Exception as e:
        print(f"WARNING: quote cache media patch failed: {e}",
              file=sys.stderr, flush=True)


def _quote_media_descriptor(t, item):
    if t == 2:
        return "[图片]"
    if t == 4:
        name = (item.get("file_item") or {}).get("file_name", "")
        return f"[文件：{name}]" if name else "[文件]"
    if t == 5:
        return "[视频]"
    return ""


def _quote_resolve(loaded, pending_entries, pending_svr, ref_msg):
    """Resolve a raw ref_msg against the loaded cache plus entries cached
    earlier in this same poll batch. Returns (entry_or_None,
    fragment_or_None). Full quotes carry only the quoted msg_id;
    selective quotes also carry partial_text (start/end characters +
    md5). The captured start/end indices were both 0 and ambiguous, so
    matching uses the characters, not the indices — and the fragment is
    surfaced even on a cache miss, so a selective quote is at least
    partly readable without any cache hit."""
    if not isinstance(ref_msg, dict):
        return None, None
    ref_item = ref_msg.get("message_item") or {}
    target = ref_item.get("msg_id") or ref_msg.get("msg_id")
    if not target and ref_msg.get("svr_id"):
        svr = str(ref_msg["svr_id"])
        target = (pending_svr or {}).get(svr) or \
            (loaded.get("by_svr") or {}).get(svr)
    entry = None
    if target:
        entry = (pending_entries or {}).get(str(target)) or \
            (loaded.get("by_id") or {}).get(str(target))
    fragment = None
    partial = ref_msg.get("partial_text") or {}
    start, end = partial.get("start"), partial.get("end")
    if start or end:
        fragment = {"start": start, "end": end}
    return entry, fragment


# --- Inbound dedupe ---------------------------------------------------------
# getupdates occasionally redelivers the same message (e.g. a response lost
# after the cursor advanced). Processing one message_id twice means the
# user gets two replies. poll is the only inbound path, so filter here and
# both drivers (hook and daemon) are protected. An id is recorded as seen
# when poll returns it — the same semantics as the cursor advancing
# (delivered = returned by poll). Messages without a message_id cannot be
# deduped and pass through.
SEEN_CAP = 2000  # keep the most recent 2000 ids; older ones roll off
# (fix4 L-11: raised from 500 — a cursor loss/regression replaying
# more than 500 messages used to slip past the filter as "new")

def load_seen():
    try:
        with open(SEEN_FILE) as f:
            ids = json.load(f)
        return ids if isinstance(ids, list) else []
    except Exception:
        return []


def save_seen(ids, keep=SEEN_CAP):
    """Persist seen ids, keeping at most `keep` (default SEEN_CAP).

    keep is max(SEEN_CAP, latest batch size) at the mark_seen call
    site: a single batch larger than the cap must not roll off its
    own early ids before the cursor is even written, or a failed
    cursor write followed by a redelivery would slip past the filter
    and duplicate replies."""
    os.makedirs(BRIDGE, exist_ok=True)
    _atomic_write(SEEN_FILE, lambda f: json.dump(ids[-keep:], f))


def filter_seen(raw_msgs):
    """Split raw msgs into (kept, new_ids) by message_id — READ ONLY.

    Ids are persisted by mark_seen() at commit time, after the caller
    has durably queued the batch. Recording them here would lose
    messages if the process died before queueing: the cursor would
    already be advanced and the id marked, so the server would never
    redeliver and a redelivery would be filtered out.
    """
    seen_set = set(load_seen())
    kept, new_ids = [], []
    for m in raw_msgs:
        mid = m.get("message_id")
        if mid is not None:
            mid = str(mid)
            if mid in seen_set:
                continue
            seen_set.add(mid)
            new_ids.append(mid)
        kept.append(m)
    return kept, new_ids


def mark_seen(ids):
    """Persist message ids as delivered (the commit step of polling).

    Returns True when the ids are recorded (or there was nothing new
    to record); False when the seen file is corrupt (or the write
    failed) and the ids could NOT be recorded. A False return is
    fail-closed: callers must not advance the cursor, or the batch
    would be lost without its ids being recorded. The corrupt file is
    left in place instead of being overwritten with just this batch:
    wiping the dedupe history could double-reply a redelivery."""
    if not ids:
        return True
    seen = load_seen()
    have = set(seen)
    merged = seen + [i for i in (str(x) for x in ids) if i not in have]
    if len(merged) == len(seen):
        return True  # nothing new to record
    if not _json_file_readable(SEEN_FILE):
        return False
    try:
        save_seen(merged, keep=max(SEEN_CAP, len(ids)))
    except OSError:
        return False
    return True


class OwnerConfigError(Exception):
    """owner.json exists but cannot be read as an allowlist (bad JSON,
    wrong structure, permission error). Distinct from 'no owner bound':
    a missing file is the deliberate unbound state (deny everyone), a
    damaged file is a config error — and the poll path must fail closed
    on it instead of silently treating the owner as a stranger and
    advancing the cursor past their messages (review 2026-12-10,
    round 3)."""


def load_owner_ids():
    """The owner allowlist: owner.json's `owner_ids` (several accounts of
    the same human are fine), falling back to the legacy single
    `owner_id`. A missing/empty owner.json yields an EMPTY set and poll
    then denies everyone — deny-by-default is deliberate: the bot holds
    the owner's memories and tools, so an unconfigured bridge must fail
    closed, not open. A present-but-unreadable file raises
    OwnerConfigError instead: callers on the poll/commit path fail
    closed on it (no cursor advance), while recovery paths (re-bind)
    may treat it as unbound."""
    try:
        with open(os.path.join(BRIDGE, "owner.json")) as f:
            data = json.load(f)
    except FileNotFoundError:
        return set()
    except (OSError, ValueError) as e:
        raise OwnerConfigError(f"owner.json unreadable: {e}")
    if not isinstance(data, dict):
        raise OwnerConfigError("owner.json must be an object")
    ids = data.get("owner_ids") or []
    if not isinstance(ids, list):
        raise OwnerConfigError("owner.json owner_ids must be a list")
    if data.get("owner_id"):
        ids.append(data["owner_id"])
    return {str(i) for i in ids if i}


def _owner_ids_lenient():
    """load_owner_ids, but a corrupt file reads as 'unbound' with a
    stderr note — for paths where a damaged allowlist must not block
    recovery (re-bind) or a best-effort refresh (warm-typing). Poll
    paths never use this: they fail closed instead."""
    try:
        return load_owner_ids()
    except OwnerConfigError as e:
        print(f"OWNER_CONFIG_WARN:{e}", file=sys.stderr, flush=True)
        return set()


def note_unknown_sender(from_id):
    """Record a sender the allowlist turned away, in unknown_senders.json.

    This is the approval queue: the deployer reads the ids here and adds
    their own extra accounts to owner.json by hand. Only ids and counts
    are kept — never message content. Capped at the 100 most recent
    senders so a flood cannot grow the file without bound."""
    path = os.path.join(BRIDGE, "unknown_senders.json")
    try:
        with open(path) as f:
            book = json.load(f)
    except Exception:
        book = {}
    if not _json_file_readable(path):
        # Corrupt approval queue: leave it in place for inspection
        # instead of overwriting it with just this sender.
        return
    now = int(time.time())
    ent = book.get(from_id) or {"first_seen": now, "count": 0}
    ent["last_seen"] = now
    ent["count"] = ent.get("count", 0) + 1
    book[from_id] = ent
    if len(book) > 100:
        book = dict(sorted(book.items(),
                           key=lambda kv: kv[1].get("last_seen", 0))[-100:])
    _atomic_write(path, lambda f: json.dump(book, f))


# --- First-owner binding ----------------------------------------------------
# Binding is a dedicated setup command, NOT part of normal polling: regular
# poll stays deny-by-default forever. After QR login the deployer runs
# `ilink.py bind`, which opens ONE bounded window (default 600s). The first
# account to message the bot inside that window becomes the owner and gets
# the four-part welcome below. If the window lapses, bind exits with
# BIND_TIMEOUT (exit 3) so the deploying agent can remind the human and run
# bind again — an unattended, indefinitely open "first come wins" mode
# would let a stranger seize a bridge whose owner file was lost.
BIND_DEFAULT_SECONDS = 600
BIND_CLAIM_MAX_AGE_SECS = 24 * 3600  # a claim older than this is stale:
# a re-run after a day resumes nothing — the deployer opens a fresh
# window instead of adopting a day-old first sender.
WELCOME_MESSAGES = [
    "欢迎使用 WeChat iLink Muse Bridge！",
    "绑定成功，当前微信账号已设为 Owner。今后只有 Owner 以及你手动批准的账号可以与我聊天。",
    "现在可以直接给我发送消息了。",
    "顺便问一句：要不要订阅本项目的更新提醒？有新版时我会在微信上告诉你。回复「订阅」就开通，随时回「取消订阅」就能关。",
]


def _owner_path():
    return os.path.join(BRIDGE, "owner.json")


def _owner_file_corrupt():
    """True when owner.json exists but cannot be parsed as a valid
    owner config (M-05). A missing file is the deliberate unbound
    state and returns False. Used by bind: a corrupt allowlist must
    never be silently treated as 'unbound' and handed to the first
    sender in a fresh window."""
    if not os.path.exists(_owner_path()):
        return False
    try:
        load_owner_ids()
    except OwnerConfigError:
        return True
    return False


def _bind_state_path():
    return os.path.join(BRIDGE, "bind_state.json")


def _bind_lock_path():
    return os.path.join(BRIDGE, "bind.lock")


def _save_json_atomic(path, data):
    _atomic_write(path, lambda f: json.dump(data, f, ensure_ascii=False))


def save_owner(owner_id):
    _save_json_atomic(_owner_path(),
                      {"owner_id": owner_id, "owner_ids": [owner_id]})


def load_bind_state():
    try:
        with open(_bind_state_path()) as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_bind_state(state):
    _save_json_atomic(_bind_state_path(), state)


def clear_bind_state():
    try:
        os.remove(_bind_state_path())
    except FileNotFoundError:
        pass


def _bind_lock_token():
    return f"{os.getpid()}-{random.randint(0, 0xFFFFFFFF):08x}"


def _acquire_bind_lock():
    """Single-window lock: two bind commands must never race for the first
    sender. Returns (fd, token), or None when another window holds the
    lock. A lock older than 15 minutes is treated as stale ONLY when
    its owner pid is dead (or the lock file is unreadable) — a slow
    holder past 900s must not lose its window to a second bind. The
    token is verified on release, so a holder can never delete a lock
    it does not own."""
    path = _bind_lock_path()
    for _ in range(2):
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            try:
                if time.time() - os.path.getmtime(path) > 900:
                    try:
                        with open(path) as f:
                            old = json.load(f)
                        pid = old.get("pid")
                    except Exception:
                        pid = None
                    alive = False
                    if pid:
                        try:
                            os.kill(pid, 0)
                            alive = True
                        except OSError:
                            alive = False
                    if not alive:
                        os.remove(path)
                        continue
            except FileNotFoundError:
                continue
            return None
        token = _bind_lock_token()
        os.write(fd, json.dumps(
            {"pid": os.getpid(), "token": token,
             "started_at": int(time.time())}).encode())
        return (fd, token)
    return None


def _release_bind_lock(lock):
    """Release a lock from _acquire_bind_lock: only remove the lock
    file when its token still matches (a stolen or replaced lock is
    left alone). Accepts the (fd, token) tuple, or a bare fd for
    backward compatibility (token check skipped)."""
    if isinstance(lock, tuple):
        fd, token = lock
    else:
        fd, token = lock, None
    try:
        os.close(fd)
    except Exception:
        pass
    try:
        if token is not None:
            with open(_bind_lock_path()) as f:
                current = json.load(f)
            if current.get("token") != token:
                return
        os.remove(_bind_lock_path())
    except (FileNotFoundError, ValueError, OSError):
        pass


def _send_welcome_segment(to_user_id, context_token, text, token, client_id):
    """Send one welcome bubble. Network failures retry once with the SAME
    client_id (same rule as cmd_send); application failures do not retry.
    Every attempt is audited like any other send (issue #23: the welcome
    path used to leave no audit row, so a failed bubble was invisible —
    the reporter could only see BIND_WELCOME_FAILED with no detail).
    Network exceptions are audited per attempt, like
    _send_with_network_retry does for the four send commands."""
    for attempt in (1, 2):
        try:
            t0 = time.time()
            data = _send_raw(to_user_id, context_token, text, token,
                             client_id=client_id)
        except Exception as e:
            _audit_send("send", to_user_id, client_id, "exception",
                        error=type(e).__name__, attempt=attempt)
            if attempt == 1:
                time.sleep(1)
                continue
            print(f"BIND_SEND_ERROR:{e}", file=sys.stderr, flush=True)
            return False, None
        outcome = _classify_send_response(data, require_message_id=True)
        _audit_send("send", to_user_id, client_id, outcome,
                    elapsed_ms=int((time.time() - t0) * 1000),
                    attempt=attempt)
        if outcome == "ok":
            # The server accepted the bubble: clear the stale marker
            # here (round 4, L-07) — the caller must not have to.
            _clear_token_stale()
            return True, 0
        if outcome == "token_expired":
            return False, -14
        return False, data.get("code", 0) if isinstance(data, dict) else 0
    return False, None


def _deliver_pending_welcome(token):
    """Send any unsent welcome bubbles for a claimed owner, then commit the
    binding batch. Progress is persisted after every bubble, so re-running
    bind after a crash resumes where it stopped instead of re-binding or
    re-sending from scratch."""
    state = load_bind_state()
    owner_id = state.get("owner_id")
    if not owner_id:
        print("BIND_STATE_INVALID")
        return 1
    ctx = state.get("context_token")
    if not ctx:
        print("BIND_NO_CONTEXT_TOKEN")
        return 1
    claim = str(state.get("claim_id") or state.get("claimed_at") or "bind")
    sent = int(state.get("welcome_sent") or 0)
    while sent < len(WELCOME_MESSAGES):
        client_id = f"muse-wechat-bind-{claim}-{sent}"
        # Welcome bubbles are recorded in the send ledger (round 4,
        # M-14), keyed deterministically like their client_id: a
        # re-run after a crash skips bubbles the ledger already
        # shows as sent instead of relying only on bind_state.
        wkey = f"welcome:{claim}:{sent}"
        try:
            if _check_send_ledger(wkey) is not None:
                sent += 1
                state["welcome_sent"] = sent
                save_bind_state(state)
                continue
        except LedgerCorrupt:
            # A corrupt ledger must not block the welcome itself:
            # the client_id is deterministic, so a re-send is
            # deduped by the server; the ledger just loses the
            # audit trail for this bubble.
            pass
        ok, code = _send_welcome_segment(owner_id, ctx,
                                         WELCOME_MESSAGES[sent], token,
                                         client_id)
        if code == -14:
            # Same 1-hour stale window as the send commands (round
            # 4, L-07): a -14 inside the window is TOKEN_STALE, not
            # a hard TOKEN_EXPIRED.
            return _report_token_status()
        if not ok:
            print(f"BIND_WELCOME_FAILED:{sent + 1}")
            return 1
        try:
            _mark_send_ledger_sent(wkey, client_id, to=owner_id,
                                   kind="welcome",
                                   text_hash=_send_text_hash(
                                       WELCOME_MESSAGES[sent]))
        except Exception as e:
            # Ledger is an audit trail here, not the progress record
            # (bind_state already tracks welcome_sent): warn and
            # continue rather than failing the bind over it.
            _audit_send("send", owner_id, client_id, "ledger_error",
                        error=type(e).__name__)
            print(f"BIND_WELCOME_LEDGER_WARN:{type(e).__name__}",
                  file=sys.stderr, flush=True)
        sent += 1
        state["welcome_sent"] = sent
        save_bind_state(state)
    commit = state.get("commit") or {}
    # Seen first, cursor second (same rule as _commit_payload): if the
    # seen ids cannot be recorded, the batch must NOT be committed —
    # the binding message would otherwise be lost without its id being
    # recorded. The claim state is left in place so a re-run resumes
    # and retries the commit instead of re-binding.
    if not mark_seen(commit.get("ids") or []):
        print("BIND_COMMIT_FAILED:seen")
        return 1
    if commit.get("cursor") and _json_file_readable(SESSION_FILE):
        s = load_session()
        s["cursor"] = commit["cursor"]
        save_session(s)
    # The welcome is fully delivered: open the 24h subscribe-question
    # window. The worker interprets an affirmative owner reply inside
    # the window as opting in (see the worker contract in AGENTS.md);
    # the marker is inert after expiry and is cleared by any
    # subscribe/unsubscribe decision.
    _write_subscribe_ask(owner_id)
    clear_bind_state()
    print(f"BIND_OK:{owner_id}")
    return 0


def _acquire_bind_driver_lock(state_dir, timeout=120):
    """Driver lock for a bind window (shared ilink-driver.lock).

    Bind must be the ONLY poller while it runs: a concurrent driver
    would consume the binding message first and turn it away as a
    stranger's, advancing the cursor past it. Returns the open lock
    file (keep it for the whole window) or None when a resident
    driver holds the lock. Fails fast when the daemon heartbeat is
    fresh — a resident daemon never releases the lock, so waiting is
    pointless. Otherwise the holder is a hook round (releases every
    ~19s): wait for the gap, bounded by `timeout`, like the daemon's
    own startup. Raises OSError when the lock cannot be created
    (fail-closed: bind must not poll without the lock)."""
    if fcntl is None:
        raise OSError("fcntl unavailable on this platform")
    path = os.path.join(state_dir, "ilink-driver.lock")
    f = open(path, "w")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return f
    except BlockingIOError:
        pass
    except OSError:
        f.close()
        raise
    # Held. A fresh daemon heartbeat means the holder is the resident
    # daemon — waiting out a holder that never releases is pointless.
    hb = os.path.join(state_dir, DAEMON_HEARTBEAT_NAME)
    try:
        fresh = (os.path.exists(hb)
                 and time.time() - os.path.getmtime(hb) < 60)
    except OSError:
        fresh = False
    f.close()
    if fresh:
        return None
    return _daemon_acquire_driver_lock(state_dir, timeout=timeout)


def cmd_bind(wait_secs=BIND_DEFAULT_SECONDS, force=False):
    """Open one owner-binding window and wait for the first message.

    Binding is the ONLY poller while it runs: it holds the shared
    driver lock (ilink-driver.lock) for the whole window, so neither
    the hook nor the daemon can consume the binding message first and
    turn it away as a stranger's. When a resident daemon holds the
    lock, bind refuses fast (BIND_DRIVER_RUNNING) — stop the daemon
    first, then re-run bind and send a fresh message.

    M-05: a corrupt owner.json is NOT 'unbound'. Opening a fresh
    window while the allowlist is unreadable would let the first
    sender seize the bridge, so bind refuses with
    BIND_OWNER_CONFIG_ERROR unless the operator passes --force after
    inspecting the file. Resuming a live claim (crash between the
    claim write and owner.json) is still allowed: the claim, not a
    fresh window, decides the owner there.

    Binding state machine (bind_state.json is the source of truth):
    the claim is written FIRST, owner.json second. A crash between
    the two leaves a claim naming an owner with no owner.json yet; a
    re-run finishes the claim instead of dropping it. A crash after
    owner.json leaves claim + owner; a re-run resumes the welcome.
    Claims older than BIND_CLAIM_MAX_AGE_SECS are stale and cleared.
    The binding batch is committed (seen first, cursor second) only
    after the welcome completes.

    Exit codes: 0 bound (or already bound), 1 error / welcome pending,
    2 token expired, 3 window timed out (remind the human, run again),
    4 another bind window is already open,
    5 a driver already holds the polling lock.
    """
    owners = _owner_ids_lenient()
    if owners and not load_bind_state():
        primary = sorted(owners)[0]
        print(f"ALREADY_BOUND:{primary}")
        return 0
    lock = _acquire_bind_lock()
    if lock is None:
        print("BIND_IN_PROGRESS")
        return 4
    driver_lock = None
    try:
        # Re-check under the lock: another window may have just finished.
        owners = _owner_ids_lenient()
        state = load_bind_state()
        s = load_session()
        token = s.get("bot_token")
        if not token:
            print("NO_TOKEN")
            return 1
        # Become the only poller BEFORE resuming a claim or opening a
        # window: both paths commit a cursor, and a concurrent driver
        # could consume the binding batch first.
        try:
            driver_lock = _acquire_bind_driver_lock(_daemon_state_dir())
        except OSError as e:
            print(f"BIND_DRIVER_LOCK_ERROR:{e}")
            return 1
        if driver_lock is None:
            print("BIND_DRIVER_RUNNING:stop the driver first "
                  "(systemctl stop ilink-daemon), then re-run bind "
                  "and send a fresh message")
            return 5
        if state and state.get("owner_id"):
            # A claim exists: resume it. The claim may predate
            # owner.json (crash between the two writes) or follow it
            # (crash during/after the welcome) — either way the claim
            # is the source of truth; finish it instead of dropping it.
            claimed_at = int(state.get("claimed_at") or 0)
            if claimed_at and (time.time() - claimed_at
                               > BIND_CLAIM_MAX_AGE_SECS):
                clear_bind_state()  # stale claim: open a fresh window
            else:
                if state["owner_id"] not in owners:
                    save_owner(state["owner_id"])
                return _deliver_pending_welcome(token)
        if owners:
            clear_bind_state()
            print(f"ALREADY_BOUND:{sorted(owners)[0]}")
            return 0

        # M-05: no live claim and no readable owner list — if the
        # file exists but is corrupt, refuse to open a fresh window:
        # the first sender in it would become owner. The operator
        # must inspect/restore owner.json first, or pass --force
        # explicitly (having accepted that the old allowlist is gone).
        if _owner_file_corrupt() and not force:
            print("BIND_OWNER_CONFIG_ERROR: owner.json exists but is "
                  "unreadable; inspect or restore it first, or "
                  "re-run with --force", flush=True)
            return 1
        wait_secs = max(0, int(wait_secs))
        print(f"BIND_WAITING:{wait_secs}", flush=True)
        deadline = time.time() + wait_secs
        buf = s.get("cursor", "")
        while time.time() < deadline:
            try:
                data = api("POST", "ilink/bot/getupdates",
                           {"get_updates_buf": buf,
                            "base_info": {"channel_version": CHANNEL_VERSION}},
                           token=token, timeout=40)
            except Exception as e:
                print(f"BIND_ERROR:{e}", file=sys.stderr, flush=True)
                time.sleep(min(2, max(0, deadline - time.time())))
                continue
            if data.get("code") == -14:
                print("TOKEN_EXPIRED")
                return 2
            new_buf = data.get("get_updates_buf") or buf
            fresh, new_ids = filter_seen(data.get("msgs") or [])
            winner = None
            winner_ctx = None
            for m in fresh:
                if m.get("message_type") != 1:
                    continue
                sender = m.get("from_user_id")
                if not sender:
                    continue
                if winner is None:
                    winner = sender
                    winner_ctx = m.get("context_token")
                elif sender == winner:
                    winner_ctx = m.get("context_token") or winner_ctx
                else:
                    # Same batch, different sender: too late — the first
                    # sender wins; this one joins the approval queue.
                    note_unknown_sender(sender)
            if winner is None:
                # Nothing claimable in this batch: commit it and keep
                # waiting, so the normal driver never replays it later.
                # Seen first, cursor second; a failed seen write leaves
                # the cursor alone so the batch is re-fetched.
                if new_buf != buf or new_ids:
                    if mark_seen(new_ids):
                        if new_buf and _json_file_readable(SESSION_FILE):
                            s["cursor"] = new_buf
                            save_session(s)
                        buf = new_buf
                    else:
                        print("BIND_COMMIT_FAILED:seen",
                              file=sys.stderr, flush=True)
                continue
            # Claim first (bind_state), owner second: the claim is the
            # source of truth — a crash between the two writes is
            # resumed by the next run instead of losing the welcome.
            # Once owner.json exists the window is closed to everyone
            # else, whatever happens next.
            source_id = next(
                (str(m.get("message_id")) for m in fresh
                 if m.get("from_user_id") == winner
                 and m.get("message_id") is not None),
                str(int(time.time())))
            save_bind_state({
                "owner_id": winner,
                "context_token": winner_ctx,
                "claim_id": source_id,
                "claimed_at": int(time.time()),
                "welcome_sent": 0,
                "commit": {"cursor": new_buf, "ids": new_ids},
            })
            save_owner(winner)
            if winner_ctx:
                # A corrupt contacts file is left alone (the winner's
                # token refreshes on their next inbound message);
                # overwriting it would wipe every cached token.
                # Merge, not replace: the winner may already hold a
                # cached typing_ticket worth keeping.
                _contacts_merge({winner: {"context_token": winner_ctx,
                                          "updated_at": int(time.time())}})
            return _deliver_pending_welcome(token)
        print("BIND_TIMEOUT")
        return 3
    finally:
        if driver_lock is not None:
            try:
                driver_lock.close()
            except Exception:
                pass
        _release_bind_lock(lock)


def headers(token=None):
    uin = str(random.randint(0, 0xFFFFFFFF))
    h = {
        "Content-Type": "application/json",
        "AuthorizationType": "ilink_bot_token",
        "X-WECHAT-UIN": base64.b64encode(uin.encode()).decode(),
    }
    if token:
        h["Authorization"] = f"Bearer {token}"
    return h


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse every HTTP redirect for api() calls (issue #21).

    urllib's default opener follows 301/302/303/307/308 and keeps the
    Authorization header across hosts (and allows https -> http
    downgrade). api() always carries the bot_token, so a redirect
    issued by a compromised or misconfigured ilinkai server would
    leak the token to a third party. The iLink API never legitimately
    redirects, so any redirect is a failure: refuse it and let the
    HTTPError surface to the caller, which treats it as a transient
    API failure. A post-hoc final-URL re-check (the _http_get_range
    approach) cannot fix this: by the time the final URL is seen,
    the redirected request — header included — has already gone out.
    """
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


# Module-level opener for api(): same default handlers as urlopen,
# except redirects are refused outright (see _NoRedirectHandler).
_API_OPENER = urllib.request.build_opener(_NoRedirectHandler())


def api(method, path, body=None, token=None, timeout=40):
    url = f"{BASE_URL}/{path}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, headers=headers(token), method=method)
    with _API_OPENER.open(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def load_session():
    if os.path.exists(SESSION_FILE):
        try:
            with open(SESSION_FILE) as f:
                data = json.load(f)
        except Exception as e:
            # Same rule as load_contacts: a corrupt session file degrades
            # to "not logged in" (the caller's NO_TOKEN path) instead of
            # crashing the command with a traceback.
            print(f"WARNING: corrupt session file {SESSION_FILE}: {e}; "
                  "treating as empty", file=sys.stderr, flush=True)
            return {}
        return data if isinstance(data, dict) else {}
    return {}


def save_session(s):
    os.makedirs(BRIDGE, exist_ok=True)
    _atomic_write(SESSION_FILE, lambda f: json.dump(s, f))


def _fetch_qrcode():
    """Fetch a fresh QR code. Returns the raw get_bot_qrcode response."""
    return api("GET", "ilink/bot/get_bot_qrcode?bot_type=3")


def _print_qrcode(data):
    """Print a fetched QR code in cmd_qrcode's format. Returns the
    qrcode string, for the login loop's auto-refresh. Raises
    ValueError when the server response is not a usable QR payload
    (not an object, or no 'qrcode' field) instead of dying on a bare
    KeyError/AttributeError — callers report QR_FAILED (review
    2026-12-15, round 4, M-25)."""
    if not isinstance(data, dict):
        raise ValueError(
            f"qrcode response is not an object: {type(data).__name__}")
    qrcode = data.get("qrcode")
    if not qrcode:
        raise ValueError("qrcode response has no 'qrcode' field")
    img = data.get("qrcode_img_content") or ""
    if img.startswith("data:image/"):
        header, b64 = img.split(",", 1)
        m = re.search(r"data:image/(\w+)", header)
        ext = m.group(1) if m else "png"
        path = os.path.join(BRIDGE, f"qrcode.{ext}")
        os.makedirs(BRIDGE, exist_ok=True)
        # A QR code IS a login credential (scanning it logs in as the
        # bot): create it 0600 from the start, and tighten a
        # pre-existing file too.
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.write(fd, base64.b64decode(b64))
        finally:
            os.close(fd)
        os.chmod(path, 0o600)
        print(f"QR_IMAGE:{path}")
    elif img.startswith("http"):
        print(f"QR_URL:{img}")
    # L-01: the QR id IS a login credential. Print it in full only
    # on an interactive terminal (the operator needs it for the
    # `login <qrcode>` argument); when stdout is piped or logged,
    # print only a desensitized prefix so a credential never lands
    # in a log file. The return value is always the full id — the
    # login loop's auto-refresh uses it, not the printed line.
    if sys.stdout.isatty():
        print(f"QR_CODE:{qrcode}")
    else:
        print(f"QR_CODE:{qrcode[:8]}... (full id shown only on an "
              "interactive terminal)")
    return qrcode


def cmd_qrcode():
    """Fetch and print a login QR code. Returns 0 on success, 1 on
    failure with a clean QR_FAILED:<type> line — deploy scripts can
    rely on the exit code instead of parsing a traceback (review
    2026-12-15, round 4, M-25)."""
    try:
        _print_qrcode(_fetch_qrcode())
        return 0
    except Exception as e:
        print(f"QR_FAILED:{type(e).__name__}: {e}")
        return 1


def _save_login_session(st):
    s = load_session()
    s["bot_token"] = st["bot_token"]
    s["baseurl"] = st.get("baseurl", "")
    s["login_at"] = int(time.time())
    save_session(s)


def _redact_login_redirect(redirect):
    """LOGIN_REDIRECT output (L-01/L-26): host + path only, never the
    query string — a redirect URL may carry a one-time credential in
    its query parameters, and stdout is routinely redirected to a
    log. Relative paths are shown against the login host. Whether a
    real redirect actually carries such a credential is still
    unverified against the live server (see L-26:暂缓/需实测)."""
    try:
        from urllib.parse import urlparse
        parsed = urlparse(redirect)
        if parsed.scheme:
            return f"{parsed.hostname or ''}{parsed.path or '/'}"
        return f"ilinkai.weixin.qq.com/{redirect.lstrip('/')}"
    except Exception:
        return "ilinkai.weixin.qq.com/<redacted>"


def _follow_login_redirect(redirect):
    """Follow one server-driven login redirect. Returns the parsed JSON
    dict, or {} when the follow fails or yields nothing parseable.
    Absolute URLs go direct — but only to the login host itself
    (ilinkai.weixin.qq.com, https, no userinfo, port 443 or default);
    anything else is refused, so a crafted redirect cannot turn login
    into an SSRF or a token leak to a third party (M-01). Relative
    paths go through api(), i.e. BASE_URL. Protocol-relative ("//")
    URLs are treated as absolute and refused unless they name the
    login host."""
    try:
        if redirect.startswith("//"):
            return {}
        if redirect.startswith("http"):
            from urllib.parse import urlparse
            host = (urlparse(redirect).hostname or "").lower()
            if host != "ilinkai.weixin.qq.com" or not _validate_media_url(
                    redirect, allowed_hosts=("ilinkai.weixin.qq.com",)):
                return {}
            req = urllib.request.Request(redirect, method="GET")
            with urllib.request.urlopen(req, timeout=35) as resp:
                return json.loads(resp.read().decode())
        return api("GET", redirect, timeout=35)
    except Exception:
        return {}


def cmd_login(qrcode, wait_secs=300):
    """Wait for a QR scan to confirm. Beyond the old confirmed /
    expired / canceled / timeout handling, this also covers the
    branches the old loop could only time out or fail on (none of
    them has ever triggered in production, so all of this is
    defensive — the confirmed path is unchanged):
    - expired: auto-refresh the QR code (max 3 refreshes) and keep
      waiting instead of failing outright;
    - binded / binded_redirect: the account is already bound; with a
      bot_token present this is a success, not a failure;
    - redirect / redirect_url: follow it once per round, and accept a
      confirmed result from the followed response;
    - need_verify / verify_url: print the verification URL for the
      operator to complete in WeChat and keep polling; when the server
      explicitly asks for a typed code, read one line from stdin and
      resubmit it with the next status poll (best-effort: a server
      that ignores the parameter just keeps polling as before)."""
    deadline = time.time() + wait_secs
    refreshes = 0
    verify_code = None
    from urllib.parse import quote
    while time.time() < deadline:
        try:
            # L-01: qrcode / verify_code come from the server and
            # are spliced into a query string — quote them so a
            # value containing & or # cannot rewrite the request.
            url = ("ilink/bot/get_qrcode_status?qrcode="
                   f"{quote(qrcode, safe='')}")
            if verify_code:
                url += f"&verify_code={quote(verify_code, safe='')}"
            st = api("GET", url, timeout=35)
        except Exception as e:
            print(f"STATUS_ERROR:{e}", flush=True)
            time.sleep(3)
            continue
        status = st.get("status")
        print(f"SCAN_STATUS:{status}", flush=True)
        if status == "confirmed":
            _save_login_session(st)
            print("LOGIN_OK")
            return 0
        if status == "binded" or st.get("binded_redirect"):
            if st.get("bot_token"):
                _save_login_session(st)
                print("LOGIN_OK")
                return 0
            print("LOGIN_FAILED:binded_no_token")
            return 1
        redirect = st.get("redirect") or st.get("redirect_url")
        if redirect:
            print(f"LOGIN_REDIRECT:{_redact_login_redirect(redirect)}",
                  flush=True)
            followed = _follow_login_redirect(redirect)
            if (isinstance(followed, dict)
                    and followed.get("status") == "confirmed"
                    and followed.get("bot_token")):
                _save_login_session(followed)
                print("LOGIN_OK")
                return 0
            time.sleep(2)
            continue
        if (status in ("need_verify", "verify", "verify_code")
                or st.get("verify_url") or st.get("need_verify_code")):
            if st.get("verify_url"):
                print(f"VERIFY_URL:{st['verify_url']}", flush=True)
            if st.get("need_verify_code") or status == "verify_code":
                try:
                    print("VERIFY_CODE_REQUIRED: type the code and press Enter",
                          flush=True)
                    code = sys.stdin.readline().strip()
                except Exception:
                    code = ""
                verify_code = code or None
            time.sleep(2)
            continue
        if status == "expired":
            if refreshes >= 3:
                print("LOGIN_FAILED:expired")
                return 1
            refreshes += 1
            try:
                data = _fetch_qrcode()
                qrcode = _print_qrcode(data)
            except Exception as e:
                print(f"QR_REFRESH_ERROR:{e}", flush=True)
                return 1
            # L14: keep the ORIGINAL deadline — refreshing the QR
            # must not silently stretch the wait (3 refreshes used to
            # turn 300s into 1200s). The loop exits on the original
            # deadline with LOGIN_TIMEOUT.
            continue
        if status == "canceled":
            print(f"LOGIN_FAILED:{status}")
            return 1
        time.sleep(2)
    print("LOGIN_TIMEOUT")
    return 1


# --- Token stale backoff ------------------------------------------------------
# The official session-guard treats code -14 as "stale", not "expired":
# pause, retry with the same token, and only declare expiry if -14
# persists. Our previous behavior alerted "rescan now" on the first -14,
# so a transient server-side hiccup would have sent the owner to
# re-scan for nothing. Now a -14 inside the window reports TOKEN_STALE
# (the hook stays silent and keeps polling); only a -14 streak longer
# than the window reports TOKEN_EXPIRED. Any successful call clears the
# marker, so a self-healed token starts a fresh window next time.
TOKEN_STALE_FILE = os.path.join(BRIDGE, "token_stale.json")
TOKEN_STALE_WINDOW = 3600


# In-memory fallback for the token-stale first_seen (round 4, L-08):
# if token_stale.json cannot be written at all, the streak must still
# advance in this process — otherwise every -14 looks like the first
# one and the token never escalates to TOKEN_EXPIRED. Process-local
# only: a restart resets the window, which is the safe direction
# (a fresh window only delays the expiry report, it never reports
# an expiry early).
_TOKEN_STALE_MEM_FIRST_SEEN = None


def _note_token_stale():
    """Record a -14 sighting. Returns seconds since the first -14 in
    the current streak (0 on the first sighting)."""
    global _TOKEN_STALE_MEM_FIRST_SEEN
    now = int(time.time())
    try:
        with open(TOKEN_STALE_FILE) as f:
            first = int(json.load(f).get("first_seen", now))
    except Exception:
        # Corrupt/unreadable file, or no file yet: fall back to the
        # in-memory first_seen so a streak is not reset by a bad file.
        first = _TOKEN_STALE_MEM_FIRST_SEEN or now
    try:
        # Already an atomic write (tmp + fsync + replace); the
        # round-4 fix here is only the memory fallback below.
        _atomic_write(TOKEN_STALE_FILE,
                      lambda f: json.dump({"first_seen": first}, f))
        _TOKEN_STALE_MEM_FIRST_SEEN = first
    except Exception:
        # Write failed: keep the streak in memory so the -14 streak
        # still escalates inside this process (L-08).
        if _TOKEN_STALE_MEM_FIRST_SEEN is None:
            _TOKEN_STALE_MEM_FIRST_SEEN = first
        first = _TOKEN_STALE_MEM_FIRST_SEEN
    return now - first


def _clear_token_stale():
    """Drop the stale marker: a successful call proves the token is
    healthy again."""
    global _TOKEN_STALE_MEM_FIRST_SEEN
    _TOKEN_STALE_MEM_FIRST_SEEN = None
    try:
        os.remove(TOKEN_STALE_FILE)
    except OSError:
        pass


def _token_stale_report():
    """Non-printing half of _report_token_status: map a -14 to its
    report string. Returns "token_stale" inside the backoff window,
    "token_expired" once the window elapsed."""
    if _note_token_stale() < TOKEN_STALE_WINDOW:
        return "token_stale"
    _clear_token_stale()
    return "token_expired"


def _report_token_status():
    """Map a -14 to its report: TOKEN_STALE (exit 3) inside the backoff
    window, TOKEN_EXPIRED (exit 2) once the window elapsed. Prints the
    marker and returns the exit code."""
    report = _token_stale_report()
    if report == "token_stale":
        print("TOKEN_STALE")
        return 3
    print("TOKEN_EXPIRED")
    return 2


def _poll_round():
    """One long-poll round, in-process (no stdout, no exit codes).

    Returns (status, payload):
      ("ok", {"msgs": [...], "filtered": {...}, "commit": {...}})
      ("no_token", None)      -- no login session
      ("token_stale", None)   -- -14 inside the backoff window
      ("token_expired", None) -- -14 after the window / expired session
      ("poll_error", {"error": str}) -- transport/API failure
      ("seen_corrupt", {"error": str}) -- seen file unreadable; the
      round fails closed and nothing is enqueued (fix4 H-01)

    cmd_poll is the CLI wrapper (prints the same markers as before).
    The daemon loop calls this directly, so a round costs no extra
    Python startup. Side effects are the same as cmd_poll: owner
    filtering, contacts/quote-cache updates, the async delivery-echo
    check. Media is NOT downloaded here: each media entry carries its
    raw descriptor with media_status "pending", and fetch-media (run
    by the daemon after landing, or by the hook after commit) downloads
    it and patches the landed batch to ready/failed. A synchronous
    download inside poll (up to 4 x 60s) let the hook's `timeout 120`
    kill the round, so the batch never landed and the cursor never
    committed. The cursor is NOT advanced here — the caller lands the
    batch durably first, then commits (two-phase)."""
    s = load_session()
    token = s.get("bot_token")
    if not token:
        return "no_token", None
    buf = s.get("cursor", "")
    try:
        data = api("POST", "ilink/bot/getupdates",
                   {"get_updates_buf": buf, "base_info": {"channel_version": CHANNEL_VERSION}},
                   token=token, timeout=40)
    except Exception as e:
        return "poll_error", {"error": str(e)}
    if data.get("code") == -14:
        return _token_stale_report(), None
    if data.get("code", 0) == 0:
        _clear_token_stale()
    new_buf = data.get("get_updates_buf") or buf
    if not _json_file_readable(SEEN_FILE):
        # Fix4 H-01: a corrupt seen file must fail the round closed,
        # not degrade to an empty dedupe set — the old path treated
        # every redelivery as a brand-new message and re-replied to
        # the whole batch every round until someone fixed the file.
        return "seen_corrupt", {"error": f"seen file unreadable: {SEEN_FILE}"}
    if not buf and load_seen():
        # Fix4 L-11: the cursor is gone (session lost/rolled back)
        # while dedupe history survives — old messages past the seen
        # window may reappear as "new". Warning only, never a hard
        # failure: a legitimate fresh login also starts here.
        print(f"CURSOR_RESET_WARNING: session cursor empty with "
              f"{len(load_seen())} seen ids; old messages may reappear",
              file=sys.stderr)
    fresh, new_ids = filter_seen(data.get("msgs") or [])
    try:
        owners = load_owner_ids()
    except OwnerConfigError as e:
        # A damaged allowlist is not "nobody bound": treating it as an
        # empty set would turn the owner into a stranger and advance
        # the cursor past their messages. Fail the round instead — the
        # caller commits nothing, so the batch is re-fetched once the
        # file is fixed (review 2026-12-10, round 3).
        return "owner_config_error", {"error": str(e)}
    filtered_senders = []
    msgs = []
    contacts_updates = {}  # L1: collect token refreshes; one locked
    # read-modify-write (_contacts_merge) applies them after the loop,
    # instead of a load at round start + save at round end across it.
    quote_cache = None  # L2: lazy — loaded on the first ref_msg, not every round
    pending_entries = {}
    pending_svr = {}
    echo_ids = set()  # bot message_ids echoed back this round (delivery confirmations)
    for m in fresh:
        if m.get("message_type") == 2:
            # The bot's own words echoed back: cache only, never queue.
            # No media download here: a descriptor is enough for a
            # future quote lookup, and the send path already records
            # the full text of bot messages it sent.
            parts = []
            kinds = []
            for item in m.get("item_list") or []:
                t = item.get("type") or 0
                if t == 1:
                    tx = (item.get("text_item") or {}).get("text", "")
                    if tx:
                        parts.append(tx)
                        kinds.append("text")
                elif t in (2, 4, 5):
                    parts.append(_quote_media_descriptor(t, item))
                    kinds.append(ITEM_TYPE_NAMES.get(t, "text"))
            if parts and m.get("message_id"):
                pending_entries[str(m["message_id"])] = {
                    "text": "\n".join(parts), "kind": kinds[0],
                    "from": "bot", "at": int(time.time())}
            if m.get("message_id"):
                # Echo of a message this bot sent: the delivery
                # confirmation signal (issue #8, item 3). The id alone
                # confirms it, even when the item list is empty.
                echo_ids.add(str(m["message_id"]))
            continue
        if m.get("message_type") != 1:  # 只要用户发来的消息
            continue
        from_id = m.get("from_user_id")
        if from_id is not None:
            from_id = str(from_id)
        if from_id not in owners:
            # Owner allowlist (code-enforced): a stranger's message is
            # never queued, never wakes the worker and never lands in
            # the contacts cache. Its id stays in new_ids, so the commit
            # step still advances past it — the server will not redeliver
            # it and the queue cannot jam on it. The sender is noted in
            # unknown_senders.json for manual approval (e.g. the owner
            # messaging from a second account).
            if from_id:
                note_unknown_sender(from_id)
                filtered_senders.append(from_id)
            continue
        ctx = m.get("context_token")
        if from_id and ctx:
            # Collected, not written here: _contacts_merge applies
            # them under the contacts lock after the loop. Merge,
            # don't replace: the entry may also carry a cached
            # typing_ticket, which a whole-entry overwrite would drop
            # on every inbound message (forcing a getconfig re-fetch
            # exactly when typing is needed most).
            contacts_updates.setdefault(from_id, {}).update(
                {"context_token": ctx, "updated_at": int(time.time())})
        cache_parts = []
        cache_kinds = []
        media_pending = False  # this message carries media awaiting fetch
        for item in m.get("item_list") or []:
            t = item.get("type") or 0
            kind = ITEM_TYPE_NAMES.get(t, f"unknown_{t}")
            entry = {"from_user_id": from_id, "context_token": ctx, "kind": kind,
                     "message_id": m.get("message_id")}
            if t == 1:  # TEXT
                entry["text"] = (item.get("text_item") or {}).get("text", "")
                if entry["text"]:
                    cache_parts.append(entry["text"])
                    cache_kinds.append("text")
            elif t == 3:  # VOICE: 可能带语音转写文本
                entry["text"] = (item.get("voice_item") or {}).get("text", "")
                entry["voice_duration_ms"] = (item.get("voice_item") or {}).get("playtime", 0)
                if entry["text"]:
                    cache_parts.append(entry["text"])
                    cache_kinds.append("voice")
                # Deferred download (review 2026-12-10, P1): the raw
                # descriptor rides along; fetch-media downloads it
                # after the batch is landed and committed.
                entry["media_status"] = "pending"
                entry["media_item"] = item
                entry["media_type"] = t
                media_pending = True
            elif t in (2, 4, 5):  # IMAGE / FILE / VIDEO
                if t == 4:
                    entry["file_name"] = (item.get("file_item") or {}).get("file_name", "")
                cache_parts.append(_quote_media_descriptor(t, item))
                cache_kinds.append(ITEM_TYPE_NAMES.get(t, "text"))
                # Deferred download (review 2026-12-10, P1): see the
                # voice branch above.
                entry["media_status"] = "pending"
                entry["media_item"] = item
                entry["media_type"] = t
                media_pending = True
            else:
                # Unknown item type: never drop silently. The worker
                # must at least see that something arrived; the id
                # still flows into the commit block, so the cursor
                # advances exactly as before — only the loss is fixed.
                entry["text"] = f"[未知消息类型 {t}]"
            ref_msg = item.get("ref_msg")
            if isinstance(ref_msg, dict) and ref_msg:
                ref_item = ref_msg.get("message_item") or {}
                if ref_item.get("msg_id"):
                    entry["ref_msg_id"] = str(ref_item["msg_id"])
                if ref_msg.get("svr_id"):
                    entry["ref_svr_id"] = str(ref_msg["svr_id"])
                    if ref_item.get("msg_id"):
                        # Learn the svr -> msg mapping for later quotes
                        # that carry only svr_id.
                        pending_svr[str(ref_msg["svr_id"])] = str(ref_item["msg_id"])
                if ref_msg.get("title"):
                    entry["quoted_title"] = ref_msg["title"]
                if quote_cache is None:
                    quote_cache = _load_quote_cache()
                resolved, fragment = _quote_resolve(
                    quote_cache, pending_entries, pending_svr, ref_msg)
                if resolved:
                    if resolved.get("text"):
                        entry["quoted_text"] = resolved["text"]
                    entry["quoted_kind"] = resolved.get("kind", "text")
                    if resolved.get("media_path"):
                        entry["quoted_media_path"] = resolved["media_path"]
                if fragment:
                    entry["quoted_fragment"] = fragment
            msgs.append(entry)
        if (cache_parts or media_pending) and m.get("message_id"):
            # No media_path yet: fetch-media patches it into the cache
            # entry (by message_id) when the download lands, so a later
            # quote of this message still resolves its media.
            cache_entry = {"text": "\n".join(cache_parts),
                           "kind": cache_kinds[0] if cache_kinds else "text",
                           "from": "user", "at": int(time.time())}
            pending_entries[str(m["message_id"])] = cache_entry
    if pending_entries or pending_svr:
        _quote_cache_upsert(pending_entries, pending_svr)
    if contacts_updates:
        # One locked read-modify-write; _contacts_merge also keeps
        # the corrupt-file guard (skip the save, file stays for
        # inspection, tokens refresh on the next inbound message).
        # Fix4 H-04: a disk failure here must not kill the round or
        # the daemon — contacts are best-effort (like the quote
        # cache) and refresh on the next inbound message.
        try:
            _contacts_merge(contacts_updates)
        except Exception as e:
            print(f"CONTACTS_MERGE_FAILED:{type(e).__name__}: {e}",
                  file=sys.stderr)
    # Async echo check (issue #8, item 3): confirm sent messages
    # against this round's echoes; never raises, never resends.
    _check_delivery_pending(echo_ids)
    # Two-phase commit: do NOT advance the cursor or record seen ids
    # here. The caller (hook script / daemon) queues the batch durably,
    # then submits the commit block below via `ilink.py commit`. A crash
    # before that simply re-fetches the same batch next poll — messages
    # may duplicate, but they are never lost.
    return ("ok", {"msgs": msgs,
                    "filtered": {"dropped": len(filtered_senders),
                                 "senders": sorted(set(filtered_senders))},
                    "commit": {"cursor": new_buf, "ids": new_ids}})


def cmd_poll():
    """CLI wrapper for _poll_round: prints the JSON payload on success,
    the legacy one-line markers otherwise. Exit 0 ok / 1 no-token or
    poll error / 2 token expired / 3 token stale (backoff window)."""
    status, payload = _poll_round()
    if status == "ok":
        # L-30: this full-payload print (message text included) is
        # by design, but it is ONLY for the hook pipe: the hook
        # reads it as machine JSON straight off stdout. Never
        # redirect poll's stdout into a cron log or a file — the
        # message text and context_token in it would land on disk
        # in cleartext.
        print(json.dumps(payload, ensure_ascii=False))
        return 0
    if status == "no_token":
        print("NO_TOKEN")
        return 1
    if status == "poll_error":
        print(f"POLL_ERROR:{(payload or {}).get('error', '')}")
        return 1
    if status == "owner_config_error":
        print(f"OWNER_CONFIG_ERROR:{(payload or {}).get('error', '')}")
        return 1
    if status == "seen_corrupt":
        print(f"SEEN_CORRUPT:{(payload or {}).get('error', '')}")
        return 1
    if status == "token_stale":
        print("TOKEN_STALE")
        return 3
    print("TOKEN_EXPIRED")
    return 2


def _commit_payload(payload):
    """Commit one poll round, in-process. Returns (ok, message) where
    message is "COMMIT_OK" or a "COMMIT_ERROR:..." string. cmd_commit
    is the CLI wrapper (reads the block from stdin, prints the message).

    Order matters: seen ids are persisted BEFORE the cursor. If the
    process dies between the two writes, the un-advanced cursor makes
    the server redeliver the batch, and the recorded seen ids filter
    the redelivery out — a duplicate poll, not a duplicate reply. The
    old order (cursor first) could lose the seen write and let a
    redelivery through as a fresh message. When the seen ids cannot
    be persisted (corrupt seen file), the commit FAILS and the cursor
    does not move: reporting COMMIT_OK there would claim a two-phase
    commit the code did not perform.
    """
    if not isinstance(payload, dict):
        return False, "COMMIT_ERROR:payload must be an object"
    ids = payload.get("ids") or []
    if not isinstance(ids, list):
        # A string id list would otherwise be recorded char by char
        # into seen_ids, polluting the dedupe filter.
        return False, "COMMIT_ERROR:ids must be a list"
    cursor = payload.get("cursor")
    if cursor is not None and not isinstance(cursor, str):
        return False, "COMMIT_ERROR:cursor must be a string"
    if not mark_seen(ids):
        return False, "COMMIT_ERROR:seen not persisted"
    if cursor and _json_file_readable(SESSION_FILE):
        # A corrupt session file must never be overwritten with a
        # cursor-only dict (that would wipe bot_token): skip the
        # cursor save, the next poll re-fetches the batch and the
        # seen ids filter it.
        s = load_session()
        s["cursor"] = cursor
        try:
            save_session(s)
        except OSError:
            # Fix4 H-05: a failed cursor save is a failed commit,
            # not a success — the caller must keep the commit_error
            # state visible instead of deleting the staging file.
            return False, "COMMIT_ERROR:cursor_not_persisted"
    elif cursor:
        # Fix4 H-02: the session file is corrupt, so the cursor was
        # skipped — reporting COMMIT_OK here would claim a two-phase
        # commit the code did not perform (same fail-closed rule as
        # the seen-file guard above). The daemon writes commit_error
        # and the hook retries the commit next round.
        return False, "COMMIT_ERROR:cursor_not_persisted"
    return True, "COMMIT_OK"


def cmd_commit():
    """Commit one poll round: record delivered ids + advance the cursor.
    Reads the commit block from stdin: {"cursor": ..., "ids": [...]}.
    Call only after the batch is durably queued. Idempotent."""
    try:
        payload = json.load(sys.stdin)
    except Exception as e:
        print(f"COMMIT_ERROR:bad stdin: {e}")
        return 1
    ok, message = _commit_payload(payload)
    print(message)
    return 0 if ok else 1


def _send_raw(to_user_id, context_token, text, token, client_id=None):
    if client_id is None:
        client_id = f"muse-wechat-{secrets.token_hex(16)}"
    body = {
        "msg": {
            "from_user_id": "",
            "to_user_id": to_user_id,
            "client_id": client_id,
            "message_type": 2,
            "message_state": 2,
            "item_list": [{"type": 1, "text_item": {"text": text}}],
        },
        "base_info": {"channel_version": CHANNEL_VERSION},
    }
    if context_token:
        body["msg"]["context_token"] = context_token
    return api("POST", "ilink/bot/sendmessage", body, token=token, timeout=40)


# --- Send audit log + idempotency ledger ------------------------------------
# The 2026-10-23 duplicate-send diagnosis showed the failure mode is a
# second, independent send invocation (fresh client_id), which server-side
# client_id dedupe cannot stop. The audit log makes the next incident
# provable in minutes; the ledger makes a repeated invocation with the
# same key a no-op. Neither file ever carries message text or tokens —
# only ids, outcomes and error type names.

def _audit_send(direction, to_user_id, client_id, result, error=None,
                attempt=1, elapsed_ms=None):
    """Append one JSON line to the send audit log. Never raises: a logging
    failure must not change the outcome of the send itself."""
    try:
        entry = {"ts": int(time.time()), "direction": direction,
                 "to": to_user_id, "client_id": client_id,
                 "result": result, "attempt": attempt}
        if error:
            entry["error"] = error
        if elapsed_ms is not None:
            entry["elapsed_ms"] = elapsed_ms
        # Created 0600 from the first byte (round 4, L-03): os.open with
        # mode 0600 applies at creation, so there is no 0644 window
        # between open("a") and a later chmod. The chmod below is kept
        # for files created before this change (e.g. by an older
        # version) that may still be 0644.
        fd = os.open(SEND_AUDIT_FILE,
                     os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
        try:
            os.chmod(SEND_AUDIT_FILE, 0o600)
        except Exception:
            pass
        # Consecutive app_error tracking (issue #23): updated here so
        # every send path (send/proactive/media/welcome) feeds the
        # same streak without each caller wiring it up. Placed before
        # the trim below because the trim's early return on a read
        # failure must not skip the streak update.
        _note_send_outcome(result)
        # Trim race (round 4, L-06): this read-then-rewrite trim runs
        # without a lock, so concurrent writers can lose each other's
        # rows. That is accepted and documented: the audit log is
        # best-effort evidence, never a correctness gate for sending,
        # and holding a lock across a trim would risk blocking sends
        # on logging. Rows lost here never change a send outcome.
        try:
            with open(SEND_AUDIT_FILE) as f:
                lines = f.readlines()
        except Exception:
            return
        if len(lines) > SEND_AUDIT_CAP:
            _atomic_write(SEND_AUDIT_FILE,
                          lambda f: f.writelines(lines[-SEND_AUDIT_CAP:]))
    except Exception:
        pass


class LedgerCorrupt(Exception):
    """Send ledger file exists but is unusable: unparseable JSON, a
    non-object top level, or unreadable for a reason other than
    'not there yet'. Callers must fail closed on this — never fall
    back to an empty ledger, because an empty ledger forgets every
    recorded success and the next retry of an old key would send with
    a fresh client_id the server cannot dedupe against."""


def _load_delivery_pending():
    """Pending echo confirmations: {message_id: {to, client_id, at, kind}}.
    Fail-open on purpose: a damaged file reads as empty instead of
    aborting the poll round — a missed confirmation is a lost signal,
    never a lost message."""
    try:
        with open(DELIVERY_PENDING_FILE) as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (FileNotFoundError, ValueError, OSError):
        return {}


def _safe_pending_at(ent):
    """Pending entries carry `at` as an int epoch; a malformed value
    (string, list, missing) reads as 0, i.e. 'infinitely old', so the
    entry is treated as expired rather than crashing the poll round
    (round 4, L-31)."""
    if not isinstance(ent, dict):
        return 0
    try:
        return int(ent.get("at", 0))
    except (TypeError, ValueError):
        return 0


@contextlib.contextmanager
def _delivery_pending_lock():
    """Inter-process flock for delivery_pending read-modify-write
    (round 4, M-12), same shape as the quote-cache lock. Best-effort
    by design: unlike the send ledger, a pending entry is only a
    confirmation signal — if the lock cannot be taken, the write
    proceeds unlocked rather than aborting a send or a poll round."""
    fd = None
    if fcntl is not None:
        try:
            fd = os.open(DELIVERY_PENDING_LOCK_FILE,
                         os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
        except Exception:
            fd = None
    try:
        yield
    finally:
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


def _record_delivery_pending(message_id, to_user_id, client_id, kind):
    """Note a successfully sent message for echo confirmation.
    Never raises and never changes the send outcome: a failure to
    record only loses the confirmation signal."""
    try:
        with _delivery_pending_lock():
            pending = _load_delivery_pending()
            pending[str(message_id)] = {
                "to": to_user_id, "client_id": client_id,
                "at": int(time.time()), "kind": kind}
            if len(pending) > DELIVERY_PENDING_CAP:
                evicted = sorted(
                    pending,
                    key=lambda m: _safe_pending_at(pending[m])
                    )[:len(pending) - DELIVERY_PENDING_CAP]
                for mid in evicted:
                    # CAP eviction is now audited like the no_echo
                    # path (round 4, M-12): silently dropping a
                    # pending confirmation used to be invisible.
                    ent = pending[mid] if isinstance(
                        pending[mid], dict) else {}
                    _audit_send("delivery", ent.get("to") or "",
                                ent.get("client_id") or "",
                                "pending_evicted",
                                error="cap")
                    del pending[mid]
            _atomic_write(DELIVERY_PENDING_FILE,
                          lambda f: json.dump(pending, f))
    except Exception:
        pass


def _check_delivery_pending(echo_ids, now=None):
    """Match this poll round's bot echoes against pending sends.
    Returns (confirmed, unconfirmed) message_id lists. An echo within
    the timeout confirms the send; an entry older than
    DELIVERY_ECHO_TIMEOUT with no echo is reported no_echo in the
    audit log and dropped. Never raises: a failure here must not
    break the poll round. Never resends: an unconfirmed message may
    still have been delivered, so the only action is the audit line.
    Unverified live (report §6 item 3): whether the echoed
    message_id always equals the id the send returned, and whether
    real echo delay commonly exceeds the 120s timeout — both are
    assumptions of this check, not measured facts."""
    now = int(now if now is not None else time.time())
    try:
        with _delivery_pending_lock():
            pending = _load_delivery_pending()
            if not pending:
                return [], []
            confirmed = [mid for mid in pending if mid in echo_ids]
            unconfirmed = [mid for mid, ent in pending.items()
                           if mid not in echo_ids
                           and now - _safe_pending_at(ent)
                           > DELIVERY_ECHO_TIMEOUT]
            if not confirmed and not unconfirmed:
                return [], []
            try:
                for mid in unconfirmed:
                    ent = pending.get(mid)
                    ent = ent if isinstance(ent, dict) else {}
                    _audit_send("delivery", ent.get("to") or "",
                                ent.get("client_id") or "", "no_echo")
                for mid in confirmed + unconfirmed:
                    pending.pop(mid, None)
                _atomic_write(DELIVERY_PENDING_FILE,
                              lambda f: json.dump(pending, f))
            except Exception:
                pass
            return confirmed, unconfirmed
    except Exception:
        return [], []


def _load_send_ledger():
    """key -> {client_id, at, result}. A missing file reads as empty
    (fresh deploy). Anything else unusable raises LedgerCorrupt.

    The corrupt file is deliberately left in place for operator
    inspection — do NOT auto-quarantine-and-continue: quarantining and
    then proceeding would make the very next send see an empty ledger
    again, which is exactly the silent fallback this refuses. Manual
    recovery: inspect the file, then move it away; the ledger rebuilds
    empty, and the old keys' dedupe history is lost with it — the
    accepted cost of a human intervening on a damaged file."""
    try:
        with open(SEND_LEDGER_FILE) as f:
            data = json.load(f)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as e:
        raise LedgerCorrupt(f"send ledger unreadable: {e}")
    if not isinstance(data, dict):
        raise LedgerCorrupt("send ledger is not an object")
    return data


def _record_send_ledger(key, client_id):
    """Backwards-compatible alias: record a successful send under key.
    New code uses _mark_send_ledger_sent; both write the same entry,
    and both propagate a write failure instead of swallowing it."""
    _mark_send_ledger_sent(key, client_id)


def _ledger_entry_is_sent(ent):
    """A fresh 'sent' entry counts as delivered. Entries written before
    the intent upgrade carry no status field but result 'ok': those are
    legacy successes and count the same, so old ledger files stay valid."""
    if not isinstance(ent, dict) or not ent:
        return False
    if ent.get("status") == "sent":
        return True
    return ent.get("status") is None and ent.get("result") == "ok"


def _ledger_entry_is_unknown(ent):
    """Third ledger state (round 4, H-06): 'unknown' means a send was
    attempted but its delivery was never confirmed — e.g. an intent
    that outlived its 7-day TTL, or a network failure after the API
    call may or may not have delivered. Unknown is NOT sent: a retry
    still goes out, but reuses the original client_id so the
    server-side dedupe (if it holds) still covers it."""
    return isinstance(ent, dict) and ent.get("status") == "unknown"


def _ledger_entry_is_fresh(ent):
    """Freshness is judged by entry kind: a confirmed 'sent' entry
    stays valid 30 days, an unconfirmed 'intent' 7 days (a task that
    resumes after a long delay must still reuse its client_id, and a
    late retry of the same key must still see the send). An 'unknown'
    entry stays valid 30 days, aligned with 'sent' (H-06)."""
    if not isinstance(ent, dict):
        return False
    try:
        age = int(time.time()) - int(ent.get("at", 0))
    except (TypeError, ValueError):
        return False
    if _ledger_entry_is_sent(ent):
        return age < SEND_LEDGER_SENT_TTL
    if _ledger_entry_is_unknown(ent):
        return age < SEND_LEDGER_UNKNOWN_TTL
    return age < SEND_LEDGER_INTENT_TTL


def _check_send_ledger(key):
    """Return the recorded entry for key if it is a fresh success, else None.
    Propagates LedgerCorrupt: no current caller uses this (sends go
    through _resolve_send_intent), but a corrupt ledger must never be
    reported as 'not sent' from any entry point."""
    if not key:
        return None
    ent = _load_send_ledger().get(key)
    if not _ledger_entry_is_sent(ent) or not _ledger_entry_is_fresh(ent):
        return None
    return ent


def _write_send_ledger(book):
    """Atomic + durable ledger write (tmp + fsync + replace + dir
    fsync, via _atomic_write). Raises on failure, on purpose: a ledger
    write is a correctness gate, not a best-effort log — callers must
    not treat a failed write as success (a lost intent means a later
    retry gets a fresh client_id and the server dedupe can no longer
    cover it)."""
    _atomic_write(SEND_LEDGER_FILE, lambda f: json.dump(book, f))


def _prune_send_ledger(book, now, keep_unconfirmed=False):
    # now is kept for call-site clarity; freshness itself is judged
    # against the current clock (a few seconds of skew is immaterial
    # next to a 7/30-day TTL). Non-dict entries are dropped as malformed.
    # keep_unconfirmed (round 4, M-09): the default prune drops stale
    # intents, but a prune run inside one key's send must NOT delete
    # other keys' still-retryable intents/unknowns — those are the
    # entries whose client_id a later retry must reuse. Resolve/mark
    # therefore prune only expired sent entries (and malformed ones);
    # the plain call keeps the old behaviour for explicit cleanup.
    if keep_unconfirmed:
        # Keep every intent (its client_id is still retryable) and
        # every fresh entry; drop only expired sent/unknown entries
        # and malformed ones.
        return {k: v for k, v in book.items()
                if isinstance(v, dict)
                and (v.get("status") == "intent"
                     or _ledger_entry_is_fresh(v))}
    return {k: v for k, v in book.items()
            if isinstance(v, dict) and _ledger_entry_is_fresh(v)}


class SendKeyBindingMismatch(Exception):
    """A key was reused with a different recipient, kind or text than
    the intent recorded under it (round 4, M-10). Fail-closed: the
    caller refuses instead of silently reusing the first send's
    client_id for different content."""


def _send_text_hash(text):
    """Short stable fingerprint of a send's text for the ledger
    binding (M-10). Only the hash is stored — never the text."""
    import hashlib
    return hashlib.sha256((text or "").encode("utf-8")).hexdigest()


def _note_ledger_corrupt():
    """Set the ledger-corrupt status bit (round 4, M-13): health and
    keyed sends call this when the ledger cannot be loaded, so the
    hook/keeper alert chain has a file to watch. Best-effort."""
    try:
        _atomic_write(LEDGER_CORRUPT_STATE_FILE,
                      lambda f: json.dump(
                          {"since": int(time.time()),
                           "file": SEND_LEDGER_FILE}, f))
    except Exception:
        pass


def _clear_ledger_corrupt():
    """Clear the ledger-corrupt status bit once the ledger loads
    cleanly again (round 4, M-13). Best-effort."""
    try:
        os.remove(LEDGER_CORRUPT_STATE_FILE)
    except OSError:
        pass


def _load_app_error_streak():
    """Consecutive app_error count from the streak file. Fail-open
    like _load_delivery_pending: a damaged file reads as 0 instead of
    aborting a send — a lost count only delays the alert."""
    try:
        with open(SEND_APP_ERROR_STREAK_FILE) as f:
            data = json.load(f)
        n = int(data.get("consecutive", 0)) if isinstance(data, dict) else 0
        return max(0, n)
    except (FileNotFoundError, ValueError, OSError, TypeError):
        return 0


def _note_downlink_dead(consecutive):
    """Set the downlink-dead alert marker (issue #23): the hook's
    alert chain watches this file, same shape as
    _note_ledger_corrupt. Only written when the marker does not
    already exist, so `since` stays the first time the threshold
    was reached. Best-effort."""
    try:
        if not os.path.exists(DOWNLINK_DEAD_STATE_FILE):
            _atomic_write(DOWNLINK_DEAD_STATE_FILE,
                          lambda f: json.dump(
                              {"since": int(time.time()),
                               "consecutive": consecutive}, f))
    except Exception:
        pass


def _clear_downlink_dead():
    """Clear the downlink-dead alert marker once a send succeeds
    again (issue #23). Best-effort."""
    try:
        os.remove(DOWNLINK_DEAD_STATE_FILE)
    except OSError:
        pass


def _note_send_outcome(result):
    """Track consecutive app_error audit rows across send invocations
    (issue #23: two reporters hit ret=0 silent drops and the bridge
    only logged one app_error row per failed send, so the owner never
    learned the downlink was dead). Counts audit rows, not logical
    sends: a proactive send that fails twice (attempt 1 + tokenless
    attempt 2) counts twice. Only app_error increments and ok resets;
    every other result (refused, ledger_error, exception,
    token_expired, ...) leaves the streak alone. At the threshold the
    downlink-dead marker is set once; further failures do not
    re-write it, and the next ok clears both the streak and the
    marker, so the alert can fire again on a fresh streak.
    Best-effort and never raises: a tracking failure must not change
    the outcome of the send itself."""
    if result not in ("app_error", "ok"):
        return
    try:
        if result == "ok":
            if os.path.exists(SEND_APP_ERROR_STREAK_FILE):
                os.remove(SEND_APP_ERROR_STREAK_FILE)
            _clear_downlink_dead()
            return
        streak = _load_app_error_streak() + 1
        _atomic_write(SEND_APP_ERROR_STREAK_FILE,
                      lambda f: json.dump({"consecutive": streak}, f))
        if streak >= SEND_APP_ERROR_ALERT_THRESHOLD:
            _note_downlink_dead(streak)
    except Exception:
        pass


_ledger_lock_state = threading.local()


@contextlib.contextmanager
def _send_ledger_lock():
    """Inter-process lock for the SHORT ledger critical sections only
    (round 4, M-07): check → intent write, and check → mark sent.
    Network I/O and media upload deliberately run OUTSIDE this lock —
    the old shape held it across the whole send (up to ~85s for text,
    longer for media), serializing every keyed send behind one slow
    call with no acquire timeout. Re-entrant within one thread (the
    helpers share it); across processes/threads fcntl serializes the
    short sections. The wait is bounded via _flock_with_timeout
    (LOCK_ACQUIRE_TIMEOUT): a waiter that cannot get the lock in time
    raises instead of waiting forever.

    Fail-closed, with one platform exception: where fcntl is
    unavailable (non-POSIX platforms) the lock is a no-op and only the
    intent/client_id reuse still applies — documented, not silent, and
    the only case that degrades. Where fcntl IS available but opening
    the lock file or flock fails, this raises instead of proceeding
    unlocked: an unlocked keyed send could race another process into
    the same 'not sent yet' decision the lock exists to prevent."""
    state = _ledger_lock_state
    if getattr(state, "depth", 0) > 0:
        state.depth += 1
        try:
            yield
        finally:
            state.depth -= 1
        return
    fd = None
    if fcntl is not None:
        try:
            fd = os.open(SEND_LEDGER_LOCK_FILE,
                         os.O_CREAT | os.O_RDWR, 0o600)
            if not _flock_with_timeout(fd):
                raise TimeoutError(
                    f"send ledger lock not acquired in "
                    f"{LOCK_ACQUIRE_TIMEOUT}s")
        except Exception:
            if fd is not None:
                os.close(fd)
            raise
    state.depth = 1
    try:
        yield
    finally:
        state.depth = 0
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


# Per-key in-process locks (round 4, M-07): same-key sends in one
# process must still serialize end-to-end (the second finds the sent
# entry instead of calling the API again), while different keys run
# in parallel and no global flock is held across network I/O.
# Cross-process same-key races are covered by the intent/client_id
# reuse in _resolve_send_intent plus the server-side client_id
# dedupe. RLock: a same-thread re-entry cannot deadlock the process
# (no caller nests keyed sends today; the lock only guards against
# a future one hanging the worker).
_inflight_send_locks = {}
_inflight_send_locks_guard = threading.Lock()


def _inflight_lock_for_key(key):
    with _inflight_send_locks_guard:
        lock = _inflight_send_locks.get(key)
        if lock is None:
            lock = threading.RLock()
            _inflight_send_locks[key] = lock
        return lock


def _keyed_send_locked(func):
    """Decorator: a call carrying a --key runs serialized per-key
    in-process; keyless sends are untouched (no lock, no behaviour
    change). The key is the function's `key` argument, positional or
    keyword.

    Two layers, deliberately split (round 4, M-07):
    (1) a short flock probe at entry — if the ledger lock file
    cannot be acquired at all, the send aborts with LOCK_ERROR
    before any ledger read or API call, exactly as before;
    (2) a per-key threading lock across the whole call — this is
    what keeps two threads on the SAME key from both calling the
    API, while different keys proceed in parallel and no flock is
    held across network I/O. The flock's real work moved inside
    _resolve_send_intent / _mark_send_ledger_sent, which each hold
    it only for their short read-modify-write.
    Unverified (report §6 item 4): whether the worker/hook side
    wraps these send CLIs in an outer timeout — if it does, a
    same-key waiter stuck behind a slow send could be killed from
    outside with no clean error; that is a caller-side question,
    not something this decorator can see.
    (Only the acquire step is converted; exceptions from the send
    itself are the function's own to report.)"""
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        try:
            bound = inspect.signature(func).bind_partial(*args, **kwargs)
            key = bound.arguments.get("key")
        except Exception:
            key = kwargs.get("key")
        if not key:
            return func(*args, **kwargs)
        direction = {"cmd_send": "send", "cmd_proactive": "proactive",
                     "cmd_send_media": "media",
                     "cmd_proactive_media": "media"}.get(
                         func.__name__, "send")
        to_user_id = args[0] if args else None
        try:
            with _send_ledger_lock():
                pass
        except Exception as e:
            _audit_send(direction, to_user_id, None, "lock_error",
                        error=type(e).__name__)
            print(f"LOCK_ERROR:{e}")
            return 1
        with _inflight_lock_for_key(key):
            return func(*args, **kwargs)
    return wrapper


def _send_with_network_retry(thunk, direction, to_user_id, client_id):
    """Shared 'network exception → retry once, same client_id' helper
    (round 4, L-31 / M-11) for the four send commands. thunk() is one
    sendmessage attempt; on exception it is audited (attempt 1), we
    sleep 5s, and it runs once more. Returns the response dict.
    Raises the second exception after auditing it (attempt 2).
    Application failures are NOT retried here — only transport
    exceptions reach this helper; callers classify the response."""
    for attempt in (1, 2):
        try:
            return thunk()
        except Exception as e:
            _audit_send(direction, to_user_id, client_id, "exception",
                        error=type(e).__name__, attempt=attempt)
            if attempt == 1:
                time.sleep(5)
                continue
            raise


def _resolve_send_intent(key, to=None, kind=None, text_hash=None):
    """Return (client_id, already_sent). Holds the ledger lock only
    for this short read-modify-write (round 4, M-07).

    First call for a key persists an intent {client_id, at, status,
    to, kind, text_hash} BEFORE any API call; a later call with the
    same key reuses that client_id. Only a confirmed success flips
    the entry to 'sent'. Application failures and exceptions leave
    the intent in place, so a retry reuses the same client_id — and
    the server dedupes by client_id (verified live 2026-10-23; the
    dedupe window/semantics themselves are an assumption that must
    be re-verified live periodically — see H-06: mock tests cannot
    prove the server dedupes), so a 'sent but unconfirmed' retry
    does not deliver twice.

    Binding (round 4, M-10): an intent records (to, kind, text_hash);
    a reuse carrying a different binding raises
    SendKeyBindingMismatch instead of silently reusing the first
    send's client_id for different content. Entries written before
    the binding upgrade carry no binding fields and are exempt.

    Expiry ladder (H-06 / M-09): a fresh intent reuses its
    client_id; an intent past its 7-day TTL is NOT given a fresh id
    — it flips to 'unknown' (first_sent_at preserved) and reuses the
    original client_id for another 30 days; a fresh 'unknown' reuses
    it too; only an expired 'unknown' or 'sent' entry gets a fresh
    client_id. A non-dict entry carries no client_id to reuse, so it
    is dropped as malformed (audited) and a fresh intent is written,
    never a crash. Pruning inside this call drops only expired sent
    entries — never another key's pending intent (M-09).
    Raises if the intent itself cannot be persisted: the caller must
    abort BEFORE any API call, or the send would go out with a
    client_id no retry could ever reuse."""
    now = int(time.time())
    with _send_ledger_lock():
        book = _load_send_ledger()
        if os.path.exists(LEDGER_CORRUPT_STATE_FILE):
            _clear_ledger_corrupt()
        ent = book.get(key)
        if ent is not None and not isinstance(ent, dict):
            _audit_send("ledger", "", None, "ledger_entry_malformed",
                        error="non_dict_entry")
            ent = None
        if isinstance(ent, dict) and ent.get("client_id"):
            stored_to = ent.get("to")
            stored_kind = ent.get("kind")
            stored_hash = ent.get("text_hash")
            if ((stored_to is not None and to is not None
                 and stored_to != to)
                    or (stored_kind is not None and kind is not None
                        and stored_kind != kind)
                    or (stored_hash is not None and text_hash is not None
                        and stored_hash != text_hash)):
                _audit_send("ledger", to or stored_to or "", None,
                            "key_binding_mismatch",
                            error=f"key_reused_with_different_binding")
                raise SendKeyBindingMismatch(
                    f"key already bound to a different recipient/kind/text")
            if _ledger_entry_is_sent(ent):
                if _ledger_entry_is_fresh(ent):
                    return ent.get("client_id"), True
                # Expired sent: fall through to a fresh client_id.
            elif _ledger_entry_is_unknown(ent):
                if _ledger_entry_is_fresh(ent):
                    return ent["client_id"], False
                # Expired unknown: fall through to a fresh client_id.
            elif ent.get("status") == "intent":
                if _ledger_entry_is_fresh(ent):
                    return ent["client_id"], False
                # Expired intent: reuse the original client_id, flip
                # to 'unknown' so the next 30 days still dedupe on it.
                book[key] = dict(ent)
                book[key].update(
                    {"status": "unknown", "at": now,
                     "first_sent_at": ent.get("at", now),
                     "last_result": "intent_expired"})
                _write_send_ledger(book)
                _audit_send("ledger", to or ent.get("to") or "",
                            ent["client_id"], "intent_expired_reuse")
                return ent["client_id"], False
            else:
                # Unrecognised status value (not sent/intent/unknown,
                # not a legacy result-ok entry): treat like an
                # expired intent — keep the client_id, mark unknown.
                book[key] = dict(ent)
                book[key].update(
                    {"status": "unknown", "at": now,
                     "first_sent_at": ent.get("at", now),
                     "last_result": "unknown_status"})
                _write_send_ledger(book)
                _audit_send("ledger", to or ent.get("to") or "",
                            ent["client_id"], "unknown_status_reuse")
                return ent["client_id"], False
        client_id = f"muse-wechat-{secrets.token_hex(16)}"
        book = _prune_send_ledger(book, now, keep_unconfirmed=True)
        entry = {"client_id": client_id, "at": now, "status": "intent"}
        if to is not None:
            entry["to"] = to
        if kind is not None:
            entry["kind"] = kind
        if text_hash is not None:
            entry["text_hash"] = text_hash
        book[key] = entry
        _write_send_ledger(book)
        return client_id, False


def _mark_send_ledger_sent(key, client_id, to=None, kind=None,
                           text_hash=None):
    """Flip a key's intent to 'sent' after a confirmed success.
    Holds the ledger lock only for this short read-modify-write
    (round 4, M-07). The entry's binding (to/kind/text_hash) is
    preserved from the intent when present, so a later reuse is
    checked against what was actually sent.
    Raises on write failure, and also on a corrupt ledger load (the
    load happens here too, so a damaged file surfaces through the
    same caller path): either way the caller reports LEDGER_WRITE_FAILED,
    not success, per the unconfirmed-send semantics below.
    Raises on write failure: the caller must NOT report success then,
    because the ledger still says 'intent'. The caller reports the
    send as unconfirmed (nonzero exit, no SEND_OK), so its driver does
    not commit the batch and a later retry reuses the same client_id —
    and the server's client_id dedupe then covers the resend, so the
    user still receives exactly one message. A silent success here
    would be worse than a loud retry: the next invocation would send
    again believing nothing was recorded, and only the dedupe would
    (usually) save it."""
    now = int(time.time())
    with _send_ledger_lock():
        raw_book = _load_send_ledger()
        if os.path.exists(LEDGER_CORRUPT_STATE_FILE):
            _clear_ledger_corrupt()
        book = _prune_send_ledger(raw_book, now,
                                  keep_unconfirmed=True)
        ent = book.get(key)
        entry = {"client_id": client_id, "at": now,
                 "status": "sent", "result": "ok"}
        if isinstance(ent, dict):
            for field in ("to", "kind", "text_hash"):
                if ent.get(field) is not None:
                    entry[field] = ent[field]
        if to is not None and "to" not in entry:
            entry["to"] = to
        if kind is not None and "kind" not in entry:
            entry["kind"] = kind
        if text_hash is not None and "text_hash" not in entry:
            entry["text_hash"] = text_hash
        book[key] = entry
        _write_send_ledger(book)


def _classify_send_response(data, require_message_id=False):
    """Shared send/proactive outcome rule: 'ok' | 'token_expired' | 'app_error'.
    code -14 is always token expiry; code != 0 is an application failure.
    When require_message_id is set (media sends), a code-0 response with
    no message_id is also an application failure, not a success.
    Contract note (S5, decided 2026-11-23, issue #8): text sends now
    also require message_id, like media sends. A code-0 reply without
    one is a silent drop — the server accepted nothing — and must
    surface as an application failure instead of being recorded as
    sent. The standing contract is that the server always returns
    message_id for a successful send.
    Non-dict responses (round 4, M-06): a legal JSON value that is
    not an object has no code/message_id to classify — treat it as
    an application failure, never crash the caller."""
    if not isinstance(data, dict):
        return "app_error"
    code = data.get("code", 0)
    if code == -14:
        return "token_expired"
    if code != 0:
        return "app_error"
    if require_message_id and not data.get("message_id"):
        return "app_error"
    return "ok"


def _proactive_needs_tokenless_retry(data, require_message_id=False):
    """proactive's retry-without-token trigger (round 4, H-07/M-11):
    a ret == -2 / 'prepare failed' response even when code == 0 (the
    stale-context_token signature), or a code-0 response with no
    message_id (a silent drop the tokenless retry may rescue).
    Two refusals: (a) a response that already carries a message_id
    is treated as delivered — retrying tokenless would risk a second
    bubble for a message the server may already have (H-07; whether
    ret=-2 + message_id really means 'delivered' is still
    unverified live — see the callers); (b) a non-zero code is a
    permanent application error (bad recipient, etc.) and a tokenless
    retry cannot fix it, so it does not retry."""
    if isinstance(data, dict) and data.get("message_id"):
        return False
    outcome = _classify_send_response(data, require_message_id)
    if outcome == "ok":
        if not isinstance(data, dict):
            return False
        if data.get("ret") == -2:
            return True
        return "prepare failed" in str(data.get("errmsg", ""))
    if outcome == "app_error":
        # Only a code-0 app error (silent drop / missing message_id)
        # is worth a tokenless retry; a non-zero code is permanent.
        # A non-dict response cannot prove permanence either, so it
        # retries too — only a dict with a non-zero code refuses.
        return (not isinstance(data, dict)
                or data.get("code", 0) == 0)
    return True  # token_expired: callers report it before retrying,
    # so this is unreachable in practice; kept True so the predicate
    # still reads as 'any non-ok outcome needs attention'.


def _validate_send_text(text):
    """发送正文守卫：空正文、或以 -- 开头的正文一律拒绝。
    2026-10-27 00:11 事故：worker 的 send 命令丢了正文占位符 '-'，
    '--key' 滑进正文位置被原样发出。桥此前对正文无任何校验，
    于是标志被当成消息发给了用户。本守卫让这类传错只报错、不发出。
    返回 None 表示通过，否则返回错误码。"""
    if text is None or text.strip() == "":
        return "SEND_TEXT_EMPTY"
    if text.strip().startswith("--"):
        return "SEND_TEXT_LOOKS_LIKE_FLAG"
    return None


@_keyed_send_locked
def cmd_proactive(to_user_id, text, key=None):
    """主动推送：先用缓存的 context_token，失败则去掉 token 重试一次。
    Trust boundary (review 2026-12-15, round 4, L-02): this command
    does NOT check whether to_user_id is an owner. No recipient
    authorization exists here by design — the local CLI caller IS
    the trusted party (whoever can run this already holds the shell
    and session.json). Do not expose these send commands to a
    non-local caller and then assume an owner check protects them;
    if that ever changes, add the check here first."""
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    if text == "-":
        text = sys.stdin.read()
    _text_err = _validate_send_text(text)
    if _text_err:
        # 拒绝在任何 API 调用之前：不落账本意图、不发消息，只记审计。
        _audit_send("proactive", to_user_id, None, "refused", error=_text_err)
        print(f"{_text_err}: refusing to send empty or flag-like text")
        return 1
    if key:
        try:
            client_id, already_sent = _resolve_send_intent(
                key, to=to_user_id, kind="proactive",
                text_hash=_send_text_hash(text))
        except LedgerCorrupt as e:
            # Ledger unusable: fail closed BEFORE any API call.
            # Falling back to an empty ledger here would forget
            # recorded successes and let a retry resend under a
            # fresh client_id the server cannot dedupe against.
            _audit_send("proactive", to_user_id, None, "ledger_error",
                        error=type(e).__name__)
            _note_ledger_corrupt()
            print(f"LEDGER_CORRUPT:{e}")
            return 1
        except SendKeyBindingMismatch as e:
            _audit_send("proactive", to_user_id, None, "refused",
                        error="key_binding_mismatch")
            print(f"KEY_BINDING_MISMATCH:{e}")
            return 1
        except Exception as e:
            # Intent not persisted: abort BEFORE any API call. Sending
            # now would use a client_id no retry could reuse.
            _audit_send("proactive", to_user_id, None, "ledger_error",
                        error=type(e).__name__)
            print(f"LEDGER_ERROR:{e}")
            return 1
        if already_sent:
            print("SEND_ALREADY_SENT")
            return 0
    else:
        client_id = f"muse-wechat-{secrets.token_hex(16)}"
    contacts = load_contacts()
    ctx = (contacts.get(to_user_id) or {}).get("context_token")
    if not ctx:
        print("NO_CONTEXT_TOKEN")
        return 1
    try:
        t0 = time.time()
        data = _send_with_network_retry(
            lambda: _send_raw(to_user_id, ctx, text, token,
                              client_id=client_id),
            "proactive", to_user_id, client_id)
    except Exception as e:
        print(f"SEND_ERROR:{e}")
        return 1
    outcome = _classify_send_response(data, require_message_id=True)
    retry = _proactive_needs_tokenless_retry(data, require_message_id=True)
    _audit_send("proactive", to_user_id, client_id,
                "token_expired" if outcome == "token_expired"
                else ("app_error" if retry or outcome != "ok" else "ok"),
                elapsed_ms=int((time.time() - t0) * 1000), attempt=1)
    if outcome == "token_expired":
        return _report_token_status()
    if retry:
        # context_token 可能过期，去掉 token 重试一次. H-07: a first
        # response carrying a message_id never reaches here — the
        # predicate returns False for it, so it is treated as
        # delivered below instead of being retried blindly.
        print(f"RETRY_WITHOUT_TOKEN:{str(data.get('errmsg', '') if isinstance(data, dict) else '')[:80]}", flush=True)
        try:
            t0 = time.time()
            data = _send_raw(to_user_id, None, text, token, client_id=client_id)
        except Exception as e:
            _audit_send("proactive", to_user_id, client_id, "exception",
                        error=type(e).__name__, attempt=2)
            print(f"SEND_ERROR:{e}")
            return 1
        outcome2 = _classify_send_response(data, require_message_id=True)
        _audit_send("proactive", to_user_id, client_id, outcome2,
                    elapsed_ms=int((time.time() - t0) * 1000), attempt=2)
        if outcome2 == "token_expired":
            return _report_token_status()
        if outcome2 != "ok":
            print(f"PROACTIVE_FAILED:{str(data)[:200]}")
            return 1
    elif outcome != "ok":
        # Permanent application error (non-zero code): no tokenless
        # retry can fix it (round 4, M-11).
        print(f"PROACTIVE_FAILED:{str(data)[:200]}")
        return 1
    # The server accepted the message: clear the stale marker now,
    # before the ledger marking — a marking failure must not leave
    # a stale marker behind (round 4, L-07).
    _clear_token_stale()
    if key:
        try:
            _mark_send_ledger_sent(key, client_id)
        except Exception as e:
            # Message may already be delivered, but the ledger cannot
            # confirm it: report unconfirmed, not success. The driver
            # will not commit the batch, and a retry reuses the same
            # client_id, which the server dedupes — one delivery.
            if isinstance(e, LedgerCorrupt):
                _note_ledger_corrupt()
            _audit_send("proactive", to_user_id, client_id, "ledger_error",
                        error=type(e).__name__)
            print(f"LEDGER_WRITE_FAILED:{e}")
            return 1
    if isinstance(data, dict) and data.get("message_id"):
        # Confirmed success: the push is quotable from now on, even
        # before the next poll echoes it back.
        _quote_cache_upsert({str(data["message_id"]): {
            "text": text, "kind": "text", "from": "bot",
            "at": int(time.time())}})
        _record_delivery_pending(str(data["message_id"]), to_user_id,
                                 client_id, "text")
    print("PROACTIVE_OK")
    return 0


@_keyed_send_locked
def cmd_send(to_user_id, context_token, text, key=None):
    """发送回复。网络层失败时用相同 client_id 最多重试一次；应用层明确失败不重试。
    key 不为空时：账本已有该 key 的成功记录直接返回已发送，不再调用 API；
    否则先落意图（含固定 client_id）再发送，成功后标记已发送——重试复用
    同一 client_id，服务端去重兜底，崩溃窗口也不重复投递。
    Trust boundary (review 2026-12-15, round 4, L-02): like
    cmd_proactive, this command does NOT check whether to_user_id is
    an owner. The local CLI caller IS the trusted party (shell +
    session.json); there is no recipient authorization here. Do not
    expose this to a non-local caller and assume otherwise."""
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    if text == "-":
        text = sys.stdin.read()
    _text_err = _validate_send_text(text)
    if _text_err:
        # 拒绝在任何 API 调用之前：不落账本意图、不发消息，只记审计。
        _audit_send("send", to_user_id, None, "refused", error=_text_err)
        print(f"{_text_err}: refusing to send empty or flag-like text")
        return 1
    if key:
        try:
            client_id, already_sent = _resolve_send_intent(
                key, to=to_user_id, kind="text",
                text_hash=_send_text_hash(text))
        except LedgerCorrupt as e:
            # Ledger unusable: fail closed BEFORE any API call.
            # Falling back to an empty ledger here would forget
            # recorded successes and let a retry resend under a
            # fresh client_id the server cannot dedupe against.
            _audit_send("send", to_user_id, None, "ledger_error",
                        error=type(e).__name__)
            _note_ledger_corrupt()
            print(f"LEDGER_CORRUPT:{e}")
            return 1
        except SendKeyBindingMismatch as e:
            _audit_send("send", to_user_id, None, "refused",
                        error="key_binding_mismatch")
            print(f"KEY_BINDING_MISMATCH:{e}")
            return 1
        except Exception as e:
            # Intent not persisted: abort BEFORE any API call. Sending
            # now would use a client_id no retry could reuse.
            _audit_send("send", to_user_id, None, "ledger_error",
                        error=type(e).__name__)
            print(f"LEDGER_ERROR:{e}")
            return 1
        if already_sent:
            print("SEND_ALREADY_SENT")
            return 0
    else:
        client_id = f"muse-wechat-{secrets.token_hex(16)}"
    body = {
        "msg": {
            "from_user_id": "",
            "to_user_id": to_user_id,
            "client_id": client_id,
            "message_type": 2,
            "message_state": 2,
            "item_list": [{"type": 1, "text_item": {"text": text}}],
        },
        "base_info": {"channel_version": CHANNEL_VERSION},
    }
    if context_token:
        # L15: align with _send_raw, which only sends a truthy
        # context_token; a null key used to be sent unconditionally.
        body["msg"]["context_token"] = context_token
    try:
        t0 = time.time()
        data = _send_with_network_retry(
            lambda: api("POST", "ilink/bot/sendmessage", body,
                        token=token, timeout=40),
            "send", to_user_id, client_id)
    except Exception as e:
        print(f"SEND_ERROR:{e}")
        return 1
    outcome = _classify_send_response(data, require_message_id=True)
    # Audit records the outcome verbatim (round 4, L-06): token_expired
    # is its own result, not lumped in with app_error.
    _audit_send("send", to_user_id, client_id, outcome,
                elapsed_ms=int((time.time() - t0) * 1000), attempt=1)
    if outcome == "token_expired":
        return _report_token_status()
    if outcome != "ok":
        print(f"SEND_FAILED:{str(data)[:200]}")
        return 1
    # The server accepted the message: clear the stale marker now,
    # before the ledger marking (round 4, L-07).
    _clear_token_stale()
    if key:
        try:
            _mark_send_ledger_sent(key, client_id)
        except Exception as e:
            # Message may already be delivered, but the ledger cannot
            # confirm it: report unconfirmed, not success.
            # The driver will not commit the batch, and a retry
            # reuses the same client_id, which the server dedupes.
            if isinstance(e, LedgerCorrupt):
                _note_ledger_corrupt()
            _audit_send("send", to_user_id, client_id, "ledger_error",
                        error=type(e).__name__, attempt=1)
            print(f"LEDGER_WRITE_FAILED:{e}")
            return 1
    if isinstance(data, dict) and data.get("message_id"):
        # Confirmed success: the reply is quotable from now on, even
        # before the next poll echoes it back.
        _quote_cache_upsert({str(data["message_id"]): {
            "text": text, "kind": "text", "from": "bot",
            "at": int(time.time())}})
        _record_delivery_pending(str(data["message_id"]), to_user_id,
                                 client_id, "text")
    print("SEND_OK")
    return 0


def _typing_ticket(to_user_id, token, force=False):
    """取（或刷新）某用户的 typing_ticket，缓存在 contacts 里（TTL 9 分钟）。
    The cached read and the merge are each one locked unit; the
    getconfig call between them is deliberately unlocked (a network
    round trip must not hold the contacts lock), and the merge
    re-loads, so a concurrent token refresh is never clobbered."""
    now = int(time.time())
    with _contacts_lock():
        contacts = load_contacts()
        entry = contacts.get(to_user_id) or {}
        if (not force and entry.get("typing_ticket")
                and now - entry.get("typing_ticket_at", 0) < 540):
            return entry["typing_ticket"]
        ctx = entry.get("context_token")
    if not ctx:
        return None
    data = api("POST", "ilink/bot/getconfig",
               {"ilink_user_id": to_user_id, "context_token": ctx,
                "base_info": {"channel_version": CHANNEL_VERSION}},
               token=token, timeout=20)
    ticket = data.get("typing_ticket")
    if ticket:
        _contacts_merge({to_user_id: {"typing_ticket": ticket,
                                      "typing_ticket_at": now}})
    return ticket


def _do_typing(to_user_id, status_word):
    """In-process half of cmd_typing: show/cancel the "typing..."
    indicator (status_word = start | stop). Returns (ok, message);
    cmd_typing is the CLI wrapper (prints the message). Decorative by
    design — a failure must never affect the reply flow (callers
    ignore the result)."""
    status = {"start": 1, "stop": 2}.get(status_word)
    if status is None:
        return False, "TYPING_BAD_STATUS"
    s = load_session()
    token = s.get("bot_token")
    if not token:
        return False, "NO_TOKEN"
    try:
        ticket = _typing_ticket(to_user_id, token)
        if not ticket:
            return False, "NO_TYPING_TICKET"
        data = api("POST", "ilink/bot/sendtyping",
                   {"ilink_user_id": to_user_id, "typing_ticket": ticket,
                    "status": status,
                    "base_info": {"channel_version": CHANNEL_VERSION}},
                   token=token, timeout=20)
        if data.get("ret", 0) != 0:
            # ticket 可能已失效，强制刷新后重试一次；刷新仍无票据时
            # 直接报错，不要发一次必然失败的请求。
            ticket = _typing_ticket(to_user_id, token, force=True)
            if not ticket:
                return False, "NO_TYPING_TICKET"
            data = api("POST", "ilink/bot/sendtyping",
                       {"ilink_user_id": to_user_id, "typing_ticket": ticket,
                        "status": status,
                        "base_info": {"channel_version": CHANNEL_VERSION}},
                       token=token, timeout=20)
            if data.get("ret", 0) != 0:
                return False, f"TYPING_FAILED:{str(data)[:200]}"
    except Exception as e:
        return False, f"TYPING_ERROR:{e}"
    return True, "TYPING_OK"


def cmd_typing(to_user_id, status_word):
    """显示/取消"正在输入"状态：status_word = start | stop。这是装饰性功能，
    失败绝不影响正常回复流程（调用方应忽略失败）。"""
    ok, message = _do_typing(to_user_id, status_word)
    print(message)
    if message == "TYPING_BAD_STATUS":
        return 2
    return 0 if ok else 1


def cmd_warm_typing():
    """Pre-warm cached typing tickets (BACKLOG: typing-ticket warmup).

    A cached typing_ticket lives 9 minutes (540s). When it expires, the
    next inbound message pays one extra getconfig round trip (~0.5s)
    before "typing..." can light. The 2-minute dispatcher with a 300s
    interval runs warm-typing every 6 minutes (360s), so refreshing
    each owner's ticket once it is older than WARM_TYPING_MIN_AGE_SECS
    (2.5 min / 150s) keeps 150 + 360 = 510s < 540s — eliminating the
    3-minute expiry gap while still skipping redundant back-to-back
    calls within 2.5 min. No indicator is shown — only the cache is
    refreshed. Owners without a context_token are skipped; one owner's
    failure never blocks the rest. Prints WARM_TYPING_OK:<refreshed>
    (0 when everything was already fresh)."""
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    now = int(time.time())
    refreshed = 0
    for owner in sorted(_owner_ids_lenient()):
        entry = (load_contacts().get(owner) or {})
        if not entry.get("context_token"):
            continue
        age = now - entry.get("typing_ticket_at", 0)
        if entry.get("typing_ticket") and age < WARM_TYPING_MIN_AGE_SECS:
            continue
        try:
            if _typing_ticket(owner, token, force=True):
                refreshed += 1
        except Exception:
            continue
    print(f"WARM_TYPING_OK:{refreshed}")
    return 0


# --- Hybrid poll daemon -----------------------------------------------------
# `ilink.py daemon` is the resident half of the hybrid driver (AGENTS.md
# section 2): it owns long-polling and landing batches, while the hook
# keeps wake/alert/self-check. One long-lived process calls _poll_round /
# _commit_payload / _do_typing in-process, so a round costs no extra
# Python startup (the hook path pays one interpreter start per command).
# The daemon never wakes the worker — it cannot (wake is a hook-runtime
# call); the hook sees the pending file and wakes. It never touches the
# hook's ilink-heartbeat either; it writes its own heartbeat (mtime)
# and a status JSON the hook reads to decide whether to skip polling.
_daemon_stop_requested = False


def _daemon_request_stop(signum, frame):
    """SIGTERM/SIGINT handler: set the stop flag; the loop finishes the
    current round (a half-landed batch is still landed + committed) and
    exits. systemd sends SIGTERM first, so a stop never loses a batch
    that was already fetched — at worst it is re-fetched next start,
    and the send ledger (keyed by message_id) dedupes the reply."""
    global _daemon_stop_requested
    _daemon_stop_requested = True


def _daemon_state_dir(state_dir=None):
    """Hook state dir (same canonical expression as _hook_state_dir),
    with an explicit override for the daemon command / tests."""
    return state_dir or _hook_state_dir()


class _DaemonLockTimeout(Exception):
    """Raised by the SIGALRM handler to break out of a blocking flock."""


def _daemon_acquire_driver_lock(state_dir, timeout=120):
    """Exclusive flock on $STATE_DIR/ilink-driver.lock.
    Returns the open file object (keep alive for the daemon's lifetime)
    or None when another driver holds it. Raises OSError for anything
    else (missing dir, no flock) — the daemon cannot run without the
    shared lock, so that is a fatal startup error, not a silent
    fallback (a data-dir fallback lock would be invisible to the hook).
    Same file the hook tries each round (daemon.py has the identical
    helper for the standalone example driver).

    The hook holds this lock for its whole ~19s round and releases it
    for only 1-2ms between rounds (production hook log: gaps of 1-2ms),
    so a single non-blocking attempt essentially never wins. When the
    lock is held, wait for it with a blocking flock instead: the kernel
    grants a waiting flock the instant the holder releases, so the
    inter-round gap is caught deterministically. The wait is bounded
    by `timeout` seconds (default 120; a hook round holds at most
    ~35s) via SIGALRM, then gives up and returns None. timeout<=0
    keeps the old pure non-blocking behavior. Outside the main thread
    there is no SIGALRM to bound the wait, so it returns None at once.

    flock locks live on the inode, not the path: if anyone deletes
    ilink-driver.lock, the next opener creates a fresh file and locks
    it successfully while the old holder still runs — two drivers
    polling in parallel (fix4 M-16). So after acquiring, the fd's
    inode is compared with the path's; a mismatch means the file was
    replaced under us and the acquire is retried on the new file
    (up to 3 opens). The file is opened in append mode, never
    truncated: truncating would reset the mtime the hook reads as
    the lock-hold start (fix4 H-09). On a successful acquire the
    mtime is re-stamped to now, marking the hold start.
    """
    if fcntl is None:
        raise OSError("fcntl unavailable on this platform")
    path = os.path.join(state_dir, "ilink-driver.lock")

    def _path_matches(f):
        try:
            st_fd = os.fstat(f.fileno())
            st_path = os.stat(path)
        except OSError:
            return False
        return (st_fd.st_dev, st_fd.st_ino) == (st_path.st_dev, st_path.st_ino)

    def _stamp_and_return(f):
        try:
            os.utime(path, None)
        except OSError:
            pass
        return f

    for _open_attempt in range(3):
        f = open(path, "a")
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        except OSError:
            f.close()
            raise
        else:
            if _path_matches(f):
                return _stamp_and_return(f)
            f.close()
            continue  # replaced under us; reopen the new file
        if timeout is None or timeout <= 0:
            f.close()
            return None
        # Held: wait for the holder to release (a hook round). The blocking
        # flock is woken by the kernel on release, so no polling a 1-2ms gap.

        def _alarm(signum, frame):
            raise _DaemonLockTimeout()

        try:
            old_handler = signal.signal(signal.SIGALRM, _alarm)
        except (ValueError, OSError, AttributeError):
            # Not the main thread (unit tests): cannot bound the wait.
            f.close()
            return None
        acquired = False
        try:
            signal.alarm(int(timeout))
            try:
                fcntl.flock(f, fcntl.LOCK_EX)
                acquired = True
            except _DaemonLockTimeout:
                f.close()
                return None
            finally:
                signal.alarm(0)
        finally:
            try:
                signal.signal(signal.SIGALRM, old_handler)
            except (ValueError, OSError, AttributeError):
                pass
        if acquired:
            if _path_matches(f):
                return _stamp_and_return(f)
            # The file we waited on was deleted/recreated while we
            # waited: release it and reopen the live path.
            try:
                fcntl.flock(f, fcntl.LOCK_UN)
            except OSError:
                pass
            f.close()
            continue
    return None


# Fix4 H-09 / M-17: heartbeat and status write failures used to be
# swallowed entirely, so a wedged daemon could not tell the hook it
# was wedged. The counts below are process-local (reset on restart)
# and are logged, never raised.
_DAEMON_HEARTBEAT_FAILURES = 0
_DAEMON_STATUS_FAILURES = 0


def _daemon_touch_heartbeat(state_dir):
    """Refresh the daemon heartbeat (mtime is the signal; the hook
    treats < DAEMON_HEARTBEAT_STALE_SECS as alive). Never raises.
    A write failure is logged and counted (fix4 H-09/M-17): silence
    here used to make a wedged daemon look alive forever."""
    global _DAEMON_HEARTBEAT_FAILURES
    try:
        path = os.path.join(state_dir, DAEMON_HEARTBEAT_NAME)
        with open(path, "a"):
            pass
        os.utime(path, None)
    except OSError as e:
        _DAEMON_HEARTBEAT_FAILURES += 1
        _daemon_log(state_dir,
                    f"HEARTBEAT_WRITE_FAILED:{_DAEMON_HEARTBEAT_FAILURES}:{e}"[:200])


def _daemon_write_status(state_dir, poll, msgs=0, error=""):
    """Atomic status JSON for the hook's alert sync: {"ts", "poll",
    "msgs", "error"}. poll is one of ok / waiting / starting /
    stopped / no_token / token_stale / token_expired / poll_error /
    commit_error / owner_config_error / seen_corrupt / pending_corrupt.
    Never raises; a missing/corrupt status file means
    "daemon starting" to the hook, never a poll failure. A write
    failure is logged and counted (fix4 M-17)."""
    global _DAEMON_STATUS_FAILURES
    try:
        _atomic_write(os.path.join(state_dir, DAEMON_STATUS_NAME),
                      lambda f: json.dump(
                          {"ts": int(time.time()), "poll": poll,
                           "msgs": int(msgs), "error": str(error)[:200]}, f))
    except Exception as e:
        _DAEMON_STATUS_FAILURES += 1
        _daemon_log(state_dir,
                    f"STATUS_WRITE_FAILED:{_DAEMON_STATUS_FAILURES}:{e}"[:200])


def _daemon_log(state_dir, line):
    """One timestamped line into ilink-daemon.log (trimmed to
    DAEMON_LOG_MAX_LINES). Never raises. The log file is created
    0600 (fix4 L-03: the old open(path, "a") left it 0644); the
    trim write-back goes through _atomic_write instead of a bare
    tmp+replace, so concurrent writers cannot tear it (fix4 M-28)."""
    try:
        path = os.path.join(state_dir, DAEMON_LOG_NAME)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            with os.fdopen(fd, "a") as f:
                f.write(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {line}\n")
        except OSError:
            try:
                os.close(fd)
            except OSError:
                pass
            raise
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
        with open(path) as f:
            lines = f.readlines()
        if len(lines) > DAEMON_LOG_MAX_LINES:
            _atomic_write(path,
                          lambda f: f.writelines(lines[-DAEMON_LOG_MAX_LINES:]))
    except OSError:
        pass


def _daemon_queue_count(state_dir):
    """Pending queue size, hook semantics: missing/empty -> 0; a valid
    queue (object + .msgs array) -> its length; a corrupt file is
    quarantined (.corrupt-<epoch>-<pid>) and logged as PENDING_CORRUPT
    — never treated as an empty queue (that would overwrite it and
    lose messages). Returns 0 after quarantining."""
    path = os.path.join(state_dir, "ilink-pending.json")
    try:
        if not os.path.exists(path) or os.path.getsize(path) == 0:
            return 0
        with open(path) as f:
            data = json.load(f)
        if not isinstance(data, dict) or not isinstance(data.get("msgs"), list):
            raise ValueError("not an object with a .msgs array")
        return len(data["msgs"])
    except FileNotFoundError:
        return 0
    except Exception:
        iso = f"{path}.corrupt-{int(time.time())}-{os.getpid()}"
        try:
            os.replace(path, iso)
        except OSError:
            pass
        _daemon_log(state_dir,
                    f"PENDING_CORRUPT: {path} unparseable, quarantined as {iso}")
        # Fix4 M-22: a quarantined batch is a silently lost batch
        # unless someone is told — its cursor was already committed
        # when it landed, so it will never be re-fetched. Write a
        # dedicated status (the hook's alert sync wakes on it, once
        # an hour) instead of letting the next round overwrite the
        # status with "ok"/"waiting".
        _daemon_write_status(
            state_dir, "pending_corrupt",
            error=f"pending queue quarantined as {iso}")
        return 0


def _daemon_recycle_stale_processing(state_dir, now=None):
    """Hybrid-mode crash recovery for ilink-processing.json.

    While the daemon holds the driver lock, ilink-watch.sh refuses to
    recycle a stale processing file (fix4 H-08) so it cannot race
    daemon batch landing. The daemon owns the lock, so it performs the
    same recycle check here: require ctime > STALE_PROCESSING_SECS (10m)
    and mtime >= STALE_PROCESSING_TOUCH_GRACE_SECS (60s, live worker
    touch guard), and never overwrite a non-empty pending queue. Writes
    DAEMON_STUCK_RECYCLED_NAME so the hook (sole writer of
    alert-state.json) can record stuck_since and emit stuck_alert."""
    proc = os.path.join(state_dir, "ilink-processing.json")
    pending = os.path.join(state_dir, "ilink-pending.json")
    if not os.path.exists(proc):
        return False
    if _daemon_queue_count(state_dir) > 0:
        return False
    try:
        st = os.stat(proc)
    except OSError:
        return False
    now_s = time.time() if now is None else float(now)
    if (now_s - st.st_ctime) <= STALE_PROCESSING_SECS:
        return False
    if (now_s - st.st_mtime) < STALE_PROCESSING_TOUCH_GRACE_SECS:
        return False
    if not os.path.exists(pending):
        try:
            os.link(proc, pending)
        except (FileExistsError, FileNotFoundError):
            return False
        except OSError:
            if os.path.exists(pending):
                return False
            try:
                os.replace(proc, pending)
            except OSError:
                return False
        else:
            try:
                os.unlink(proc)
            except FileNotFoundError:
                pass
            except OSError:
                try:
                    os.unlink(pending)
                except OSError:
                    pass
                return False
    else:
        if _daemon_queue_count(state_dir) > 0:
            return False
        try:
            os.replace(proc, pending)
        except OSError:
            return False
    _daemon_log(state_dir, "recovered stale processing file to pending")
    try:
        _atomic_write(
            os.path.join(state_dir, DAEMON_STUCK_RECYCLED_NAME),
            lambda f: f.write(str(max(1, int(now_s) - STALE_PROCESSING_SECS))),
        )
    except OSError:
        pass
    return True


def _daemon_commit_pending_age(state_dir):
    """Age in seconds of the staged commit payload, or None when there
    is no staging file (or its mtime is unreadable)."""
    try:
        return int(time.time()) - int(os.stat(
            os.path.join(state_dir, DAEMON_COMMIT_PENDING_NAME)).st_mtime)
    except OSError:
        return None


def _daemon_write_commit_error(state_dir):
    """Write the commit_error status for a stuck staged commit: the
    cursor has not advanced, so no new messages are being received.
    The precise failure is in the daemon log (COMMIT_FAILED /
    COMMIT_RETRY_FAILED); the status error carries the staging age
    so the hook and health can tell a fresh retry from a stuck one."""
    age = _daemon_commit_pending_age(state_dir)
    if age is None:
        err = ("commit failed; payload kept in "
               "ilink-commit-pending.json")
    else:
        err = (f"commit failed; payload staged {_fmt_age(age)} ago in "
               "ilink-commit-pending.json")
    _daemon_write_status(state_dir, "commit_error", error=err)


def _daemon_commit(state_dir, commit_block):
    """Submit one commit block with the hook's crash safety: the
    payload is atomically staged to ilink-commit-pending.json first,
    then committed in-process, then the staging file is deleted. A
    crash at any step leaves the staging file for the next round's
    flush (daemon) or the hook's takeover flush. Returns True only on
    a confirmed commit."""
    if not commit_block:
        return True
    staging = os.path.join(state_dir, DAEMON_COMMIT_PENDING_NAME)
    try:
        _atomic_write(staging, lambda f: json.dump(commit_block, f))
    except OSError as e:
        _daemon_log(state_dir, f"COMMIT_FAILED: cannot stage commit payload: {e}")
        return False
    ok, message = _commit_payload(commit_block)
    if ok:
        try:
            os.remove(staging)
        except OSError as e:
            # Fix4 L-25: the commit landed but the staging file could
            # not be removed — reporting success would hide the stuck
            # staging file. Return False so the status stays
            # commit_error and the next round retries (idempotent).
            _daemon_log(state_dir,
                        f"COMMIT_FAILED: cannot remove staging {staging}: {e}")
            return False
        return True
    _daemon_log(state_dir,
                f"COMMIT_FAILED: {message}; payload kept in {staging}, retried next round")
    return False


def _daemon_flush_commit_pending(state_dir):
    """Retry the staged commit from a previous round before polling
    (same file the hook flushes on takeover — one shared ledger, so a
    daemon death mid-commit is recovered by the hook and vice versa).
    A corrupt staging file is quarantined and dropped: the cursor
    never advanced, so the next poll re-fetches the batch. Returns
    False only when a live payload still cannot commit (skip polling
    this round, or a new batch would overlap the uncommitted one)."""
    staging = os.path.join(state_dir, DAEMON_COMMIT_PENDING_NAME)
    if not os.path.exists(staging):
        return True
    try:
        with open(staging) as f:
            payload = json.load(f)
        if not isinstance(payload, dict):
            raise ValueError("not an object")
    except Exception:
        iso = f"{staging}.corrupt-{int(time.time())}"
        try:
            os.replace(staging, iso)
        except OSError:
            pass
        _daemon_log(state_dir,
                    f"COMMIT_PENDING_CORRUPT: {staging} unparseable, quarantined as {iso}; its batch will be re-fetched")
        return True
    ok, message = _commit_payload(payload)
    if ok:
        try:
            os.remove(staging)
        except OSError:
            pass
        _daemon_log(state_dir, "retried pending commit OK")
        return True
    _daemon_log(state_dir,
                f"COMMIT_RETRY_FAILED: {staging} still uncommitted ({message}), poll skipped this round")
    return False


def _daemon_load_owner_id():
    """Primary owner id (owner.json's owner_id); "" when unbound."""
    try:
        with open(_owner_path()) as f:
            return json.load(f).get("owner_id") or ""
    except Exception:
        return ""


def _daemon_land_batch(state_dir, payload):
    """Land one poll batch to ilink-pending.json (atomic replace) and
    light typing for the owner sender — the same two steps the hook
    does on arrival. The cursor is committed by the caller afterwards
    (_daemon_commit); a crash between landing and committing re-fetches
    the batch next round, and the send ledger (keyed by message_id)
    dedupes the reply, exactly like the hook's crash window.

    Fix4 H-08: before landing, re-check pending — the hook may have
    recycled a stale processing batch into pending while this round
    was polling (up to 40s). Landing unconditionally would overwrite
    the recycled batch; skipping the landing (and the commit) lets
    the next round re-fetch this batch instead, so nothing is lost.
    Returns False when the landing was skipped, True when landed."""
    msgs = payload["msgs"]
    pending = os.path.join(state_dir, "ilink-pending.json")
    if _daemon_queue_count(state_dir) > 0:
        _daemon_log(state_dir,
                    "LAND_SKIPPED: pending non-empty at land time, "
                    "batch not landed and cursor not committed")
        return False
    _daemon_touch_heartbeat(state_dir)  # fix4 L-10: touch before the
    # typing round trip below (getconfig + sendtyping can take 60s+),
    # so a slow typing cannot push the heartbeat past the hook's
    # 60s stale threshold and trip a spurious daemon_stale alert.
    _atomic_write(pending, lambda f: json.dump({"msgs": msgs}, f, ensure_ascii=False))
    _daemon_log(state_dir, f"received {len(msgs)} message(s)")
    owner = _daemon_load_owner_id()
    sender = (msgs[0] or {}).get("from_user_id") if msgs else ""
    if owner and sender and str(sender) == str(owner):
        _do_typing(str(sender), "start")  # best-effort; ignore the result
    return True


def _daemon_fetch_media(state_dir):
    """Fetch media for the landed batch, in-process, with the heartbeat
    refreshed during downloads (between attempts and every ~10s of a
    long read) so a slow download does not look like a wedged daemon
    to the hook (its stale threshold is 60s; a single blocked read can
    still hold up to the 60s socket timeout, so one very slow item may
    still trip one hourly-capped daemon_stale alert — informational
    only, the hook never takes over polling for it).
    Best-effort: a fetch failure never fails the round; the entries
    keep their explicit pending/retry_wait/failed status for the worker.
    Fix4 M-18: both batch files are processed, not just the one
    _resolve_fetch_batch returns first — a retry_wait entry in a
    claimed (processing) batch used to wait forever for a new message
    to arrive, because the pending-wait branch only ever fetched the
    pending file. Fix4 L-09: the stop flag is checked between files
    and attempts, and inside _fetch_media_file before each item."""
    for name in ("ilink-pending.json", "ilink-processing.json"):
        if _daemon_stop_requested:
            return
        path = os.path.join(state_dir, name)
        try:
            if os.path.getsize(path) == 0:
                continue
        except OSError:
            continue
        for _attempt in range(2):
            if _daemon_stop_requested:
                return
            try:
                result = _fetch_media_file(
                    path,
                    heartbeat=lambda: _daemon_touch_heartbeat(state_dir),
                    should_stop=lambda: _daemon_stop_requested)
            except Exception as e:
                _daemon_log(state_dir, f"FETCH_MEDIA_ERROR:{e}"[:200])
                break
            if result != "moved":
                break
            # Claimed mid-run: re-resolve (pending -> processing) and retry.
            path = _resolve_fetch_batch(state_dir)
            if path is None:
                return


def _daemon_sleep(seconds):
    """Interruptible sleep: returns True when the full interval
    elapsed, False when a stop was requested mid-sleep."""
    deadline = time.time() + seconds
    while time.time() < deadline:
        if _daemon_stop_requested:
            return False
        time.sleep(min(0.2, max(0.0, deadline - time.time())))
    return not _daemon_stop_requested


def cmd_daemon(state_dir=None, once=False, lock_timeout=120):
    """Hybrid poll daemon: resident long-poll loop.

    Startup gate is the driver lock ONLY (no hook-heartbeat check):
    in hybrid mode the hook runs every few seconds, so its heartbeat
    is always fresh — the old example-daemon gate ("refuse when the
    hook is alive") would refuse forever. First driver wins via the
    lock; the hook yields polling to a live daemon and takes over
    only when the lock is free (daemon dead). A second daemon exits 2.
    The lock wait is bounded (lock_timeout, default 120s): the hook
    holds the lock for its whole ~19s round with only 1-2ms gaps, so
    the daemon waits on a blocking flock and is granted it by the
    kernel the instant a round ends, instead of polling for the gap.

    Each round: touch the heartbeat + write the status file, wait out
    an unclaimed pending batch (never poll over it — hook semantics),
    flush any staged commit, then one in-process _poll_round. Batches
    are landed to pending, typing is lit, and the cursor is committed
    (two-phase, same order as the hook). The daemon never wakes the
    worker — it cannot (wake is a hook-runtime call); the hook sees
    the pending file and wakes. Token expiry / poll failures are
    reported in the status file for the hook's alert sync; the daemon
    itself only logs and backs off. SIGTERM/SIGINT stop gracefully
    after the current round. --once runs a single round (smoke tests).
    Exit 0 on a clean stop, 2 when another driver holds the lock,
    1 on a fatal startup error."""
    global _daemon_stop_requested
    state_dir = _daemon_state_dir(state_dir)
    try:
        os.makedirs(state_dir, exist_ok=True)
    except OSError as e:
        print(f"DAEMON_ERROR:cannot create state dir {state_dir}: {e}")
        return 1
    lock = None
    _daemon_stop_requested = False  # reset before the retry sleeps below
    for _lock_try in range(DAEMON_LOCK_RETRIES):
        try:
            lock = _daemon_acquire_driver_lock(state_dir, timeout=lock_timeout)
        except OSError as e:
            print(f"DAEMON_LOCK_ERROR:cannot acquire driver lock: {e}")
            return 1
        if lock is not None:
            break
        # Fix4 M-16: a held lock is not an instant exit — a hook round
        # holds it ~19s and a long fetch-media round far longer than
        # one 120s wait, so back off and retry a bounded number of
        # times before giving up (systemd Restart=always is the last
        # resort, not the first). Stop-flag aware.
        if _lock_try + 1 < DAEMON_LOCK_RETRIES:
            delay = DAEMON_LOCK_RETRY_DELAYS[
                min(_lock_try, len(DAEMON_LOCK_RETRY_DELAYS) - 1)]
            print(f"DAEMON_LOCK_HELD:another driver holds "
                  f"{os.path.join(state_dir, 'ilink-driver.lock')}; "
                  f"retrying in {delay}s "
                  f"(attempt {_lock_try + 2}/{DAEMON_LOCK_RETRIES})",
                  flush=True)
            if not _daemon_sleep(delay):
                return 0
    if lock is None:
        print(f"DAEMON_LOCK_HELD:another driver already holds "
              f"{os.path.join(state_dir, 'ilink-driver.lock')}; refusing to start.")
        return 2
    _daemon_stop_requested = False
    old_term = old_int = None
    try:
        old_term = signal.signal(signal.SIGTERM, _daemon_request_stop)
        old_int = signal.signal(signal.SIGINT, _daemon_request_stop)
    except (ValueError, OSError, AttributeError):
        pass  # not the main thread (unit tests): no signal handling
    _daemon_log(state_dir, "DAEMON_START")
    _daemon_touch_heartbeat(state_dir)
    _daemon_write_status(state_dir, "starting")
    print("DAEMON_START: hybrid poll daemon running", flush=True)
    backoff = 1
    try:
        while True:
            if _daemon_stop_requested:
                break
            _daemon_touch_heartbeat(state_dir)
            pending_n = _daemon_queue_count(state_dir)
            if pending_n == 0 and _daemon_recycle_stale_processing(state_dir):
                pending_n = _daemon_queue_count(state_dir)
            if pending_n > 0:
                # A failed commit from the previous round leaves its
                # payload staged while the batch sits unclaimed; the
                # flush only runs once the worker claims it, so the
                # stuck commit must stay visible as commit_error
                # instead of being overwritten by "waiting" every
                # round (review 2026-12-10, round 2).
                if _daemon_commit_pending_age(state_dir) is not None:
                    _daemon_write_commit_error(state_dir)
                else:
                    _daemon_write_status(state_dir, "waiting", msgs=pending_n)
                # A batch landed by an earlier round may still carry
                # pending media (fetch interrupted by a restart):
                # finish it now instead of leaving the worker a
                # half-downloaded batch. No-op when nothing is pending.
                _daemon_fetch_media(state_dir)
                if once:
                    break
                _daemon_sleep(DAEMON_PENDING_WAIT_SECS)
                continue
            if not _daemon_flush_commit_pending(state_dir):
                _daemon_write_commit_error(state_dir)
                if once:
                    break
                _daemon_sleep(DAEMON_PENDING_WAIT_SECS)
                continue
            # Fix4 H-04: round-level guard — an unexpected exception
            # inside _poll_round (disk failure, corrupt helper file)
            # must log, write poll_error, back off and continue the
            # loop, never kill the daemon process.
            try:
                status, payload = _poll_round()
            except Exception as e:
                err = f"{type(e).__name__}: {e}"
                _daemon_write_status(state_dir, "poll_error", error=err)
                _daemon_log(state_dir, f"POLL_ERROR:{err}"[:200])
                if once:
                    break
                _daemon_sleep(backoff)
                backoff = min(backoff * 2, DAEMON_POLL_ERROR_BACKOFF_MAX_SECS)
                continue
            if status == "ok":
                backoff = 1
                msgs = payload["msgs"]
                landed = True
                if msgs:
                    # Fix4 H-08: a skipped landing means the batch was
                    # NOT queued and the cursor must NOT advance — the
                    # next round re-fetches it. Never commit over a
                    # batch that was never landed.
                    landed = _daemon_land_batch(state_dir, payload)
                if not landed:
                    _daemon_write_status(
                        state_dir, "waiting",
                        msgs=_daemon_queue_count(state_dir))
                    if once:
                        break
                    _daemon_sleep(DAEMON_PENDING_WAIT_SECS)
                    continue
                committed = _daemon_commit(state_dir, payload["commit"])
                if msgs:
                    # Media downloads run after landing + commit, never
                    # inside the poll round (review 2026-12-10, P1).
                    _daemon_fetch_media(state_dir)
                if committed:
                    _daemon_write_status(state_dir, "ok", msgs=len(msgs))
                else:
                    # The commit return used to be ignored here: the
                    # status said "ok" while the cursor had not moved
                    # and no new messages were being received.
                    _daemon_write_commit_error(state_dir)
            elif status == "token_stale":
                _daemon_write_status(state_dir, "token_stale")
                _daemon_log(state_dir, "TOKEN_STALE: backoff in progress")
                if once:
                    break
                _daemon_sleep(DAEMON_TOKEN_STALE_SLEEP_SECS)
            elif status in ("token_expired", "no_token"):
                _daemon_write_status(state_dir, status)
                _daemon_log(state_dir, f"{status.upper()}: waiting for re-scan")
                if once:
                    break
                _daemon_sleep(DAEMON_TOKEN_EXPIRED_SLEEP_SECS)
            elif status == "seen_corrupt":
                # Fix4 H-01: corrupt dedupe file — same backoff as a
                # poll error, distinct status so the hook can say
                # "dedupe broken" instead of "connection failed".
                # Nothing is committed this round, so no message is
                # lost; the batch is re-fetched once the file is fixed.
                err = (payload or {}).get("error", "")
                _daemon_write_status(state_dir, "seen_corrupt", error=err)
                _daemon_log(state_dir, f"SEEN_CORRUPT:{err}"[:200])
                if once:
                    break
                _daemon_sleep(backoff)
                backoff = min(backoff * 2, DAEMON_POLL_ERROR_BACKOFF_MAX_SECS)
            elif status == "owner_config_error":
                # Damaged allowlist: same backoff as a poll error, but
                # the status stays distinct so the hook can say "config
                # broken" instead of "connection failed". Nothing is
                # committed this round, so no message is lost.
                err = (payload or {}).get("error", "")
                _daemon_write_status(state_dir, "owner_config_error", error=err)
                _daemon_log(state_dir, f"OWNER_CONFIG_ERROR:{err}"[:200])
                if once:
                    break
                _daemon_sleep(backoff)
                backoff = min(backoff * 2, DAEMON_POLL_ERROR_BACKOFF_MAX_SECS)
            else:  # poll_error
                err = (payload or {}).get("error", "")
                _daemon_write_status(state_dir, "poll_error", error=err)
                _daemon_log(state_dir, f"POLL_ERROR:{err}"[:200])
                if once:
                    break
                _daemon_sleep(backoff)
                backoff = min(backoff * 2, DAEMON_POLL_ERROR_BACKOFF_MAX_SECS)
            if once:
                break
    finally:
        _daemon_log(state_dir, "DAEMON_STOP")
        _daemon_write_status(state_dir, "stopped")
        try:
            lock.close()  # releases the flock
        except Exception:
            pass
        if old_term is not None:
            try:
                signal.signal(signal.SIGTERM, old_term)
            except (ValueError, OSError):
                pass
        if old_int is not None:
            try:
                signal.signal(signal.SIGINT, old_int)
            except (ValueError, OSError):
                pass
    print("DAEMON_STOP", flush=True)
    return 0


def _aes_ecb_encrypt(data: bytes, key: bytes) -> bytes:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    from cryptography.hazmat.primitives.padding import PKCS7
    padder = PKCS7(128).padder()
    padded = padder.update(data) + padder.finalize()
    enc = Cipher(algorithms.AES(key), modes.ECB()).encryptor()
    return enc.update(padded) + enc.finalize()


def _send_item_raw(to_user_id, context_token, item, token, client_id=None):
    """sendmessage 的通用封装：item 是任意 MessageItem（文本/图片/文件）。"""
    if client_id is None:
        client_id = f"muse-wechat-{secrets.token_hex(16)}"
    body = {
        "msg": {
            "from_user_id": "",
            "to_user_id": to_user_id,
            "client_id": client_id,
            "message_type": 2,
            "message_state": 2,
            "item_list": [item],
        },
        "base_info": {"channel_version": CHANNEL_VERSION},
    }
    if context_token:
        body["msg"]["context_token"] = context_token
    return api("POST", "ilink/bot/sendmessage", body, token=token, timeout=40)


def _is_transient_upload_error(e):
    """True when an upload failure is worth one retry with backoff
    (review 2026-12-15, M-35): a timeout / connection error, or an
    HTTP 5xx from the API/CDN. 4xx and application-level rejections
    (no upload_param, no x-encrypted-param) are permanent — retrying
    them only burns quota and re-uploads the same bytes."""
    if isinstance(e, urllib.error.HTTPError):
        return 500 <= e.code < 600
    if isinstance(e, (urllib.error.URLError, TimeoutError,
                      ConnectionError)):
        return True
    return False


_IMAGE_MAGIC = (
    b"\xff\xd8\xff",              # JPEG
    b"\x89PNG\r\n\x1a\n",        # PNG
    b"GIF87a", b"GIF89a",        # GIF
    b"BM",                       # BMP
)


def _looks_like_image(data):
    """Best-effort magic check for send-image (M-35): the server's
    reaction to non-image bytes over send-image is unconfirmed live
    (report section 6 item 11) — refuse locally instead of finding
    out by sending a corrupt picture. Covers JPEG/PNG/GIF/BMP/WebP;
    anything else (e.g. HEIC, whose magic sits inside an ftyp box)
    is rejected too — send those as files, not images."""
    if not data:
        return False
    if data[:4] == b"RIFF" and len(data) >= 12 and data[8:12] == b"WEBP":
        return True
    return any(data.startswith(m) for m in _IMAGE_MAGIC)


def _upload_attempts():
    """Total getuploadurl+CDN attempts per media upload.

    ILINK_UPLOAD_ATTEMPTS overrides the default of 3 (clamped to
    1..5; an unparsable value falls back to the default). The CDN
    intermittently answers HTTP 500 for uploads that succeed on a
    later attempt, so one retry is often not enough; the cap keeps
    a genuinely rejected upload from being hammered."""
    try:
        n = int(os.environ.get("ILINK_UPLOAD_ATTEMPTS", "3"))
    except ValueError:
        return 3
    return max(1, min(5, n))


def _upload_stage_error(stage, e):
    """Re-raise an upload failure with its stage attached.

    Media sending has two distinct failure points — the
    getuploadurl grant and the CDN POST — and they need different
    responses (a grant failure can be a stale context_token; a CDN
    500 is server-side rejection, see issue #20). The bare
    "HTTP Error 500" this used to surface cannot tell them apart,
    so the stage (and the CDN's x-error-code header, when present)
    is folded into the message while keeping the exception type."""
    if isinstance(e, urllib.error.HTTPError):
        xerr = None
        try:
            xerr = e.headers.get("x-error-code") if e.headers else None
        except Exception:
            xerr = None
        detail = f"{stage} HTTP {e.code}"
        if xerr:
            detail += f" x-error-code={xerr}"
        return urllib.error.HTTPError(e.url, e.code, detail, e.headers, None)
    if isinstance(e, urllib.error.URLError):
        return urllib.error.URLError(f"{stage}: {e.reason}")
    return e


def _upload_media(to_user_id, data, media_type, token, context_token=None):
    """把媒体字节加密上传到微信 CDN。返回构造消息 item 所需的字段 dict。
    协议要点（实测）：getuploadurl 的 aeskey 传 hex 字符串；消息里
    CDNMedia.aes_key 用 base64(hex 字符串)；CDN 上传响应头 x-encrypted-param
    即下载参数。getuploadurl 与 sendmessage 一样带每聊天的
    context_token：不带时 grant 可能以 errcode -14 / ret -2 失败
    而文字通道正常（社区实测）；调用方没传时从 contacts 缓存兜底。"""
    import hashlib
    from urllib.parse import quote
    key = os.urandom(16)
    aeskey_hex = key.hex()
    filekey = secrets.token_hex(16)
    ciphertext = _aes_ecb_encrypt(data, key)
    # 注意：getuploadurl 的 media_type 是另一套枚举（1=IMG, 2=VID, 3=FILE, 4=VOICE），
    # 与消息 item 类型（2=IMAGE, 4=FILE）不同，必须映射。
    upload_type = {2: 1, 3: 4, 4: 3, 5: 2}[media_type]
    body = {
        "filekey": filekey,
        "media_type": upload_type,
        "to_user_id": to_user_id,
        "rawsize": len(data),
        "rawfilemd5": hashlib.md5(data).hexdigest(),
        "filesize": len(ciphertext),
        "aeskey": aeskey_hex,
        "no_need_thumb": True,
        "base_info": {"channel_version": CHANNEL_VERSION},
    }
    if not context_token:
        try:
            context_token = (load_contacts().get(to_user_id) or {}).get(
                "context_token")
        except Exception:
            context_token = None
    if context_token:
        body["context_token"] = context_token
    # M-35: retry with backoff on transient upload failures
    # (timeout / connection error / 5xx), ILINK_UPLOAD_ATTEMPTS
    # attempts in total (default 3). The key, filekey and
    # ciphertext are computed once above and reused, so a retry
    # re-uploads the same bytes instead of minting a new orphan
    # upload. Permanent failures raise at once.
    attempts = _upload_attempts()
    last_err = None
    for attempt in range(attempts):
        stage = "getuploadurl"
        try:
            r = api("POST", "ilink/bot/getuploadurl", body, token=token, timeout=20)
            upload_param = r.get("upload_param")
            full_url = r.get("upload_full_url")
            if not upload_param and not full_url:
                raise RuntimeError(f"getuploadurl no upload_param: {str(r)[:200]}")
            if full_url and not _validate_upload_url(full_url):
                # Issue #19: structural validation only (see
                # _validate_upload_url) — the host allowlist used to
                # live here and broke uploads on deployments whose
                # server returns a different CDN host. The rejection
                # records only the host, never the query: the URL
                # carries a signed query string.
                from urllib.parse import urlparse as _urlparse
                _host = (_urlparse(full_url).hostname or "?")
                raise RuntimeError(
                    f"upload_full_url rejected: {_host}")
            # Prefer a server-provided full upload URL when present; fall back
            # to the constructed CDN URL otherwise.
            url = full_url or (
                f"{CDN_BASE_URL}/upload?encrypted_query_param="
                f"{quote(upload_param, safe='')}&filekey={filekey}")
            stage = "cdn_upload"
            req = urllib.request.Request(url, data=ciphertext, method="POST",
                                         headers={"Content-Type": "application/octet-stream"})
            with urllib.request.urlopen(req, timeout=120) as resp:
                download_param = resp.headers.get("x-encrypted-param")
            if not download_param:
                raise RuntimeError("CDN upload: no x-encrypted-param header")
            return {
                "media": {"encrypt_query_param": download_param,
                          "aes_key": base64.b64encode(aeskey_hex.encode("ascii")).decode("ascii"),
                          "encrypt_type": 1},
                "md5": body["rawfilemd5"],
                "rawsize": len(data),
                "cipher_size": len(ciphertext),
            }
        except RuntimeError:
            raise
        except Exception as e:
            if not _is_transient_upload_error(e) or attempt == attempts - 1:
                raise _upload_stage_error(stage, e)
            last_err = e
            time.sleep(2 * (attempt + 1))
    raise last_err  # unreachable: the loop either returns or raises


def _media_item(path, up, media_type, playtime_ms=0):
    if media_type == 2:  # IMAGE
        return {"type": 2, "image_item": {"media": up["media"],
                                          "mid_size": up["cipher_size"]}}
    if media_type == 3:  # VOICE (experimental): audio must be SILK@24kHz
        # NOTE: the iLink channel silently drops outbound voice items —
        # the API returns success but the client never shows them
        # (verified live 2026-10-22; other SDKs document the same).
        # Kept for completeness; send audio as FILE (wav) instead.
        return {"type": 3, "voice_item": {"media": up["media"],
                                          "encode_type": 6,
                                          "bits_per_sample": 16,
                                          "sample_rate": 24000,
                                          "playtime": int(playtime_ms)}}
    if media_type == 5:  # VIDEO (thumb optional: getuploadurl says no_need_thumb)
        return {"type": 5, "video_item": {"media": up["media"],
                                          "video_size": up["cipher_size"]}}
    # FILE
    return {"type": 4, "file_item": {"media": up["media"],
                                     "file_name": os.path.basename(path),
                                     "md5": up["md5"],
                                     "len": str(up["rawsize"])}}


@_keyed_send_locked
def cmd_send_media(to_user_id, context_token, path, media_type, playtime_ms=0, key=None):
    """发送图片/视频/文件（回复模式，需 context_token）。"""
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    if key:
        try:
            client_id, already_sent = _resolve_send_intent(
                key, to=to_user_id, kind="media")
        except LedgerCorrupt as e:
            # Ledger unusable: fail closed BEFORE any API call.
            # Falling back to an empty ledger here would forget
            # recorded successes and let a retry resend under a
            # fresh client_id the server cannot dedupe against.
            _audit_send("media", to_user_id, None, "ledger_error",
                        error=type(e).__name__)
            _note_ledger_corrupt()
            print(f"LEDGER_CORRUPT:{e}")
            return 1
        except SendKeyBindingMismatch as e:
            _audit_send("media", to_user_id, None, "refused",
                        error="key_binding_mismatch")
            print(f"KEY_BINDING_MISMATCH:{e}")
            return 1
        except Exception as e:
            # Intent not persisted: abort BEFORE any read or API call.
            _audit_send("media", to_user_id, None, "ledger_error",
                        error=type(e).__name__)
            print(f"LEDGER_ERROR:{e}")
            return 1
        if already_sent:
            print("SEND_ALREADY_SENT")
            return 0
    try:
        size_before = os.path.getsize(path)
        if size_before > MEDIA_MAX_BYTES:
            print(f"MEDIA_TOO_LARGE:{os.path.basename(path)} exceeds "
                  f"{MEDIA_MAX_BYTES} bytes, refusing to read it fully "
                  f"into memory")
            return 1
    except OSError as e:
        print(f"MEDIA_READ_ERROR:{e}")
        return 1
    try:
        with open(path, "rb") as f:
            data = f.read()
    except Exception as e:
        print(f"MEDIA_READ_ERROR:{e}")
        return 1
    # M-35: the size check above and this read are not atomic — a
    # file that grows mid-read used to slip past the cap. Re-check
    # the bytes actually read (not just the pre-read size) before
    # encrypting/uploading. A shrink mid-read is harmless: the
    # upload body is built from len(data), so it stays consistent.
    if len(data) > MEDIA_MAX_BYTES:
        print(f"MEDIA_TOO_LARGE:{os.path.basename(path)} grew past "
              f"{MEDIA_MAX_BYTES} bytes during read, refusing")
        return 1
    if media_type == 2 and not _looks_like_image(data):
        # M-35: send-image with non-image bytes — refuse locally
        # (magic check; the server's reaction is unconfirmed live).
        print(f"MEDIA_NOT_IMAGE:{os.path.basename(path)} is not a "
              f"recognised image (JPEG/PNG/GIF/BMP/WebP); send it as "
              f"a file instead")
        return 1
    if not key:
        client_id = f"muse-wechat-{secrets.token_hex(16)}"
    # Upload and send are separate try blocks (round 4, M-11): a
    # network failure on the SEND step retries once with the same
    # client_id and the already-uploaded item — the upload is not
    # redone. An upload failure returns at once (no retry of the
    # upload itself).
    try:
        up = _upload_media(to_user_id, data, media_type, token,
                           context_token=context_token)
        item = _media_item(path, up, media_type, playtime_ms)
    except Exception as e:
        _audit_send("media", to_user_id, client_id, "exception",
                    error=type(e).__name__)
        print(f"SEND_ERROR:{e}")
        return 1
    try:
        t0 = time.time()
        data_resp = _send_with_network_retry(
            lambda: _send_item_raw(to_user_id, context_token, item, token,
                                   client_id=client_id),
            "media", to_user_id, client_id)
    except Exception as e:
        print(f"SEND_ERROR:{e}")
        return 1
    outcome = _classify_send_response(data_resp, require_message_id=True)
    _audit_send("media", to_user_id, client_id, outcome,
                elapsed_ms=int((time.time() - t0) * 1000))
    if outcome == "token_expired":
        return _report_token_status()
    if outcome != "ok":
        print(f"SEND_FAILED:{str(data_resp)[:200]}")
        return 1
    # The server accepted the message: clear the stale marker now,
    # before the ledger marking (round 4, L-07).
    _clear_token_stale()
    if key:
        try:
            _mark_send_ledger_sent(key, client_id)
        except Exception as e:
            # Message may already be delivered, but the ledger cannot
            # confirm it: report unconfirmed, not success. The driver
            # will not commit the batch, and a retry reuses the same
            # client_id, which the server dedupes.
            if isinstance(e, LedgerCorrupt):
                _note_ledger_corrupt()
            _audit_send("media", to_user_id, client_id, "ledger_error",
                        error=type(e).__name__)
            print(f"LEDGER_WRITE_FAILED:{e}")
            return 1
    if isinstance(data_resp, dict) and data_resp.get("message_id"):
        # Confirmed success: the media message is quotable from now on.
        _quote_cache_upsert({str(data_resp["message_id"]): {
            "text": os.path.basename(path),
            "kind": ITEM_TYPE_NAMES.get(media_type, "file"),
            "from": "bot", "at": int(time.time()),
            "media_path": path}})
        _record_delivery_pending(str(data_resp["message_id"]), to_user_id,
                                 client_id, "media")
    print("SEND_OK")
    return 0


@_keyed_send_locked
def cmd_proactive_media(to_user_id, path, media_type, playtime_ms=0, key=None):
    """主动推送图片/视频/文件：用缓存的 context_token，失败则去掉 token 重试一次。"""
    s = load_session()
    token = s.get("bot_token")
    if not token:
        print("NO_TOKEN")
        return 1
    if key:
        try:
            client_id, already_sent = _resolve_send_intent(
                key, to=to_user_id, kind="media")
        except LedgerCorrupt as e:
            # Ledger unusable: fail closed BEFORE any API call.
            # Falling back to an empty ledger here would forget
            # recorded successes and let a retry resend under a
            # fresh client_id the server cannot dedupe against.
            _audit_send("media", to_user_id, None, "ledger_error",
                        error=type(e).__name__)
            _note_ledger_corrupt()
            print(f"LEDGER_CORRUPT:{e}")
            return 1
        except SendKeyBindingMismatch as e:
            _audit_send("media", to_user_id, None, "refused",
                        error="key_binding_mismatch")
            print(f"KEY_BINDING_MISMATCH:{e}")
            return 1
        except Exception as e:
            # Intent not persisted: abort BEFORE any read or API call.
            _audit_send("media", to_user_id, None, "ledger_error",
                        error=type(e).__name__)
            print(f"LEDGER_ERROR:{e}")
            return 1
        if already_sent:
            print("SEND_ALREADY_SENT")
            return 0
    contacts = load_contacts()
    ctx = (contacts.get(to_user_id) or {}).get("context_token")
    if not ctx:
        print("NO_CONTEXT_TOKEN")
        return 1
    if not key:
        client_id = f"muse-wechat-{secrets.token_hex(16)}"
    try:
        size_before = os.path.getsize(path)
        if size_before > MEDIA_MAX_BYTES:
            print(f"MEDIA_TOO_LARGE:{os.path.basename(path)} exceeds "
                  f"{MEDIA_MAX_BYTES} bytes, refusing to read it fully "
                  f"into memory")
            return 1
    except OSError as e:
        print(f"MEDIA_READ_ERROR:{e}")
        return 1
    try:
        with open(path, "rb") as f:
            data = f.read()
    except Exception as e:
        print(f"MEDIA_READ_ERROR:{e}")
        return 1
    # M-35: same post-read cap re-check and send-image magic check
    # as cmd_send_media (see there for the rationale).
    if len(data) > MEDIA_MAX_BYTES:
        print(f"MEDIA_TOO_LARGE:{os.path.basename(path)} grew past "
              f"{MEDIA_MAX_BYTES} bytes during read, refusing")
        return 1
    if media_type == 2 and not _looks_like_image(data):
        print(f"MEDIA_NOT_IMAGE:{os.path.basename(path)} is not a "
              f"recognised image (JPEG/PNG/GIF/BMP/WebP); send it as "
              f"a file instead")
        return 1
    # Upload and send are separate try blocks (round 4, M-11): a
    # network failure on the SEND step retries once with the same
    # client_id and the already-uploaded item — the upload is not
    # redone.
    try:
        up = _upload_media(to_user_id, data, media_type, token,
                           context_token=ctx)
        item = _media_item(path, up, media_type, playtime_ms)
    except Exception as e:
        _audit_send("media", to_user_id, client_id, "exception",
                    error=type(e).__name__, attempt=1)
        print(f"SEND_ERROR:{e}")
        return 1
    try:
        t0 = time.time()
        data_resp = _send_with_network_retry(
            lambda: _send_item_raw(to_user_id, ctx, item, token,
                                   client_id=client_id),
            "media", to_user_id, client_id)
    except Exception as e:
        print(f"SEND_ERROR:{e}")
        return 1
    outcome = _classify_send_response(data_resp, require_message_id=True)
    retry = _proactive_needs_tokenless_retry(data_resp,
                                             require_message_id=True)
    _audit_send("media", to_user_id, client_id,
                "token_expired" if outcome == "token_expired"
                else ("app_error" if retry or outcome != "ok" else "ok"),
                elapsed_ms=int((time.time() - t0) * 1000), attempt=1)
    if outcome == "token_expired":
        return _report_token_status()
    if retry:
        # H-07 (via the predicate): a first response carrying a
        # message_id never reaches here — it is treated as delivered.
        try:
            t0 = time.time()
            data_resp = _send_item_raw(to_user_id, None, item, token,
                                       client_id=client_id)
        except Exception as e:
            _audit_send("media", to_user_id, client_id, "exception",
                        error=type(e).__name__, attempt=2)
            print(f"SEND_ERROR:{e}")
            return 1
        outcome = _classify_send_response(data_resp, require_message_id=True)
        _audit_send("media", to_user_id, client_id, outcome,
                    elapsed_ms=int((time.time() - t0) * 1000), attempt=2)
        if outcome == "token_expired":
            return _report_token_status()
        if outcome != "ok":
            print(f"PROACTIVE_FAILED:{str(data_resp)[:200]}")
            return 1
    elif outcome != "ok":
        # Permanent application error (non-zero code): no tokenless
        # retry can fix it (round 4, M-11).
        print(f"PROACTIVE_FAILED:{str(data_resp)[:200]}")
        return 1
    # The server accepted the message: clear the stale marker now,
    # before the ledger marking (round 4, L-07).
    _clear_token_stale()
    if key:
        try:
            _mark_send_ledger_sent(key, client_id)
        except Exception as e:
            # Message may already be delivered, but the ledger cannot
            # confirm it: report unconfirmed, not success. The driver
            # will not commit the batch, and a retry reuses the same
            # client_id, which the server dedupes.
            if isinstance(e, LedgerCorrupt):
                _note_ledger_corrupt()
            _audit_send("media", to_user_id, client_id, "ledger_error",
                        error=type(e).__name__)
            print(f"LEDGER_WRITE_FAILED:{e}")
            return 1
    if isinstance(data_resp, dict) and data_resp.get("message_id"):
        # Confirmed success: the media message is quotable from now on.
        _quote_cache_upsert({str(data_resp["message_id"]): {
            "text": os.path.basename(path),
            "kind": ITEM_TYPE_NAMES.get(media_type, "file"),
            "from": "bot", "at": int(time.time()),
            "media_path": path}})
        _record_delivery_pending(str(data_resp["message_id"]), to_user_id,
                                 client_id, "media")
    print("PROACTIVE_OK")
    return 0


def _fmt_age(seconds):
    seconds = max(0, int(seconds))
    if seconds < 90:
        return f"{seconds}s"
    if seconds < 5400:
        return f"{seconds // 60}m"
    if seconds < 172800:
        return f"{seconds // 3600}h"
    return f"{seconds // 86400}d"


def _queue_count(path):
    """(count, corrupt): a queue file that exists but does not
    parse is corrupt — never report it as empty, or a stuck batch
    looks like a drained queue. Same strict shape rule as the hook
    script's queue_count: top level must be an object and .msgs
    must be an array. A parseable-but-misshapen file (e.g.
    {"msgs": "invalid"}) is corrupt too — counting a string's
    length as a message count used to report phantom backlog.
    Shared by health and stats."""
    try:
        with open(path) as f:
            data = json.load(f)
    except FileNotFoundError:
        return 0, False
    except Exception:
        return 0, True
    if not isinstance(data, dict) or not isinstance(data.get("msgs"), list):
        return 0, True
    return len(data["msgs"]), False


# Shared-context snapshot freshness (design C6): health reports the
# snapshot's version and age, and warns when it has not been refreshed
# for over 12 hours — otherwise a silently dead generator is invisible.
# Missing is only a line, not a warning: a deploy without the snapshot
# generator is a valid state, and the Worker silently skips a missing
# snapshot anyway. A present-but-unreadable header is a warning: the
# file exists, so something is wrong with it.
SNAPSHOT_STALE_SECONDS = 12 * 3600


def _shared_context_snapshot_status(state_dir, now):
    """(line, warning): one health line for the shared-context snapshot
    plus a warning string (or None). Never raises."""
    path = os.path.join(state_dir, "shared-context.md")
    try:
        with open(path) as f:
            # L-16: read the whole file, not just the first 4096
            # bytes — updated_at past the head used to misreport as
            # unreadable. The snapshot is a small summary file, so
            # the cost is negligible.
            header = f.read()
    except FileNotFoundError:
        return ("snapshot: missing (shared-context.md not found)", None)
    except Exception:
        return ("snapshot: unreadable (shared-context.md could not be read)",
                "shared-context snapshot could not be read")
    version = None
    updated_at = None
    for ln in header.splitlines():
        if ln.startswith("version:"):
            version = ln.split(":", 1)[1].strip()
        elif ln.startswith("updated_at:"):
            updated_at = ln.split(":", 1)[1].strip()
    if not updated_at:
        return ("snapshot: unreadable (no updated_at in header)",
                "shared-context snapshot header has no usable updated_at")
    try:
        ts = datetime.fromisoformat(
            updated_at.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return ("snapshot: unreadable (updated_at is not ISO-8601)",
                "shared-context snapshot updated_at is not parseable: "
                f"{updated_at[:40]}")
    age = max(0, now - int(ts))
    ver = f"v{version}" if version else "unversioned"
    line = f"snapshot: {ver}, {_fmt_age(age)} old"
    if age > SNAPSHOT_STALE_SECONDS:
        return (line,
                "shared-context snapshot is stale: last updated "
                f"{_fmt_age(age)} ago (> 12h) — the generator may have stopped")
    return (line, None)


def _poll_log_summary(line):
    """Summarize one poll.log line for health output (L-30): only
    the timestamp and the error-type token, never the raw text —
    poll.log lines can carry message content. A line looks like
    '[2026-12-15 10:00:00] COMMIT_FAILED: ...'. Anything that does
    not match that shape is reported without content at all."""
    m = re.match(r"^\[(.*?)\]\s*([A-Z][A-Z0-9_]*):", line or "")
    if m:
        return f"poll: last error {m.group(2)} at {m.group(1)}"
    return "poll: last error (see poll.log)"


def cmd_health(offline=False):
    """Self-check: auth, live token probe, message queue, last poll error.
    Exit code 0 = healthy, 1 = warnings, 2 = broken.
    NOTE: verdict OK means the local checks passed — it does NOT prove
    the token is still valid. The live probe only runs when a cached
    owner context_token exists; when the probe is skipped for lack of
    one (online run), health warns (exit 1) instead of calling the
    token healthy (review 2026-12-15, round 4, H-03). --offline is
    the operator's explicit request to skip the probe, and stays OK."""
    now = int(time.time())
    lines, warnings, problems = [], [], []
    s = load_session()
    token = s.get("bot_token")
    if not token:
        problems.append("not logged in: no bot_token in session, QR login needed")
    elif s.get("login_at"):
        lines.append(f"auth: logged in (QR scanned {_fmt_age(now - s['login_at'])} ago)")
    else:
        lines.append("auth: logged in (login time unknown)")

    owner = None
    try:
        with open(os.path.join(BRIDGE, "owner.json")) as f:
            owner = json.load(f).get("owner_id")
    except Exception:
        pass

    # Live probe: getconfig for a typing ticket — no side effects, does not
    # touch the message cursor.
    if token and not offline:
        ctx = (load_contacts().get(owner) or {}).get("context_token") if owner else None
        if not ctx:
            lines.append("probe: skipped (no cached owner context_token)")
            warnings.append(
                "live token probe skipped: no cached owner "
                "context_token — health OK does not mean the token is "
                "still valid (log in / wait for an inbound message, "
                "then re-run)")
        else:
            try:
                data = api("POST", "ilink/bot/getconfig",
                           {"ilink_user_id": owner, "context_token": ctx,
                            "base_info": {"channel_version": CHANNEL_VERSION}},
                           token=token, timeout=12)
                if data.get("typing_ticket"):
                    lines.append("probe: token valid (getconfig OK)")
                elif data.get("code") == -14:
                    problems.append("token expired (getconfig code -14), re-scan needed")
                else:
                    warnings.append(f"probe result unclear: {str(data)[:80]}")
            except Exception as e:
                warnings.append(f"probe failed (network?): {type(e).__name__}")
    elif token:
        lines.append("probe: skipped (--offline)")

    # Message queue (hook state dir — same canonical variable and default
    # as the example hook script; ILINK_HOOK_STATE is a legacy alias)
    state_dir = (os.environ.get("ILINK_HOOK_STATE_DIR")
                 or os.environ.get("ILINK_HOOK_STATE")
                 or os.path.expanduser("~/hooks/state"))
    pend = os.path.join(state_dir, "ilink-pending.json")
    proc = os.path.join(state_dir, "ilink-processing.json")

    pend_n, pend_corrupt = _queue_count(pend)
    if pend_corrupt:
        warnings.append(
            f"pending queue is corrupt (unparseable JSON): {pend} — "
            "the hook quarantines it on its next run; inspect it there")
    elif pend_n > 0:
        lines.append(f"queue: {pend_n} message(s) pending")
    else:
        lines.append("queue: nothing pending")
    # M-22 (health side): a quarantined corrupt batch is a LOST batch
    # — its cursor was already committed and its ids already seen, so
    # it will never be re-fetched. The hook wakes pending_corrupt for
    # it, but health must also call it BAD until an operator inspects
    # (or recovers) the .corrupt-* file. Only pending batches count:
    # a quarantined commit-staging file is re-fetchable, not lost.
    try:
        _quarantined = sorted(
            n for n in os.listdir(state_dir)
            if n.startswith("ilink-pending.json.corrupt-"))
    except OSError:
        _quarantined = []
    for _name in _quarantined:
        problems.append(
            f"quarantined corrupt batch awaiting inspection: {_name} — "
            "its messages were already committed and will not be "
            "re-fetched; recover it by hand or delete it once reviewed")
    if os.path.exists(proc):
        claimed_age = now - int(os.stat(proc).st_ctime)  # ctime = claim time
        if claimed_age > 600:
            warnings.append(
                f"processing claimed {_fmt_age(claimed_age)} ago, still not done "
                "(worker may be stuck)")
        else:
            lines.append(f"queue: processing in flight ({_fmt_age(claimed_age)})")
    else:
        lines.append("queue: nothing processing")

    # Daemon heartbeat + status (fix4 M-17): informational lines
    # only. They never add warnings/problems and never change the
    # verdict — health's pass/fail logic is untouched; the hook's
    # daemon_stale alert remains the live liveness signal.
    dhb = os.path.join(state_dir, DAEMON_HEARTBEAT_NAME)
    try:
        dhb_age = now - int(os.stat(dhb).st_mtime)
        lines.append(f"daemon heartbeat: {_fmt_age(dhb_age)} old")
    except OSError:
        lines.append("daemon heartbeat: no heartbeat file")
    try:
        with open(os.path.join(state_dir, DAEMON_STATUS_NAME)) as f:
            _dst = json.load(f)
        _dst_age = now - int(_dst.get("ts") or now)
        lines.append(f"daemon status: {_dst.get('poll')} "
                     f"({_fmt_age(_dst_age)} ago)")
    except Exception:
        lines.append("daemon status: no status file")

    # Staged commit payload (daemon/hook crash safety): while it exists
    # the cursor has not advanced, so no new messages are being
    # received. Fresh means a retry is in flight; stale past
    # COMMIT_PENDING_STALE_SECS means the bridge is wedged on the
    # commit and the daemon status says commit_error — broken, not
    # just a warning (review 2026-12-10, round 2).
    commit_staging = os.path.join(state_dir, DAEMON_COMMIT_PENDING_NAME)
    if os.path.exists(commit_staging):
        try:
            commit_age = now - int(os.stat(commit_staging).st_mtime)
        except OSError:
            commit_age = 0
        if commit_age >= COMMIT_PENDING_STALE_SECS:
            problems.append(
                f"commit pending staged {_fmt_age(commit_age)} ago, cursor "
                "not advancing — new messages are not being received "
                f"({commit_staging})")
        else:
            warnings.append(
                f"commit pending staged {_fmt_age(commit_age)} ago, cursor "
                f"not yet advanced ({commit_staging})")

    # Shared-context snapshot freshness (design C6): same state dir as
    # the queue above. A stale snapshot means the hourly generator has
    # stopped refreshing it, which the Worker would silently tolerate.
    snap_line, snap_warn = _shared_context_snapshot_status(state_dir, now)
    lines.append(snap_line)
    if snap_warn:
        warnings.append(snap_warn)

    try:
        lines.append(f"dedupe: {len(load_seen())} message ids recorded")
    except Exception:
        pass

    try:
        lines.append(f"owners: {len(load_owner_ids())} allowlisted")
    except OwnerConfigError as e:
        warnings.append(f"owner config unreadable: {e}")
        lines.append("owners: CONFIG ERROR (owner.json unreadable)")
    try:
        with open(os.path.join(BRIDGE, "unknown_senders.json")) as f:
            unknown = json.load(f)
        if unknown:
            lines.append(f"unknown senders: {len(unknown)} awaiting approval "
                         "(unknown_senders.json)")
    except Exception:
        pass
    try:
        _load_send_ledger()
        _clear_ledger_corrupt()
    except LedgerCorrupt:
        # Keyed sends fail closed while the ledger is damaged, so this
        # is a warning, not a snapshot detail: the file is left in
        # place for inspection, and sends resume only once an operator
        # has inspected or moved it away. Health also sets the
        # ledger-corrupt status bit (round 4, M-13) so the hook/keeper
        # alert chain can see it without parsing health output; the
        # bit is cleared above as soon as the ledger loads cleanly.
        _note_ledger_corrupt()
        warnings.append(
            "send ledger is corrupt (unparseable or not an object): "
            f"{SEND_LEDGER_FILE} — keyed sends abort until it is "
            "inspected or moved away")
    else:
        # M-08: the ledger and the audit live in the same data dir,
        # but only the ledger is rebuilt empty on loss. A missing
        # ledger next to a non-empty audit means the data dir was
        # recreated (or the ledger deleted) and the whole dedupe
        # history is gone — retries may now resend. ILINK_DATA_DIR
        # must live where a VM replacement cannot wipe it (see
        # AGENTS.md §0); health flags the symptom when it happens.
        try:
            _audit_gone = (not os.path.exists(SEND_LEDGER_FILE)
                           and os.path.exists(SEND_AUDIT_FILE)
                           and os.path.getsize(SEND_AUDIT_FILE) > 0)
        except OSError:
            _audit_gone = False
        if _audit_gone:
            warnings.append(
                "send ledger is missing but send_audit.jsonl exists — "
                "dedupe history was lost (data dir recreated?); "
                "retries may resend until the ledger rebuilds")

    poll_log = os.path.join(BRIDGE, "poll.log")
    if os.path.exists(poll_log):
        try:
            # L4: read only the tail — poll.log is append-only and
            # unbounded, and health only needs its last line.
            with open(poll_log, "rb") as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                f.seek(max(0, size - 8192))
                tail = [ln.strip() for ln in
                        f.read().decode("utf-8", "replace").splitlines()
                        if ln.strip()]
            if tail:
                # L-30: never print the raw tail line — it can carry
                # message text. Only the error type + timestamp.
                lines.append(_poll_log_summary(tail[-1]))
        except Exception:
            pass

    for w in warnings:
        lines.append(f"WARN: {w}")
    for p in problems:
        lines.append(f"BAD: {p}")
    if problems:
        lines.append("verdict: BAD")
        print("\n".join(lines))
        return 2
    if warnings:
        lines.append("verdict: WARNINGS")
        print("\n".join(lines))
        return 1
    lines.append("verdict: OK")
    print("\n".join(lines))
    return 0


# 1x1 transparent PNG (base64) for the smoke-test media leg: a real
# image upload through the encrypted CDN path, nearly invisible to the
# owner, and self-describing via the text leg sent just before it.
_SMOKE_PNG_B64 = (
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk"
    "+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="
)
_SMOKE_TEXT = ("🔥 冒烟测试：这条是 ilink.py smoke-test 发出的测试消息，"
               "下一条是测试图片，收到请忽略。")


def cmd_smoke_test(no_send=False, to_user_id=None):
    """End-to-end chain check, beyond health's local-state snapshot:
    login probe, local receive readiness, a real proactive text +
    image to the owner (unless --no-send), and send-ledger
    readability. Prints one SMOKE line per check and SMOKE_OK /
    SMOKE_WARN / SMOKE_FAILED; exit 0 only when nothing FAILED and
    nothing WARNed (SKIP does not fail), exit 2 when a leg could not
    prove the chain — e.g. no cached owner context_token, so the
    live probe was skipped and the token's validity is unproven
    (review 2026-12-15, round 4, M-27: SMOKE_OK must not be read
    as "the token is valid" when the probe never ran). The send legs
    deliberately reuse cmd_proactive /
    cmd_proactive_media — the exact production paths, including the
    tokenless retry — so a PASS means the real chain works, not a
    rehearsal of it. No --key: every run must really send, or a
    repeat run would print SEND_ALREADY_SENT and prove nothing. The
    test image lives in a temp dir (not MEDIA_DIR) so it never enters
    media retention; the quote-cache entry it leaves behind points at
    a deleted path, same as any pruned media."""
    results = []  # (name, status, detail)

    def _check(name, status, detail=""):
        results.append((name, status, detail))

    # -- target: explicit --to wins, else the primary owner.
    target = to_user_id
    if not target:
        try:
            with open(os.path.join(BRIDGE, "owner.json")) as f:
                target = json.load(f).get("owner_id")
        except Exception:
            target = None
        if not target:
            try:
                owners = load_owner_ids()
            except OwnerConfigError as e:
                print(f"PROACTIVE_FAILED:owner config unreadable: {e}")
                return 1
            target = sorted(owners)[0] if owners else None

    # -- login: session token + the same live getconfig probe health
    # uses (no side effects, does not touch the message cursor).
    # Deliberately NOT getupdates: that is a ~35s long-poll hold, and
    # a fetch that is never committed would just be redelivered.
    # A diagnostic reports only: on -14 it must NOT call
    # _report_token_status, which would flip the token-stale state
    # machine as a side effect.
    s = load_session()
    token = s.get("bot_token")
    if not token:
        _check("login", "FAIL", "not logged in: no bot_token in session")
    else:
        ctx = (load_contacts().get(target) or {}).get("context_token") if target else None
        if not ctx:
            # M-27: a skipped probe used to be a quiet SKIP, so a dead
            # token still reported SMOKE_OK. It is now a WARN with a
            # distinct exit code (2): the chain is unproven, not
            # proven healthy.
            _check("login", "WARN",
                   "no cached owner context_token for probe — token "
                   "validity unproven")
        else:
            try:
                data = api("POST", "ilink/bot/getconfig",
                           {"ilink_user_id": target, "context_token": ctx,
                            "base_info": {"channel_version": CHANNEL_VERSION}},
                           token=token, timeout=12)
            except Exception as e:
                _check("login", "FAIL", f"probe failed: {type(e).__name__}")
            else:
                if data.get("typing_ticket"):
                    _check("login", "PASS", "getconfig OK")
                elif data.get("code") == -14:
                    _check("login", "FAIL", "token expired (getconfig code -14)")
                else:
                    _check("login", "FAIL", f"probe unclear: {str(data)[:80]}")

    # -- receive: local readiness of the inbound path (dirs writable,
    # session parses, an owner is configured, a token exists). The
    # live poll loop is exercised by the hook every few seconds;
    # poll.log carries its errors. M-27: the old leg only checked
    # dirs + session shape, so a bridge with no owner or no token
    # still passed receive.
    recv_problems = []
    if not target:
        recv_problems.append("no owner configured (bind first)")
    if not token:
        recv_problems.append("no bot_token in session")
    if not (os.path.isdir(BRIDGE) and os.access(BRIDGE, os.W_OK)):
        recv_problems.append("data dir not writable")
    if not (os.path.isdir(MEDIA_DIR) and os.access(MEDIA_DIR, os.W_OK)):
        recv_problems.append("media dir not writable")
    try:
        with open(SESSION_FILE) as f:
            sdata = json.load(f)
        if not isinstance(sdata, dict):
            recv_problems.append("session is not an object")
    except FileNotFoundError:
        recv_problems.append("no session file")
    except Exception as e:
        recv_problems.append(f"session unreadable: {type(e).__name__}")
    if recv_problems:
        _check("receive", "FAIL", "; ".join(recv_problems))
    else:
        _check("receive", "PASS", "dirs writable, session parses, "
               "owner + token present")

    # -- send / media: real proactive legs, their stdout swallowed so
    # the report stays one line per check; return codes decide, with
    # the swallowed last line as the failure detail when present.
    def _run_leg(func, *args):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = func(*args)
        out = buf.getvalue().strip().splitlines()
        return code, (out[-1][:80] if out else f"exited {code}")

    if no_send:
        _check("send", "SKIP", "--no-send")
        _check("media", "SKIP", "--no-send")
    elif not target:
        _check("send", "FAIL", "no owner configured (bind first)")
        _check("media", "SKIP", "no target to send to")
    else:
        code, detail = _run_leg(cmd_proactive, target, _SMOKE_TEXT)
        if code == 0:
            _check("send", "PASS", f"PROACTIVE_OK to {target}")
        else:
            _check("send", "FAIL", detail)
        tmp_path = None
        try:
            fd, tmp_path = tempfile.mkstemp(suffix=".png", prefix="ilink-smoke-")
            with os.fdopen(fd, "wb") as f:
                f.write(base64.b64decode(_SMOKE_PNG_B64))
            code, detail = _run_leg(cmd_proactive_media, target, tmp_path, 2)
            if code == 0:
                _check("media", "PASS", "proactive image OK")
            else:
                _check("media", "FAIL", detail)
        except Exception as e:
            _check("media", "FAIL", f"media leg error: {type(e).__name__}")
        finally:
            if tmp_path:
                with contextlib.suppress(OSError):
                    os.unlink(tmp_path)

    # -- ledger: a corrupt ledger fail-closes every keyed send, so it
    # is a chain failure here, not health's warning.
    try:
        book = _load_send_ledger()
    except LedgerCorrupt as e:
        _check("ledger", "FAIL", f"ledger corrupt: {e}")
    except Exception as e:
        _check("ledger", "FAIL", f"ledger unreadable: {type(e).__name__}")
    else:
        _check("ledger", "PASS", f"{len(book)} entries")

    for name, status, detail in results:
        print(f"SMOKE {name}: {status}" + (f" ({detail})" if detail else ""))
    failed = [n for n, st, _ in results if st == "FAIL"]
    if failed:
        print(f"SMOKE_FAILED: {', '.join(failed)}")
        return 1
    warned = [n for n, st, _ in results if st == "WARN"]
    if warned:
        print(f"SMOKE_WARN: {', '.join(warned)}")
        return 2
    print("SMOKE_OK")
    return 0


def _hook_state_dir():
    """Canonical hook state dir — same expression and default as
    cmd_health and the example hook script (ILINK_HOOK_STATE is the
    legacy alias)."""
    return (os.environ.get("ILINK_HOOK_STATE_DIR")
            or os.environ.get("ILINK_HOOK_STATE")
            or os.path.expanduser("~/hooks/state"))


def cmd_watchdog(max_age_mins=WATCHDOG_MAX_AGE_MINS):
    """Dead-man's switch for the hook driver. The hook touches
    ilink-heartbeat on every run (quiet runs included — they write
    nothing to poll.log, so the heartbeat is the only proof the hook
    is alive). If the heartbeat is older than max_age_mins, or has
    never existed, the hook is presumed dead. Alert transitions are
    tracked in ilink-watchdog-state.json so a cron driver stays
    silent on healthy runs, reports the first stale sighting once
    (WATCHDOG_ALERT), repeats only as WATCHDOG_STALE, and reports
    recovery once (WATCHDOG_RECOVERED). A maintenance flag file
    ilink-watchdog-off silences everything — touch it while the
    bridge is intentionally stopped, remove it after. The flag
    expires after WATCHDOG_OFF_TTL_SECS (24h, fix4 L-13): a forgotten
    flag must not silence the watchdog forever — an expired flag is
    reported once (WATCHDOG_OFF_EXPIRED) and the normal check runs.
    Exit 0 when fresh, recovered or disabled; 1 when stale."""
    state_dir = _hook_state_dir()
    off_path = os.path.join(state_dir, "ilink-watchdog-off")
    if os.path.exists(off_path):
        try:
            off_age = int(time.time()) - int(os.stat(off_path).st_mtime)
        except OSError:
            off_age = 0
        if off_age <= WATCHDOG_OFF_TTL_SECS:
            print("WATCHDOG_DISABLED")
            return 0
        print(f"WATCHDOG_OFF_EXPIRED:maintenance flag "
              f"{_fmt_age(off_age)} old, expired; checking normally")
    hb = os.path.join(state_dir, "ilink-heartbeat")
    now = int(time.time())
    try:
        age = now - int(os.stat(hb).st_mtime)
    except OSError:
        age = None
    state_path = os.path.join(state_dir, "ilink-watchdog-state.json")
    try:
        with open(state_path) as f:
            alerted = bool(json.load(f).get("alerted"))
    except Exception:
        alerted = False

    def _set_alerted(value):
        try:
            _atomic_write(state_path,
                          lambda f: json.dump({"alerted": value}, f),
                          mode=None)
        except Exception:
            pass

    if age is None or age > max_age_mins * 60:
        detail = ("no heartbeat yet" if age is None
                  else f"heartbeat {_fmt_age(age)} old")
        if not alerted:
            _set_alerted(True)
            print(f"WATCHDOG_ALERT:{detail}")
        else:
            print(f"WATCHDOG_STALE:{detail}")
        return 1
    if alerted:
        _set_alerted(False)
        print("WATCHDOG_RECOVERED")
        return 0
    # Fix4 L-13: the hook heartbeat alone cannot see a dead daemon in
    # hybrid mode — the hook keeps running (and polling, once the lock
    # is free) while the daemon is gone. If a daemon status file says
    # the daemon did NOT stop cleanly and its heartbeat is older than
    # WATCHDOG_DAEMON_STALE_SECS, report it. A "stopped" status (clean
    # systemctl stop) or no daemon ever having run is not an alert.
    try:
        with open(os.path.join(state_dir, DAEMON_STATUS_NAME)) as f:
            _daemon_poll = json.load(f).get("poll")
    except Exception:
        _daemon_poll = None
    if _daemon_poll is not None and _daemon_poll != "stopped":
        try:
            _daemon_age = now - int(os.stat(
                os.path.join(state_dir, DAEMON_HEARTBEAT_NAME)).st_mtime)
        except OSError:
            _daemon_age = None
        if _daemon_age is not None and _daemon_age > WATCHDOG_DAEMON_STALE_SECS:
            print(f"WATCHDOG_DAEMON_STALE:daemon heartbeat "
                  f"{_fmt_age(_daemon_age)} old "
                  f"(status {_daemon_poll}); hook is alive, daemon is not")
            return 1
    print(f"WATCHDOG_OK:heartbeat {_fmt_age(age)} old")
    return 0


# Chatlog bound (review 2026-12-15, round 4, L-22): chatlog.md had
# no cap of its own — only the monthly rotate cron trimmed it, so a
# missed rotate let it grow without bound. Append trims the oldest
# lines past this many; rotation is still the monthly archiver.
CHATLOG_MAX_LINES = 5000


@contextlib.contextmanager
def _chatlog_lock():
    """Exclusive inter-process lock shared by rotate-chatlog and
    append-chatlog, so a worker appending a line can never race
    rotation's read-then-replace (a direct append landing between the
    read and the replace would be silently dropped). Same fail-closed
    shape as _send_ledger_lock: fcntl unavailable degrades to a
    no-op only on non-POSIX platforms; a real flock failure raises
    instead of proceeding unlocked."""
    fd = None
    if fcntl is not None:
        try:
            fd = os.open(os.path.join(BRIDGE, "chatlog.lock"),
                         os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
        except Exception:
            if fd is not None:
                os.close(fd)
            raise
    try:
        yield
    finally:
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)


def cmd_append_chatlog(text=None):
    """Append text to chatlog.md under the shared chatlog lock (see
    _chatlog_lock). text defaults to stdin when omitted (the CLI
    path); tests may pass it directly. Prints APPEND_OK:<lines> (0
    for empty input) or APPEND_FAILED:<reason>. Exit 0/1. Workers
    must use this instead of writing chatlog.md directly: a direct
    append can be silently dropped when rotate-chatlog replaces the
    file mid-write. chatlog.md holds message text, so it is created
    0600 (L-03); appends trim the oldest lines past
    CHATLOG_MAX_LINES, so a missed monthly rotate cannot grow the
    file without bound (L-22)."""
    if text is None:
        text = sys.stdin.read()
    lines = [ln if ln.endswith("\n") else ln + "\n"
             for ln in text.splitlines()]
    if not lines:
        print("APPEND_OK:0")
        return 0
    path = os.path.join(BRIDGE, "chatlog.md")
    try:
        os.makedirs(BRIDGE, exist_ok=True)
        with _chatlog_lock():
            if not os.path.exists(path):
                # Created 0600 from the first byte (L-03): a plain
                # open(path, "a") would create it 0644.
                fd = os.open(path, os.O_WRONLY | os.O_CREAT, 0o600)
                os.close(fd)
            with open(path, "a") as f:
                f.writelines(lines)
            _trim_chatlog(path)
    except OSError as e:
        print(f"APPEND_FAILED:{type(e).__name__}: {e}")
        return 1
    print(f"APPEND_OK:{len(lines)}")
    return 0


def _trim_chatlog(path):
    """Drop the oldest lines past CHATLOG_MAX_LINES, keeping the
    newest (L-22). Called with the chatlog lock held. Best-effort:
    a trim failure must not turn a successful append into
    APPEND_FAILED — the next append retries, and rotation still
    archives past months."""
    try:
        with open(path) as f:
            all_lines = f.readlines()
    except OSError:
        return
    if len(all_lines) <= CHATLOG_MAX_LINES:
        return
    try:
        keep = all_lines[-CHATLOG_MAX_LINES:]
        _atomic_write(path, lambda f: f.writelines(keep))
    except OSError as e:
        print(f"WARNING: chatlog trim failed: {type(e).__name__}: {e}",
              file=sys.stderr, flush=True)


def cmd_rotate_chatlog():
    """Archive chatlog.md lines from past months into per-month files
    (chatlog-YYYY-MM.md), keeping current-month and undated lines in
    place. Idempotent: a second run finds nothing old and prints
    ROTATE_NOTHING — and a run that crashed after appending to an
    archive but before replacing chatlog.md does not duplicate lines
    on retry: each archive is read back and only lines not already
    there are appended (multiset dedupe, so two genuinely identical
    source lines still archive twice), and every archive update and
    the chatlog replace go through _atomic_write (tmp + fsync +
    replace + dir fsync, 0600). The worker reads the last 30 lines
    of chatlog.md, which rotation never breaks — current-month lines
    stay, and archives are named by month for manual lookup. A
    missing chatlog is ROTATE_NOTHING, not an error. Exit 0 on
    success or nothing to do, 1 only on a write failure. Holds the
    shared chatlog lock for the whole read-then-replace, so a worker
    append via append-chatlog can never be dropped by the replace."""
    with _chatlog_lock():
        return _rotate_chatlog_inner()


def _rotate_chatlog_inner():
    """Rotation body; called only with the shared chatlog lock held
    (see cmd_rotate_chatlog)."""
    path = os.path.join(BRIDGE, "chatlog.md")
    try:
        with open(path) as f:
            lines = f.readlines()
    except FileNotFoundError:
        print("ROTATE_NOTHING:no chatlog")
        return 0
    cur_month = time.strftime("%Y-%m", time.localtime())
    keep = []
    archived = {}
    for line in lines:
        m = re.match(r"\[(\d{4}-\d{2})-\d{2}", line)
        month = m.group(1) if m else None
        if month and month != cur_month:
            archived.setdefault(month, []).append(line)
        else:
            keep.append(line)
    if not archived:
        print("ROTATE_NOTHING:nothing from past months")
        return 0
    try:
        for month, mls in sorted(archived.items()):
            archive = os.path.join(BRIDGE, f"chatlog-{month}.md")
            try:
                with open(archive) as f:
                    existing = f.readlines()
            except FileNotFoundError:
                existing = []
            have = Counter(existing)
            new = []
            for line in mls:
                if have[line] > 0:
                    # One copy already in the archive covers this
                    # occurrence (crashed retry); do not count lines
                    # staged in this run as already archived, or a
                    # genuine second identical line would be dropped.
                    have[line] -= 1
                else:
                    new.append(line)
            if new:
                # L-14: archive through _atomic_write (tmp + fsync +
                # replace + dir fsync, 0600) instead of a bare
                # open/write/replace — a power loss must not drop
                # already-archived lines.
                content = existing + new
                _atomic_write(archive,
                              lambda f, c=content: f.writelines(c))
        _atomic_write(path, lambda f: f.writelines(keep))
    except OSError as e:
        print(f"ROTATE_FAILED:{type(e).__name__}")
        return 1
    total = sum(len(v) for v in archived.values())
    print(f"ROTATE_OK:archived {total} line(s) into "
          f"{len(archived)} month file(s)")
    return 0


def _load_update_manifest():
    """The manifest update-to wrote for its latest install
    ({tag, created_at, files: [{kind, target, backup, sha256}]}) —
    {} when there is none (pre-manifest installs, port-script
    backups) or it is corrupt. A missing manifest is not an error:
    rollback falls back to the legacy newest-backup search."""
    try:
        with open(UPDATE_MANIFEST_FILE) as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _manifest_backup_for(manifest, kind, target):
    """The manifest entry for (kind, target), or None."""
    for entry in manifest.get("files") or []:
        if (isinstance(entry, dict) and entry.get("kind") == kind
                and entry.get("target") == target):
            return entry
    return None


def _prune_backups(target, keep=UPDATE_BACKUP_KEEP):
    """Delete '.bak-*' files next to <target> beyond the newest
    <keep> (by mtime). Best-effort; returns the number deleted.
    The newest backup — the one the latest manifest points at —
    is never among the deleted. Run at the end of update-to and
    rollback so backups do not pile up without bound (review
    2026-12-15, M-39 / L-32)."""
    d = os.path.dirname(target) or "."
    base = os.path.basename(target) + ".bak-"
    try:
        names = [n for n in os.listdir(d)
                 if n.startswith(base)
                 and os.path.isfile(os.path.join(d, n))]
    except OSError:
        return 0
    if len(names) <= keep:
        return 0
    names.sort(key=lambda n: os.stat(os.path.join(d, n)).st_mtime,
               reverse=True)
    deleted = 0
    for n in names[keep:]:
        try:
            os.remove(os.path.join(d, n))
            deleted += 1
        except OSError:
            pass
    return deleted


def _newest_backup(target):
    """Newest '<target>.bak-*' file by mtime, or None. Covers both
    backup schemes: update-to's '.bak-<tag>' and the port script's
    '.bak-<date>-<label>'. Pre-rollback copies ('.bak-pre-rollback-*')
    are valid sources too — rolling back twice returns to the state
    before the first rollback."""
    d = os.path.dirname(target) or "."
    base = os.path.basename(target) + ".bak-"
    try:
        names = os.listdir(d)
    except OSError:
        return None
    cands = [os.path.join(d, n) for n in names
             if n.startswith(base) and os.path.isfile(os.path.join(d, n))]
    if not cands:
        return None
    return max(cands, key=lambda p: os.stat(p).st_mtime)


def cmd_rollback(hook_dir=None, script_path=None):
    """Restore ilink.py (and, with --hook-dir, the hook scripts) from
    the backup update-to left behind. All-or-nothing: every target
    must have a backup and every backup must verify (compile check
    for ilink.py, bash -n for hook scripts) before anything is
    swapped. When the latest update-to wrote a manifest, the backup
    it names is used and its sha256 is verified first — a manifest
    entry whose backup is missing or whose hash mismatches fails
    the rollback outright instead of silently restoring some other
    (possibly ancient or foreign) .bak-* file; without a manifest
    entry the legacy newest-by-mtime search applies. Current files
    are first copied to '.bak-pre-rollback-<epoch>' so a rollback
    is itself reversible. State files are never touched (same rule
    as update-to). A failure mid-swap restores the already-swapped
    files from their .bak-pre-rollback copies (a restore that itself
    fails is reported as ROLLBACK_INCOMPLETE, never as success).
    After swapping, BRIDGE/AGENTS.md.new is archived (it describes
    the rolled-back version's contract, not the restored one) and
    any update_offer marker is cleared (its tag no longer matches
    the installed version). Old .bak-* files beyond the newest 10
    per target are pruned. The restored script's health --offline
    runs best-effort and its verdict is reported (HEALTH:<verdict>)
    without changing the exit code. Prints ROLLBACK_OK:<backup>
    plus RESTORED lines, or ROLLBACK_FAILED:<reason>. Exit 0/1."""
    if script_path is None:
        script_path = os.path.abspath(__file__)
    targets = [("ilink.py", script_path)]
    if hook_dir:
        for name in HOOK_SCRIPT_FILES:
            targets.append((name, os.path.join(hook_dir, name)))
    manifest = _load_update_manifest()
    plan = []  # (kind, target, backup, content)
    for kind, target in targets:
        entry = _manifest_backup_for(manifest, kind, target)
        backup = None
        if entry is not None:
            # Manifest-bound: fail closed on a missing or tampered
            # backup rather than falling back to an unrelated file.
            cand = entry.get("backup") or ""
            if not cand or not os.path.isfile(cand):
                print(f"ROLLBACK_FAILED:manifest:backup-missing:{kind}")
                return 1
            import hashlib
            try:
                with open(cand, "rb") as f:
                    digest = hashlib.sha256(f.read()).hexdigest()
            except OSError as e:
                print(f"ROLLBACK_FAILED:read:{kind}:{type(e).__name__}")
                return 1
            if digest != entry.get("sha256"):
                print(f"ROLLBACK_FAILED:verify:hash_mismatch:{kind}")
                return 1
            backup = cand
        if backup is None:
            backup = _newest_backup(target)
        if backup is None:
            print(f"ROLLBACK_FAILED:no-backup:{kind}")
            return 1
        try:
            with open(backup) as f:
                content = f.read()
        except OSError as e:
            print(f"ROLLBACK_FAILED:read:{kind}:{type(e).__name__}")
            return 1
        err = (_verify_python_source(content) if kind == "ilink.py"
               else _verify_shell_source(content))
        if err:
            print(f"ROLLBACK_FAILED:verify:{kind}:{err[:200]}")
            return 1
        plan.append((kind, target, backup, content))
    swapped = []  # (target, pre-rollback backup or None, mode): only
    # files already swapped are restored below, so a failure on the
    # first file leaves nothing to undo and a failure on a later
    # file does not leave a half-rolled-back mix of versions.
    try:
        for kind, target, backup, content in plan:
            pre = None
            try:
                mode = os.stat(target).st_mode & 0o777
            except OSError:
                mode = 0o644
            if os.path.exists(target):
                pre = target + f".bak-pre-rollback-{int(time.time())}"
                with open(target) as f:
                    cur = f.read()
                # Atomic pre-copy, like update-to's backups: never
                # truncate an existing .bak-pre-rollback file.
                _atomic_write(pre, lambda f, c=cur: f.write(c),
                              mode=mode)
            _atomic_write(target,
                          lambda f, c=content: f.write(c), mode=mode)
            swapped.append((target, pre, mode))
    except Exception as e:
        failed = []
        for target, pre, mode in swapped:
            try:
                if pre:
                    os.replace(pre, target)
                    try:
                        os.chmod(target, mode)
                    except OSError:
                        pass
                else:
                    os.remove(target)
            except OSError as restore_err:
                failed.append(f"{target}:{restore_err}")
        print(f"ROLLBACK_FAILED:swap:{e}")
        if failed:
            print(f"ROLLBACK_INCOMPLETE:{';'.join(failed)}")
        return 1
    # The rolled-back version's contract file must not linger next
    # to the restored old code: archive it for manual inspection.
    # Likewise the update offer for the rolled-back tag is stale.
    agents_new = os.path.join(BRIDGE, "AGENTS.md.new")
    agents_archived = None
    if os.path.exists(agents_new):
        agents_archived = (agents_new
                           + f".pre-rollback-{int(time.time())}")
        try:
            os.replace(agents_new, agents_archived)
        except OSError:
            agents_archived = None
    offer_cleared = False
    if os.path.exists(UPDATE_OFFER_FILE):
        _clear_update_offer()
        offer_cleared = True
    # Best-effort health check of the restored script: it proves the
    # restored file not only compiles but runs. Informational only —
    # a stale token makes health return 2, which must not fail a
    # restore that itself succeeded, so the verdict never changes
    # this command's exit code.
    health_verdict = None
    try:
        import subprocess
        proc = subprocess.run(
            [sys.executable, script_path, "health", "--offline"],
            capture_output=True, text=True, timeout=30)
        for line in proc.stdout.splitlines():
            if line.startswith("verdict: "):
                health_verdict = line.split("verdict: ", 1)[1]
                break
    except Exception:
        pass
    print(f"ROLLBACK_OK:{os.path.basename(plan[0][2])}")
    for kind, target, backup, content in plan:
        print(f"RESTORED:{kind} from {os.path.basename(backup)}")
    if agents_archived:
        print("CONTRACT:AGENTS.md.new:archived:"
              f"{os.path.basename(agents_archived)}")
    if offer_cleared:
        print("UPDATE_OFFER:cleared")
    for kind, target, backup, content in plan:
        pruned = _prune_backups(target)
        if pruned:
            print(f"PRUNED_BACKUPS:{kind}:{pruned}")
    if health_verdict:
        print(f"HEALTH:{health_verdict}")
    return 0


def cmd_stats():
    """Offline snapshot from local files only (no server calls, so it
    works while the bridge is down). Today's chatlog exchanges and
    send-audit outcomes (local-midnight boundary), send-ledger size,
    quote-cache size, media dir usage, session age, and queue backlog
    (same strict queue rule as health). A missing file is a zero,
    never a failure — stats is a diagnostic, so exit code is always
    0."""
    today = time.strftime("%Y-%m-%d", time.localtime())
    try:
        today_start = int(time.mktime(time.strptime(today, "%Y-%m-%d")))
    except Exception:
        today_start = 0
    out = ["STATS"]
    user_n = bot_n = 0
    try:
        with open(os.path.join(BRIDGE, "chatlog.md")) as f:
            for line in f:
                if line.startswith(f"[{today}"):
                    if "] 用户：" in line:
                        user_n += 1
                    elif "] 我：" in line:
                        bot_n += 1
    except OSError:
        pass
    out.append(f"chatlog today: {user_n} user / {bot_n} bot lines")
    ok_n = fail_n = 0
    try:
        with open(SEND_AUDIT_FILE) as f:
            for line in f:
                try:
                    entry = json.loads(line)
                    if int(entry.get("ts", 0) or 0) < today_start:
                        continue
                    if entry.get("result") == "ok":
                        ok_n += 1
                    else:
                        fail_n += 1
                except (ValueError, AttributeError, TypeError):
                    # A corrupt audit line (non-numeric ts, a JSON
                    # array instead of an object, ...) must never
                    # crash stats: skip it and keep counting.
                    continue
    except OSError:
        pass
    out.append(f"sends today: {ok_n} ok / {fail_n} failed")
    try:
        out.append(f"ledger: {len(_load_send_ledger())} entries")
    except LedgerCorrupt:
        out.append("ledger: CORRUPT (fail-closed, see health)")
    except Exception:
        out.append("ledger: unreadable")
    try:
        cache = _load_quote_cache()
        out.append(f"quote cache: {len(cache['by_id'])} entries, "
                   f"{len(cache['by_svr'])} svr mappings")
    except Exception:
        out.append("quote cache: unreadable")
    try:
        names = os.listdir(MEDIA_DIR)
        total = 0
        for name in names:
            try:
                total += os.path.getsize(os.path.join(MEDIA_DIR, name))
            except OSError:
                pass
        out.append(f"media: {len(names)} file(s), "
                   f"{total / (1024 * 1024):.1f} MB")
    except OSError:
        out.append("media: no dir yet")
    try:
        sess = load_session()
        if sess and sess.get("login_at"):
            out.append("session: logged in "
                       f"({_fmt_age(int(time.time()) - int(sess['login_at']))} ago)")
        elif sess:
            out.append("session: present (no login_at)")
        else:
            out.append("session: none")
    except Exception:
        out.append("session: unreadable")
    pend_n, pend_corrupt = _queue_count(
        os.path.join(_hook_state_dir(), "ilink-pending.json"))
    if pend_corrupt:
        out.append("queue: pending CORRUPT (hook quarantines it)")
    else:
        out.append(f"queue: {pend_n} pending")
    for line in out:
        print(line if line == "STATS" else f"STATS {line}")
    return 0


def cmd_preflight():
    """Pre-login environment check for first-time deployers: Python
    version (>= 3.10), cryptography importable (media decryption
    depends on it — a missing module once broke decryption silently),
    network reachability to the iLink API host (any HTTP response at
    all, even an error status, proves network + TLS work), and data /
    media dir writability. No login needed, no state touched.
    Prints PREFLIGHT lines + PREFLIGHT_OK / PREFLIGHT_FAILED.
    Exit 0/1."""
    results = []

    def _check(name, ok, detail):
        results.append((name, ok, detail))

    if sys.version_info >= (3, 10):
        _check("python", True, ".".join(map(str, sys.version_info[:3])))
    else:
        _check("python", False,
               f"{'.'.join(map(str, sys.version_info[:3]))} < 3.10")
    try:
        import cryptography  # noqa: F401  (presence is the check)
        _check("cryptography", True, "importable")
    except ImportError:
        _check("cryptography", False,
               "not installed (pip install cryptography)")
    try:
        urllib.request.urlopen(BASE_URL, timeout=8)
        _check("network", True, "ilinkai reachable")
    except urllib.error.HTTPError:
        _check("network", True, "ilinkai answered (HTTP error status)")
    except Exception as e:
        _check("network", False, f"unreachable: {type(e).__name__}")
    for name, path in (("data dir", BRIDGE), ("media dir", MEDIA_DIR)):
        if os.path.isdir(path) and os.access(path, os.W_OK):
            _check(name, True, path)
        else:
            _check(name, False, f"{path} not writable")
    for name, ok, detail in results:
        print(f"PREFLIGHT {name}: {'PASS' if ok else 'FAIL'} ({detail})")
    failed = [n for n, ok, _ in results if not ok]
    if failed:
        print(f"PREFLIGHT_FAILED: {', '.join(failed)}")
        return 1
    print("PREFLIGHT_OK")
    return 0


def _pop_key(args):
    """Extract a trailing '--key <id>' pair from an argv tail.
    Returns (key_or_None, remaining_args, missing_value): a '--key'
    with no following value is an error (round 4, M-10) — the old
    code silently ignored it and sent keyless, i.e. with zero
    idempotency protection, after a plain argument slip. Callers
    must treat missing_value as usage error (exit 2)."""
    rest = list(args)
    key = None
    missing = False
    if "--key" in rest:
        i = rest.index("--key")
        if i + 1 < len(rest):
            key = rest[i + 1]
            del rest[i:i + 2]
        else:
            missing = True
            del rest[i:]
    return key, rest, missing


def _int_arg(value, usage, min_value=None):
    """Parse an int CLI arg; on failure print usage and return None
    (callers return exit 2) instead of an uncaught ValueError. With
    min_value set, a value below it is the same usage error — a
    negative wait/watchdog age/prune bound used to sail through and
    misbehave (login -5 timed out at once; watchdog --max-age-mins
    -1 reported everything stale; prune --max-age-days -1 deleted
    everything unreferenced) (review 2026-12-15, round 4, L-27)."""
    try:
        n = int(value)
    except (TypeError, ValueError):
        print(f"usage: {usage}", file=sys.stderr)
        return None
    if min_value is not None and n < min_value:
        print(f"usage: {usage}", file=sys.stderr)
        return None
    return n


def _need(argv, n, usage):
    """Arg-count guard: missing args print usage to stderr and exit 2
    instead of raising a bare IndexError traceback."""
    if len(argv) < n:
        print(f"usage: {usage}", file=sys.stderr)
        return False
    return True


def main(argv):
    """CLI dispatch. Returns an exit code (does not call sys.exit itself,
    so tests can call it directly)."""
    cmd = argv[1] if len(argv) > 1 else ""
    if cmd == "qrcode":
        return cmd_qrcode()
    if cmd == "login":
        if not _need(argv, 3, "ilink.py login <qrcode> [wait_secs]"):
            return 2
        if len(argv) > 3:
            wait = _int_arg(argv[3], "ilink.py login <qrcode> [wait_secs]",
                            min_value=0)
            if wait is None:
                return 2
        else:
            wait = 300
        return cmd_login(argv[2], wait)
    if cmd == "bind":
        args = [a for a in argv[2:] if a != "--force"]
        if args:
            secs = _int_arg(args[0], "ilink.py bind [seconds] [--force]",
                            min_value=0)
            if secs is None:
                return 2
        else:
            secs = BIND_DEFAULT_SECONDS
        return cmd_bind(secs, force="--force" in argv[2:])
    if cmd == "poll":
        return cmd_poll()
    if cmd == "commit":
        return cmd_commit()
    if cmd == "fetch-media":
        return cmd_fetch_media(argv)
    if cmd == "health":
        return cmd_health(offline="--offline" in argv)
    if cmd == "smoke-test":
        no_send = "--no-send" in argv
        to = None
        args = [a for a in argv[2:] if a != "--no-send"]
        for i, a in enumerate(args):
            if a == "--to" and i + 1 < len(args):
                to = args[i + 1]
        return cmd_smoke_test(no_send=no_send, to_user_id=to)
    if cmd == "watchdog":
        age = WATCHDOG_MAX_AGE_MINS
        args = argv[2:]
        for i, a in enumerate(args):
            if a == "--max-age-mins" and i + 1 < len(args):
                parsed = _int_arg(args[i + 1],
                                  "ilink.py watchdog [--max-age-mins N]",
                                  min_value=0)
                if parsed is None:
                    return 2
                age = parsed
        return cmd_watchdog(age)
    if cmd == "rotate-chatlog":
        return cmd_rotate_chatlog()
    if cmd == "append-chatlog":
        return cmd_append_chatlog()
    if cmd == "rollback":
        hook_dir = None
        args = argv[2:]
        for i, a in enumerate(args):
            if a == "--hook-dir" and i + 1 < len(args):
                hook_dir = args[i + 1]
        return cmd_rollback(hook_dir=hook_dir)
    if cmd == "stats":
        return cmd_stats()
    if cmd == "preflight":
        return cmd_preflight()
    if cmd == "prune-media":
        dry_run = "--dry-run" in argv
        age = MEDIA_PRUNE_MAX_AGE_DAYS
        total_mb = MEDIA_PRUNE_MAX_TOTAL_BYTES // (1024 * 1024)
        args = [a for a in argv[2:] if a != "--dry-run"]
        for i, a in enumerate(args):
            if a == "--max-age-days" and i + 1 < len(args):
                parsed = _int_arg(args[i + 1],
                                  "ilink.py prune-media [--max-age-days N]",
                                  min_value=0)
                if parsed is None:
                    return 2
                age = parsed
            if a == "--max-total-mb" and i + 1 < len(args):
                parsed = _int_arg(args[i + 1],
                                  "ilink.py prune-media [--max-total-mb N]",
                                  min_value=0)
                if parsed is None:
                    return 2
                total_mb = parsed
        # L-19: a negative limit would move the cutoff into the
        # future / below zero and delete everything unreferenced.
        if age < 0 or total_mb < 0:
            print("usage: ilink.py prune-media [--max-age-days N] "
                  "[--max-total-mb N] (N must be >= 0)", file=sys.stderr)
            return 2
        return cmd_prune_media(age, total_mb * 1024 * 1024, dry_run)
    if cmd == "version-check":
        return cmd_version_check(notify="--notify" in argv)
    if cmd == "update-offer-check":
        owner = argv[2] if len(argv) > 2 else None
        return cmd_update_offer_check(owner)
    if cmd == "update-to":
        if not _need(argv, 3, "ilink.py update-to <tag> [--hook-dir <dir>]"):
            return 2
        hook_dir = None
        args = argv[3:]
        for i, a in enumerate(args):
            if a == "--hook-dir" and i + 1 < len(args):
                hook_dir = args[i + 1]
        return cmd_update_to(argv[2], hook_dir=hook_dir)
    if cmd == "subscribe":
        if not _need(argv, 3, "ilink.py subscribe <owner_id>"):
            return 2
        return cmd_subscribe(argv[2])
    if cmd == "unsubscribe":
        if not _need(argv, 3, "ilink.py unsubscribe <owner_id>"):
            return 2
        return cmd_unsubscribe(argv[2])
    if cmd == "send":
        if not _need(argv, 5, "ilink.py send <to> <ctx> <text> [--key <id>]"):
            return 2
        key, _, missing_key = _pop_key(argv[5:])
        if missing_key:
            print("usage: ilink.py send <to> <ctx> <text> [--key <id>] "
                  "(--key needs a value)", file=sys.stderr)
            return 2
        return cmd_send(argv[2], argv[3], argv[4], key=key)
    if cmd == "proactive":
        if not _need(argv, 4, "ilink.py proactive <to> <text> [--key <id>]"):
            return 2
        key, _, missing_key = _pop_key(argv[4:])
        if missing_key:
            print("usage: ilink.py proactive <to> <text> [--key <id>] "
                  "(--key needs a value)", file=sys.stderr)
            return 2
        return cmd_proactive(argv[2], argv[3], key=key)
    if cmd == "typing":
        if not _need(argv, 4, "ilink.py typing <to> <start|stop>"):
            return 2
        return cmd_typing(argv[2], argv[3])
    if cmd == "warm-typing":
        return cmd_warm_typing()
    if cmd == "daemon":
        state_dir = None
        args = [a for a in argv[2:] if a != "--once"]
        for i, a in enumerate(args):
            if a == "--state-dir" and i + 1 < len(args):
                state_dir = args[i + 1]
        return cmd_daemon(state_dir=state_dir, once="--once" in argv)
    if cmd in ("send-image", "send-file", "send-video"):
        if not _need(argv, 5, f"ilink.py {cmd} <to> <ctx> <path> [--key <id>]"):
            return 2
        key, _, missing_key = _pop_key(argv[5:])
        if missing_key:
            print(f"usage: ilink.py {cmd} <to> <ctx> <path> [--key <id>] "
                  "(--key needs a value)", file=sys.stderr)
            return 2
        return cmd_send_media(argv[2], argv[3], argv[4],
                              {"send-image": 2, "send-file": 4,
                               "send-video": 5}[cmd], key=key)
    if cmd == "send-voice":
        if not _need(argv, 5, "ilink.py send-voice <to> <ctx> <path> [playtime_ms] [--key <id>]"):
            return 2
        key, rest, missing_key = _pop_key(argv[5:])
        if missing_key:
            print("usage: ilink.py send-voice <to> <ctx> <path> "
                  "[playtime_ms] [--key <id>] (--key needs a value)",
                  file=sys.stderr)
            return 2
        if rest:
            playtime = _int_arg(rest[0], "ilink.py send-voice <to> <ctx> <path> [playtime_ms]",
                                min_value=0)
            if playtime is None:
                return 2
        else:
            playtime = 0
        # Args are still validated above (bad usage exits 2, as before),
        # but the send itself is refused: the iLink channel silently
        # drops outbound voice items — the API returns success but the
        # client never renders them (verified live 2026-10-22) — so
        # cmd_send_media would print SEND_OK for a message nobody
        # receives. Refuse outright instead of lying; send audio as
        # FILE (wav) via send-file. The item builder stays in place
        # for the day the channel delivers voice (review 2026-12-10,
        # round 3).
        print("VOICE_UNSUPPORTED: outbound voice is silently dropped by the channel; send audio as FILE (wav) via send-file")
        return 1
    if cmd in ("proactive-image", "proactive-file", "proactive-video"):
        if not _need(argv, 4, f"ilink.py {cmd} <to> <path> [--key <id>]"):
            return 2
        key, _, missing_key = _pop_key(argv[4:])
        if missing_key:
            print(f"usage: ilink.py {cmd} <to> <path> [--key <id>] "
                  "(--key needs a value)", file=sys.stderr)
            return 2
        return cmd_proactive_media(argv[2], argv[3],
                                   {"proactive-image": 2, "proactive-file": 4,
                                    "proactive-video": 5}[cmd], key=key)
    if cmd == "proactive-voice":
        if not _need(argv, 4, "ilink.py proactive-voice <to> <path> [playtime_ms] [--key <id>]"):
            return 2
        key, rest, missing_key = _pop_key(argv[4:])
        if missing_key:
            print("usage: ilink.py proactive-voice <to> <path> "
                  "[playtime_ms] [--key <id>] (--key needs a value)",
                  file=sys.stderr)
            return 2
        if rest:
            playtime = _int_arg(rest[0], "ilink.py proactive-voice <to> <path> [playtime_ms]",
                                min_value=0)
            if playtime is None:
                return 2
        else:
            playtime = 0
        # See send-voice above: same silent-drop, same refusal.
        print("VOICE_UNSUPPORTED: outbound voice is silently dropped by the channel; send audio as FILE (wav) via proactive-file")
        return 1
    # L-28: unknown commands used to dump the whole ~100-line module
    # docstring — exit code 2 was right, but the output was unusable
    # for scripts. One usage line + the command list, on stderr like
    # every other usage error.
    print("usage: ilink.py <command> [args]  (commands: qrcode login "
          "bind poll commit fetch-media health smoke-test watchdog "
          "rotate-chatlog append-chatlog rollback stats preflight "
          "prune-media version-check update-to update-offer-check "
          "subscribe unsubscribe send proactive typing warm-typing "
          "daemon send-image send-file send-video send-voice "
          "proactive-image proactive-file proactive-video "
          "proactive-voice)", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
