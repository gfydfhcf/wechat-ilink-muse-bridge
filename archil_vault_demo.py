#!/usr/bin/env python3
"""WeChat Bridge x Archil: durable vault for bridge media/logs/backups.

Syncs a redacted bridge manifest (no secrets, no message contents) to an
Archil disk and verifies it from an Archil sandbox via disk.exec().
Usage: ARCHIL_API_KEY=... python3 archil_vault_demo.py
"""
import hashlib, json, os, time

def load_key():
    if os.environ.get("ARCHIL_API_KEY"):
        return os.environ["ARCHIL_API_KEY"]
    path = os.path.expanduser("~/workspace/archil/key.env")
    for line in open(path):
        if line.startswith("ARCHIL_API_KEY="):
            return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise SystemExit("ARCHIL_API_KEY not set")

def main():
    os.environ.setdefault("NO_PROXY", "*")
    import archil
    archil.configure(api_key=load_key(), region="aws-us-east-1")
    name = "wechat-bridge-vault"
    existing = [d for d in archil.list_disks() if getattr(d, "name", None) == name]
    if existing:
        disk = existing[0]
        print(f"disk exists: {disk.id}")
    else:
        result = archil.create_disk(name=name)
        disk = result.disk.wait_until_ready()
        print(f"disk created: {disk.id}")
    manifest = {
        "project": "wechat-ilink-muse-bridge",
        "repo": "https://github.com/gfydfhcf/wechat-ilink-muse-bridge",
        "vault": "bridge media, logs and state backups live on this Archil disk",
        "synced_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "note": "demo manifest only; no secrets or message contents",
    }
    payload = json.dumps(manifest, indent=2).encode()
    manifest["sha256"] = hashlib.sha256(payload).hexdigest()
    disk.put_object("bridge/manifest.json", json.dumps(manifest, indent=2).encode())
    print("put bridge/manifest.json ok")
    res = disk.exec("ls -la /mnt/archil/bridge/ && cat /mnt/archil/bridge/manifest.json")
    print("exec exit:", res.exit_code)
    print(res.stdout)
    if res.stderr:
        print("stderr:", res.stderr[:500])

if __name__ == "__main__":
    main()
