#!/usr/bin/env python3
"""Verify tap index fencing: restart server-b (clear L1, keep L2), then
route the same prompt -> should hit L2 only via local index.

Requires: SSH access to the cluster node (env SSH_HOST / SSH_USER / SSH_PASS).
"""
import os
import sys
sys.stdout.reconfigure(encoding="utf-8", errors="replace")
import json
import time
import urllib.request
import paramiko

ROUTER = "http://172.53.200.66:41120"
SERVED = "qwen2.5-3b"
SSH_HOST = os.environ.get("SSH_HOST", "172.53.200.66")
SSH_USER = os.environ.get("SSH_USER", "linseer")
SSH_PASS = os.environ.get("SSH_PASS")

# reuse the prompt from tap e2e
SEED_FILE = os.path.join(os.path.dirname(__file__), "tap_prompt.json")
try:
    with open(SEED_FILE) as f:
        prompt = json.load(f)["prompt"]
except FileNotFoundError:
    SEED = f"tap-l2-{int(time.time())}"
    PREFIX = (
        "The architecture of modern cloud platforms rests on virtualization, "
        "containerization, and orchestration technologies working in concert. "
    ) * 30
    prompt = f"{SEED}\n{PREFIX}\nSummarize the passage above in one sentence."
    with open(SEED_FILE, "w") as f:
        json.dump({"prompt": prompt}, f)


def chat(url, text, max_tokens=8, timeout=300):
    body = json.dumps({
        "model": SERVED,
        "messages": [{"role": "user", "content": text}],
        "max_tokens": max_tokens,
        "temperature": 0.0,
    }).encode()
    req = urllib.request.Request(url + "/v1/chat/completions", data=body,
                                 headers={"Content-Type": "application/json"})
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read())
    return time.time() - t0, data


def stats():
    with urllib.request.urlopen(ROUTER + "/stats", timeout=10) as r:
        return json.loads(r.read())


if not SSH_PASS:
    sys.exit("Set SSH_PASS (and optionally SSH_HOST / SSH_USER) first.")

cli = paramiko.SSHClient()
cli.set_missing_host_key_policy(paramiko.AutoAddPolicy())
cli.connect(SSH_HOST, username=SSH_USER, password=SSH_PASS, timeout=15)


def run(c, t=120):
    print(f"\n--- $ {c[:120]}")
    stdin, stdout, stderr = cli.exec_command(c, timeout=t)
    out = stdout.read().decode(errors="replace") or ""
    err = stderr.read().decode(errors="replace") or ""
    if out.strip():
        print(out.strip()[-1500:])
    if err.strip():
        print("[stderr]", err.strip()[-300:])
    return out


# 1. restart server-b (clears its L1 DRAM; L2 SSD persists)
print("=== restart server-b ===")
run("kubectl -n par-test delete pod -l app=lmcache-server-b --grace-period=2")
run("sleep 15 && kubectl -n par-test get pods | grep server-b")

# 2. restart vllm-b (ZMQ reconnect)
print("\n=== restart vllm-b ===")
run("kubectl -n par-test delete pod -l app=vllm-b --grace-period=2")
for i in range(16):
    time.sleep(30)
    b = run("curl -s -o /dev/null -w '%{http_code}' --max-time 3 http://172.53.3.98:41111/v1/models")
    if b.strip() == "200":
        print(f"\n*** vllm-b ready after {(i+1)*30}s")
        break

# 3. warmup vllm-b (first-request jitter)
print("\n=== warmup vllm-b ===")
t, _ = chat("http://172.53.3.98:41111", "Say OK.", max_tokens=3)
print(f"warmup: {t:.3f}s")

# 4. route the cached prompt -> expect L2-only hit on b via LOCAL index
print("\n=== route cached prompt (expect L2 hit, src=local) ===")
t, resp = chat(ROUTER, prompt)
s = stats()
print(f"latency: {t:.3f}s, mode={s['last_mode']}, src={s.get('l12_source')}, hits={s['last_hits']}")
print(f"l12_index: {s.get('l12_index')}")

# 5. again -> L1 refilled
print("\n=== again (expect L1 hit) ===")
t, resp = chat(ROUTER, prompt)
s = stats()
print(f"latency: {t:.3f}s, mode={s['last_mode']}, src={s.get('l12_source')}, hits={s['last_hits']}")

cli.close()
print("\ndone")
