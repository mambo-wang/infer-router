#!/usr/bin/env python3
"""E2E validation of tap-proxy mode.

1. Fresh prompt via router -> fallback (or partial cache).
2. Same prompt again -> local L1/L2 index (tap-fed) + L0 trie should hit.
3. Verify stats: l12_source should be "local" (not "coordinator").
"""
import sys
sys.stdout.reconfigure(encoding="utf-8", errors="replace")
import json
import time
import urllib.request

ROUTER = "http://172.53.200.66:41120"
SERVED = "qwen2.5-3b"

SEED = f"tap-e2e-{int(time.time())}"
PREFIX = (
    "The architecture of modern cloud platforms rests on virtualization, "
    "containerization, and orchestration technologies working in concert. "
) * 30
prompt = f"{SEED}\n{PREFIX}\nSummarize the passage above in one sentence."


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


print("=== request 1 (fresh prompt) ===")
t1, r1 = chat(ROUTER, prompt)
s = stats()
print(f"latency: {t1:.3f}s, mode={s['last_mode']}, src={s.get('l12_source')}, hits={s['last_hits']}")
print(f"l12_index: {s.get('l12_index')}")

time.sleep(3)

print("\n=== request 2 (same prompt; expect local-index hit) ===")
t2, r2 = chat(ROUTER, prompt)
s = stats()
print(f"latency: {t2:.3f}s, mode={s['last_mode']}, src={s.get('l12_source')}, hits={s['last_hits']}")
print(f"l12_index: {s.get('l12_index')}")

print("\n=== SUMMARY ===")
print(f"req1: {t1:.3f}s ({s['last_mode']})")
print(f"req2: {t2:.3f}s")
ok = s.get('l12_source') == 'local' and s['last_mode'] in ('l0', 'l1', 'l2')
print(f"tap mode working: {'YES' if ok else 'CHECK'}")
