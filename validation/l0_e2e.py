#!/usr/bin/env python3
"""E2E: verify L0 (GPU) awareness in routing.

1. Send a fresh long prompt via router -> routed somewhere (fallback or cache).
2. Send the SAME prompt again -> L0 trie should hit on the replica that served it.
3. Check router stats: last_mode should be 'l0' (L0 weight 4 beats L1 weight 2).
"""
import sys
sys.stdout.reconfigure(encoding="utf-8", errors="replace")
import json
import time
import urllib.request

ROUTER = "http://172.53.200.66:41120"
SERVED = "qwen2.5-3b"

# fresh unique prompt
SEED = f"l0route-{int(time.time())}"
PREFIX = (
    "The evolution of operating system kernels reflects decades of engineering "
    "trade-offs between throughput, latency, fairness, and protection. "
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


print("=== request 1 (fresh prompt, expect fallback or partial cache) ===")
t1, r1 = chat(ROUTER, prompt)
print(f"latency: {t1:.3f}s, completion: {r1['choices'][0]['message']['content'][:50]!r}")
print("stats:", json.dumps(stats(), indent=2))

time.sleep(3)  # let KVEvent batches flush

print("\n=== request 2 (same prompt; expect L0 hit on the serving replica) ===")
t2, r2 = chat(ROUTER, prompt)
print(f"latency: {t2:.3f}s")
print("stats:", json.dumps(stats(), indent=2))
