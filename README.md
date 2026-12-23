# infer-router

Prefix-aware LLM inference request router for LMCache + vLLM. Before a request
reaches a vLLM replica, the router scores every replica's KV cache prefix-hit
state across three tiers and routes to the "hottest" one, cutting TTFT.

Validated on a 2-replica K8s cluster (LMCache 0.5.7 coordinator/server +
vLLM 0.31.0 + LMCacheMPConnector, Qwen2.5-3B-Instruct):
cold 0.92s -> cache-hit 0.35s (2.7x); tap local-index mode 0.327s (~11x).

## Three-tier awareness

| Tier | Location | Data plane | Weight |
|------|----------|-----------|--------|
| L0 | vLLM GPU HBM prefix cache (16-token blocks) | vLLM `--kv-events-config` ZMQ PUB -> router SUB -> block prefix trie | x4 |
| L1 | LMCache server DRAM (256-token chunks) | tap proxy side-channel parse of server->coordinator `/events` | x2 |
| L2 | LMCache server SSD (fs_native) | same tap side-channel | x1 |

Score per replica: `L0_blocks*4 + L1_chunks*2 + L2_chunks*1`; all-miss falls
back to round-robin.

## Two data planes

1. **L0**: each vLLM replica publishes KV cache events (ZMQ). The router
   subscribes, typed-decodes `KVEventBatch` (msgspec), and maintains a block
   prefix trie per replica.
2. **L1/L2 (tap proxy)**: the router listens on port 41121 as a transparent
   full-method proxy in front of the coordinator. LMCache servers POST cache
   events there; the router parses them into a local index
   (`instance_id -> {chunk_hash: {l1, l2}}`) and forwards everything to the
   real coordinator. Routing reads the local index with zero RPC; cold start
   falls back to coordinator `/directory/lookup`.

Chunk hashes are byte-identical to what servers store because the router
reuses LMCache's own `TokenHasher` (blake3 rolling prefix chain, 256-token
chunks). Incarnation fencing: a higher incarnation for an instance clears its
volatile L1 entries; L2 (SSD) survives restarts.

## Repository layout

```
par_router.py              # the router (single file: ZMQ SUB + tap proxy + scoring)
deploy/par_manifest.yaml   # full par-test stack: coordinator + 2 servers + 2 vLLM
deploy/par_router_pod.yaml # router pod manifest
validation/                # E2E / fencing / latency validation scripts
assets/                    # architecture diagrams
```

## Deploy

```bash
# 1. the stack (coordinator, LMCache servers, vLLM replicas)
kubectl apply -f deploy/par_manifest.yaml

# 2. the router (hostNetwork, code mounted from host)
kubectl apply -f deploy/par_router_pod.yaml
```

Key prefix-awareness flags (see `deploy/par_manifest.yaml`):

- vLLM: `--kv-events-config '{"enable_kv_cache_events":true,"publisher":"zmq","endpoint":"tcp://*:41115"}'`
  (endpoint MUST be `tcp://*:port`; a concrete IP makes ZMQ connect instead of
  bind and silently fails)
- LMCache server: `--coordinator-url http://<router>:41121` (the tap port),
  `--instance-id <fixed-id>`, `--coordinator-event-reporting`

## Validate

```bash
python validation/tap_e2e.py       # fresh prompt -> repeat -> local-index hit
python validation/tap_l2.py        # restart server -> L2-only hit (fencing)
python validation/l0_e2e.py        # same prompt -> L0 trie hit
python validation/tap_latency.py   # coordinator lookup vs local index latency
```

## Known pitfalls (LMCache 0.5.7 / vLLM 0.31)

- KVEvent endpoint must be `tcp://*:port`, not a concrete IP (bind vs connect).
- msgspec array_like encoding requires typed decode: `Decoder(KVEventBatch)`.
- The tap must proxy ALL methods (registration heartbeat, discovery, config),
  not just POST `/events`, or servers fail to register.
- After an LMCache server restart, vLLM's ZMQ connection does not reconnect;
  restart the vLLM pod.
- Router-side tokenization must go through the chat template, and `/tokenize`
  needs the served model name.
