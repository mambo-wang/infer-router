# infer-router

Prefix-aware LLM inference request router for LMCache + vLLM. Before a request
reaches a vLLM replica, the router scores every replica's KV cache prefix-hit
state across three tiers and routes to the "hottest" one, cutting TTFT.

Validated on a 2-replica K8s cluster (LMCache 0.5.7 coordinator/server +
vLLM 0.31.0 + LMCacheMPConnector, Qwen2.5-3B-Instruct):
cold 0.92s -> cache-hit 0.35s (2.7x); Kafka local-index mode 0.337s.

## Quick start

```bash
pip install -r requirements.txt

# point the router at YOUR fleet (edit a copy of the example config)
cp router.example.yaml router.yaml

# start (default: coordinator pull mode, port 41120)
./run.sh --config router.yaml

# or: Kafka local-index mode
./run.sh --config router.yaml --mode kafka
```

Without `--config`, the built-in par-test defaults are used (also settable
via the `INFER_ROUTER_CONFIG` env var). Health/stats: `GET :41120/health`,
`GET :41120/stats`.

## Three-tier awareness

| Tier | Location | Data plane | Weight |
|------|----------|-----------|--------|
| L0 | vLLM GPU HBM prefix cache (16-token blocks) | vLLM `--kv-events-config` ZMQ PUB -> router SUB -> block prefix trie | x4 |
| L1 | LMCache server DRAM (256-token chunks) | Kafka topic consumed by every router replica | x2 |
| L2 | LMCache server SSD (fs_native) | same Kafka topic | x1 |

Score per replica: `L0_blocks*4 + L1_chunks*2 + L2_chunks*1`; all-miss falls
back to round-robin.

## Two data planes

1. **L0**: each vLLM replica publishes KV cache events (ZMQ). The router
   subscribes, typed-decodes `KVEventBatch` (msgspec), and maintains a block
   prefix trie per replica.
2. **L1/L2**, selected by `--mode`:
   - `coordinator` (default): the router POSTs `/directory/lookup` to the
     coordinator on every request. Always fresh, one RPC per request, no
     Kafka dependency.
   - `kafka`: LMCache servers publish cache events to a Kafka topic
     (`--coordinator-event-transport kafka`); the coordinator and every router
     replica consume the same topic in **independent consumer groups**, so N
     router replicas each hold a full local index and make identical routing
     decisions. No shared state, scale freely. Cold start (empty index) falls
     back to coordinator lookup.

Chunk hashes are byte-identical to what servers store because the router
reuses LMCache's own `TokenHasher` (blake3 rolling prefix chain, 256-token
chunks). Incarnation fencing: a higher incarnation for an instance clears its
volatile L1 entries; L2 (SSD) survives restarts.

## Multi-replica router

```
LMCache server ──publish──▶ Kafka topic ──┬──▶ coordinator (group: lmcache-coordinator)
                                            ├──▶ router-1 (group: infer-router-<pod-1>)
                                            └──▶ router-2 (group: infer-router-<pod-2>)
```

Each router replica uses its own consumer group (default
`infer-router-<POD_NAME>`), so every replica receives the full event stream.
hostNetwork pods bind port 41120, so run one replica per node
(`podAntiAffinity` in `deploy/par_router_deploy_kafka.yaml`).

Validated on a 2-node cluster: both replicas converged to identical indexes
(batches_seen=26, entries_seen=22) and made the same routing decision
(mode=l1, hits={l1: 2, l2: 2}) for the same prompt.

## Install

```bash
pip install -r requirements.txt
```

Notes:

- `vllm` and `lmcache` are imported only for `vllm.distributed.kv_events`
  types and LMCache's `TokenHasher` — no GPU stack is exercised at runtime.
  Their versions must match the serving stack so `KVEventBatch` msgspec
  schemas and chunk hashes stay byte-identical across router and servers.
- Offline/air-gapped K8s: the deploy manifests reuse the vLLM+LMCache
  serving image (which already ships everything except confluent-kafka) and
  inject confluent-kafka from a hostPath via `PYTHONPATH` — see
  `deploy/par_router_deploy_kafka.yaml`.

## Repository layout

```
par_router.py              # the router (ZMQ SUB + Kafka consumer + scoring)
kafka_events_consumer.py   # Kafka consumer thread (L1/L2 data plane)
requirements.txt           # pip-installable dependency list
router.example.yaml        # config template (replicas, coordinator, model)
run.sh                     # one-shot launcher with dependency check
deploy/kafka.yaml          # Kafka broker (KRaft single-node, hostNetwork)
deploy/par_manifest_kafka.yaml   # full stack: coordinator + 2 servers + 2 vLLM (Kafka transport)
deploy/par_router_pod_kafka.yaml # router pod manifest (single replica)
deploy/par_router_deploy_kafka.yaml # router Deployment, N replicas
validation/l0_e2e.py       # same prompt -> L0 trie hit
assets/                    # architecture diagrams
```

## Deploy

```bash
# 0. Kafka broker (KRaft single-node, hostNetwork; image must be in your registry)
kubectl apply -f deploy/kafka.yaml

# 1. the stack with Kafka event transport
kubectl apply -f deploy/par_manifest_kafka.yaml

# 2. N-replica router Deployment (one per node; podAntiAffinity)
kubectl apply -f deploy/par_router_deploy_kafka.yaml
```

Key prefix-awareness flags (see `deploy/par_manifest_kafka.yaml`):

- vLLM: `--kv-events-config '{"enable_kv_cache_events":true,"publisher":"zmq","endpoint":"tcp://*:41115","replay_endpoint":"tcp://*:41117"}'`
  (endpoint MUST be `tcp://*:port`; a concrete IP makes ZMQ connect instead of
  bind and silently fails; replay_endpoint enables the publisher's ROUTER
  socket so the router can recover missed batches after a disconnect)
- LMCache server: `--coordinator-event-transport kafka
  --coordinator-kafka-bootstrap-servers <broker>:9092` (`--coordinator-url`
  still points at the real coordinator for registration/lookup),
  `--instance-id <fixed-id>`, `--coordinator-event-reporting`
- coordinator: `--event-transport kafka --kafka-bootstrap-servers <broker>:9092`
- router: `--mode kafka` for the local-index data plane; omit it (or
  `--mode coordinator`) for per-request POST lookup. In kafka mode the
  consumer group defaults to `infer-router-<POD_NAME>`, so every replica
  gets the full stream.
- server/coordinator/router pods need `confluent-kafka` on `PYTHONPATH`
  (mounted from a hostPath; the wheel bundles librdkafka, no system deps)

## Validate

```bash
python validation/l0_e2e.py        # same prompt -> L0 trie hit
```

## Known pitfalls (LMCache 0.5.7 / vLLM 0.31)

- KVEvent endpoint must be `tcp://*:port`, not a concrete IP (bind vs connect).
- msgspec array_like encoding requires typed decode: `Decoder(KVEventBatch)`.
- After an LMCache server restart, vLLM's ZMQ connection does not reconnect;
  restart the vLLM pod.
- Router-side tokenization must go through the chat template, and `/tokenize`
  needs the served model name.
- Kafka broker on hostNetwork: `KAFKA_LISTENERS` CONTROLLER entry must use the
  node IP (not 0.0.0.0) or StorageTool rejects it as nonroutable; the broker
  data dir needs `chown 1000:1000` (container runs as appuser).
- hostNetwork router replicas bind the same port (41120): one replica per
  node, enforced by podAntiAffinity; a stale ReplicaSet from a previous
  config can deadlock rolling updates (delete it).
- hostNetwork pod hostname is the node name; use `POD_NAME` (fieldRef
  metadata.name) as the consumer-group suffix to tell replicas apart.
- L0 eviction tracking: `BlockRemoved` events carry only block hashes, but
  `BlockStored` events pair each hash with its tokens, so the router keeps a
  `hash -> trie node` side table and applies removals exactly. PUB frames
  carry sequence numbers; on a gap the router replays from the publisher's
  `replay_endpoint` (or resets that replica's index when none is
  configured) instead of drifting.
