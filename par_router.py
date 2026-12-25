#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Prefix-aware router for LMCache par-test (L0 + L1 + L2).

Endpoints come from a config file (--config, or the INFER_ROUTER_CONFIG env
var; YAML or JSON — see router.example.yaml) or the built-in par-test
defaults below.

Two data planes:
  - L0 (GPU HBM): vLLM KVEvent stream (ZMQ PUB) -> block prefix trie per replica.
  - L1/L2, selected by --mode:
    * coordinator (default): POST /directory/lookup to the coordinator on
      every request (pull mode; always fresh, one RPC per request).
    * kafka: local index fed by consuming the lmcache-cache-events Kafka
      topic (the same stream the coordinator consumes, in an independent
      consumer group). Routing fast path reads the local index with zero
      RPC; cold start (empty index) falls back to directory lookup.

Score: L0_blocks * 4 + L1_chunks * 2 + L2_chunks * 1.
"""
import json
import threading
import time
import urllib.request
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import msgspec
import zmq

from kafka_events_consumer import KafkaEventsConsumer
from vllm.distributed.kv_events import (
    AllBlocksCleared,
    BlockRemoved,
    BlockStored,
    KVEventBatch,
)

# Built-in defaults: the 2-node par-test fleet. Override everything via
# --config <file> (YAML or JSON) or INFER_ROUTER_CONFIG=<file>; see
# router.example.yaml for the full schema.
COORDINATOR_URL = "http://172.53.200.66:41100"
MODEL_NAME = "/home/linseer/offline/model/Qwen2.5-3B-Instruct"

# replica -> vllm endpoint + kv-event zmq endpoint + lmcache instance_id
REPLICAS = {
    "a": {
        "vllm": "http://172.53.200.66:41110",
        "ip": "172.53.200.66",
        "kvevents": "tcp://172.53.200.66:41115",
        "kvevents_replay": "tcp://172.53.200.66:41117",
        "instance": "par-server-a",
    },
    "b": {
        "vllm": "http://172.53.3.98:41111",
        "ip": "172.53.3.98",
        "kvevents": "tcp://172.53.3.98:41116",
        "kvevents_replay": "tcp://172.53.3.98:41118",
        "instance": "par-server-b",
    },
    # PD decode instance (9.169). Only used as the stage-2 target when
    # --pd-decode d is given; excluded from prefill scoring otherwise.
    "d": {
        "vllm": "http://172.30.9.169:41130",
        "ip": "172.30.9.169",
        "kvevents": "tcp://172.30.9.169:41135",
        "kvevents_replay": "tcp://172.30.9.169:41136",
        "instance": "par-server-d",
    },
}

BLOCK_SIZE = 16
# Cap replay so a huge retained history cannot stall the consumer thread;
# the publisher's buffer_steps default is 10_000 batches.
_MAX_REPLAY_BATCHES = 10_000
LISTEN_PORT = 41120


def load_config(path):
    """Load a router config file (YAML or JSON) and apply it to globals.

    Keys (all optional): coordinator_url, model_name, listen_port,
    block_size, replicas (same shape as the REPLICAS dict above).

    Raises:
        FileNotFoundError / ValueError: unreadable file or bad extension.
    """
    import os
    ext = os.path.splitext(path)[1].lower()
    with open(path, "r", encoding="utf-8") as f:
        if ext in (".yaml", ".yml"):
            import yaml
            cfg = yaml.safe_load(f) or {}
        elif ext == ".json":
            cfg = json.load(f)
        else:
            raise ValueError(f"unsupported config extension: {ext}")
    if not isinstance(cfg, dict):
        raise ValueError("config root must be a mapping")

    global COORDINATOR_URL, MODEL_NAME, BLOCK_SIZE, LISTEN_PORT, REPLICAS
    if "coordinator_url" in cfg:
        COORDINATOR_URL = cfg["coordinator_url"]
    if "model_name" in cfg:
        MODEL_NAME = cfg["model_name"]
    if "listen_port" in cfg:
        LISTEN_PORT = int(cfg["listen_port"])
    if "block_size" in cfg:
        BLOCK_SIZE = int(cfg["block_size"])
    if "replicas" in cfg:
        reps = cfg["replicas"]
        if not isinstance(reps, dict) or not reps:
            raise ValueError("config 'replicas' must be a non-empty mapping")
        for name, rc in reps.items():
            for field in ("vllm", "ip", "kvevents", "instance"):
                if field not in rc:
                    raise ValueError(f"replica {name!r} missing field {field!r}")
        REPLICAS = {name: dict(rc) for name, rc in reps.items()}
    return cfg

_instance_map = {}
_instance_lock = threading.Lock()


def refresh_instance_map():
    """Pull ip -> instance_id mapping from coordinator (diagnostics only)."""
    global _instance_map
    try:
        with urllib.request.urlopen(COORDINATOR_URL + "/instances", timeout=10) as resp:
            data = json.loads(resp.read())
        m = {}
        for inst in data.get("instances", []):
            m[inst.get("ip")] = inst.get("instance_id")
        with _instance_lock:
            _instance_map.clear()
            _instance_map.update(m)
        print(f"[router] instance map: {m}")
    except Exception as e:
        print(f"[router] refresh instance map failed: {e}")


# ---------------------------------------------------------------------------
# L0 index: block-level prefix trie per replica, fed by vLLM KVEvents.
# ---------------------------------------------------------------------------

class _TrieNode:
    __slots__ = ("children", "count")

    def __init__(self):
        self.children = {}
        self.count = 0  # number of stored blocks ending here


class L0Index:
    """Prefix trie over block-aligned token tuples.

    Eviction tracking: a side table maps each vLLM block hash to the trie
    node it last landed on. BlockStored records the mapping; BlockRemoved
    looks it up and decrements the node, so the trie tracks real evictions
    instead of growing monotonically. Hashes are only ever compared against
    other hashes from the same engine incarnation, so per-process hash
    seeds are irrelevant.
    """

    def __init__(self):
        self.root = _TrieNode()
        self._lock = threading.Lock()
        self._hash_to_node = {}  # vllm block hash -> (node, block tuple)
        self.evictions_applied = 0
        self.evictions_unknown = 0

    def insert_prefix(self, blocks, block_hashes=None, parent_hash=None):
        """Insert a block chain, extending from the parent's node when given.

        vLLM links each stored range to the block before it via
        ``parent_block_hash``. Ranges that start mid-request (prefix-cache
        hits skip the cached head) extend the chain from the parent's trie
        node; ranges with no parent start at the root. A parent missing from
        the side table means its store event was lost or predates this
        router; dropping the range keeps every trie path contiguous from
        token 0 instead of planting a misaligned sub-chain.
        """
        with self._lock:
            if parent_hash is not None:
                entry = self._hash_to_node.get(parent_hash)
                if entry is None:
                    return  # parent unknown: chain would be misaligned
                node = entry[0]
            else:
                node = self.root
            for i, blk in enumerate(blocks):
                node = node.children.setdefault(blk, _TrieNode())
                node.count += 1
                if block_hashes is not None and i < len(block_hashes):
                    self._hash_to_node[block_hashes[i]] = (node, blk)

    def remove_by_hashes(self, block_hashes):
        """Apply BlockRemoved hashes: decrement mapped nodes.

        A hash with no mapping means the store event predates this router
        (or was lost); counted separately for diagnostics.
        """
        with self._lock:
            for h in block_hashes:
                entry = self._hash_to_node.pop(h, None)
                if entry is None:
                    self.evictions_unknown += 1
                    continue
                node, _blk = entry
                if node.count > 0:
                    node.count -= 1
                self.evictions_applied += 1

    def clear(self):
        with self._lock:
            self.root = _TrieNode()
            self._hash_to_node.clear()

    def stats(self):
        with self._lock:
            return {
                "hash_mappings": len(self._hash_to_node),
                "evictions_applied": self.evictions_applied,
                "evictions_unknown": self.evictions_unknown,
            }

    def count_hits(self, token_ids, block_size):
        n_blocks = len(token_ids) // block_size
        if n_blocks == 0:
            return 0
        with self._lock:
            node = self.root
            hits = 0
            for i in range(n_blocks):
                blk = tuple(token_ids[i * block_size:(i + 1) * block_size])
                node = node.children.get(blk)
                if node is None or node.count <= 0:
                    break
                hits += 1
            return hits


class KVEventConsumer:
    """Subscribe to every replica's KVEvent ZMQ stream and update its L0Index.

    Reliability: each published frame carries an 8-byte big-endian sequence
    number. A gap means batches were lost (PUB is fire-and-forget); the
    consumer then replays from the publisher's ROUTER socket when one is
    configured, or resets the replica's index otherwise. This keeps the
    index self-healing instead of silently drifting.

    Eviction: BlockRemoved carries only block hashes; a side table in
    L0Index maps each hash (seen in BlockStored) to its trie node, so
    removals decrement the exact node. Hashes only ever compare against
    hashes from the same engine incarnation, so per-process hash seeds
    are irrelevant.
    """

    def __init__(self, replicas):
        self.replicas = replicas
        self.indexes = {r: L0Index() for r in replicas}
        self._last_seq = {r: None for r in replicas}
        self._replaying = {r: False for r in replicas}
        self._running = True

    def start(self):
        self._thread = threading.Thread(target=self._run, daemon=True, name="kvevents")
        self._thread.start()

    def _run(self):
        ctx = zmq.Context.instance()
        poller = zmq.Poller()
        socks = {}
        for r, cfg in self.replicas.items():
            s = ctx.socket(zmq.SUB)
            s.setsockopt(zmq.SUBSCRIBE, b"")
            s.setsockopt(zmq.RCVTIMEO, 100)
            s.connect(cfg["kvevents"])
            poller.register(s, zmq.POLLIN)
            socks[s] = r
        dec = msgspec.msgpack.Decoder(KVEventBatch)
        while self._running:
            try:
                events = dict(poller.poll(200))
                for s, r in socks.items():
                    if s in events:
                        try:
                            frames = s.recv_multipart(flags=zmq.NOBLOCK)
                        except zmq.Again:
                            continue
                        if len(frames) < 3:
                            continue
                        seq = int.from_bytes(frames[1], "big")
                        payload = frames[2]
                        try:
                            batch = dec.decode(payload)
                        except Exception as e:
                            print(f"[kvevents] decode error: {e}")
                            continue
                        self._handle_batch(r, batch, seq)
            except Exception as e:
                print(f"[kvevents] loop error: {e}")

    def _handle_batch(self, replica, batch, seq):
        last = self._last_seq[replica]
        if last is None:
            # First batch after (re)start: the publisher's replay buffer may
            # hold earlier stores (e.g. the chat-template blocks every
            # request's parent hash points at). Rebuild from the buffer so
            # parent-linked chains can be extended; fall back to accepting
            # this batch as-is when no replay endpoint exists.
            print(f"[kvevents] {replica}: first batch seq={seq}; replaying history")
            self._recover(replica, 0)
            self._last_seq[replica] = seq
            self._apply_events(replica, batch.events)
            return
        elif seq < last:
            # Engine restarted: its sequence reset to zero. The old index is
            # invalid (new process, new hashes); start fresh instead of
            # replaying against a buffer that no longer contains those seqs.
            print(f"[kvevents] {replica}: engine restart detected "
                  f"(seq {last}->{seq}); resetting index")
            self.indexes[replica].clear()
            self._last_seq[replica] = None
            self._apply_events(replica, batch.events)
            self._last_seq[replica] = seq
            return
        elif seq != last + 1 and not self._replaying[replica]:
            print(f"[kvevents] {replica}: seq gap {last}->{seq} "
                  f"({seq - last - 1} batches lost)")
            self._recover(replica, last + 1)
            return
        self._last_seq[replica] = seq
        self._apply_events(replica, batch.events)

    def _apply_events(self, replica, events):
        idx = self.indexes[replica]
        for ev in events:
            if isinstance(ev, BlockStored):
                # Only GPU (vLLM block) events build the L0 trie. CPU events
                # come from the LMCache connector with chunk-sized blocks
                # (256 tokens) in a different hash space; inserting them would
                # corrupt the block-16 trie.
                if getattr(ev, "medium", None) not in (None, "GPU"):
                    continue
                toks = ev.token_ids or []
                bs = ev.block_size or BLOCK_SIZE
                n = len(toks) // bs
                if n == 0:
                    continue
                blocks = [tuple(toks[i * bs:(i + 1) * bs]) for i in range(n)]
                hashes = ev.block_hashes[:n] if ev.block_hashes else None
                idx.insert_prefix(blocks, hashes,
                                  parent_hash=getattr(ev, "parent_block_hash", None))
            elif isinstance(ev, BlockRemoved):
                idx.remove_by_hashes(ev.block_hashes or [])
            elif isinstance(ev, AllBlocksCleared):
                idx.clear()

    def _recover(self, replica, from_seq):
        """Recover after a PUB gap: replay via ROUTER, else reset the index."""
        cfg = self.replicas[replica]
        replay_ep = cfg.get("kvevents_replay")
        if replay_ep is None:
            print(f"[kvevents] {replica}: no replay endpoint; resetting index")
            self.indexes[replica].clear()
            self._last_seq[replica] = None
            return
        self._replaying[replica] = True
        sock = None
        try:
            ctx = zmq.Context.instance()
            # DEALER, not REQ: the publisher's ROUTER streams many replies per
            # request, and REQ's strict send/recv alternation raises after the
            # first reply. The empty delimiter frame is required so the ROUTER
            # sees [identity, "", seq] (3 frames) as it expects.
            sock = ctx.socket(zmq.DEALER)
            # Unique identity per recovery attempt: the publisher's ROUTER
            # keeps a pipe per identity, and a reused identity after an
            # unclean close can route replies into a dead pipe.
            sock.setsockopt(
                zmq.IDENTITY,
                f"router-{replica}-{time.monotonic_ns()}".encode(),
            )
            sock.setsockopt(zmq.RCVTIMEO, 5000)
            sock.setsockopt(zmq.SNDTIMEO, 5000)
            sock.setsockopt(zmq.LINGER, 0)
            sock.connect(replay_ep)
            # ZMQ connects asynchronously; sending before the TCP+ZMTP
            # handshake completes queues the request but the ROUTER may see
            # it only after its poll interval. Give the connection a moment
            # so the replay request is not lost in the connect window.
            time.sleep(1.0)
            sock.send(b"", zmq.SNDMORE)
            sock.send(from_seq.to_bytes(8, "big"))
            # Reset before applying replayed history: the replay stream
            # re-sends every batch since from_seq, including its stores.
            self.indexes[replica].clear()
            applied = 0
            while applied < _MAX_REPLAY_BATCHES:
                try:
                    frames = sock.recv_multipart()
                except zmq.Again:
                    print(f"[kvevents] {replica}: replay timed out; index reset")
                    self._last_seq[replica] = None
                    return
                if len(frames) < 2:
                    continue
                seq_bytes, payload = frames[-2], frames[-1]
                if int.from_bytes(seq_bytes, "big", signed=True) == -1:
                    break  # END_SEQ marker from the publisher
                seq = int.from_bytes(seq_bytes, "big")
                try:
                    batch = msgspec.msgpack.Decoder(KVEventBatch).decode(payload)
                except Exception as e:
                    print(f"[kvevents] replay decode error: {e}")
                    continue
                self._last_seq[replica] = seq
                self._apply_events(replica, batch.events)
                applied += 1
            print(f"[kvevents] {replica}: replay complete ({applied} batches)")
        except Exception as e:
            print(f"[kvevents] {replica}: replay failed ({e}); index reset")
            self.indexes[replica].clear()
            self._last_seq[replica] = None
        finally:
            if sock is not None:
                sock.close()
            self._replaying[replica] = False

    def stop(self):
        self._running = False


# ---------------------------------------------------------------------------
# L1/L2 local index, fed by the lmcache-cache-events Kafka topic.
# ---------------------------------------------------------------------------

class L12Index:
    """chunk_hash -> per-replica tier counts, updated from CacheEventBatch.

    Fencing: a higher incarnation for an instance_id fences off all its
    previous L1 placements (DRAM is volatile); L2 placements survive.
    """

    def __init__(self, replicas):
        self.replicas = replicas
        # instance_id -> {chunk_hash: {"l1": n, "l2": m}}
        self._table = {cfg["instance"]: {} for cfg in replicas.values()}
        self._incarnation = {}
        self._lock = threading.Lock()
        self.batches_seen = 0
        self.entries_seen = 0

    def apply_batch(self, batch):
        """Apply one CacheEventBatch (dict form, as posted to /events)."""
        inst = batch.get("instance_id", "")
        inc = int(batch.get("incarnation", 0))
        etype = batch.get("event_type", "")
        tier = batch.get("tier", "")
        entries = batch.get("entries", [])
        with self._lock:
            self.batches_seen += 1
            self.entries_seen += len(entries)
            prev_inc = self._incarnation.get(inst)
            if prev_inc is None or inc > prev_inc:
                # first sight or restart: fence volatile L1 state
                tbl = self._table.get(inst)
                if tbl is not None:
                    for rec in tbl.values():
                        rec["l1"] = 0
                self._incarnation[inst] = inc
            tbl = self._table.get(inst)
            if tbl is None:
                return  # unknown instance (e.g. another fleet); ignore
            if etype not in ("store", "delete") or tier not in ("l1", "l2"):
                return
            for e in entries:
                key = e.get("key", {})
                h = key.get("chunk_hash_hex", "")
                if not h:
                    continue
                rec = tbl.setdefault(h, {"l1": 0, "l2": 0})
                if etype == "store":
                    rec[tier] += 1
                else:
                    rec[tier] = max(0, rec[tier] - 1)
                    if rec["l1"] == 0 and rec["l2"] == 0:
                        del tbl[h]

    def count_hits(self, chunk_hashes):
        """Return {replica: {"l1": n, "l2": m}} for the given chunk hashes."""
        out = {r: {"l1": 0, "l2": 0} for r in self.replicas}
        with self._lock:
            for r, cfg in self.replicas.items():
                tbl = self._table.get(cfg["instance"], {})
                for h in chunk_hashes:
                    rec = tbl.get(h)
                    if rec:
                        out[r]["l1"] += rec["l1"]
                        out[r]["l2"] += rec["l2"]
        return out

    def stats(self):
        with self._lock:
            return {
                "batches_seen": self.batches_seen,
                "entries_seen": self.entries_seen,
                "instances": {i: len(t) for i, t in self._table.items()},
            }


_l12 = None  # built in main() once the config (hence REPLICAS) is final


def _l12_index():
    """Lazily build the L1/L2 index against the configured replicas."""
    global _l12
    if _l12 is None:
        _l12 = L12Index(REPLICAS)
    return _l12


_hasher = None
_hasher_lock = threading.Lock()


def hash_chunks(token_ids):
    """Compute LMCache chunk hashes for a token sequence.

    Reuses LMCache's own TokenHasher (blake3 rolling prefix chain over
    256-token chunks) so the hashes are byte-identical to what servers
    stored and the coordinator's directory holds.
    """
    global _hasher
    with _hasher_lock:
        if _hasher is None:
            from lmcache.v1.multiprocess.token_hasher import TokenHasher
            _hasher = TokenHasher(chunk_size=256, hash_algorithm="blake3")
        return [h.hex() for h in _hasher.compute_chunk_hashes(list(token_ids))]


# ---------------------------------------------------------------------------
# Directory lookup fallback (cold start / diagnostics)
# ---------------------------------------------------------------------------

def lookup_hits_via_coordinator(token_ids):
    """Query coordinator directory; return {replica: {"l1": n, "l2": m}}."""
    body = json.dumps({
        "token_ids": token_ids,
        "model_name": MODEL_NAME,
        "world_size": 1,
        "cache_salt": "",
    }).encode()
    req = urllib.request.Request(
        COORDINATOR_URL + "/directory/lookup",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    hits = {r: {"l1": 0, "l2": 0} for r in REPLICAS}
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read())
        with _instance_lock:
            ip2inst = dict(_instance_map)
        for entry in data.get("results", []):
            for p in entry.get("placements", []):
                tier = p.get("tier")
                if tier not in ("l1", "l2"):
                    continue
                for r, cfg in REPLICAS.items():
                    if p["instance_id"] == ip2inst.get(cfg["ip"]):
                        hits[r][tier] += 1
    except Exception:
        pass
    return hits


# ---------------------------------------------------------------------------
# Routing decision
# ---------------------------------------------------------------------------

_stats_lock = threading.Lock()
STATS = {
    "total": 0,
    "routed_by_cache": 0,
    "routed_by_fallback": 0,
    "per_replica": {},
    "last_hits": {"a": {"l0": 0, "l1": 0, "l2": 0}, "b": {"l0": 0, "l1": 0, "l2": 0}},
    "last_mode": "none",
    "l12_source": "none",  # "local" | "coordinator" | "none"
    "pd_prefill_per_replica": {},
}

_consumer = None


def score(hits):
    """L0 (GPU direct) > L1 (DRAM) > L2 (SSD)."""
    return {r: h["l0"] * 4 + h["l1"] * 2 + h["l2"] for r, h in hits.items()}


def pick_replica(token_ids):
    """Return (replica, hits, mode, source). Excludes the PD decode replica."""
    pool = {r: cfg for r, cfg in REPLICAS.items() if r != PD_DECODE}
    l0 = {r: _consumer.indexes[r].count_hits(token_ids, BLOCK_SIZE) if _consumer else 0
          for r in pool}

    # fast path: local L1/L2 index
    l12 = _l12_index().count_hits(hash_chunks(token_ids))
    src = "local"
    if _l12_index().stats()["batches_seen"] == 0:
        # cold start: fall back to coordinator lookup
        l12 = lookup_hits_via_coordinator(token_ids)
        src = "coordinator"

    hits = {r: {"l0": l0[r], **l12[r]} for r in pool}
    if POLICY == "round_robin":
        # baseline: bypass L0/L1/L2 scoring, pure round-robin over the pool
        with _stats_lock:
            STATS["rr"] = (STATS.get("rr", 0) + 1) % len(pool)
        return list(pool)[STATS["rr"]], hits, "round_robin", src
    sc = score(hits)
    best = max(sc, key=lambda r: sc[r])
    if sc[best] > 0:
        mode = "l0" if hits[best]["l0"] > 0 else ("l1" if hits[best]["l1"] > 0 else "l2")
        return best, hits, mode, src
    with _stats_lock:
        STATS["rr"] = (STATS.get("rr", 0) + 1) % len(pool)
        idx = STATS["rr"]
    return list(pool)[idx], hits, "fallback", src


_tokenizer = None
_tok_lock = threading.Lock()


def get_tokenizer():
    global _tokenizer
    with _tok_lock:
        if _tokenizer is None:
            from transformers import AutoTokenizer
            _tokenizer = AutoTokenizer.from_pretrained(MODEL_NAME)
        return _tokenizer


def forward(replica, path, body, headers):
    """POST to a replica; return (status, body).

    Raises URLError when the replica is unreachable (caller fails over).
    """
    return forward_url(REPLICAS[replica]["vllm"] + path, body)


def forward_url(url, body):
    """POST a JSON body to an absolute URL; return (status, body).

    Raises URLError when the target is unreachable (caller fails over).
    """
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=300) as resp:
        return resp.status, resp.read()


def http_post(url, body, timeout=10):
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, resp.read()


# ---------------------------------------------------------------------------
# PD disaggregation: two-stage orchestration with prefix-aware P selection.
#
# Protocol (vLLM 0.31 NIXL pull mode, verified against pull_scheduler.py):
#   Stage 1 (prefill): POST to the picked P with kv_transfer_params =
#     {"do_remote_decode": true} and max_tokens=1. The "decode" flag tells the
#     P-side scheduler to expose its blocks after prefill; P returns its own
#     kv_transfer_params (remote_engine_id/remote_request_id/remote_host/
#     remote_port/remote_block_ids/do_remote_prefill=true/...) in the
#     response body. (Sending do_remote_prefill to P instead crashes it:
#     update_state_after_alloc asserts num_external_tokens == 0.)
#   Stage 2 (decode): POST the original request to D with the P-reported
#     params as kv_transfer_params. D's NixlConnector sees do_remote_prefill
#     plus the remote_* fields and pulls the KV from P over NIXL.
# ---------------------------------------------------------------------------

PD_DECODE = None  # decode replica name, set from --pd-decode in main()
POLICY = "cache_aware"  # --policy: cache_aware | round_robin (A/B baseline)


def _prefill_pool():
    """Routable replicas: all configured ones except the PD decode instance."""
    return [r for r in REPLICAS if r != PD_DECODE]


def pd_two_stage(req, token_ids, path, body):
    """Run the PD two-stage flow; return (status, response_body, p_replica).

    P selection reuses the L0/L1/L2 scoring; ties and zero-score requests
    fall back to round-robin over the prefill pool. Stage-1 failures fail
    over to the next P candidate; a stage-2 failure is returned verbatim
    (the KV is already at D's peer, retrying elsewhere wastes the prefill).
    """
    # P selection honors --policy; the round_robin override lives inside
    # pick_replica, shared with the plain routing path.
    p, hits, mode, src = pick_replica(token_ids)
    candidates = [p] + [r for r in _prefill_pool() if r != p]

    stage1 = dict(req)
    stage1["max_tokens"] = 1
    stage1["stream"] = False
    stage1["kv_transfer_params"] = {"do_remote_decode": True}
    s1_body = json.dumps(stage1).encode()

    for r in candidates:
        try:
            status, resp = forward(r, path, s1_body, None)
        except urllib.error.URLError as e:
            print(f"[pd] stage-1 P {r} unreachable ({e}); next candidate")
            continue
        if status != 200:
            print(f"[pd] stage-1 P {r} returned {status}; next candidate")
            continue
        try:
            s1 = json.loads(resp)
        except Exception:
            print(f"[pd] stage-1 P {r} response not JSON; next candidate")
            continue
        kvt = (s1.get("kv_transfer_params")
               or s1.get("choices", [{}])[0].get("kv_transfer_params"))
        if not kvt:
            # P could not expose its KV (e.g. prompt shorter than one block);
            # decode must recompute. Still send to D so the request completes.
            print(f"[pd] stage-1 P {r} returned no kv_transfer_params; "
                  f"decode will recompute")
            kvt = {}
        stage2 = dict(req)
        if kvt:
            stage2["kv_transfer_params"] = kvt
        try:
            status, resp = forward(PD_DECODE, path, json.dumps(stage2).encode(), None)
        except urllib.error.URLError as e:
            print(f"[pd] stage-2 decode {PD_DECODE} unreachable ({e})")
            return 502, b'{"error":"decode instance unreachable"}', r
        print(f"[pd] P={r} ({mode}, src={src}) hits={hits} -> D={PD_DECODE} "
              f"[stage2 {status}]")
        return status, resp, r
    return 502, b'{"error":"all prefill instances unreachable"}', None


# ---------------------------------------------------------------------------
# HTTP handlers: router entry (41120)
# ---------------------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        print(f"[router] {self.address_string()} {fmt % args}")

    def _send(self, code, payload, ctype="application/json"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        if self.path == "/health":
            self._send(200, b'{"status":"ok"}')
        elif self.path == "/stats":
            with _stats_lock:
                s = dict(STATS)
            s["l12_index"] = _l12_index().stats()
            if _consumer is not None:
                s["l0_index"] = {r: _consumer.indexes[r].stats()
                                 for r in REPLICAS}
            self._send(200, json.dumps(s).encode())
        else:
            self._send(404, b'{"error":"not found"}')

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            self._send(404, b'{"error":"not found"}')
            return
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        try:
            req = json.loads(body)
        except Exception:
            self._send(400, b'{"error":"invalid json"}')
            return

        # vLLM links stored ranges via parent_block_hash; the router relies
        # on those links (plus a full-history replay on first batch) to keep
        # the L0 trie aligned, so no request-level opt-in is needed here.

        try:
            tok = get_tokenizer()
            enc = tok.apply_chat_template(req["messages"], add_generation_prompt=True, tokenize=True)
            token_ids = list(enc.input_ids) if hasattr(enc, "input_ids") else list(enc)
        except Exception as e:
            self._send(500, f'{{"error":"tokenize failed: {e}"}}'.encode())
            return

        replica, hits, mode, src = pick_replica(token_ids)
        with _stats_lock:
            STATS["total"] += 1
            STATS["per_replica"][replica] = STATS["per_replica"].get(replica, 0) + 1
            STATS["last_hits"] = hits
            STATS["last_mode"] = mode
            STATS["l12_source"] = src
            if mode in ("l0", "l1", "l2"):
                STATS["routed_by_cache"] += 1
            else:
                STATS["routed_by_fallback"] += 1

        print(f"[router] tokens={len(token_ids)} hits={hits} -> replica {replica} ({mode}, src={src})")

        if PD_DECODE is not None:
            # PD mode: two-stage orchestration with prefix-aware P choice.
            status, resp_body, p = pd_two_stage(req, token_ids, self.path, body)
            with _stats_lock:
                if p is not None:
                    STATS["pd_prefill_per_replica"][p] = (
                        STATS["pd_prefill_per_replica"].get(p, 0) + 1)
            self._send(status, resp_body)
            return

        # Failover: if the picked replica is unreachable (URLError, e.g.
        # connection refused / no route), try the remaining replicas in
        # scoring order before giving up. HTTP errors are returned verbatim.
        candidates = [replica] + [r for r in REPLICAS if r != replica]
        status, resp_body = 502, b'{"error":"all replicas unreachable"}'
        for r in candidates:
            try:
                status, resp_body = forward(r, self.path, body, self.headers)
                break
            except urllib.error.URLError as e:
                print(f"[router] forward to {r} failed ({e}); failing over")
                continue
        self._send(status, resp_body)


if __name__ == "__main__":
    import argparse
    import os
    import socket

    # K8s pipes stdout with full buffering; flush so kubectl logs shows
    # routing decisions in real time.
    import functools
    print = functools.partial(print, flush=True)  # noqa: A001

    ap = argparse.ArgumentParser()
    ap.add_argument("--config",
                    default=os.environ.get("INFER_ROUTER_CONFIG"),
                    help="router config file (YAML or JSON); also settable via "
                         "the INFER_ROUTER_CONFIG env var. See "
                         "router.example.yaml. Without it the built-in "
                         "par-test defaults are used.")
    ap.add_argument("--mode", choices=["coordinator", "kafka"],
                    default="coordinator",
                    help="L1/L2 data plane: 'coordinator' = POST lookup per "
                         "request (pull), 'kafka' = local index from the "
                         "cache-events topic (push)")
    ap.add_argument("--kafka-bootstrap", default="172.53.200.66:9092")
    ap.add_argument("--kafka-topic", default="lmcache-cache-events")
    ap.add_argument("--kafka-group", default=None,
                    help="consumer group; default infer-router-<POD_NAME> so "
                         "each router replica gets the full stream")
    ap.add_argument("--kafka-replay", action="store_true",
                    help="rebuild the local index by replaying the topic's "
                         "retained history from the earliest offset "
                         "(ignores committed group offsets)")
    ap.add_argument("--pd-decode", default=None, metavar="REPLICA",
                    help="enable PD disaggregation: the named replica acts as "
                         "the decode instance; all other replicas form the "
                         "prefill pool selected by --policy")
    ap.add_argument("--policy", choices=["cache_aware", "round_robin"],
                    default="cache_aware",
                    help="replica (or prefill-P) selection strategy: "
                         "'cache_aware' = L0/L1/L2 scoring (default), "
                         "'round_robin' = pure round-robin baseline for "
                         "A/B comparisons. Works with and without --pd-decode.")
    args = ap.parse_args()
    if args.config:
        cfg = load_config(args.config)
        print(f"[router] config loaded from {args.config}: "
              f"{len(REPLICAS)} replicas, coordinator {COORDINATOR_URL}")
    if args.kafka_group is None:
        # hostNetwork pods share the node hostname; prefer POD_NAME when set
        ident = os.environ.get("POD_NAME") or socket.gethostname()
        args.kafka_group = f"infer-router-{ident}"

    POLICY = args.policy
    if args.pd_decode:
        if args.pd_decode not in REPLICAS:
            raise SystemExit(f"--pd-decode {args.pd_decode!r} is not a configured replica")
        PD_DECODE = args.pd_decode
        print(f"[router] PD mode: decode={PD_DECODE}, prefill pool="
              f"{[r for r in REPLICAS if r != PD_DECODE]}")
    print(f"[router] replica selection policy={POLICY}"
          f"{' (baseline)' if POLICY == 'round_robin' else ''}")

    refresh_instance_map()
    _consumer = KVEventConsumer(REPLICAS)
    _consumer.start()

    if args.mode == "kafka":
        _kafka = KafkaEventsConsumer(
            bootstrap_servers=args.kafka_bootstrap,
            on_batch=_l12_index().apply_batch,
            topic=args.kafka_topic,
            group_id=args.kafka_group,
            replay_history=args.kafka_replay,
        )
        _kafka.start()
        print(f"[router] L1/L2 via Kafka topic {args.kafka_topic!r}")
    else:
        print("[router] L1/L2 via coordinator directory lookup (POST per request)")

    server = ThreadingHTTPServer(("0.0.0.0", LISTEN_PORT), Handler)
    print(f"[router] listening on 0.0.0.0:{LISTEN_PORT} (L0+L1+L2 aware, {args.mode} mode)")
    server.serve_forever()
