#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Prefix-aware router for LMCache par-test (L0 + L1 + L2).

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
import urllib.request
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import msgspec
import zmq

from kafka_events_consumer import KafkaEventsConsumer
from vllm.distributed.kv_events import (
    AllBlocksCleared,
    BlockStored,
    KVEventBatch,
)

COORDINATOR_URL = "http://172.53.200.66:41100"
MODEL_NAME = "/home/linseer/offline/model/Qwen2.5-3B-Instruct"

# replica -> vllm endpoint + kv-event zmq endpoint + lmcache instance_id
REPLICAS = {
    "a": {
        "vllm": "http://172.53.200.66:41110",
        "ip": "172.53.200.66",
        "kvevents": "tcp://172.53.200.66:41115",
        "instance": "par-server-a",
    },
    "b": {
        "vllm": "http://172.53.3.98:41111",
        "ip": "172.53.3.98",
        "kvevents": "tcp://172.53.3.98:41116",
        "instance": "par-server-b",
    },
}

BLOCK_SIZE = 16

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
    """Prefix trie over block-aligned token tuples."""

    def __init__(self):
        self.root = _TrieNode()
        self._lock = threading.Lock()

    def insert_prefix(self, blocks):
        node = self.root
        for blk in blocks:
            node = node.children.setdefault(blk, _TrieNode())
            node.count += 1

    def clear(self):
        with self._lock:
            self.root = _TrieNode()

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
    """Subscribe to every replica's KVEvent ZMQ stream and update its L0Index."""

    def __init__(self, replicas):
        self.replicas = replicas
        self.indexes = {r: L0Index() for r in replicas}
        self._sessions = {r: {} for r in replicas}  # session_id -> [tokens]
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
                        payload = frames[2]
                        try:
                            batch = dec.decode(payload)
                        except Exception as e:
                            print(f"[kvevents] decode error: {e}")
                            continue
                        self._handle_batch(r, batch)
            except Exception as e:
                print(f"[kvevents] loop error: {e}")

    def _handle_batch(self, replica, batch):
        idx = self.indexes[replica]
        sess = self._sessions[replica]
        for ev in batch.events:
            if isinstance(ev, BlockStored):
                sid = ev.session_id or "_"
                toks = ev.token_ids or []
                buf = sess.setdefault(sid, [])
                buf.extend(toks)
                bs = ev.block_size or BLOCK_SIZE
                n = len(buf) // bs
                if n > 0:
                    blocks = [tuple(buf[i * bs:(i + 1) * bs]) for i in range(n)]
                    idx.insert_prefix(blocks)
                    sess[sid] = buf[n * bs:]
            elif isinstance(ev, AllBlocksCleared):
                idx.clear()
                sess.clear()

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


_l12 = L12Index(REPLICAS)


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

FALLBACK = ["a", "b"]

_stats_lock = threading.Lock()
STATS = {
    "total": 0,
    "routed_by_cache": 0,
    "routed_by_fallback": 0,
    "per_replica": {"a": 0, "b": 0},
    "last_hits": {"a": {"l0": 0, "l1": 0, "l2": 0}, "b": {"l0": 0, "l1": 0, "l2": 0}},
    "last_mode": "none",
    "l12_source": "none",  # "local" | "coordinator" | "none"
}

_consumer = None


def score(hits):
    """L0 (GPU direct) > L1 (DRAM) > L2 (SSD)."""
    return {r: h["l0"] * 4 + h["l1"] * 2 + h["l2"] for r, h in hits.items()}


def pick_replica(token_ids):
    """Return (replica, hits, mode, source)."""
    l0 = {r: _consumer.indexes[r].count_hits(token_ids, BLOCK_SIZE) if _consumer else 0
          for r in REPLICAS}

    # fast path: local L1/L2 index
    l12 = _l12.count_hits(hash_chunks(token_ids))
    src = "local"
    if _l12.stats()["batches_seen"] == 0:
        # cold start: fall back to coordinator lookup
        l12 = lookup_hits_via_coordinator(token_ids)
        src = "coordinator"

    hits = {r: {"l0": l0[r], **l12[r]} for r in REPLICAS}
    sc = score(hits)
    best = max(sc, key=lambda r: sc[r])
    if sc[best] > 0:
        mode = "l0" if hits[best]["l0"] > 0 else ("l1" if hits[best]["l1"] > 0 else "l2")
        return best, hits, mode, src
    with _stats_lock:
        STATS["rr"] = (STATS.get("rr", 0) + 1) % len(FALLBACK)
        idx = STATS["rr"]
    return FALLBACK[idx], hits, "fallback", src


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
    url = REPLICAS[replica]["vllm"] + path
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=300) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def http_post(url, body, timeout=10):
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, resp.read()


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
            s["l12_index"] = _l12.stats()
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
            STATS["per_replica"][replica] += 1
            STATS["last_hits"] = hits
            STATS["last_mode"] = mode
            STATS["l12_source"] = src
            if mode in ("l0", "l1", "l2"):
                STATS["routed_by_cache"] += 1
            else:
                STATS["routed_by_fallback"] += 1

        print(f"[router] tokens={len(token_ids)} hits={hits} -> replica {replica} ({mode}, src={src})")
        status, resp_body = forward(replica, self.path, body, self.headers)
        self._send(status, resp_body)


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser()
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
    args = ap.parse_args()
    if args.kafka_group is None:
        import os
        import socket
        # hostNetwork pods share the node hostname; prefer POD_NAME when set
        ident = os.environ.get("POD_NAME") or socket.gethostname()
        args.kafka_group = f"infer-router-{ident}"

    refresh_instance_map()
    _consumer = KVEventConsumer(REPLICAS)
    _consumer.start()

    if args.mode == "kafka":
        _kafka = KafkaEventsConsumer(
            bootstrap_servers=args.kafka_bootstrap,
            on_batch=_l12.apply_batch,
            topic=args.kafka_topic,
            group_id=args.kafka_group,
        )
        _kafka.start()
        print(f"[router] L1/L2 via Kafka topic {args.kafka_topic!r}")
    else:
        print("[router] L1/L2 via coordinator directory lookup (POST per request)")

    server = ThreadingHTTPServer(("0.0.0.0", 41120), Handler)
    print(f"[router] listening on 0.0.0.0:41120 (L0+L1+L2 aware, {args.mode} mode)")
    server.serve_forever()
