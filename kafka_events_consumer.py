# SPDX-License-Identifier: Apache-2.0
"""Kafka consumer for LMCache cache events (multi-replica router support).

Consumes the same topic the coordinator consumes (default
``lmcache-cache-events``), but under an independent consumer group, so any
number of router replicas each get the full event stream. Message bodies are
``CacheEventsRequest`` JSON — identical to what a tap proxy sees on
``POST /events`` — so the router's existing ``apply_batch`` logic is reused
verbatim.

Run standalone for a quick topic dump:

    python kafka_events_consumer.py  # prints every batch as JSON
"""
import json
import threading

DEFAULT_TOPIC = "lmcache-cache-events"
DEFAULT_GROUP = "infer-router"


class KafkaEventsConsumer:
    """Background thread: consume cache events, feed on_batch callbacks.

    The consumer group is per-router-deployment (offsets committed), so a
    restarted router resumes from its last position instead of replaying the
    whole retained history. Pass ``replay_history=True`` to force a full
    replay from the earliest retained offset instead (index rebuild).
    """

    def __init__(self, bootstrap_servers, on_batch, topic=DEFAULT_TOPIC,
                 group_id=DEFAULT_GROUP, replay_history=False):
        self.bootstrap = bootstrap_servers
        self.topic = topic
        self.group_id = group_id
        self.on_batch = on_batch
        self.replay_history = replay_history
        self._running = True
        self._thread = None
        self.consumed = 0

    def start(self):
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name="kafka-events")
        self._thread.start()

    def _run(self):
        from confluent_kafka import Consumer, TopicPartition
        conf = {
            "bootstrap.servers": self.bootstrap,
            "group.id": self.group_id,
            "auto.offset.reset": "earliest",  # first start: replay retained history
            "enable.auto.commit": True,
        }
        consumer = Consumer(conf)
        if self.replay_history:
            # Ignore committed offsets: assign every partition from its
            # earliest retained offset so the local index is rebuilt in full.
            md = consumer.list_topics(self.topic, timeout=10)
            parts = [TopicPartition(self.topic, p, 0)
                     for p in sorted(md.topics[self.topic].partitions)]
            consumer.assign(parts)
            print(f"[kafka] replaying retained history on {len(parts)} "
                  f"partition(s) of {self.topic!r}", flush=True)
        else:
            consumer.subscribe([self.topic])
        print(f"[kafka] consuming topic {self.topic!r} group {self.group_id!r} "
              f"from {self.bootstrap}", flush=True)
        try:
            while self._running:
                msg = consumer.poll(0.2)
                if msg is None:
                    continue
                if msg.error():
                    print(f"[kafka] error: {msg.error()}", flush=True)
                    continue
                try:
                    payload = json.loads(msg.value())
                    for batch in payload.get("batches", []):
                        self.on_batch(batch)
                    self.consumed += 1
                except Exception as e:
                    print(f"[kafka] parse error: {e}", flush=True)
        finally:
            consumer.close()

    def stop(self):
        self._running = False
