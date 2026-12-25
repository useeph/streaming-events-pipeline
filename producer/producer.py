"""Fake clickstream producer.

Emits JSON click events to Kafka. A configurable fraction of events is
intentionally corrupted (nulls, bad enums, negative values, malformed JSON)
and a configurable fraction is emitted *late* (event time minutes in the past)
so the downstream watermark logic has something to do.
"""
from __future__ import annotations

import argparse
import json
import random
import signal
import sys
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer
from faker import Faker

EVENT_TYPES = ["page_view", "click", "add_to_cart", "remove_from_cart", "checkout", "purchase"]
EVENT_WEIGHTS = [50, 25, 10, 4, 6, 5]
PAGES = ["/", "/search", "/category/shoes", "/category/electronics", "/category/books",
         "/product/{}", "/cart", "/checkout", "/account", "/help"]
DEVICES = ["desktop", "mobile", "tablet"]
REFERRERS = ["google", "direct", "facebook", "newsletter", "bing", None]

# Kinds of corruption the producer can inject. The Spark job should route
# every one of these to the bad_records table.
CORRUPTIONS = [
    "null_user_id",
    "null_event_type",
    "invalid_event_type",
    "negative_duration",
    "negative_price",
    "non_positive_user_id",
    "null_session_id",
    "unparseable_ts",
    "malformed_json",
]


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--topic", default="clickstream.raw")
    p.add_argument("--events", type=int, default=5000, help="total events, 0 = run forever")
    p.add_argument("--rate", type=float, default=100.0, help="events per second")
    p.add_argument("--bad-fraction", type=float, default=0.05)
    p.add_argument("--late-fraction", type=float, default=0.05)
    p.add_argument("--max-late-minutes", type=float, default=30.0,
                   help="late events are delayed uniformly in [1, max] minutes")
    p.add_argument("--users", type=int, default=500)
    p.add_argument("--seed", type=int, default=None)
    return p.parse_args()


class SessionPool:
    """Keeps a rolling session id per user so events group into sessions."""

    def __init__(self, n_users: int, rng: random.Random):
        self.rng = rng
        self.n_users = n_users
        self.sessions: dict[int, str] = {}

    def pick(self) -> tuple[int, str]:
        user_id = self.rng.randint(1, self.n_users)
        if user_id not in self.sessions or self.rng.random() < 0.02:
            self.sessions[user_id] = uuid.UUID(int=self.rng.getrandbits(128)).hex[:16]
        return user_id, self.sessions[user_id]


def iso(ts: datetime) -> str:
    return ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def make_event(rng: random.Random, fake: Faker, pool: SessionPool, users_country: dict) -> dict:
    user_id, session_id = pool.pick()
    event_type = rng.choices(EVENT_TYPES, EVENT_WEIGHTS)[0]
    page = rng.choice(PAGES)
    if "{}" in page:
        page = page.format(rng.randint(1000, 9999))
    price = None
    if event_type in ("add_to_cart", "purchase", "remove_from_cart"):
        price = round(rng.uniform(3, 400), 2)
    country = users_country.setdefault(user_id, fake.country_code())
    # small jitter (<5s) makes events naturally slightly out of order
    ts = datetime.now(timezone.utc) - timedelta(milliseconds=rng.randint(0, 5000))
    return {
        "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "user_id": user_id,
        "session_id": session_id,
        "event_type": event_type,
        "page": page,
        "referrer": rng.choice(REFERRERS),
        "device": rng.choice(DEVICES),
        "country": country,
        "user_agent": fake.user_agent(),
        "duration_ms": rng.randint(50, 120_000),
        "price": price,
        "ts": iso(ts),
    }


def corrupt(event: dict, kind: str, rng: random.Random) -> dict | str:
    if kind == "null_user_id":
        event["user_id"] = None
    elif kind == "null_event_type":
        event["event_type"] = None
    elif kind == "invalid_event_type":
        event["event_type"] = rng.choice(["hover", "PAGEVIEW", "unknown", ""])
    elif kind == "negative_duration":
        event["duration_ms"] = -rng.randint(1, 10_000)
    elif kind == "negative_price":
        event["price"] = -round(rng.uniform(1, 100), 2)
    elif kind == "non_positive_user_id":
        event["user_id"] = rng.choice([0, -1, -42])
    elif kind == "null_session_id":
        event["session_id"] = None
    elif kind == "unparseable_ts":
        event["ts"] = rng.choice(["not-a-timestamp", "2024-13-45T99:00:00Z", ""])
    elif kind == "malformed_json":
        return json.dumps(event)[:-7]  # truncated payload
    return event


def main() -> int:
    args = parse_args()
    rng = random.Random(args.seed)
    fake = Faker()
    if args.seed is not None:
        Faker.seed(args.seed)
    pool = SessionPool(args.users, rng)
    users_country: dict[int, str] = {}

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "linger.ms": 50,
        "compression.type": "lz4",
        "acks": "all",
    })
    stats: Counter = Counter()
    delivery_errors = 0

    def on_delivery(err, _msg):
        nonlocal delivery_errors
        if err is not None:
            delivery_errors += 1

    stop = False

    def _stop(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    interval = 1.0 / args.rate if args.rate > 0 else 0
    start = time.monotonic()
    sent = 0
    print(f"producing to {args.topic} @ {args.bootstrap}: events={args.events or 'inf'} "
          f"rate={args.rate}/s bad={args.bad_fraction} late={args.late_fraction}", flush=True)
    while not stop and (args.events == 0 or sent < args.events):
        event = make_event(rng, fake, pool, users_country)
        key = str(event["user_id"])
        if rng.random() < args.late_fraction:
            delay_min = rng.uniform(1.0, args.max_late_minutes)
            event["ts"] = iso(datetime.now(timezone.utc) - timedelta(minutes=delay_min))
            stats["late"] += 1
            stats["late_gt_10min"] += int(delay_min > 10)
        payload: dict | str = event
        if rng.random() < args.bad_fraction:
            kind = rng.choice(CORRUPTIONS)
            payload = corrupt(event, kind, rng)
            stats["bad"] += 1
            stats[f"bad:{kind}"] += 1
        value = payload if isinstance(payload, str) else json.dumps(payload)
        while True:
            try:
                producer.produce(args.topic, key=key, value=value, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        sent += 1
        stats["total"] += 1
        if sent % 1000 == 0:
            print(f"  sent {sent}", flush=True)
        if interval:
            target = start + sent * interval
            delay = target - time.monotonic()
            if delay > 0:
                time.sleep(delay)

    producer.flush(30)
    elapsed = time.monotonic() - start
    print(json.dumps({
        "sent": stats["total"],
        "bad": stats["bad"],
        "late": stats["late"],
        "late_gt_10min": stats["late_gt_10min"],
        "delivery_errors": delivery_errors,
        "elapsed_s": round(elapsed, 1),
        "bad_by_kind": {k[4:]: v for k, v in sorted(stats.items()) if k.startswith("bad:")},
    }, indent=2), flush=True)
    return 0 if delivery_errors == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
