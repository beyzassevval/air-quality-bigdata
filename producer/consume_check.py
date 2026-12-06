"""Read N messages from the topic and check them against the contract.

Usage:
    python consume_check.py --bootstrap localhost:9092 --topic air-quality-raw -n 50
    python consume_check.py -n 120 --latest      # only messages produced from now on
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
import uuid
from collections import Counter

from schema import MESSAGE_FIELDS, validate_message
from stations import STATIONS

log = logging.getLogger("consume_check")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Kafka mesaj dogrulama araci")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="air-quality-raw")
    parser.add_argument("-n", type=int, default=50, help="okunacak mesaj sayisi")
    parser.add_argument("--latest", action="store_true", help="en bastan degil, en sondan (yeni mesajlar) oku")
    parser.add_argument("--timeout", type=float, default=30.0, help="mesaj gelmezse kac sn sonra vazgecilsin")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    from confluent_kafka import Consumer, KafkaError

    group = f"consume-check-{uuid.uuid4().hex[:8]}"
    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap,
            "group.id": group,
            "auto.offset.reset": "latest" if args.latest else "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([args.topic])
    log.info("Group=%s, topic=%s, %d mesaj okunacak (%s)", group, args.topic, args.n, "latest" if args.latest else "earliest")

    valid = invalid = key_mismatch = 0
    stations: Counter = Counter()
    partitions: Counter = Counter()
    nulls: Counter = Counter()
    station_partitions: dict[str, set[int]] = {}
    read = 0
    last_msg_at = time.monotonic()

    try:
        while read < args.n:
            msg = consumer.poll(1.0)
            if msg is None:
                if time.monotonic() - last_msg_at > args.timeout:
                    log.warning("%.0f sn boyunca mesaj gelmedi, duruluyor", args.timeout)
                    break
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                log.error("Consumer hatasi: %s", msg.error())
                continue

            last_msg_at = time.monotonic()
            read += 1
            partitions[msg.partition()] += 1
            key = msg.key().decode("utf-8") if msg.key() is not None else None

            try:
                payload = json.loads(msg.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                invalid += 1
                log.error("p%d@%d JSON degil: %s", msg.partition(), msg.offset(), exc)
                continue

            errors = validate_message(payload)
            station = payload.get("station") if isinstance(payload, dict) else None
            if key != station:
                key_mismatch += 1
                errors.append(f"key ({key!r}) station ile eslesmiyor ({station!r})")
            if errors:
                invalid += 1
                log.error("p%d@%d gecersiz: %s", msg.partition(), msg.offset(), errors)
            else:
                valid += 1
            if station:
                stations[station] += 1
                station_partitions.setdefault(station, set()).add(msg.partition())
            if isinstance(payload, dict):
                for field in MESSAGE_FIELDS:
                    if field in payload and payload[field] is None:
                        nulls[field] += 1
    except KeyboardInterrupt:
        log.info("Kesildi")
    finally:
        consumer.close()

    log.info("---- OZET ----")
    log.info("Okunan: %d / %d", read, args.n)
    log.info("Gecerli: %d, gecersiz: %d (key uyumsuz: %d)", valid, invalid, key_mismatch)
    log.info("Gorulen istasyon (%d/%d): %s", len(stations), len(STATIONS), ", ".join(sorted(stations)))
    log.info("Partition dagilimi: %s", dict(sorted(partitions.items())))
    split = {s: sorted(p) for s, p in station_partitions.items() if len(p) > 1}
    if split:
        log.error("Birden fazla partition'a dusen istasyon(lar): %s", split)
    log.info("Null alan sayilari: %s", dict(nulls) if nulls else "yok")

    ok = read == args.n and invalid == 0 and not split
    log.info("SONUC: %s", "BASARILI" if ok else "BASARISIZ")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
