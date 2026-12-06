"""Replay the test period of the Beijing dataset into Kafka in real time.

One tick = one original hour = 12 station messages, all sharing the same
send timestamp. Messages are keyed by station, so each station always
lands on the same partition.

Usage:
    python kafka_producer.py                                # whole test period
    python kafka_producer.py --start-date 2016-12-15 --interval 0.3
    python kafka_producer.py --limit 10 --dry-run
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Iterator

import pandas as pd

from schema import CSV_COLUMNS, DATE_FIELDS, build_message, validate_message  # noqa: F401  (build_message re-exported)

log = logging.getLogger("kafka_producer")

CONNECT_ATTEMPTS = 5


class Stats:
    def __init__(self) -> None:
        self.ticks = 0
        self.produced = 0
        self.delivered = 0
        self.delivery_errors = 0
        self.invalid_skipped = 0
        self.started = time.monotonic()

    def on_delivery(self, err, msg) -> None:
        if err is not None:
            self.delivery_errors += 1
            log.error("Teslim hatasi (key=%s): %s", msg.key(), err)
        else:
            self.delivered += 1

    def ticks_per_sec(self) -> float:
        elapsed = time.monotonic() - self.started
        return self.ticks / elapsed if elapsed > 0 else 0.0


def load_ticks(path: Path, start_date: date | None = None, end_date: date | None = None) -> list[tuple[tuple[int, int, int, int], list[dict]]]:
    """Read the processed CSV and group rows by original hour, chronologically."""
    df = pd.read_csv(
        path,
        keep_default_na=False,
        na_values=[""],
        dtype={"station": str, "wd": str},
    )
    missing = [c for c in CSV_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"{path} beklenen sutunlari icermiyor: {missing}")
    for col in DATE_FIELDS:
        df[col] = df[col].astype("int64")

    obs_date = pd.to_datetime(df[["year", "month", "day"]]).dt.date
    mask = pd.Series(True, index=df.index)
    if start_date is not None:
        mask &= obs_date >= start_date
    if end_date is not None:
        mask &= obs_date <= end_date
    df = df[mask]

    df = df.sort_values(DATE_FIELDS + ["station"], kind="mergesort")
    keys = list(zip(*(df[c].tolist() for c in DATE_FIELDS)))
    records = df.to_dict("records")
    ticks: list[tuple[tuple[int, int, int, int], list[dict]]] = []
    for key, record in zip(keys, records):
        if not ticks or ticks[-1][0] != key:
            ticks.append((key, []))
        ticks[-1][1].append(record)
    return ticks


def iter_ticks(ticks: list, loop: bool) -> Iterator[tuple[tuple[int, int, int, int], list[dict]]]:
    while True:
        yield from ticks
        if not loop:
            return
        log.info("Veri sonuna gelindi, --loop: basa donuluyor")


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def serialize(msg: dict) -> bytes:
    return json.dumps(msg, allow_nan=False, ensure_ascii=False).encode("utf-8")


def connect(bootstrap: str, topic: str):
    from confluent_kafka import KafkaException, Producer

    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "linger.ms": 5,
            "enable.idempotence": True,
            "client.id": "air-quality-producer",
        }
    )
    last_exc: Exception | None = None
    for attempt in range(1, CONNECT_ATTEMPTS + 1):
        try:
            metadata = producer.list_topics(timeout=5)
            break
        except KafkaException as exc:
            last_exc = exc
            if attempt < CONNECT_ATTEMPTS:
                wait = 2 ** (attempt - 1)
                log.warning("Kafka'ya baglanilamadi (%d/%d): %s; %ds sonra tekrar", attempt, CONNECT_ATTEMPTS, exc, wait)
                time.sleep(wait)
            else:
                log.warning("Kafka'ya baglanilamadi (%d/%d): %s", attempt, CONNECT_ATTEMPTS, exc)
    else:
        raise SystemExit(
            f"Kafka'ya {bootstrap} uzerinden baglanilamadi ({last_exc}). "
            "Konteyner calisiyor mu? 'cd docker && docker compose ps' ile kontrol edin."
        )

    topic_md = metadata.topics.get(topic)
    if topic_md is None or topic_md.error is not None:
        raise SystemExit(
            f"Topic '{topic}' bulunamadi. 'docker compose up' ile kafka-init calisti mi? "
            "('docker compose logs kafka-init' ile kontrol edin)"
        )
    log.info("Kafka baglantisi tamam: %s, topic=%s, partition=%d", bootstrap, topic, len(topic_md.partitions))
    return producer


def produce_one(producer, topic: str, key: bytes, value: bytes, callback) -> None:
    while True:
        try:
            producer.produce(topic, key=key, value=value, on_delivery=callback)
            return
        except BufferError:
            log.warning("Producer kuyrugu dolu, bekleniyor...")
            producer.poll(1)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Beijing Air Quality Kafka producer")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="air-quality-raw")
    parser.add_argument("--file", type=Path, default=Path("../data/processed/test_stream.csv"))
    parser.add_argument("--interval", type=float, default=0.5, help="tick'ler arasi bekleme (sn)")
    parser.add_argument("--start-date", type=date.fromisoformat, help="YYYY-MM-DD (orijinal tarih)")
    parser.add_argument("--end-date", type=date.fromisoformat, help="YYYY-MM-DD (orijinal tarih, dahil)")
    parser.add_argument("--limit", type=int, help="gonderilecek maksimum tick sayisi")
    parser.add_argument("--loop", action="store_true", help="veri bitince basa don")
    parser.add_argument("--dry-run", action="store_true", help="Kafka'ya gondermeden JSON'lari stdout'a bas")
    parser.add_argument("--log-every", type=int, default=24, help="kac tick'te bir ilerleme logu")
    args = parser.parse_args(argv)

    # Logs go to stderr so --dry-run stdout stays pure JSON lines.
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)

    if not args.file.exists():
        log.error("%s bulunamadi. Once prepare_data.py calistirin.", args.file)
        return 1
    try:
        ticks = load_ticks(args.file, args.start_date, args.end_date)
    except KeyboardInterrupt:
        log.info("Veri yuklenirken iptal edildi, hicbir mesaj gonderilmedi")
        return 130
    if not ticks:
        log.error("Secilen tarih araliginda veri yok")
        return 1
    log.info("%d tick yuklendi (%s .. %s)", len(ticks), ticks[0][0], ticks[-1][0])

    producer = None if args.dry_run else connect(args.bootstrap, args.topic)
    stats = Stats()

    stop = {"requested": False}

    def request_stop(signum, _frame):
        if not stop["requested"]:
            log.info("Sinyal alindi (%s), durduruluyor...", signal.Signals(signum).name)
        stop["requested"] = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    if hasattr(signal, "SIGBREAK"):  # Windows: Ctrl+Break
        signal.signal(signal.SIGBREAK, request_stop)

    try:
        for hour_key, rows in iter_ticks(ticks, args.loop):
            if stop["requested"] or (args.limit is not None and stats.ticks >= args.limit):
                break
            sent_at = now_utc()
            for row in rows:
                msg = build_message(row, sent_at)
                errors = validate_message(msg)
                if errors:
                    stats.invalid_skipped += 1
                    log.error("Gecersiz mesaj atlandi (%s %s): %s", row.get("station"), hour_key, errors)
                    continue
                value = serialize(msg)
                if producer is None:
                    sys.stdout.write(value.decode("utf-8") + "\n")
                else:
                    produce_one(producer, args.topic, msg["station"].encode("utf-8"), value, stats.on_delivery)
                    producer.poll(0)
                stats.produced += 1
            stats.ticks += 1

            if args.log_every > 0 and stats.ticks % args.log_every == 0:
                y, m, d, h = hour_key
                log.info(
                    "tick=%d mesaj=%d teslim=%d simule=%04d-%02d-%02d %02d:00 hata=%d gecersiz=%d tick/sn=%.2f",
                    stats.ticks, stats.produced, stats.delivered, y, m, d, h,
                    stats.delivery_errors, stats.invalid_skipped, stats.ticks_per_sec(),
                )
            if args.interval > 0 and not stop["requested"]:
                time.sleep(args.interval)
    finally:
        remaining = 0
        if producer is not None:
            remaining = producer.flush(10)
            if remaining:
                log.warning("flush sonrasi %d mesaj teslim edilemedi", remaining)
        if args.dry_run:
            sys.stdout.flush()
        elapsed = time.monotonic() - stats.started
        log.info(
            "OZET: tick=%d uretilen=%d teslim=%d teslim_hatasi=%d gecersiz_atlanan=%d bekleyen=%d sure=%.1fs",
            stats.ticks, stats.produced, stats.delivered, stats.delivery_errors,
            stats.invalid_skipped, remaining, elapsed,
        )

    return 1 if (stats.delivery_errors or remaining) else 0


if __name__ == "__main__":
    sys.exit(main())
