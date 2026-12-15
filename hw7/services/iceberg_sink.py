import json
import logging
import signal
import sys
import time
from pathlib import Path
from typing import Any

import pyarrow as pa
from confluent_kafka import Consumer, KafkaError
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services.config import (
    ANSWERS_TABLE_ID,
    GROUP_ICEBERG_SINK,
    ICEBERG_NAMESPACE,
    KAFKA_BOOTSTRAP_SERVERS,
    LOGS_DIR,
    SINK_BATCH_SIZE,
    SINK_FLUSH_INTERVAL_SECONDS,
    TOPIC_ANSWERS,
    get_iceberg_catalog,
)

_RUNNING = True


def _handle_signal(signum, _frame) -> None:
    global _RUNNING
    _RUNNING = False


def _setup_logger() -> logging.Logger:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("iceberg_sink")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    fh = logging.FileHandler(LOGS_DIR / "iceberg_sink.log", mode="a", encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    return logger


ICEBERG_ANSWERS_SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=False),
    NestedField(2, "grade", StringType(), required=False),
    NestedField(3, "work_format", StringType(), required=False),
    NestedField(4, "model", StringType(), required=False),
    NestedField(5, "answered_at", StringType(), required=False),
)

PA_ANSWERS_SCHEMA = pa.schema(
    [
        pa.field("vacancy_id", pa.int64()),
        pa.field("grade", pa.string()),
        pa.field("work_format", pa.string()),
        pa.field("model", pa.string()),
        pa.field("answered_at", pa.string()),
    ]
)


def get_or_create_answers_table():
    catalog = get_iceberg_catalog()
    catalog.create_namespace_if_not_exists(ICEBERG_NAMESPACE)
    try:
        return catalog.load_table(ANSWERS_TABLE_ID)
    except NoSuchTableError:
        return catalog.create_table(
            identifier=ANSWERS_TABLE_ID,
            schema=ICEBERG_ANSWERS_SCHEMA,
            properties={"write.format.default": "parquet"},
        )


def filter_new_answers(
    batch: list[dict[str, Any]], known_ids: set[int]
) -> list[dict[str, Any]]:
    unique_rows: list[dict[str, Any]] = []
    seen_in_batch: set[int] = set()
    for row in batch:
        vid = int(row["vacancy_id"])
        if vid in known_ids or vid in seen_in_batch:
            continue
        seen_in_batch.add(vid)
        unique_rows.append(
            {
                "vacancy_id": vid,
                "grade": str(row["grade"]),
                "work_format": str(row["work_format"]),
                "model": str(row["model"]),
                "answered_at": str(row["answered_at"]),
            }
        )
    return unique_rows


def flush_microbatch(table, batch: list[dict[str, Any]], known_ids: set[int], logger: logging.Logger) -> int:
    if not batch:
        return 0
    new_rows = filter_new_answers(batch, known_ids)
    skipped = len(batch) - len(new_rows)
    if new_rows:
        pa_tbl = pa.Table.from_pylist(new_rows, schema=PA_ANSWERS_SCHEMA)
        table.append(pa_tbl)
        for r in new_rows:
            known_ids.add(r["vacancy_id"])
        snap_id = table.current_snapshot().snapshot_id
        logger.info(
            "Записан микробатч в Iceberg: добавлено=%d, пропущено_дублей=%d, всего_в_таблице=%d, snapshot_id=%s",
            len(new_rows),
            skipped,
            len(known_ids),
            snap_id,
        )
    else:
        logger.info("Микробатч из %d сообщений содержал только дубли — пропущено.", skipped)
    return len(new_rows)


def run_iceberg_sink() -> None:
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    logger = _setup_logger()
    table = get_or_create_answers_table()
    existing_df = table.scan(selected_fields=("vacancy_id",)).to_pandas()
    known_ids = set(existing_df["vacancy_id"].astype("int64").tolist()) if len(existing_df) > 0 else set()

    logger.info(
        "=== Запуск Iceberg Sink (table=%s, batch_size=%d, flush=%.1fs, уже_в_таблице=%d) ===",
        ANSWERS_TABLE_ID,
        SINK_BATCH_SIZE,
        SINK_FLUSH_INTERVAL_SECONDS,
        len(known_ids),
    )

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": GROUP_ICEBERG_SINK,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([TOPIC_ANSWERS])

    buffer: list[dict[str, Any]] = []
    last_flush = time.time()
    total_appended = 0

    try:
        while _RUNNING:
            msg = consumer.poll(timeout=1.0)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        logger.error("Ошибка consumer: %s", msg.error())
                else:
                    buffer.append(json.loads(msg.value().decode("utf-8")))

            now = time.time()
            if buffer and (
                len(buffer) >= SINK_BATCH_SIZE
                or (now - last_flush) >= SINK_FLUSH_INTERVAL_SECONDS
            ):
                total_appended += flush_microbatch(table, buffer, known_ids, logger)
                consumer.commit(asynchronous=False)
                buffer.clear()
                last_flush = now
    finally:
        if buffer:
            total_appended += flush_microbatch(table, buffer, known_ids, logger)
            consumer.commit(asynchronous=False)
            buffer.clear()
        logger.info("Остановка Iceberg Sink. Всего дописано в сессии: %d.", total_appended)
        consumer.close()


if __name__ == "__main__":
    run_iceberg_sink()
